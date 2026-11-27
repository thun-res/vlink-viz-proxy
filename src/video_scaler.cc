/*
 * Copyright (C) 2026 VLink Viz. All rights reserved.
 *
 * VLink Viz Proxy
 *
 */

#include "video_scaler.h"

#if VVP_ENABLE_FFMPEG
#include <vlink/base/macros.h>

#include <string>

extern "C" {
#include <libavfilter/avfilter.h>
#include <libavfilter/buffersink.h>
#include <libavfilter/buffersrc.h>
#include <libavutil/frame.h>
#include <libavutil/hwcontext.h>
#include <libavutil/mem.h>
}

namespace vlink::viz {

VideoDeviceScaler::VideoDeviceScaler() : scaled_(av_frame_alloc()), output_(av_frame_alloc()) {}

VideoDeviceScaler::~VideoDeviceScaler() {
  reset();
  av_frame_free(&scaled_);
  av_frame_free(&output_);
}

bool VideoDeviceScaler::supported(const AVFrame* frame) {
  static const bool kAvailable = avfilter_get_by_name("scale_cuda") != nullptr;

  if (!kAvailable || !frame || !frame->hw_frames_ctx) {
    return false;
  }

  const auto* frames = reinterpret_cast<const AVHWFramesContext*>(frame->hw_frames_ctx->data);

  return frames->device_ctx != nullptr && frames->device_ctx->type == AV_HWDEVICE_TYPE_CUDA;
}

const AVFrame* VideoDeviceScaler::scale(AVFrame* input, int width, int height) {
  if VUNLIKELY (!output_ || !scale_on_device(input, width, height)) {
    return nullptr;
  }

  av_frame_unref(output_);

  if VUNLIKELY (av_hwframe_transfer_data(output_, scaled_, 0) < 0 || av_frame_copy_props(output_, input) < 0) {
    av_frame_unref(scaled_);
    av_frame_unref(output_);
    reset();

    return nullptr;
  }

  av_frame_unref(scaled_);

  return output_;
}

const AVFrame* VideoDeviceScaler::scale_on_device(AVFrame* input, int width, int height) {
  if VUNLIKELY (!scaled_ || !supported(input) || width < 2 || height < 2) {
    return nullptr;
  }

  if (!graph_ || input->hw_frames_ctx->data != frames_ || input->width != input_width_ ||
      input->height != input_height_ || width != width_ || height != height_ || input->colorspace != colorspace_ ||
      input->color_range != range_) {
    if VUNLIKELY (!configure(input, width, height)) {
      return nullptr;
    }
  }

  av_frame_unref(scaled_);

  if VUNLIKELY (av_buffersrc_add_frame_flags(source_, input, AV_BUFFERSRC_FLAG_KEEP_REF) < 0 ||
                av_buffersink_get_frame(sink_, scaled_) < 0 || scaled_->width != width || scaled_->height != height) {
    av_frame_unref(scaled_);
    reset();

    return nullptr;
  }

  return scaled_;
}

void VideoDeviceScaler::reset() {
  avfilter_graph_free(&graph_);
  source_ = nullptr;
  sink_ = nullptr;
  frames_ = nullptr;
}

bool VideoDeviceScaler::configure(const AVFrame* input, int width, int height) {
  reset();

  graph_ = avfilter_graph_alloc();

  if VUNLIKELY (!graph_) {
    return false;
  }

  graph_->nb_threads = 1;
  source_ = avfilter_graph_alloc_filter(graph_, avfilter_get_by_name("buffer"), "source");
  auto* scale = avfilter_graph_alloc_filter(graph_, avfilter_get_by_name("scale_cuda"), "scale");
  sink_ = avfilter_graph_alloc_filter(graph_, avfilter_get_by_name("buffersink"), "sink");
  auto* parameters = av_buffersrc_parameters_alloc();

  if VUNLIKELY (!source_ || !scale || !sink_ || !parameters) {
    av_free(parameters);
    reset();

    return false;
  }

  parameters->format = input->format;
  parameters->width = input->width;
  parameters->height = input->height;
  parameters->time_base = {.num = 1, .den = 1000};
  parameters->sample_aspect_ratio = input->sample_aspect_ratio;
  parameters->hw_frames_ctx = input->hw_frames_ctx;
#if LIBAVFILTER_VERSION_INT >= AV_VERSION_INT(10, 4, 100)
  parameters->color_space = input->colorspace;
  parameters->color_range = input->color_range;
#endif

  const int configured = av_buffersrc_parameters_set(source_, parameters);
  av_free(parameters);

  const auto options = "w=" + std::to_string(width) + ":h=" + std::to_string(height);

  if VUNLIKELY (configured < 0 || avfilter_init_str(source_, nullptr) < 0 ||
                avfilter_init_str(scale, options.c_str()) < 0 || avfilter_init_str(sink_, nullptr) < 0 ||
                avfilter_link(source_, 0, scale, 0) < 0 || avfilter_link(scale, 0, sink_, 0) < 0 ||
                avfilter_graph_config(graph_, nullptr) < 0) {
    reset();

    return false;
  }

  frames_ = input->hw_frames_ctx->data;
  input_width_ = input->width;
  input_height_ = input->height;
  width_ = width;
  height_ = height;
  colorspace_ = input->colorspace;
  range_ = input->color_range;

  return true;
}

}  // namespace vlink::viz
#endif
