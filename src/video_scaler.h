/*
 * Copyright (C) 2026 VLink Viz. All rights reserved.
 *
 * VLink Viz Proxy
 *
 */

#pragma once

#ifndef VVP_ENABLE_FFMPEG
#define VVP_ENABLE_FFMPEG 1
#endif

#if VVP_ENABLE_FFMPEG
#include <cstdint>

struct AVFilterContext;
struct AVFilterGraph;
struct AVFrame;

namespace vlink::viz {

class VideoDeviceScaler final {
 public:
  VideoDeviceScaler();
  ~VideoDeviceScaler();

  VideoDeviceScaler(const VideoDeviceScaler&) = delete;
  VideoDeviceScaler& operator=(const VideoDeviceScaler&) = delete;

  static bool supported(const AVFrame* frame);

  const AVFrame* scale(AVFrame* input, int width, int height);
  const AVFrame* scale_on_device(AVFrame* input, int width, int height);
  void reset();

 private:
  bool configure(const AVFrame* input, int width, int height);

  AVFilterGraph* graph_{nullptr};
  AVFilterContext* source_{nullptr};
  AVFilterContext* sink_{nullptr};
  AVFrame* scaled_{nullptr};
  AVFrame* output_{nullptr};

  const uint8_t* frames_{nullptr};
  int input_width_{0};
  int input_height_{0};
  int width_{0};
  int height_{0};
  int colorspace_{0};
  int range_{0};
};

}  // namespace vlink::viz
#endif
