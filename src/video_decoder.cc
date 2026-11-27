/*
 * Copyright (C) 2026 VLink Viz. All rights reserved.
 *
 * VLink Viz Proxy
 *
 */

#include "video_decoder.h"

#include <vlink/base/bytes.h>
#include <vlink/base/condition_variable.h>
#include <vlink/base/functional.h>
#include <vlink/base/logger.h>
#include <vlink/base/macros.h>
#include <vlink/base/utils.h>
#include <vlink/zerocopy/camera_frame.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstdio>
#include <cstring>
#include <deque>
#include <exception>
#include <iomanip>
#include <map>
#include <memory>
#include <mutex>
#include <nlohmann/json.hpp>
#include <ranges>
#include <set>
#include <sstream>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#if VVP_ENABLE_FFMPEG
extern "C" {
#include <libavcodec/avcodec.h>
#include <libavutil/hwcontext.h>
#include <libavutil/pixdesc.h>
#include <libswscale/swscale.h>
}
#endif

#include "media_compression.h"
#include "video_output_budget.h"
#include "video_scaler.h"

namespace vlink::viz {

VideoDimensions video_dimensions(int source_width, int source_height, unsigned requested_width, bool nv12) {
  if VUNLIKELY (source_width <= 0 || source_height <= 0 || source_width > 8192 || source_height > 8192 ||
                requested_width < 64 || requested_width > 4096 || (nv12 && (source_width < 2 || source_height < 2))) {
    return {};
  }

  const double ratio = std::min({
      1.,
      static_cast<double>(requested_width) / source_width,
      4096. / source_height,
      std::sqrt(static_cast<double>(8 * 1024 * 1024) / (static_cast<double>(source_width) * source_height)),
  });
  int width = std::max(nv12 ? 2 : 1, static_cast<int>(source_width * ratio));
  int height = std::max(nv12 ? 2 : 1, static_cast<int>(source_height * ratio));

  if (nv12) {
    width -= width % 2;
    height -= height % 2;
  }

  return {.width = width, .height = height};
}

static constexpr size_t kQueueBytes{32 * 1024 * 1024};
static constexpr size_t kQueueItems{128};

static constexpr size_t kOutputBytes{128 * 1024 * 1024};
static constexpr int64_t kDisplayWindowMs{500};
static constexpr size_t kMaxUrls{16};
static constexpr size_t kMaxVariants{4};
static constexpr size_t kMaxTokens{64};

enum class VideoCodec : uint8_t {
  kNone,
  kH264,
  kHevc,
  kMjpeg,
};

#if VVP_ENABLE_FFMPEG
static AVCodecID av_codec(VideoCodec codec) {
  switch (codec) {
    case VideoCodec::kH264:
      return AV_CODEC_ID_H264;
    case VideoCodec::kHevc:
      return AV_CODEC_ID_HEVC;
    case VideoCodec::kMjpeg:
      return AV_CODEC_ID_MJPEG;
    default:
      return AV_CODEC_ID_NONE;
  }
}

class HardwareDevices final {
 public:
  ~HardwareDevices() {
    for (auto& item : devices_) {
      av_buffer_unref(&item.second);
    }
  }

  AVBufferRef* acquire(AVHWDeviceType type) {
    std::scoped_lock lock(mutex_);
    const auto found = devices_.find(type);

    if (found != devices_.end()) {
      return found->second ? av_buffer_ref(found->second) : nullptr;
    }

    auto& device = devices_.emplace(type, nullptr).first->second;

    if (av_hwdevice_ctx_create(&device, type, nullptr, nullptr, 0) < 0) {
      av_buffer_unref(&device);
    }

    return device ? av_buffer_ref(device) : nullptr;
  }

 private:
  std::mutex mutex_;
  std::map<AVHWDeviceType, AVBufferRef*> devices_;
};

struct HardwareFormat final {
  AVPixelFormat pixel{AV_PIX_FMT_NONE};
  AVHWDeviceType type{AV_HWDEVICE_TYPE_NONE};
};

static AVPixelFormat select_video_format(AVCodecContext* context, const AVPixelFormat* formats) {
  auto* hardware = static_cast<HardwareFormat*>(context->opaque);

  for (const auto* format = formats; *format != AV_PIX_FMT_NONE; ++format) {
    if (*format == hardware->pixel) {
      return *format;
    }
  }

  hardware->pixel = AV_PIX_FMT_NONE;

  for (const auto* format = formats; *format != AV_PIX_FMT_NONE; ++format) {
    const auto* descriptor = av_pix_fmt_desc_get(*format);

    if (descriptor && !(descriptor->flags & AV_PIX_FMT_FLAG_HWACCEL)) {
      return *format;
    }
  }

  return AV_PIX_FMT_NONE;
}

static inline void set_av_flag(int& field, unsigned flag) {
  field = static_cast<int>(static_cast<unsigned>(field) | flag);
}

static inline bool has_av_flag(int field, unsigned flag) { return (static_cast<unsigned>(field) & flag) != 0U; }

static AVCodecContext* create_video_context(const AVCodec* decoder) {
  auto* context = avcodec_alloc_context3(decoder);
  if (!context) {
    return nullptr;
  }

  context->thread_count = 2;
  context->thread_type = FF_THREAD_SLICE;
  set_av_flag(context->flags, static_cast<unsigned>(AV_CODEC_FLAG_LOW_DELAY));
#ifdef AV_CODEC_FLAG_COPY_OPAQUE
  set_av_flag(context->flags, static_cast<unsigned>(AV_CODEC_FLAG_COPY_OPAQUE));
#endif
  context->pkt_timebase = {.num = 1, .den = 1000};
  context->max_pixels = 16 * 1024 * 1024;

  if (decoder->id != AV_CODEC_ID_MJPEG) {
    set_av_flag(context->err_recognition, static_cast<unsigned>(AV_EF_EXPLODE));
  }

  return context;
}

static AVCodecContext* open_video_context(AVCodecID codec, HardwareDevices* devices, HardwareFormat& hardware,
                                          const vlink::Function<bool()>& cancelled = {}) {
  if (cancelled && cancelled()) {
    return nullptr;
  }

  const auto* decoder = avcodec_find_decoder(codec);

  if (!decoder) {
    return nullptr;
  }

  hardware = {};

  if (devices && (codec == AV_CODEC_ID_H264 || codec == AV_CODEC_ID_HEVC)) {
    static constexpr AVHWDeviceType kPreferred[] = {
        AV_HWDEVICE_TYPE_CUDA,         AV_HWDEVICE_TYPE_VAAPI, AV_HWDEVICE_TYPE_QSV,    AV_HWDEVICE_TYPE_D3D11VA,
        AV_HWDEVICE_TYPE_VIDEOTOOLBOX, AV_HWDEVICE_TYPE_VDPAU, AV_HWDEVICE_TYPE_VULKAN,
    };

    for (const auto type : kPreferred) {
      if (cancelled && cancelled()) {
        return nullptr;
      }

      for (int index = 0;; ++index) {
        const auto* config = avcodec_get_hw_config(decoder, index);

        if (!config) {
          break;
        }

        if (config->device_type != type ||
            !has_av_flag(config->methods, static_cast<unsigned>(AV_CODEC_HW_CONFIG_METHOD_HW_DEVICE_CTX))) {
          continue;
        }

        auto* device = devices->acquire(type);

        if (cancelled && cancelled()) {
          av_buffer_unref(&device);

          return nullptr;
        }

        if (!device) {
          break;
        }

        auto* context = create_video_context(decoder);

        if (!context) {
          av_buffer_unref(&device);

          return nullptr;
        }

        hardware = {.pixel = config->pix_fmt, .type = type};
        context->hw_device_ctx = device;
        context->opaque = &hardware;
        context->get_format = select_video_format;

        if (avcodec_open2(context, decoder, nullptr) >= 0) {
          if (cancelled && cancelled()) {
            avcodec_free_context(&context);
          }

          return context;
        }

        avcodec_free_context(&context);
        hardware = {};
        break;
      }
    }
  }

  if (cancelled && cancelled()) {
    return nullptr;
  }

  auto* context = create_video_context(decoder);

  if (context && avcodec_open2(context, decoder, nullptr) < 0) {
    avcodec_free_context(&context);
  }

  if (context && cancelled && cancelled()) {
    avcodec_free_context(&context);
  }

  return context;
}
#endif

struct Camera final {
  VideoCodec codec{VideoCodec::kNone};
  const uint8_t* data{nullptr};
  size_t size{0};
  uint64_t measurement{0};
  bool key{false};
};

static bool camera_keyframe(VideoCodec codec, const uint8_t* data, size_t size) noexcept {
  bool sps = false;
  bool pps = false;
  bool vps = codec == VideoCodec::kH264;

  for (size_t at = 0; at + 4 < size;) {
    const auto* zero = static_cast<const uint8_t*>(std::memchr(data + at, 0, size - at - 3));

    if (!zero) {
      return false;
    }

    at = static_cast<size_t>(zero - data);
    size_t prefix = 0;

    if (data[at + 1] == 0 && data[at + 2] == 1) {
      prefix = 3;
    } else if (data[at + 1] == 0 && data[at + 2] == 0 && data[at + 3] == 1) {
      prefix = 4;
    }

    if (!prefix) {
      ++at;
      continue;
    }

    at += prefix;

    if (at >= size || (static_cast<unsigned>(data[at]) & 128U) != 0U) {
      return false;
    }

    if (codec == VideoCodec::kH264) {
      const unsigned type = static_cast<unsigned>(data[at]) & 31U;

      if (type >= 1 && type <= 5) {
        return type == 5 && sps && pps;
      }

      sps |= type == 7;
      pps |= type == 8;
    } else {
      if (at + 1 >= size || (static_cast<unsigned>(data[at + 1]) & 7U) == 0U) {
        return false;
      }

      const unsigned type = (static_cast<unsigned>(data[at]) >> 1U) & 63U;

      if (type <= 31) {
        return type >= 16 && type <= 21 && vps && sps && pps;
      }

      vps |= type == 32;
      sps |= type == 33;
      pps |= type == 34;
    }

    ++at;
  }

  return false;
}

static const char* camera(const std::string& payload, Camera& output, bool inspect_keyframe = true) noexcept {
  if VUNLIKELY (payload.size() > kQueueBytes) {
    return "video_invalid_camera_frame";
  }

  vlink::zerocopy::CameraFrame frame;
  auto bytes = vlink::Bytes::shallow_copy(reinterpret_cast<const uint8_t*>(payload.data()), payload.size());

  if VUNLIKELY (!(frame << bytes) || !frame.is_valid() || !frame.size() || frame.size() > kQueueBytes) {
    return "video_invalid_camera_frame";
  }

  VideoCodec codec = VideoCodec::kNone;

  switch (frame.format()) {
    case vlink::zerocopy::CameraFrame::kFormatJpeg:
    case vlink::zerocopy::CameraFrame::kFormatMjpeg:
      codec = VideoCodec::kMjpeg;
      break;
    case vlink::zerocopy::CameraFrame::kFormatH264:
      codec = VideoCodec::kH264;
      break;
    case vlink::zerocopy::CameraFrame::kFormatH265:
      codec = VideoCodec::kHevc;
      break;
    default:
      return "video_unsupported_codec";
  }

  output = {
      .codec = codec,
      .data = frame.data(),
      .size = frame.size(),
      .measurement = frame.header.time_meas,
      .key = codec == VideoCodec::kMjpeg || (inspect_keyframe && camera_keyframe(codec, frame.data(), frame.size())),
  };

  return nullptr;
}

static void u16(std::string& out, size_t at, uint16_t v) {
  for (size_t i = 0; i < 2; ++i) {
    out[at + i] = static_cast<char>(v >> (8 * i));
  }
}

static void u32(std::string& out, size_t at, uint32_t v) {
  for (size_t i = 0; i < 4; ++i) {
    out[at + i] = static_cast<char>(v >> (8 * i));
  }
}

static void u64(std::string& out, size_t at, uint64_t v) {
  for (size_t i = 0; i < 8; ++i) {
    out[at + i] = static_cast<char>(v >> (8 * i));
  }
}

#if !VVP_ENABLE_FFMPEG
class SequenceReader final {
 public:
  SequenceReader(const uint8_t* data, size_t size) : data_(data), size_(size) {}

  uint32_t bits(unsigned count) {
    uint32_t value = 0;

    for (unsigned index = 0; index < count; ++index) {
      if VUNLIKELY (position_ >= size_ * 8) {
        failed_ = true;

        return 0;
      }

      value = (value << 1) | ((data_[position_ / 8] >> (7 - (position_ % 8))) & 1);
      ++position_;
    }

    return value;
  }

  void skip(unsigned count) {
    while (count > 0) {
      const auto step = std::min(count, 32U);
      bits(step);
      count -= step;
    }
  }

  uint32_t golomb() {
    unsigned zeros = 0;

    while (bits(1) == 0) {
      if VUNLIKELY (failed_ || ++zeros > 31) {
        failed_ = true;

        return 0;
      }
    }

    return static_cast<uint32_t>((uint64_t{1} << zeros) - 1 + bits(zeros));
  }

  int64_t signed_golomb() {
    const int64_t value = golomb();

    return (value & 1) ? (value + 1) / 2 : -(value / 2);
  }

  bool failed() const { return failed_; }

 private:
  const uint8_t* data_{nullptr};
  size_t size_{0};
  size_t position_{0};
  bool failed_{false};
};

static VideoDimensions cropped_dimensions(SequenceReader& sequence, int64_t width, int64_t height, uint32_t chroma,
                                          int64_t vertical) {
  std::array<int64_t, 4> crop{};

  if (sequence.bits(1)) {
    for (auto& value : crop) {
      value = sequence.golomb();
    }
  }

  width -= (chroma == 1 || chroma == 2 ? 2 : 1) * (crop[0] + crop[1]);
  height -= (chroma == 1 ? 2 : 1) * vertical * (crop[2] + crop[3]);

  if VUNLIKELY (sequence.failed() || chroma > 3 || width <= 0 || height <= 0 || width > 8192 || height > 8192) {
    return {};
  }

  return {static_cast<int>(width), static_cast<int>(height)};
}

static VideoDimensions avc_dimensions(SequenceReader& sequence) {
  static constexpr std::array<uint32_t, 13> kChromaProfiles{100, 110, 122, 244, 44,  83, 86,
                                                            118, 128, 138, 139, 134, 135};

  const auto profile = sequence.bits(8);
  sequence.skip(16);
  sequence.golomb();
  uint32_t chroma = 1;

  if (std::find(kChromaProfiles.begin(), kChromaProfiles.end(), profile) != kChromaProfiles.end()) {
    chroma = sequence.golomb();

    if (chroma == 3) {
      sequence.skip(1);
    }

    sequence.golomb();
    sequence.golomb();
    sequence.skip(1);

    if (sequence.bits(1)) {
      for (unsigned list = 0; list < (chroma == 3 ? 12U : 8U); ++list) {
        int64_t next = sequence.bits(1) ? 8 : 0;
        int64_t last = 8;

        for (unsigned index = 0; index < (list < 6 ? 16U : 64U) && next != 0; ++index) {
          next = (((last + sequence.signed_golomb()) % 256) + 256) % 256;
          last = next;
        }
      }
    }
  }

  sequence.golomb();
  const auto order = sequence.golomb();

  if (order == 0) {
    sequence.golomb();
  } else if (order == 1) {
    sequence.skip(1);
    sequence.golomb();
    sequence.golomb();
    const auto cycle = sequence.golomb();

    for (uint32_t index = 0; index < cycle && !sequence.failed(); ++index) {
      sequence.golomb();
    }
  }

  sequence.golomb();
  sequence.skip(1);
  const int64_t width = (static_cast<int64_t>(sequence.golomb()) + 1) * 16;
  const int64_t height = (static_cast<int64_t>(sequence.golomb()) + 1) * 16;
  const int64_t fields = sequence.bits(1) ? 1 : 2;

  if (fields == 2) {
    sequence.skip(1);
  }

  sequence.skip(1);

  return cropped_dimensions(sequence, width, height * fields, chroma, fields);
}

static VideoDimensions hevc_dimensions(SequenceReader& sequence) {
  sequence.skip(4);
  const auto layers = sequence.bits(3);
  sequence.skip(97);
  std::array<uint32_t, 8> profiles{};
  std::array<uint32_t, 8> levels{};

  for (uint32_t layer = 0; layer < layers; ++layer) {
    profiles[layer] = sequence.bits(1);
    levels[layer] = sequence.bits(1);
  }

  if (layers > 0) {
    sequence.skip(2 * (8 - layers));
  }

  for (uint32_t layer = 0; layer < layers; ++layer) {
    sequence.skip((profiles[layer] ? 88 : 0) + (levels[layer] ? 8 : 0));
  }

  sequence.golomb();
  const auto chroma = sequence.golomb();

  if (chroma == 3) {
    sequence.skip(1);
  }

  const int64_t width = sequence.golomb();
  const int64_t height = sequence.golomb();

  return cropped_dimensions(sequence, width, height, chroma, 1);
}
#endif

class EncodedStream final {
 public:
  EncodedStream(std::string url, uint64_t generation, std::shared_ptr<std::atomic<size_t>> allocated,
                size_t output_limit, bool bandwidth_check = true)
      : url_(std::move(url)),
        generation_(generation),
        allocated_(std::move(allocated)),
        kOutputLimit(output_limit),
        kBandwidthCheck(bandwidth_check) {}

#if VVP_ENABLE_FFMPEG
  ~EncodedStream() {
    if (parser_) {
      av_parser_close(parser_);
    }

    avcodec_free_context(&parser_context_);
  }
#endif

  void reset(uint64_t generation) {
    std::scoped_lock lock(mutex_);
    generation_ = generation;
    clear();
    error_.clear();
  }

  void gap(uint64_t generation) {
    std::scoped_lock lock(mutex_);

    if VUNLIKELY (generation != generation_) {
      return;
    }

    clear();
    error_.clear();
  }

  void enqueue(std::shared_ptr<const ReceivedFrame> frame, uint64_t generation) {
    std::scoped_lock lock(mutex_);

    if VUNLIKELY (generation != generation_ || !frame || !frame->payload) {
      return;
    }

    if (!rows_.empty() && frame->sequence <= newest_input_) {
      return;
    }

    finished_ = false;
    Camera camera_info;
    const auto* failure = camera(*frame->payload, camera_info, false);

    if VUNLIKELY (failure != nullptr) {
      clear();
      error_ = failure;

      return;
    }

    if VUNLIKELY (camera_info.codec != VideoCodec::kH264 && camera_info.codec != VideoCodec::kHevc &&
                  camera_info.codec != VideoCodec::kMjpeg) {
      clear();
      error_ = "video_encoded_unsupported";

      return;
    }

    if VUNLIKELY (camera_info.size > kBatchBytes) {
      clear();
      error_ = "video_encoded_packet_limit";

      return;
    }

    auto header = inspect(camera_info);

    if VUNLIKELY (header.key && header.codec.empty()) {
      clear();
      error_ = "video_encoded_parameters_missing";

      return;
    }

    if VUNLIKELY (header.key && (header.width > 4096 || header.height > 4096 ||
                                 static_cast<int64_t>(header.width) * header.height > 8 * 1024 * 1024)) {
      clear();
      error_ = "video_encoded_dimensions";

      return;
    }

    if (!header.key && rows_.empty()) {
      return;
    }

    if (header.key && (codec_ != header.codec || width_ != header.width || height_ != header.height)) {
      clear();
      codec_ = header.codec;
      width_ = header.width;
      height_ = header.height;
    }

    if VUNLIKELY (rows_.size() >= 128 || bytes_ + frame->size > kRetainedBytes) {
      clear();

      if (!header.key) {
        return;
      }

      codec_ = header.codec;
      width_ = header.width;
      height_ = header.height;
    }

    if (header.key) {
      error_.clear();
    }

    rows_.push_back({.sequence = ++sequence_, .frame = std::move(frame), .info = camera_info, .key = header.key});
    bytes_ += rows_.back().frame->size;
    newest_input_ = rows_.back().frame->sequence;

    if (header.key) {
      while (rows_.size() > 1) {
        bytes_ -= rows_.front().frame->size;
        rows_.pop_front();
      }
    }
  }

  void finish() {
    std::scoped_lock lock(mutex_);
    finished_ = true;
  }

  std::shared_ptr<const DecodedVideoFrame> frame(int64_t after, int64_t through_ms, unsigned requested_width,
                                                 std::string& failure) {
    // Capture immutable frame descriptors under mutex_, then assemble JSON + VLVE payload OUTSIDE mutex_
    // so incoming video enqueue() is never blocked by 4 MiB batch assembly!
    std::vector<Row> batch;
    std::string codec;
    unsigned width = 0;
    unsigned height = 0;
    uint64_t generation = 0;
    uint64_t snap_epoch = 0;
    uint64_t first_seq = 0;
    uint64_t batch_sequence = 0;
    uint64_t last_source_seq = 0;
    int64_t last_position_ms = 0;
    size_t bytes_size = 0;
    bool reset = false;
    bool flush = false;

    {
      std::scoped_lock lock(mutex_);

      if (rows_.empty()) {
        return nullptr;
      }

      if (codec_ == "mjpeg" && kBandwidthCheck) {
        const auto size = video_dimensions(width_, height_, requested_width, true);
        const auto native_bytes = static_cast<uint64_t>(size.width) * size.height * 3 / 2;

        if (native_bytes && rows_.back().info.size > native_bytes) {
          failure = "video_encoded_bandwidth";

          return nullptr;
        }
      }

      const auto acknowledged = after < 0 ? uint64_t{0} : static_cast<uint64_t>(after) / 2;
      const bool flushed = after >= 0 && (static_cast<uint64_t>(after) & 1U) != 0U;
      reset = after < 0 || acknowledged < reset_after_ ||
              (codec_ != "mjpeg" && acknowledged + 1 < rows_.front().sequence) || flushed;
      size_t begin = 0;

      if (!reset) {
        while (begin < rows_.size() && rows_[begin].sequence <= acknowledged) {
          ++begin;
        }
      }

      if (acknowledged >= rows_.back().sequence) {
        if (!finished_ || flushed) {
          return nullptr;
        }

        begin = 0;
        reset = true;
      }

      size_t end = begin;

      for (; end < rows_.size() && end - begin < 16; ++end) {
        const auto& row = rows_[end];

        if (row.frame->at / 1000000 > through_ms && (row.frame->at / 1000000) - through_ms > 500) {
          break;
        }

        if (row.info.size > kBatchBytes - bytes_size) {
          break;
        }

        bytes_size += row.info.size;
      }

      if (begin == end) {
        return nullptr;
      }

      const auto& last = rows_[end - 1];
      flush = finished_ && end == rows_.size();
      first_seq = rows_[begin].sequence;
      batch_sequence = (last.sequence * 2) + (flush ? 1 : 0);

      if (cached_ && cached_first_ == first_seq && cached_->sequence == batch_sequence && cached_reset_ == reset) {
        return cached_;
      }

      codec = codec_;
      width = width_;
      height = height_;
      generation = generation_;
      snap_epoch = stream_epoch_;
      last_source_seq = last.frame->sequence;
      last_position_ms = last.frame->at / 1000000;
      batch.reserve(end - begin);
      for (size_t index = begin; index < end; ++index) {
        batch.push_back(rows_[index]);
      }
    }

    nlohmann::json meta{
        {"version", 1},     {"codec", codec}, {"width", width},
        {"height", height}, {"reset", reset}, {"frames", nlohmann::json::array()},
        {"flush", flush},
    };
    auto& frames = meta["frames"].get_ref<nlohmann::json::array_t&>();
    frames.reserve(batch.size());
    size_t offset{0};

    for (const auto& row : batch) {
      frames.push_back({
          {"offset", offset},
          {"length", row.info.size},
          {"key", row.key},
          {"timestamp_us", row.frame->at / 1000},
          {"position_ms", row.frame->at / 1000000},
          {"measurement_ns", std::to_string(row.info.measurement)},
          {"source_sequence", std::to_string(row.frame->sequence)},
      });
      offset += row.info.size;
    }

    const auto json = meta.dump();
    const size_t size = 8 + json.size() + bytes_size;

    auto evict_cached = [this] {
      std::scoped_lock lock(mutex_);
      cached_.reset();
    };

    if (!reserve_video_output(*allocated_, size, kOutputLimit, evict_cached)) {
      failure = "video_output_budget";

      return nullptr;
    }

    auto owned = std::make_unique<std::string>();
    owned->reserve(size);

    const auto capacity = owned->capacity();

    if (capacity > size && !reserve_video_output(*allocated_, capacity - size, kOutputLimit, evict_cached)) {
      allocated_->fetch_sub(size);
      failure = "video_output_budget";

      return nullptr;
    }

    const auto counter = allocated_;
    auto packet = std::shared_ptr<std::string>(owned.release(), [counter, capacity](const std::string* value) {
      delete value;
      counter->fetch_sub(capacity);
    });
    packet->resize(8, '\0');
    packet->replace(0, 4, "VLVE");
    u32(*packet, 4, static_cast<uint32_t>(json.size()));
    packet->append(json);

    for (const auto& row : batch) {
      packet->append(reinterpret_cast<const char*>(row.info.data), row.info.size);
    }

    auto result = std::make_shared<DecodedVideoFrame>(DecodedVideoFrame{
        .packet = std::move(packet),
        .url = url_,
        .source_sequence = last_source_seq,
        .generation = generation,
        .sequence = batch_sequence,
        .position_ms = last_position_ms,
    });

    {
      std::scoped_lock lock(mutex_);
      if (generation_ != generation || stream_epoch_ != snap_epoch) {
        return nullptr;
      }
      cached_ = result;
      cached_first_ = first_seq;
      cached_reset_ = reset;
    }

    return result;
  }

  VideoStatus status() {
    std::scoped_lock lock(mutex_);
    VideoStatus status;
    status.generation = generation_;
    status.sequence = sequence_;
    status.queue_items = rows_.size();
    status.queue_bytes = bytes_;
    status.waiting_keyframe = rows_.empty();
    status.error = error_;
    status.decoder = "browser";

    if (!rows_.empty()) {
      status.position_ms = rows_.back().frame->at / 1000000;
    }

    return status;
  }

 private:
  struct Header final {
    bool key{false};
    std::string codec;
    int width{0};
    int height{0};
  };

  struct Row final {
    uint64_t sequence{0};
    std::shared_ptr<const ReceivedFrame> frame;
    Camera info;
    bool key{false};
  };

  static constexpr size_t kBatchBytes{4 * 1024 * 1024};
  static constexpr size_t kRetainedBytes{8 * 1024 * 1024};

  static size_t nal_start(const uint8_t* data, size_t at, size_t size) {
    while (at + 3 < size) {
      const auto* zero = static_cast<const uint8_t*>(std::memchr(data + at, 0, size - at - 3));

      if (!zero) {
        return size;
      }

      at = static_cast<size_t>(zero - data);

      if (data[at + 1] == 0 && (data[at + 2] == 1 || (data[at + 2] == 0 && data[at + 3] == 1))) {
        return at;
      }

      ++at;
    }

    return size;
  }

  Header inspect(const Camera& info) {
    Header result;

    if (info.codec == VideoCodec::kMjpeg) {
      result.key = true;

      if VUNLIKELY (info.size < 4 || info.data[0] != 0xff || info.data[1] != 0xd8) {
        return result;
      }

      size_t at = 2;

      while (at + 1 < info.size) {
        if VUNLIKELY (info.data[at++] != 0xff) {
          return result;
        }

        while (at < info.size && info.data[at] == 0xff) {
          ++at;
        }

        if (at >= info.size) {
          return result;
        }

        const auto marker = info.data[at++];

        if (marker == 0xda || marker == 0xd9) {
          return result;
        }

        if (marker == 0x01 || (marker >= 0xd0 && marker <= 0xd7)) {
          continue;
        }

        if (at + 2 > info.size) {
          return result;
        }

        const size_t length = (static_cast<size_t>(info.data[at]) * 256) + info.data[at + 1];

        if VUNLIKELY (length < 2 || length > info.size - at) {
          return result;
        }

        if (marker >= 0xc0 && marker <= 0xcf && marker != 0xc4 && marker != 0xc8 && marker != 0xcc) {
          if VUNLIKELY (length < 8) {
            return result;
          }

          result.height = (static_cast<int>(info.data[at + 3]) * 256) + info.data[at + 4];
          result.width = (static_cast<int>(info.data[at + 5]) * 256) + info.data[at + 6];

          if (result.width > 0 && result.height > 0 && result.width <= 8192 && result.height <= 8192 &&
              static_cast<int64_t>(result.width) * result.height <= 16 * 1024 * 1024) {
            result.codec = "mjpeg";
          }

          return result;
        }

        at += length;
      }

      return result;
    }

    bool sps = false;
    bool pps = false;
    bool vps = info.codec == VideoCodec::kH264;
    std::vector<uint8_t> parameter;

    for (size_t i = 0; i + 3 < info.size;) {
      const size_t start = nal_start(info.data, i, info.size);

      if (start + 3 >= info.size) {
        break;
      }

      const size_t nal = start + (info.data[start + 2] == 1 ? 3 : 4);
      const size_t end = nal_start(info.data, nal, info.size);

      if (nal >= end) {
        break;
      }

      const unsigned type = info.codec == VideoCodec::kH264 ? (static_cast<unsigned>(info.data[nal]) & 31U)
                                                            : ((static_cast<unsigned>(info.data[nal]) >> 1U) & 63U);

      if (info.codec == VideoCodec::kH264) {
        result.key |= type == 5;
        sps |= type == 7;
        pps |= type == 8;

        if (type == 7 && end - nal >= 4) {
          char codec[16]{};
          std::snprintf(codec, sizeof(codec), "avc1.%02X%02X%02X", info.data[nal + 1], info.data[nal + 2],
                        info.data[nal + 3]);
          result.codec = codec;
        }

        if (type >= 1 && type <= 5) {
          break;
        }
      } else {
        result.key |= type >= 16 && type <= 21;
        vps |= type == 32;
        sps |= type == 33;
        pps |= type == 34;

        if (type == 33) {
          parameter.clear();
          unsigned zeros = 0;

          for (size_t at = nal + 2; at < end && parameter.size() < 64; ++at) {
            const auto byte = info.data[at];

            if (zeros >= 2 && byte == 3) {
              zeros = 0;
              continue;
            }

            parameter.push_back(byte);
            zeros = byte == 0 ? zeros + 1 : 0;
          }
        }

        if (type <= 31) {
          break;
        }
      }

      i = end;
    }

    if (!result.key || !sps || !pps || !vps) {
      result.codec.clear();

      return result;
    }

    if (info.codec == VideoCodec::kHevc) {
      if VUNLIKELY (parameter.size() < 13) {
        return result;
      }

      const unsigned profile = parameter[1];
      uint32_t compatibility = 0;

      for (size_t n = 2; n < 6; ++n) {
        compatibility = (compatibility << 8U) | static_cast<uint32_t>(parameter[n]);
      }

      uint32_t reversed = 0;

      for (unsigned bit = 0; bit < 32; ++bit) {
        reversed |= ((compatibility >> bit) & 1U) << (31U - bit);
      }

      std::ostringstream codec;
      codec << "hev1.";

      if ((profile >> 6U) != 0U) {
        codec << static_cast<char>('A' + (profile >> 6U) - 1);
      }

      codec << (profile & 31U) << '.' << std::uppercase << std::hex << reversed << '.'
            << ((profile & 32U) != 0U ? 'H' : 'L') << std::dec << static_cast<unsigned>(parameter[12]);
      size_t end = 12;

      while (end > 6 && parameter[end - 1] == 0) {
        --end;
      }

      for (size_t at = 6; at < end; ++at) {
        codec << '.' << std::uppercase << std::hex << static_cast<unsigned>(parameter[at]);
      }

      result.codec = codec.str();
    }

#if VVP_ENABLE_FFMPEG
    if (parser_codec_ != info.codec) {
      if (parser_) {
        av_parser_close(parser_);
      }

      avcodec_free_context(&parser_context_);
      parser_ = av_parser_init(av_codec(info.codec));
      parser_context_ = avcodec_alloc_context3(nullptr);
      parser_codec_ = info.codec;
    }

    if (parser_ && parser_context_) {
      set_av_flag(parser_->flags, static_cast<unsigned>(PARSER_FLAG_COMPLETE_FRAMES));
      padded_.assign(info.data, info.data + info.size);
      padded_.resize(padded_.size() + AV_INPUT_BUFFER_PADDING_SIZE, 0);
      uint8_t* output = nullptr;
      int size = 0;
      av_parser_parse2(parser_, parser_context_, &output, &size, padded_.data(), static_cast<int>(info.size),
                       AV_NOPTS_VALUE, AV_NOPTS_VALUE, 0);
      result.width = parser_->width;
      result.height = parser_->height;
    }
#else
    const auto size = sequence_dimensions(info);
    result.width = size.width;
    result.height = size.height;
#endif

    if VUNLIKELY (result.width <= 0 || result.height <= 0 || result.width > 8192 || result.height > 8192 ||
                  static_cast<int64_t>(result.width) * result.height > 16 * 1024 * 1024) {
      result.codec.clear();
    }

    return result;
  }

#if !VVP_ENABLE_FFMPEG
  VideoDimensions sequence_dimensions(const Camera& info) {
    const bool avc = info.codec == VideoCodec::kH264;

    for (size_t i = 0; i + 3 < info.size;) {
      const size_t start = nal_start(info.data, i, info.size);

      if (start + 3 >= info.size) {
        break;
      }

      const size_t nal = start + (info.data[start + 2] == 1 ? 3 : 4);
      const size_t end = nal_start(info.data, nal, info.size);

      if (nal >= end) {
        break;
      }

      const size_t header = avc ? 1 : 2;
      const unsigned type = avc ? info.data[nal] & 31 : (info.data[nal] >> 1) & 63;

      if (type == (avc ? 7U : 33U) && end - nal > header) {
        unsigned zeros = 0;
        rbsp_.clear();

        for (size_t at = nal + header; at < end; ++at) {
          if (zeros >= 2 && info.data[at] == 3) {
            zeros = 0;
            continue;
          }

          rbsp_.push_back(info.data[at]);
          zeros = info.data[at] == 0 ? zeros + 1 : 0;
        }

        SequenceReader sequence(rbsp_.data(), rbsp_.size());

        return avc ? avc_dimensions(sequence) : hevc_dimensions(sequence);
      }

      i = end;
    }

    return {};
  }
#endif

  void clear() {
#if VVP_ENABLE_FFMPEG
    if (parser_) {
      av_parser_close(parser_);
      parser_ = nullptr;
    }

    avcodec_free_context(&parser_context_);
    parser_codec_ = VideoCodec::kNone;
#endif
    rows_.clear();
    cached_.reset();
    ++stream_epoch_;
    newest_input_ = 0;
    bytes_ = 0;
    codec_.clear();
    width_ = 0;
    height_ = 0;
    reset_after_ = sequence_ + 1;
    finished_ = false;
  }

  std::mutex mutex_;
  uint64_t stream_epoch_{0};
  std::string url_;
  std::string codec_;
  std::string error_;
  uint64_t generation_{0};
  uint64_t sequence_{0};
  uint64_t reset_after_{0};
  uint64_t newest_input_{0};
  bool finished_{false};
  int width_{0};
  int height_{0};
  size_t bytes_{0};
  std::deque<Row> rows_;
#if VVP_ENABLE_FFMPEG
  AVCodecParserContext* parser_{nullptr};
  AVCodecContext* parser_context_{nullptr};
  VideoCodec parser_codec_{VideoCodec::kNone};
  std::vector<uint8_t> padded_;
#else
  std::vector<uint8_t> rbsp_;
#endif
  std::shared_ptr<std::atomic<size_t>> allocated_;
  const size_t kOutputLimit{0};
  const bool kBandwidthCheck{true};
  std::shared_ptr<const DecodedVideoFrame> cached_;
  uint64_t cached_first_{0};
  bool cached_reset_{false};
};

#if VVP_ENABLE_FFMPEG
struct VideoScale final {
  VideoScale() = default;

  ~VideoScale() { sws_freeContext(software); }

  VideoScale(const VideoScale&) = delete;
  VideoScale& operator=(const VideoScale&) = delete;

  SwsContext* software{nullptr};
  SwsContext* last_software{nullptr};
  const int* last_coeff{nullptr};
  int last_full{-1};
  int last_range{-1};
  VideoDeviceScaler device;
};

static constexpr size_t kPooledPackets{2};

struct PacketPool final {
  PacketPool() { free.reserve(kPooledPackets); }

  std::mutex mutex;
  std::vector<std::unique_ptr<std::string>> free;
};

static std::string* take_packet(PacketPool& pool, size_t size) {
  std::unique_ptr<std::string> packet;

  {
    std::scoped_lock lock(pool.mutex);

    const auto found = std::ranges::find_if(
        pool.free, [size](const std::unique_ptr<std::string>& item) { return item->size() == size; });

    if (found != pool.free.end()) {
      packet = std::move(*found);
      pool.free.erase(found);
    }
  }

  if VLIKELY (packet) {
    return packet.release();
  }

  return new std::string(size, '\0');
}

static void give_packet(PacketPool& pool, std::string* packet) noexcept {
  std::unique_ptr<std::string> owned(packet);
  std::unique_ptr<std::string> retired;
  std::scoped_lock lock(pool.mutex);

  if (pool.free.size() >= kPooledPackets) {
    retired = std::move(pool.free.front());
    pool.free.erase(pool.free.begin());
  }

  pool.free.push_back(std::move(owned));
}

static bool transfer_into(const AVFrame* frame, std::string& packet, int width, int height) {
  if VUNLIKELY (!frame || !frame->hw_frames_ctx || width <= 0 || height <= 0) {
    return false;
  }

  const auto* frames_ctx = reinterpret_cast<const AVHWFramesContext*>(frame->hw_frames_ctx->data);
  const auto plane_bytes = static_cast<size_t>(width) * static_cast<size_t>(height);
  const auto required_bytes = plane_bytes + (plane_bytes / 2);

  if VUNLIKELY (!frames_ctx || frames_ctx->sw_format != AV_PIX_FMT_NV12 || frames_ctx->width != width ||
                frames_ctx->height != height || packet.size() < 80 + required_bytes) {
    return false;
  }

  auto* data = reinterpret_cast<uint8_t*>(packet.data() + 80);
  AVBufferRef* buffer = av_buffer_create(data, packet.size() - 80, [](void*, uint8_t*) {}, nullptr, 0);
  AVFrame* target = av_frame_alloc();

  if VUNLIKELY (!buffer || !target) {
    av_buffer_unref(&buffer);
    av_frame_free(&target);

    return false;
  }

  target->format = AV_PIX_FMT_NV12;
  target->width = width;
  target->height = height;
  target->buf[0] = buffer;
  target->data[0] = data;
  target->data[1] = data + (static_cast<size_t>(width) * height);
  target->linesize[0] = width;
  target->linesize[1] = width;

  const bool transferred = av_hwframe_transfer_data(target, frame, 0) >= 0;

  av_frame_free(&target);

  return transferred;
}

struct Input final {
  std::shared_ptr<const ReceivedFrame> frame;
  uint64_t generation{0};
  uint64_t epoch{0};
};

struct Metadata final {
  uint64_t source_sequence{0};
  uint64_t generation{0};
  uint64_t epoch{0};
  uint64_t measurement{0};
  int64_t position_ms{0};
};

class Worker final {
 public:
  Worker(std::string url, uint64_t generation, std::shared_ptr<std::atomic<size_t>> output_bytes, size_t output_limit,
         std::shared_ptr<std::atomic<size_t>> variant_count, std::shared_ptr<HardwareDevices> hardware_devices,
         bool report_decoder = false)
      : url_(std::move(url)),
        generation_(generation),
        allocated_(std::move(output_bytes)),
        kOutputLimit(output_limit),
        variant_count_(std::move(variant_count)),
        hardware_devices_(std::move(hardware_devices)),
        kReportDecoder(report_decoder),
        thread_([this] { run(); }) {}

  ~Worker() { close(); }

  bool watch(std::pair<unsigned, unsigned> key, bool compressed, std::string& failure) {
    std::scoped_lock lock(mutex_);

    if (closed_) {
      failure = error_.empty() ? "video_decoder_closed" : error_;

      return false;
    }

    const bool created = !variants_.contains(key);

    if (created && variants_.size() >= kMaxVariants) {
      failure = "video_variant_limit";

      return false;
    }

    auto& variant = variants_[key];

    ++variant.watchers;
    variant.compressed += compressed ? 1 : 0;

    if (created) {
      variant_count_->fetch_add(1);

      convert_requested_ = true;
      wake_.notify_one();
    }

    return true;
  }

  void unwatch(std::pair<unsigned, unsigned> key, bool compressed) {
    std::scoped_lock lock(mutex_);

    auto item = variants_.find(key);

    if (item != variants_.end() && compressed) {
      --item->second.compressed;
    }

    if (item != variants_.end() && --item->second.watchers == 0) {
      clear_history(item->second);
      variants_.erase(item);
      variant_count_->fetch_sub(1);

      convert_requested_ = true;
      wake_.notify_one();
    }
  }

  void reset(uint64_t generation) {
    std::scoped_lock lock(mutex_);

    generation_ = generation;
    ++epoch_;

    queue_.clear();
    queue_bytes_ = 0;
    newest_input_ = 0;

    flush_requested_ = true;
    need_key_ = true;
    codec_hint_ = AV_CODEC_ID_NONE;
    finish_requested_ = false;
    position_ = -1;

    if (!closed_) {
      error_.clear();
    }

    for (auto& item : variants_) {
      item.second.latest.reset();
      clear_history(item.second);
    }

    wake_.notify_one();
  }

  void gap(uint64_t generation) {
    std::scoped_lock lock(mutex_);

    if VUNLIKELY (generation != generation_) {
      return;
    }

    dropped_ += queue_.size() + 1;

    queue_.clear();
    queue_bytes_ = 0;
    ++epoch_;

    flush_requested_ = true;
    need_key_ = true;
    codec_hint_ = AV_CODEC_ID_NONE;

    for (auto& item : variants_) {
      item.second.latest.reset();
      clear_history(item.second);
    }

    wake_.notify_one();
  }

  void enqueue(std::shared_ptr<const ReceivedFrame> frame, uint64_t generation) {
    Camera info;

    const auto* const failure =
        !frame || !frame->payload ? "video_invalid_camera_frame" : camera(*frame->payload, info);

    if VUNLIKELY (failure) {
      std::scoped_lock lock(mutex_);

      if (closed_ || generation != generation_) {
        return;
      }

      ++errors_;
      error_ = failure;

      dropped_ += queue_.size() + 1;

      queue_.clear();
      queue_bytes_ = 0;
      ++epoch_;

      flush_requested_ = true;
      need_key_ = true;
      codec_hint_ = AV_CODEC_ID_NONE;

      for (auto& item : variants_) {
        item.second.latest.reset();
        clear_history(item.second);
      }

      wake_.notify_one();

      return;
    }

    std::scoped_lock lock(mutex_);

    if (closed_ || generation != generation_ || frame->sequence <= newest_input_) {
      return;
    }

    newest_input_ = frame->sequence;

    if (queue_.size() >= kQueueItems || queue_bytes_ + frame->size > kQueueBytes) {
      dropped_ += queue_.size();

      queue_.clear();
      queue_bytes_ = 0;
      ++epoch_;

      flush_requested_ = true;
      need_key_ = true;
      codec_hint_ = AV_CODEC_ID_NONE;

      for (auto& item : variants_) {
        item.second.latest.reset();
        clear_history(item.second);
      }
    }

    if (need_key_ && !info.key) {
      if (codec_hint_ == AV_CODEC_ID_NONE) {
        codec_hint_ = av_codec(info.codec);
        wake_.notify_one();
      }

      ++dropped_;

      return;
    }

    if (info.key) {
      need_key_ = false;
    }

    queue_bytes_ += frame->size;
    last_enqueue_ = std::chrono::steady_clock::now();
    queue_.push_back({.frame = std::move(frame), .generation = generation, .epoch = epoch_});

    wake_.notify_one();
  }

  void finish() {
    std::scoped_lock lock(mutex_);

    finish_requested_ = true;

    wake_.notify_one();
  }

  std::shared_ptr<const DecodedVideoFrame> frame(std::pair<unsigned, unsigned> key, int64_t after, int64_t through_ms) {
    std::scoped_lock lock(mutex_);

    auto found = variants_.find(key);

    if (found == variants_.end() || !found->second.latest) {
      return {};
    }

    auto latest = found->second.latest;

    if (latest->position_ms > through_ms) {
      latest.reset();

      for (auto& item : std::views::reverse(found->second.history)) {
        if (item->position_ms <= through_ms) {
          latest = item;
          break;
        }
      }
    }

    if (!latest && through_ms >= 0 && found->second.window_limited && !found->second.history.empty()) {
      latest = found->second.history.front();
    }

    if (!latest) {
      return {};
    }

    return after >= 0 && std::cmp_less_equal(latest->sequence, after) ? nullptr : latest;
  }

  VideoStatus status() {
    std::scoped_lock lock(mutex_);

    return {
        .generation = generation_,
        .decoded = decoded_,
        .converted = converted_,
        .dropped = dropped_,
        .errors = errors_,
        .sequence = sequence_,

        .queue_items = queue_.size(),
        .queue_bytes = queue_bytes_,

        .position_ms = position_,
        .waiting_keyframe = need_key_,
        .error = error_,
        .decoder = decoder_,
        .scaler = scaler_,
    };
  }

  void stop() {
    std::scoped_lock lock(mutex_);

    closed_ = true;
    codec_hint_ = AV_CODEC_ID_NONE;

    queue_.clear();
    queue_bytes_ = 0;

    wake_.notify_one();
  }

  void close() {
    stop();

    if (thread_.joinable()) {
      thread_.join();
    }

    std::scoped_lock lock(mutex_);

    variant_count_->fetch_sub(variants_.size());
    variants_.clear();
  }

 private:
  struct Variant final {
    unsigned watchers{0};
    unsigned compressed{0};
    std::shared_ptr<const DecodedVideoFrame> latest;
    std::deque<std::shared_ptr<const DecodedVideoFrame>> history;
    size_t history_bytes{0};
    bool window_limited{false};
  };

  static size_t retained_bytes(const DecodedVideoFrame& frame) {
    return frame.packet->size() + (frame.compressed_packet ? frame.compressed_packet->capacity() : 0);
  }

  static void retire_history_front(Variant& variant) {
    variant.history_bytes -= retained_bytes(*variant.history.front());
    variant.history.pop_front();
  }

  static void clear_history(Variant& variant) {
    while (!variant.history.empty()) {
      retire_history_front(variant);
    }

    variant.window_limited = false;
  }

  void prepare_history(Variant& variant, size_t incoming) {
    const auto variants = std::max<size_t>(1, variant_count_->load());
    const auto share = kOutputLimit / variants;

    while (!variant.history.empty() && (variant.history_bytes > share || incoming > share - variant.history_bytes)) {
      retire_history_front(variant);
      variant.window_limited = true;
    }
  }

  void retain_history(Variant& variant, const std::shared_ptr<const DecodedVideoFrame>& frame) {
    if (!variant.history.empty() && variant.history.back()->sequence == frame->sequence) {
      return;
    }

    while (!variant.history.empty() &&
           (variant.history.size() >= 12 ||
            (variant.history.size() > 1 &&
             frame->position_ms - variant.history.front()->position_ms > kDisplayWindowMs))) {
      if (variant.history.size() >= 12) {
        variant.window_limited = true;
      }

      retire_history_front(variant);
    }

    const auto bytes = retained_bytes(*frame);

    prepare_history(variant, bytes);
    variant.history.push_back(frame);
    variant.history_bytes += bytes;
  }

  void error(const char* code, uint64_t epoch, bool recover) {
    std::scoped_lock lock(mutex_);

    if (epoch != epoch_) {
      return;
    }

    ++errors_;
    error_ = code;

    if (recover) {
      dropped_ += queue_.size();

      queue_.clear();
      queue_bytes_ = 0;
      ++epoch_;

      flush_requested_ = true;
      need_key_ = true;
      codec_hint_ = AV_CODEC_ID_NONE;

      for (auto& item : variants_) {
        item.second.latest.reset();
        clear_history(item.second);
      }

      wake_.notify_one();
    }
  }

  bool resume(uint64_t epoch, bool key) {
    std::scoped_lock lock(mutex_);

    if (epoch != epoch_) {
      return false;
    }

    if (!key) {
      ++dropped_;
      need_key_ = true;
      codec_hint_ = AV_CODEC_ID_NONE;

      return false;
    }

    need_key_ = false;

    return true;
  }

  static bool prepare_packet(AVPacket* packet, const Camera& info, const Metadata& meta) {
    if VUNLIKELY (!packet || av_new_packet(packet, static_cast<int>(info.size)) < 0) {
      return false;
    }

    std::memcpy(packet->data, info.data, info.size);
    packet->pts = meta.position_ms;
    packet->dts = AV_NOPTS_VALUE;

#ifdef AV_CODEC_FLAG_COPY_OPAQUE
    auto* opaque = new Metadata(meta);
    packet->opaque_ref = av_buffer_create(
        reinterpret_cast<uint8_t*>(opaque), sizeof(Metadata),
        [](void* owner, uint8_t*) { delete static_cast<Metadata*>(owner); }, opaque, 0);

    if VUNLIKELY (!packet->opaque_ref) {
      delete opaque;

      return false;
    }

#endif

    return true;
  }

  static void retain_metadata(std::map<int64_t, std::deque<Metadata>>& metadata, const Metadata& meta) {
    auto& rows = metadata[meta.position_ms];
    rows.push_back(meta);

    if (rows.size() > 256) {
      rows.pop_front();
    }

    while (metadata.size() > 256) {
      metadata.erase(metadata.begin());
    }
  }

  bool convert(VideoScale& scale, const AVFrame* source, AVPixelFormat source_format, const int* coeff, int full,
               unsigned kind, int width, int height, std::string& packet, uint64_t epoch) {
    const AVPixelFormat format = kind == 1 ? AV_PIX_FMT_NV12 : AV_PIX_FMT_RGB24;
    const int range = kind == 2 ? 1 : full;

    scale.software = sws_getCachedContext(scale.software, source->width, source->height, source_format, width, height,
                                          format, SWS_BILINEAR, nullptr, nullptr, nullptr);

    if VUNLIKELY (!scale.software) {
      error("video_scaler_unavailable", epoch, false);

      return false;
    }

    if (scale.software != scale.last_software || coeff != scale.last_coeff || full != scale.last_full ||
        range != scale.last_range) {
      if VUNLIKELY (sws_setColorspaceDetails(scale.software, coeff, full, coeff, range, 0, static_cast<int>(1U << 16U),
                                             static_cast<int>(1U << 16U)) < 0) {
        error("video_colorspace_unavailable", epoch, false);

        return false;
      }

      scale.last_software = scale.software;
      scale.last_coeff = coeff;
      scale.last_full = full;
      scale.last_range = range;
    }

    uint8_t* planes[4] = {reinterpret_cast<uint8_t*>(packet.data() + 80), nullptr, nullptr, nullptr};
    int strides[4] = {kind == 1 ? width : width * 3, 0, 0, 0};

    if (kind == 1) {
      planes[1] = planes[0] + (static_cast<size_t>(width) * height);
      strides[1] = width;
    }

    if VUNLIKELY (sws_scale(scale.software, source->data, source->linesize, 0, source->height, planes, strides) !=
                  height) {
      error("video_conversion_failed", epoch, false);

      return false;
    }

    return true;
  }

  bool render(AVFrame* frame, const Metadata& meta, std::map<std::pair<unsigned, unsigned>, VideoScale>& scales,
              AVFrame* transferred, bool newly_decoded = true) {
    std::vector<std::pair<unsigned, unsigned>> active_keys;
    std::vector<std::pair<unsigned, unsigned>> keys;
    std::array<std::pair<unsigned, unsigned>, kMaxVariants> rendered_keys{};
    size_t rendered_count{0};
    uint64_t sequence{0};
    uint64_t dropped{0};

    {
      std::scoped_lock lock(mutex_);

      if VUNLIKELY (meta.generation != generation_ || meta.epoch != epoch_) {
        return true;
      }

      sequence = newly_decoded ? ++sequence_ : sequence_;

      if (newly_decoded) {
        ++decoded_;
      }

      position_ = meta.position_ms;
      dropped = dropped_;

      for (const auto& item : variants_) {
        active_keys.push_back(item.first);

        if (newly_decoded || !item.second.latest) {
          keys.push_back(item.first);
        }
      }
    }

    for (auto item = scales.begin(); item != scales.end();) {
      if (std::ranges::find(active_keys, item->first) == active_keys.end()) {
        item = scales.erase(item);
      } else {
        ++item;
      }
    }

    if VUNLIKELY (frame->width <= 0 || frame->height <= 0 || frame->width > 8192 || frame->height > 8192) {
      error("video_invalid_dimensions", meta.epoch, true);

      return true;
    }

    unsigned matrix = 1;
    int coefficient_source = SWS_CS_ITU601;

    if (frame->colorspace == AVCOL_SPC_BT709 || (frame->colorspace == AVCOL_SPC_UNSPECIFIED && frame->width >= 1280)) {
      matrix = 2;
      coefficient_source = SWS_CS_ITU709;
    } else if (frame->colorspace == AVCOL_SPC_BT2020_NCL) {
      matrix = 3;
      coefficient_source = SWS_CS_BT2020;
    }

    auto decoded_format = static_cast<AVPixelFormat>(frame->format);

    if (frame->hw_frames_ctx) {
      decoded_format = reinterpret_cast<const AVHWFramesContext*>(frame->hw_frames_ctx->data)->sw_format;
      av_frame_unref(transferred);
    }

    auto source_format = decoded_format;

    switch (decoded_format) {
      case AV_PIX_FMT_YUVJ420P:
        source_format = AV_PIX_FMT_YUV420P;
        break;

      case AV_PIX_FMT_YUVJ422P:
        source_format = AV_PIX_FMT_YUV422P;
        break;

      case AV_PIX_FMT_YUVJ444P:
        source_format = AV_PIX_FMT_YUV444P;
        break;

      case AV_PIX_FMT_YUVJ440P:
        source_format = AV_PIX_FMT_YUV440P;
        break;

      case AV_PIX_FMT_YUVJ411P:
        source_format = AV_PIX_FMT_YUV411P;
        break;

      default:
        break;
    }

    const int* coeff = sws_getCoefficients(coefficient_source);
    const int full = frame->color_range == AVCOL_RANGE_JPEG || source_format != decoded_format ? 1 : 0;

    for (auto key : keys) {
      const auto dimensions = video_dimensions(frame->width, frame->height, key.first, key.second == 1);
      const int width = dimensions.width;
      const int height = dimensions.height;

      if VUNLIKELY (!width || !height) {
        error("video_invalid_dimensions", meta.epoch, false);
        continue;
      }

      const size_t y = static_cast<size_t>(width) * height;
      const size_t size = 80 + (key.second == 1 ? y * 3 / 2 : y * 3);
#if VVP_ENABLE_LZ4
      bool compress = false;
#endif

      {
        std::scoped_lock lock(mutex_);

        auto target = variants_.find(key);

        if VUNLIKELY (meta.generation != generation_ || meta.epoch != epoch_ || target == variants_.end()) {
          continue;
        }

        prepare_history(target->second, size);
#if VVP_ENABLE_LZ4
        compress = key.second == 1 && std::ranges::any_of(variants_, [&](const auto& variant) {
                     const auto other = video_dimensions(frame->width, frame->height, variant.first.first, true);

                     return variant.first.second == 1 && variant.second.compressed && other.width == width &&
                            other.height == height;
                   });
#endif

        bool reused = false;

        for (size_t index = 0; index < rendered_count; ++index) {
          const auto candidate = variants_.find(rendered_keys[index]);

          if (candidate == variants_.end() || candidate->first.second != key.second) {
            continue;
          }

          const auto& latest = candidate->second.latest;

          if (!latest || latest->generation != meta.generation || latest->sequence != sequence ||
              latest->source_sequence != meta.source_sequence || latest->position_ms != meta.position_ms) {
            continue;
          }

          const auto other = video_dimensions(frame->width, frame->height, candidate->first.first, key.second == 1);

          if (other.width == width && other.height == height) {
            retain_history(target->second, latest);
            target->second.latest = latest;
            ++converted_;
            error_.clear();
            rendered_keys[rendered_count++] = key;
            reused = true;
            break;
          }
        }

        if (reused) {
          continue;
        }
      }

      const bool reserved = reserve_video_output(*allocated_, size, kOutputLimit, [&] {
        std::scoped_lock lock(mutex_);

        auto target = variants_.find(key);

        if (meta.generation == generation_ && meta.epoch == epoch_ && target != variants_.end()) {
          const auto* retired = target->second.latest ? target->second.latest->packet.get() : nullptr;
          target->second.latest.reset();
          clear_history(target->second);
          target->second.window_limited = true;

          if (!retired) {
            return;
          }

          for (auto& variant : variants_) {
            bool removed = false;

            if (variant.second.latest && variant.second.latest->packet.get() == retired) {
              variant.second.latest.reset();
              removed = true;
            }

            for (auto item = variant.second.history.begin(); item != variant.second.history.end();) {
              if ((*item)->packet.get() == retired) {
                variant.second.history_bytes -= retained_bytes(**item);
                item = variant.second.history.erase(item);
                removed = true;
              } else {
                ++item;
              }
            }

            if (removed) {
              variant.second.window_limited = true;
            }
          }
        }
      });

      if (!reserved) {
        error("video_output_budget", meta.epoch, false);
        continue;
      }

      auto counter = allocated_;
      auto pool = packets_;
      auto* storage = take_packet(*pool, size);

      auto packet = std::shared_ptr<std::string>(storage, [counter, pool, size](std::string* v) {
        give_packet(*pool, v);
        counter->fetch_sub(size);
      });

      auto& scale = scales[key];
      const AVFrame* source = frame;
      const int range = key.second == 2 ? 1 : full;
      bool device = false;
      bool direct = false;

      if (frame->hw_frames_ctx) {
        source = nullptr;

        if ((width != frame->width || height != frame->height) &&
            std::chrono::steady_clock::now() >= hardware_scale_retry_) {
          if (key.second == 1 && decoded_format == AV_PIX_FMT_NV12) {
            const auto* scaled = scale.device.scale_on_device(frame, width, height);
            device = scaled != nullptr && transfer_into(scaled, *storage, width, height);
            direct = device;
          } else {
            source = scale.device.scale(frame, width, height);
            device = source != nullptr;
          }

          if VUNLIKELY (!device) {
            hardware_scale_retry_ = std::chrono::steady_clock::now() + hardware_scale_delay_;
            hardware_scale_delay_ = std::min(hardware_scale_delay_ * 2, std::chrono::seconds(300));
            VLINK_LOG_W("Hardware video scaling failed; falling back to software scaling: ", url_);
          } else {
            hardware_scale_delay_ = std::chrono::seconds(5);
          }
        } else if (key.second == 1 && decoded_format == AV_PIX_FMT_NV12 && width == frame->width &&
                   height == frame->height) {
          direct = transfer_into(frame, *storage, width, height);
        }

        if (!source && !direct) {
          if VUNLIKELY (!transferred->data[0] && (av_hwframe_transfer_data(transferred, frame, 0) < 0 ||
                                                  av_frame_copy_props(transferred, frame) < 0)) {
            av_frame_unref(transferred);

            return false;
          }

          source = transferred;
        }
      }

      if (!direct &&
          !convert(scale, source, source_format, coeff, full, key.second, width, height, *storage, meta.epoch)) {
        continue;
      }

      auto& out = *packet;

      std::memcpy(out.data(), "VLVF", 4);
      std::memset(out.data() + 60, 0, 12);
      u16(out, 4, 1);
      out[6] = static_cast<char>(key.second);
      out[7] = static_cast<char>(matrix);
      out[8] = static_cast<char>(range);
#if LIBAVUTIL_VERSION_MAJOR >= 58
      out[9] = has_av_flag(frame->flags, static_cast<unsigned>(AV_FRAME_FLAG_KEY)) ? 1 : 0;
#else
      out[9] = frame->key_frame ? 1 : 0;
#endif
      u16(out, 10, 80);
      u32(out, 12, width);
      u32(out, 16, height);
      u32(out, 20, size - 80);

      u64(out, 24, sequence);
      u64(out, 32, meta.generation);
      u64(out, 40, static_cast<uint64_t>(meta.position_ms));

      u32(out, 48, frame->width);
      u32(out, 52, frame->height);
      u32(out, 56, static_cast<uint32_t>(std::min<uint64_t>(dropped, UINT32_MAX)));
      u64(out, 72, meta.measurement);

      auto output = std::make_shared<DecodedVideoFrame>(DecodedVideoFrame{
          .packet = packet,
          .url = url_,
          .source_sequence = meta.source_sequence,
          .generation = meta.generation,
          .sequence = sequence,
          .position_ms = meta.position_ms,
      });
#if VVP_ENABLE_LZ4
      if (compress) {
        output->compressed_packet = compress_video_frame(*packet, allocated_, kOutputLimit);
      }
#endif

      std::scoped_lock lock(mutex_);

      auto target = variants_.find(key);

      if VLIKELY (meta.generation == generation_ && meta.epoch == epoch_ && target != variants_.end()) {
        retain_history(target->second, output);
        target->second.latest = std::move(output);
        rendered_keys[rendered_count++] = key;
        ++converted_;
        scaler_ = device ? "cuda" : "software";
        error_.clear();
      }
    }

    return true;
  }

  void run() noexcept {
    vlink::Utils::set_thread_name("viz-video");

    AVCodecContext* context = nullptr;
    AVFrame* decoded = av_frame_alloc();
    AVFrame* transferred = av_frame_alloc();
    AVFrame* latest = av_frame_alloc();
    std::map<std::pair<unsigned, unsigned>, VideoScale> scales;

    if (!decoded || !transferred || !latest) {
      av_frame_free(&decoded);
      av_frame_free(&transferred);
      av_frame_free(&latest);

      error("video_decoder_unavailable", 0, false);

      return;
    }

    AVCodecID codec = AV_CODEC_ID_NONE;
    bool drained = false;
    std::map<int64_t, std::deque<Metadata>> metadata;
    Metadata latest_meta;
    const char* failure = nullptr;
    HardwareFormat hardware;
    std::set<AVCodecID> software_codecs;
    bool hardware_failed = false;

    auto clear_scales = [&] { scales.clear(); };

    auto context_current = [&](uint64_t expected_epoch) {
      std::scoped_lock lock(mutex_);

      return !closed_ && expected_epoch == epoch_;
    };

    auto prepare_context = [&](AVCodecID next_codec, uint64_t expected_epoch) {
      avcodec_free_context(&context);
      metadata.clear();

      av_frame_unref(latest);
      clear_scales();

      context =
          open_video_context(next_codec, !software_codecs.contains(next_codec) ? hardware_devices_.get() : nullptr,
                             hardware, [&] { return !context_current(expected_epoch); });

      if (context) {
        codec = next_codec;
      }

      return context != nullptr;
    };

    auto receive = [&] {
      hardware_failed = false;

      while (context) {
        int result = avcodec_receive_frame(context, decoded);

        if (result == AVERROR(EAGAIN) || result == AVERROR_EOF) {
          break;
        }

        if VUNLIKELY (result < 0) {
          hardware_failed = context->hw_device_ctx != nullptr && result != AVERROR_INVALIDDATA;

          if (!hardware_failed) {
            error("video_decode_failed", latest_meta.epoch, true);
          }

          break;
        }

        if VUNLIKELY (has_av_flag(decoded->flags, static_cast<unsigned>(AV_FRAME_FLAG_CORRUPT)) ||
                      decoded->decode_error_flags) {
          av_frame_unref(decoded);
          error("video_decode_failed", latest_meta.epoch, true);

          break;
        }

        AVFrame* display = decoded;
        // Retain hardware frames into render() so native-size NV12 can transfer directly into the output packet
        // even when CUDA scaling is unsupported or backing off; render() lazily transfers to host once if needed.

        {
          const std::string active = decoded->hw_frames_ctx ? av_hwdevice_get_type_name(hardware.type) : "software";
          std::scoped_lock lock(mutex_);

          if VUNLIKELY (kReportDecoder && (active != decoder_ || !decoder_reported_)) {
            VLINK_LOG_D("Video decoder for ", url_, ": ", active);
            decoder_reported_ = true;
          }

          decoder_ = active;
        }

        const int64_t pts = decoded->pts;
        auto info = metadata.find(pts);
        Metadata meta;

#ifdef AV_CODEC_FLAG_COPY_OPAQUE
        if (decoded->opaque_ref && decoded->opaque_ref->size == sizeof(Metadata)) {
          std::memcpy(&meta, decoded->opaque_ref->data, sizeof(meta));

          if (info != metadata.end()) {
            auto& rows = info->second;

            auto row = std::ranges::find_if(
                rows, [&](const Metadata& value) { return value.source_sequence == meta.source_sequence; });

            if (row != rows.end()) {
              rows.erase(row);
            }

            if (rows.empty()) {
              metadata.erase(info);
            }
          }
        } else
#endif
            if (info != metadata.end() && !info->second.empty()) {
          meta = info->second.front();
          info->second.pop_front();

          if (info->second.empty()) {
            metadata.erase(info);
          }
        } else {
          error("video_timestamp_missing", latest_meta.epoch, false);
          av_frame_unref(decoded);
          continue;
        }

        av_frame_unref(latest);

        av_frame_ref(latest, display);

        latest_meta = meta;

        if VUNLIKELY (!render(display, meta, scales, transferred)) {
          av_frame_unref(decoded);
          hardware_failed = true;
          break;
        }

        av_frame_unref(decoded);
      }
    };

    auto fallback = [&] {
      if (software_codecs.insert(codec).second) {
        VLINK_LOG_W("Hardware video decoding failed; falling back to software: ", url_);
      }

      avcodec_free_context(&context);
      metadata.clear();
      av_frame_unref(latest);
      av_frame_unref(transferred);
      clear_scales();

      context = open_video_context(codec, nullptr, hardware);
      hardware_failed = false;
      std::scoped_lock lock(mutex_);
      decoder_ = "software";
    };

    while (!failure) {
      Input input{};
      bool flush{false};
      bool finish{false};
      bool convert{false};
      AVCodecID codec_hint{AV_CODEC_ID_NONE};
      uint64_t hint_epoch{0};

      {
        std::unique_lock lock(mutex_);

        const auto ready = [&] {
          return closed_ || flush_requested_ || !queue_.empty() || convert_requested_ ||
                 (!context && codec_hint_ != AV_CODEC_ID_NONE) ||
                 (context && !drained && finish_requested_ &&
                  std::chrono::steady_clock::now() - last_enqueue_ >= std::chrono::milliseconds(200));
        };

        while (!ready()) {
          if (context && !drained && finish_requested_) {
            wake_.wait_until(lock, last_enqueue_ + std::chrono::milliseconds(200));
          } else {
            wake_.wait(lock);
          }
        }

        if (closed_) {
          break;
        }

        flush = std::exchange(flush_requested_, false);
        convert = std::exchange(convert_requested_, false);
        codec_hint = codec_hint_;
        hint_epoch = epoch_;
        finish = !drained && queue_.empty() && finish_requested_ &&
                 std::chrono::steady_clock::now() - last_enqueue_ >= std::chrono::milliseconds(200);

        if (!queue_.empty()) {
          input = std::move(queue_.front());
          queue_.pop_front();
          queue_bytes_ -= input.frame->size;
        }
      }

      if (flush) {
        if (context) {
          avcodec_flush_buffers(context);
        }

        drained = false;
        metadata.clear();

        av_frame_unref(latest);
        clear_scales();
      }

      if (!input.frame) {
        if (!context && codec_hint != AV_CODEC_ID_NONE && !prepare_context(codec_hint, hint_epoch)) {
          if (!context_current(hint_epoch)) {
            continue;
          }

          failure = "video_decoder_unavailable";
          break;
        }

        if (finish && context && !drained) {
          avcodec_send_packet(context, nullptr);
          receive();

          if (hardware_failed) {
            fallback();
            error("video_decode_failed", latest_meta.epoch, true);

            if (!context) {
              failure = "video_decoder_unavailable";
              break;
            }
          }

          drained = true;
        }

        if (convert && latest->data[0] && !render(latest, latest_meta, scales, transferred, false)) {
          fallback();
          error("video_decode_failed", latest_meta.epoch, true);

          if (!context) {
            failure = "video_decoder_unavailable";
            break;
          }
        }

        continue;
      }

      Camera info;

      if (const auto* const invalid = camera(*input.frame->payload, info)) {
        error(invalid, input.epoch, true);
        continue;
      }

      if (drained) {
        if (!resume(input.epoch, info.key)) {
          continue;
        }

        avcodec_flush_buffers(context);
        metadata.clear();
        drained = false;
      }

      if ((!context || av_codec(info.codec) != codec) && !prepare_context(av_codec(info.codec), input.epoch)) {
        if (!context_current(input.epoch)) {
          continue;
        }

        failure = "video_decoder_unavailable";
        break;
      }

      auto release_packet = [](AVPacket* value) { av_packet_free(&value); };
      std::unique_ptr<AVPacket, decltype(release_packet)> packet(av_packet_alloc(), release_packet);
      Metadata meta{
          .source_sequence = input.frame->sequence,
          .generation = input.generation,
          .epoch = input.epoch,
          .measurement = info.measurement,
          .position_ms = input.frame->at / 1000000,
      };

      const bool prepared = prepare_packet(packet.get(), info, meta);
      drained = drained || !prepared;

      if (!prepared || !context_current(input.epoch)) {
        continue;
      }

      latest_meta = meta;

      retain_metadata(metadata, meta);

      int sent = avcodec_send_packet(context, packet.get());

      if (sent == AVERROR(EAGAIN)) {
        receive();

        if (!hardware_failed) {
          sent = avcodec_send_packet(context, packet.get());
        }
      }

      if (sent >= 0 && !hardware_failed) {
        receive();
      }

      if ((sent < 0 && sent != AVERROR_INVALIDDATA && context->hw_device_ctx) || hardware_failed) {
        fallback();

        if (!context) {
          failure = "video_decoder_unavailable";
          break;
        }

        if (info.key) {
          metadata[packet->pts].push_back(meta);
          sent = avcodec_send_packet(context, packet.get());

          if (sent >= 0) {
            receive();
          }
        } else {
          sent = AVERROR_INVALIDDATA;
        }
      }

      if (sent < 0) {
        error("video_decode_failed", input.epoch, true);
      }
    }

    {
      std::scoped_lock lock(mutex_);

      if VUNLIKELY (failure) {
        ++errors_;
        error_ = failure;
        closed_ = true;
      }

      queue_.clear();
      queue_bytes_ = 0;

      for (auto& item : variants_) {
        item.second.latest.reset();
        clear_history(item.second);
      }
    }

    clear_scales();
    av_frame_free(&latest);
    av_frame_free(&transferred);
    av_frame_free(&decoded);
    avcodec_free_context(&context);
  }

  std::string url_;

  std::mutex mutex_;
  vlink::ConditionVariable wake_;

  std::deque<Input> queue_;
  std::map<std::pair<unsigned, unsigned>, Variant> variants_;

  uint64_t generation_{0};
  uint64_t epoch_{0};
  uint64_t newest_input_{0};

  uint64_t decoded_{0};
  uint64_t converted_{0};
  uint64_t dropped_{0};
  uint64_t errors_{0};
  uint64_t sequence_{0};

  int64_t position_{-1};
  size_t queue_bytes_{0};

  bool closed_{false};
  bool need_key_{true};
  AVCodecID codec_hint_{AV_CODEC_ID_NONE};
  bool flush_requested_{false};
  bool finish_requested_{false};
  bool convert_requested_{false};
  std::string error_;
  std::string decoder_{"software"};
  const char* scaler_{"software"};
  bool decoder_reported_{false};
  std::chrono::steady_clock::time_point hardware_scale_retry_;
  std::chrono::seconds hardware_scale_delay_{5};

  std::shared_ptr<std::atomic<size_t>> allocated_;
  const size_t kOutputLimit{0};
  std::shared_ptr<PacketPool> packets_{std::make_shared<PacketPool>()};
  std::shared_ptr<std::atomic<size_t>> variant_count_;
  std::shared_ptr<HardwareDevices> hardware_devices_;
  const bool kReportDecoder{false};

  std::chrono::steady_clock::time_point last_enqueue_;
  std::thread thread_;
};
#else
class HardwareDevices;
class Worker;
#endif

struct Watch final {
  std::shared_ptr<Worker> worker;
  std::shared_ptr<EncodedStream> encoded;

  std::pair<unsigned, unsigned> variant;
  std::string url;
  std::string error;
  uint64_t error_epoch{0};
  bool compressed{false};
};

struct VideoHub::Impl final {
  std::mutex mutex;
  std::map<std::string, std::shared_ptr<Worker>> workers;

  std::map<std::string, std::shared_ptr<EncodedStream>> encoded;
  std::map<std::string, Watch> watches;

  uint64_t next_token{0};
  bool closed{false};

  std::shared_ptr<std::atomic<size_t>> allocated{std::make_shared<std::atomic<size_t>>(0)};
  std::shared_ptr<std::atomic<size_t>> variant_count{std::make_shared<std::atomic<size_t>>(0)};
  size_t output_limit{0};
  VideoTransport transport{VideoTransport::kAny};
  std::shared_ptr<HardwareDevices> hardware_devices;
  std::string error;

  Watch watch(const std::string& token) {
    std::scoped_lock lock(mutex);

    auto item = watches.find(token);

    if (item == watches.end()) {
      return {};
    }

    return item->second;
  }
};

VideoHub::VideoHub(size_t output_budget, bool hardware_decode, VideoTransport transport)
    : impl_(std::make_unique<Impl>()) {
  impl_->transport = transport;

  if (output_budget < 64 || output_budget > kOutputBytes) {
    VLINK_LOG_F("video_invalid_output_budget");
  }

  impl_->output_limit = output_budget;

#if VVP_ENABLE_FFMPEG
  if (hardware_decode) {
    impl_->hardware_devices = std::make_shared<HardwareDevices>();
  }
#else
  static_cast<void>(hardware_decode);
#endif
}

VideoHub::~VideoHub() { close(); }

std::string VideoHub::subscribe(const std::string& url, unsigned width, const std::string& format, uint64_t generation,
                                const std::vector<std::shared_ptr<const ReceivedFrame>>& warm, bool compressed) {
  std::scoped_lock lock(impl_->mutex);
  impl_->error.clear();

  if (url.empty() || width < 64 || width > 4096 || (format != "nv12" && format != "rgb24" && format != "encoded")) {
    impl_->error = "video_invalid_subscription";

    return {};
  }

  if VUNLIKELY ((impl_->transport == VideoTransport::kEncoded && format != "encoded") ||
                (impl_->transport == VideoTransport::kDecoded && format == "encoded")) {
    impl_->error = "video_transport_mismatch";

    return {};
  }

  if (impl_->closed) {
    impl_->error = "video_decoder_closed";

    return {};
  }

  if (impl_->watches.size() >= kMaxTokens) {
    impl_->error = "video_subscription_limit";

    return {};
  }

  if (format == "encoded") {
    auto found = impl_->encoded.find(url);

    if (found == impl_->encoded.end()) {
      if (impl_->encoded.size() >= kMaxUrls) {
        impl_->error = "video_camera_limit";

        return {};
      }

      auto stream = std::make_shared<EncodedStream>(url, generation, impl_->allocated, impl_->output_limit,
                                                    impl_->transport != VideoTransport::kEncoded);
      auto ordered = warm;
      std::ranges::sort(ordered, [](const auto& a, const auto& b) { return a && (!b || a->sequence < b->sequence); });

      for (const auto& frame : ordered) {
        stream->enqueue(frame, generation);
      }

      found = impl_->encoded.emplace(url, std::move(stream)).first;
    }

    const std::string token = std::to_string(++impl_->next_token);
    impl_->watches.emplace(
        token, Watch{.worker = nullptr, .encoded = found->second, .variant = {width, 0}, .url = url, .error = {}});

    return token;
  }

#if VVP_ENABLE_FFMPEG
  const std::pair<unsigned, unsigned> variant{width, format == "nv12" ? 1U : 2U};
  auto found = impl_->workers.find(url);
  const bool created = found == impl_->workers.end();

  if (created) {
    if (impl_->workers.size() >= kMaxUrls) {
      impl_->error = "video_camera_limit";

      return {};
    }

    found = impl_->workers
                .emplace(url, std::make_shared<Worker>(url, generation, impl_->allocated, impl_->output_limit,
                                                       impl_->variant_count, impl_->hardware_devices,
                                                       impl_->transport == VideoTransport::kDecoded))
                .first;
  }

  auto worker = found->second;

  if (!worker->watch(variant, compressed, impl_->error)) {
    if (created) {
      impl_->workers.erase(found);
    }

    return {};
  }

  const std::string token = std::to_string(++impl_->next_token);
  impl_->watches.emplace(token, Watch{
                                    .worker = worker,
                                    .encoded = nullptr,
                                    .variant = variant,
                                    .url = url,
                                    .error = {},
                                    .error_epoch = 0,
                                    .compressed = compressed,
                                });

  if (created) {
    auto ordered = warm;
    ordered.erase(std::ranges::remove_if(ordered, [](const auto& frame) { return !frame || !frame->payload; }).begin(),
                  ordered.end());

    std::ranges::sort(ordered, [](const std::shared_ptr<const ReceivedFrame>& a,
                                  const std::shared_ptr<const ReceivedFrame>& b) { return a->sequence < b->sequence; });

    size_t begin = ordered.size();

    for (size_t i = ordered.size(); i > 0; --i) {
      Camera info;

      if (!camera(*ordered[i - 1]->payload, info) && info.key) {
        begin = i - 1;
        break;
      }
    }

    for (size_t i = begin; i < ordered.size(); ++i) {
      worker->enqueue(ordered[i], generation);
    }
  }

  return token;
#else
  impl_->error = "video_decoder_unavailable";

  return {};
#endif
}

void VideoHub::unsubscribe(const std::string& token) {
  std::shared_ptr<Worker> retired;

  {
    std::scoped_lock lock(impl_->mutex);

    auto found = impl_->watches.find(token);

    if (found == impl_->watches.end()) {
      return;
    }

    auto watch = found->second;

#if VVP_ENABLE_FFMPEG
    if (watch.worker) {
      watch.worker->unwatch(watch.variant, watch.compressed);
    }
#endif

    impl_->watches.erase(found);

    bool remaining = false;

    for (const auto& item : impl_->watches) {
      if (item.second.url == watch.url && static_cast<bool>(item.second.encoded) == static_cast<bool>(watch.encoded)) {
        remaining = true;
        break;
      }
    }

    if (!remaining) {
      retired = watch.worker;

      if (watch.encoded) {
        impl_->encoded.erase(watch.url);
      } else {
        impl_->workers.erase(watch.url);
      }
    }
  }

#if VVP_ENABLE_FFMPEG
  if (retired) {
    retired->close();
  }
#endif
}

void VideoHub::enqueue(const std::string& url, std::shared_ptr<const ReceivedFrame> frame, uint64_t generation) {
  std::shared_ptr<Worker> worker;
  std::shared_ptr<EncodedStream> encoded;

  {
    std::scoped_lock lock(impl_->mutex);

    auto raw = impl_->encoded.find(url);

    if (raw != impl_->encoded.end()) {
      encoded = raw->second;
    }

    auto item = impl_->workers.find(url);

    if (item != impl_->workers.end()) {
      worker = item->second;
    }
  }

  if (encoded) {
    encoded->enqueue(frame, generation);
  }

#if VVP_ENABLE_FFMPEG
  if (worker) {
    worker->enqueue(std::move(frame), generation);
  }
#endif
}

void VideoHub::gap(const std::string& url, uint64_t generation) {
  std::shared_ptr<Worker> worker;
  std::shared_ptr<EncodedStream> encoded;

  {
    std::scoped_lock lock(impl_->mutex);

    for (auto& item : impl_->watches) {
      if (item.second.url == url) {
        item.second.error.clear();
        ++item.second.error_epoch;
      }
    }

    auto raw = impl_->encoded.find(url);

    if (raw != impl_->encoded.end()) {
      encoded = raw->second;
    }

    auto item = impl_->workers.find(url);

    if (item != impl_->workers.end()) {
      worker = item->second;
    }
  }

  if (encoded) {
    encoded->gap(generation);
  }

#if VVP_ENABLE_FFMPEG
  if (worker) {
    worker->gap(generation);
  }
#endif
}

void VideoHub::reset(uint64_t generation) {
  std::scoped_lock lock(impl_->mutex);

  for (auto& item : impl_->watches) {
    item.second.error.clear();
    ++item.second.error_epoch;
  }

  for (const auto& item : impl_->encoded) {
    item.second->reset(generation);
  }

#if VVP_ENABLE_FFMPEG
  for (const auto& item : impl_->workers) {
    item.second->reset(generation);
  }
#endif
}

void VideoHub::finish() {
  std::scoped_lock lock(impl_->mutex);

  for (const auto& item : impl_->encoded) {
    item.second->finish();
  }

#if VVP_ENABLE_FFMPEG
  for (const auto& item : impl_->workers) {
    item.second->finish();
  }
#endif
}

std::shared_ptr<const DecodedVideoFrame> VideoHub::frame(const std::string& token, int64_t after, int64_t through_ms) {
  auto watch = impl_->watch(token);

  if (watch.encoded) {
    std::string error;
    auto output = watch.encoded->frame(after, through_ms, watch.variant.first, error);
    std::scoped_lock lock(impl_->mutex);
    const auto found = impl_->watches.find(token);

    if (found != impl_->watches.end() && found->second.error_epoch == watch.error_epoch) {
      found->second.error = std::move(error);
    }

    return output;
  }

#if VVP_ENABLE_FFMPEG
  return watch.worker ? watch.worker->frame(watch.variant, after, through_ms) : nullptr;
#else
  return nullptr;
#endif
}

VideoStatus VideoHub::status(const std::string& token) {
  auto watch = impl_->watch(token);

  if (watch.encoded) {
    auto state = watch.encoded->status();

    if (!watch.error.empty()) {
      state.error = watch.error;
    }

    return state;
  }

#if VVP_ENABLE_FFMPEG
  if (watch.worker) {
    return watch.worker->status();
  }
#endif

  VideoStatus status;
  status.error = "video_subscription_expired";

  return status;
}

std::string VideoHub::error() {
  std::scoped_lock lock(impl_->mutex);

  return impl_->error;
}

void VideoHub::close() {
  std::map<std::string, std::shared_ptr<Worker>> workers;

  {
    std::scoped_lock lock(impl_->mutex);

    impl_->closed = true;
    workers.swap(impl_->workers);
    impl_->watches.clear();
    impl_->encoded.clear();
  }

#if VVP_ENABLE_FFMPEG
  for (const auto& item : workers) {
    item.second->stop();
  }

  for (const auto& item : workers) {
    item.second->close();
  }
#endif

  workers.clear();

  std::scoped_lock lock(impl_->mutex);
  impl_->hardware_devices.reset();
}

}  // namespace vlink::viz
