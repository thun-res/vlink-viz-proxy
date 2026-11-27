/*
 * Copyright (C) 2026 VLink Viz. All rights reserved.
 *
 * VLink Viz Proxy
 *
 */

#pragma once

#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <string>
#include <vector>

#include "receive_cache.h"

#ifndef VVP_ENABLE_FFMPEG
#define VVP_ENABLE_FFMPEG 1
#endif

namespace vlink::viz {

constexpr bool video_decoding_enabled() { return VVP_ENABLE_FFMPEG != 0; }

struct VideoDimensions final {
  int width{0};
  int height{0};
};

VideoDimensions video_dimensions(int source_width, int source_height, unsigned requested_width, bool nv12);

struct VideoStatus final {
  uint64_t generation{0};
  uint64_t decoded{0};
  uint64_t converted{0};
  uint64_t dropped{0};
  uint64_t errors{0};
  uint64_t sequence{0};

  size_t queue_items{0};
  size_t queue_bytes{0};

  int64_t position_ms{-1};
  bool waiting_keyframe{true};
  std::string error;
  std::string decoder{"software"};
  std::string scaler{"software"};
};

struct DecodedVideoFrame final {
  std::shared_ptr<const std::string> packet;
  std::string url;

  uint64_t source_sequence{0};
  uint64_t generation{0};
  uint64_t sequence{0};
  int64_t position_ms{0};
  std::shared_ptr<const std::string> compressed_packet;
};

enum class VideoTransport : uint8_t {
  kAny,
  kEncoded,
  kDecoded,
};

class VideoHub final {
 public:
  explicit VideoHub(size_t output_budget = 128 * 1024 * 1024, bool hardware_decode = true,
                    VideoTransport transport = VideoTransport::kAny);
  ~VideoHub();

  VideoHub(const VideoHub&) = delete;
  VideoHub& operator=(const VideoHub&) = delete;

  std::string subscribe(const std::string& url, unsigned width, const std::string& format, uint64_t generation,
                        const std::vector<std::shared_ptr<const ReceivedFrame>>& warm = {}, bool compressed = false);
  void unsubscribe(const std::string& token);

  void enqueue(const std::string& url, std::shared_ptr<const ReceivedFrame> frame, uint64_t generation);
  void gap(const std::string& url, uint64_t generation);

  void reset(uint64_t generation);
  void finish();

  std::shared_ptr<const DecodedVideoFrame> frame(const std::string& token, int64_t after,
                                                 int64_t through_ms = std::numeric_limits<int64_t>::max());
  VideoStatus status(const std::string& token);
  std::string error();

  void close();

 private:
  struct Impl;

  std::unique_ptr<Impl> impl_;
};

}  // namespace vlink::viz
