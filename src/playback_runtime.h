/*
 * Copyright (C) 2026 VLink Viz. All rights reserved.
 *
 * VLink Viz Proxy
 *
 */

#pragma once

#include <vlink/external/proxy_api.h>
#include <vlink/external/proxy_server.h>
#include <vlink/impl/types.h>
#include <vlink/version.h>

#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <nlohmann/json.hpp>
#include <optional>
#include <string>
#include <unordered_set>
#include <utility>
#include <variant>
#include <vector>

#if VLINK_VERSION_VALUE < VLINK_VERSION_CHECK(1, 8, 1)
#error "vlink-viz-proxy requires vlink 1.8.1 or newer"
#endif

#include "receive_cache.h"
#include "video_decoder.h"

namespace vlink::viz {

struct PlaybackConfig final {
  PlaybackConfig() {
    proxy.native_mode = false;
    proxy.max_packet_size = 0;
  }

  vlink::ProxyServer::Config proxy{};
  size_t queue_bytes{64 * 1024 * 1024};
  size_t queue_items{1024};
  bool hardware_decode{true};
  std::string video_transport{"h265"};
};

struct PlaybackMonitor final {
  std::vector<vlink::ProxyAPI::Info> topics;
  vlink::ProxyServer::Config config{};
  std::optional<vlink::SampleLostInfo> lost;
  std::unordered_set<std::string> hostnames;
  std::unordered_set<std::string> machineids;
};

struct PlaybackStatus final {
  std::vector<std::pair<std::string, std::variant<bool, int64_t, uint64_t, double, std::string>>> values;
  std::vector<std::vector<std::pair<std::string, std::variant<bool, int64_t, uint64_t, double, std::string>>>> topics;
  std::vector<std::vector<std::pair<std::string, std::variant<bool, int64_t, uint64_t, double, std::string>>>>
      observed_topics;
  std::optional<PlaybackMonitor> monitor;
  std::shared_ptr<const nlohmann::json> topic_metadata{nullptr};
};

struct DisplayClock final {
  int64_t published_watermark_ms{-1};
  int64_t display_position_ms{0};
};

struct ObservedFrame final {
  std::string url;
  std::string ser;
  std::string data;
  int64_t timestamp{0};
  int64_t seq{0};
  int64_t position{0};
  uint64_t generation{0};
  bool exact{false};
};

struct VideoPacket final {
  std::shared_ptr<const DecodedVideoFrame> frame;
  uint64_t revision{0};
  std::string error;
};

std::string receive_payload(std::string payload, size_t max_bytes = 64 * 1024 * 1024);

bool patch_video_identity(char* data, size_t size, uint32_t stream_id, uint64_t revision);

void init_shm_runtime();

class PlaybackRuntime final {
 public:
  explicit PlaybackRuntime(const PlaybackConfig& config = {});
  ~PlaybackRuntime();

  PlaybackRuntime(const PlaybackRuntime&) = delete;
  PlaybackRuntime& operator=(const PlaybackRuntime&) = delete;

  PlaybackStatus load(const std::string& path, const std::vector<std::string>& urls = {}, bool native_mode = true);
  PlaybackStatus observe_vehicle();
  bool play(double rate = 1.0, bool loop = true, int64_t position = 0);
  bool pause();
  bool resume();
  bool step(bool backward = false);
  bool stop();
  bool seek(int64_t position, double rate = 1.0, bool force_play = false);
  bool set_loop(bool loop);
  bool set_rate(double rate);
  bool set_packet_limit(uint64_t bytes, bool reset = true);

  bool close();
  std::string error();
  PlaybackStatus status(bool monitor = false);
  DisplayClock display_clock();
  std::vector<ObservedFrame> drain(size_t max_items = 128);
  void set_published_urls(std::vector<std::string> urls);

  bool enable_cache(std::vector<TopicSpec> specs, size_t max_bytes = 128 * 1024 * 1024, double window_seconds = 60);
  std::shared_ptr<CacheSnapshot> receive_snapshot(int64_t revision = -1, int64_t generation = -1, bool force = false);
  std::shared_ptr<CacheSnapshot> recording_preview(const std::vector<std::string>& urls, uint64_t cursor,
                                                   int64_t revision, bool& has_more);

  std::string video_subscribe(const std::string& url, unsigned width = 960, const std::string& format = "nv12",
                              bool compressed = false);
  VideoPacket video_frame(const std::string& token, int64_t after_sequence = -1,
                          int64_t through_ms = std::numeric_limits<int64_t>::max());
  void video_unsubscribe(const std::string& token);
  VideoStatus video_status(const std::string& token);
  void video_flush();

 private:
  struct Impl;

  std::unique_ptr<Impl> impl_;
};

}  // namespace vlink::viz
