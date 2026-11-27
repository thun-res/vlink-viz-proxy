/*
 * Copyright (C) 2026 VLink Viz. All rights reserved.
 *
 * VLink Viz Proxy
 *
 */

#include "playback_runtime.h"

#include <sys/stat.h>
#include <vlink/base/condition_variable.h>
#include <vlink/base/elapsed_timer.h>
#include <vlink/base/helpers.h>
#include <vlink/base/logger.h>
#include <vlink/base/macros.h>
#include <vlink/base/timer.h>
#include <vlink/base/utils.h>
#include <vlink/extension/bag_reader.h>
#include <vlink/external/proxy_server.h>
#include <vlink/impl/url.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <deque>
#include <exception>
#include <functional>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <type_traits>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <variant>
#include <vector>
#ifdef VLINK_SUPPORT_SHM
#include <vlink/transports/shm_transport.h>
#endif
#include <vlink/publisher.h>

#include "control_wait.h"
#include "publish_protocol.h"
#include "receive_cache.h"
#include "sent_ledger.h"
#include "video_decoder.h"

namespace vlink::viz {

static constexpr uint32_t kPublishingRoles = static_cast<uint32_t>(vlink::kPublisher) |
                                             static_cast<uint32_t>(vlink::kSetter) |
                                             static_cast<uint32_t>(vlink::kServer);

class RestoreUmask final {
 public:
  RestoreUmask() : previous_(::umask(0)) { ::umask(previous_); }

  ~RestoreUmask() { ::umask(previous_); }

 private:
  mode_t previous_{0};
};

static uint64_t digest(const vlink::Bytes& bytes) {
  return std::hash<std::string_view>{}(std::string_view(reinterpret_cast<const char*>(bytes.data()), bytes.size()));
}

template <class Callback>
static bool cleanup_step(const char*, Callback&& callback) {
  return std::forward<Callback>(callback)();
}

static std::atomic<bool> owned{false};

template <class T>
static void status_value(
    std::vector<std::pair<std::string, std::variant<bool, int64_t, uint64_t, double, std::string>>>& row,
    const char* key, const T& value) {
  if constexpr (std::is_same_v<std::decay_t<T>, bool>) {
    row.emplace_back(key, value);
  } else if constexpr (std::is_floating_point_v<std::decay_t<T>>) {
    row.emplace_back(key, static_cast<double>(value));
  } else if constexpr (std::is_integral_v<std::decay_t<T>> && std::is_unsigned_v<std::decay_t<T>>) {
    row.emplace_back(key, static_cast<uint64_t>(value));
  } else if constexpr (std::is_integral_v<std::decay_t<T>> || std::is_enum_v<std::decay_t<T>>) {
    row.emplace_back(key, static_cast<int64_t>(value));
  } else {
    row.emplace_back(key, std::string(value));
  }
}

std::string receive_payload_span(const uint8_t* data, size_t size, size_t max_bytes) {
  if (!data || size == 0) {
    return {};
  }

  if (!vlink::Bytes::is_compress_data(data, size)) {
    return size <= max_bytes ? std::string(reinterpret_cast<const char*>(data), size) : std::string{};
  }

  const uint32_t expected = (static_cast<uint32_t>(data[4]) << 24U) | (static_cast<uint32_t>(data[5]) << 16U) |
                            (static_cast<uint32_t>(data[6]) << 8U) | static_cast<uint32_t>(data[7]);

  if VUNLIKELY (!expected || expected > std::min<size_t>(max_bytes, 64 * 1024 * 1024)) {
    return {};
  }

  auto decoded = vlink::Bytes::uncompress_data(data, size, true);

  if VUNLIKELY (decoded.size() != expected) {
    return {};
  }

  return std::string(reinterpret_cast<const char*>(decoded.data()), decoded.size());
}

std::string receive_payload(std::string payload, size_t max_bytes) {
  const auto* data = reinterpret_cast<const uint8_t*>(payload.data());

  if (!vlink::Bytes::is_compress_data(data, payload.size())) {
    return payload.size() <= max_bytes ? std::move(payload) : std::string{};
  }

  return receive_payload_span(data, payload.size(), max_bytes);
}

bool patch_video_identity(char* data, size_t size, uint32_t stream_id, uint64_t revision) {
  if (!data || size < 80) {
    return false;
  }

  for (size_t i = 0; i < 4; ++i) {
    data[60 + i] = static_cast<char>(stream_id >> (8 * i));
  }

  for (size_t i = 0; i < 8; ++i) {
    data[64 + i] = static_cast<char>(revision >> (8 * i));
  }

  return true;
}

void init_shm_runtime() {
#ifdef VLINK_SUPPORT_SHM
  static std::mutex shm_mutex;
  std::scoped_lock lock(shm_mutex);

  if (!vlink::ShmTransport::has_runtime_inited()) {
    vlink::ShmTransport::init_runtime("vlink-viz-playback", true);
  }

  vlink::ShmTransport::global_init();
#endif
}

// SDK seeks use milliseconds. The ordinal identifies one output within that millisecond.
struct FramePosition {
  int64_t ms{-1};
  size_t ordinal{0};

  void observe(int64_t position) {
    ordinal = position == ms ? ordinal + 1 : 0;
    ms = position;
  }

  bool matches(const FramePosition& other) const { return ms == other.ms && ordinal == other.ordinal; }
};

class RecordingPreview final {
 public:
  RecordingPreview(const std::string& path, const std::vector<std::string>& selection, uint64_t version,
                   uint64_t message_limit = 0)
      : kUrls(selection),
        kRevision(version),
        kPacketLimit(message_limit),
        reader_(vlink::BagReader::create(path, true, false)) {
    if (!reader_) {
      fail("Cannot open recording preview");

      return;
    }

    page_ = std::make_shared<CacheSnapshot>();
    page_->revision = kRevision;
    reader_->register_output_callback([this](const vlink::Frame& received_frame) {
      const int64_t timestamp = received_frame.timestamp;
      const std::string& url = received_frame.url;
      const vlink::Bytes& data = received_frame.data;
      try {
        std::unique_lock lock(mutex_);

        changed_.wait(lock, [this] { return closed_ || !error_.empty() || !ready_; });

        if (closed_ || !error_.empty()) {
          lock.unlock();
          reader_->stop();

          return;
        }

        if (kPacketLimit && data.size() > kPacketLimit) {
          ++filtered_messages_;
          filtered_bytes_ += data.size();

          return;
        }

        if (data.size() > kMessageLimit || timestamp > std::numeric_limits<int64_t>::max() / 1000) {
          lock.unlock();
          fail("A selected recording message exceeds the preview limit");
          reader_->stop();

          return;
        }

        if (rows_ >= kPageRows || data.size() > kPageBytes - bytes_) {
          freeze_page();
          changed_.wait(lock, [this] { return closed_ || !error_.empty() || !ready_; });

          if (closed_ || !error_.empty()) {
            lock.unlock();
            reader_->stop();

            return;
          }
        }

        // Decode compressed preview bytes OUTSIDE mutex_ directly from callback span (zero extra C-byte copy!)
        lock.unlock();
        auto payload = receive_payload_span(data.data(), data.size(), kMessageLimit);
        lock.lock();

        // Re-wait in case page() froze and published the previous page while we were unlocked!
        changed_.wait(lock, [this] { return closed_ || !error_.empty() || !ready_; });

        if (closed_ || !error_.empty()) {
          lock.unlock();
          reader_->stop();

          return;
        }

        if ((!data.empty() && payload.empty()) || payload.size() > kMessageLimit) {
          lock.unlock();
          fail("Cannot decode this recording message within the preview limit");
          reader_->stop();

          return;
        }

        if (rows_ >= kPageRows || payload.capacity() > kPageBytes - bytes_) {
          freeze_page();
          changed_.wait(lock, [this] { return closed_ || !error_.empty() || !ready_; });

          if (closed_ || !error_.empty()) {
            lock.unlock();
            reader_->stop();

            return;
          }
        }

        auto frame = std::make_shared<ReceivedFrame>();
        frame->at = std::max<int64_t>(0, timestamp) * 1000;
        frame->sequence = ++sequence_;
        frame->size = payload.size();
        frame->payload = std::make_shared<const std::string>(std::move(payload));
        auto& index = indexes_[url];

        if (!index) {
          index = std::make_shared<std::vector<std::shared_ptr<const ReceivedFrame>>>();
          page_->indexes.emplace(url, index);
        }

        index->push_back(frame);
        page_->sequence = sequence_;
        page_->watermark_ns = std::max(page_->watermark_ns, frame->at);
        bytes_ += frame->payload->capacity();

        if (rows_ == 0) {
          page_started_ = std::chrono::steady_clock::now();
          page_first_ns_ = frame->at;
        }

        ++rows_;

        if (rows_ >= kPageRows || bytes_ >= kPageSoftBytes || frame->at - page_first_ns_ >= 250000000) {
          freeze_page();
        }
      } catch (const std::exception&) {
        fail("Cannot prepare this recording preview");
        reader_->stop();
      }
    });
    reader_->register_finish_callback([this](bool interrupted) {
      std::scoped_lock lock(mutex_);

      if (interrupted && !closed_ && error_.empty()) {
        error_ = "Recording preview was interrupted";
      }

      done_ = true;
      freeze_page();
    });

    vlink::BagReader::Config config;
    config.force_delay = 0;
    config.filter_urls.insert(kUrls.begin(), kUrls.end());
    reader_->play(config);

    if (!reader_->async_run()) {
      fail("Cannot start recording preview");
    }
  }

  ~RecordingPreview() {
    cleanup_step("recording preview", [this] { return close(); });
  }

  bool close() {
    {
      std::scoped_lock lock(mutex_);
      closed_ = true;
      changed_.notify_all();
    }

    if (!reader_) {
      return true;
    }

    reader_->stop();
    reader_->quit(true);

    if (!reader_->wait_for_quit(-1, false)) {
      return false;
    }

    reader_.reset();

    return true;
  }

  bool needs_restart() {
    std::scoped_lock lock(mutex_);

    return begin_ != 0 || closed_ || !error_.empty();
  }

  std::shared_ptr<CacheSnapshot> page(uint64_t cursor, bool& has_more, std::string& error) {
    std::unique_lock lock(mutex_);

    if (closed_ || !error_.empty()) {
      error = error_.empty() ? "Recording preview was closed" : error_;

      return nullptr;
    }

    if (page_ && cursor != begin_ && ready_ && cursor == page_->sequence) {
      if (done_) {
        auto empty = std::make_shared<CacheSnapshot>();
        empty->revision = kRevision;
        empty->sequence = sequence_;
        empty->preview_filtered_messages = filtered_messages_;
        empty->preview_filtered_bytes = filtered_bytes_;
        has_more = false;

        return empty;
      }

      begin_ = cursor;
      page_ = std::make_shared<CacheSnapshot>();
      page_->revision = kRevision;
      page_->sequence = sequence_;
      indexes_.clear();
      bytes_ = 0;
      rows_ = 0;
      ready_ = false;
      changed_.notify_all();
    }

    if (cursor < begin_ || (page_ && cursor > page_->sequence)) {
      error = "Recording preview cursor is no longer available";

      return nullptr;
    }

    if (!ready_ && rows_ != 0 && std::chrono::steady_clock::now() - page_started_ >= std::chrono::milliseconds(25)) {
      freeze_page();
    }

    if (closed_ || !error_.empty()) {
      error = error_.empty() ? "Recording preview was closed" : error_;

      return nullptr;
    }

    has_more = !done_;

    if (!ready_) {
      auto pending = std::make_shared<CacheSnapshot>();
      pending->revision = kRevision;
      pending->sequence = cursor;
      pending->preview_pending = true;
      pending->preview_filtered_messages = filtered_messages_;
      pending->preview_filtered_bytes = filtered_bytes_;
      has_more = true;

      return pending;
    }

    return page_;
  }

  const std::vector<std::string> kUrls;
  const uint64_t kRevision;
  const uint64_t kPacketLimit;

 private:
  void freeze_page() {
    if (!ready_) {
      page_->preview_filtered_messages = filtered_messages_;
      page_->preview_filtered_bytes = filtered_bytes_;
      ready_ = true;
    }

    changed_.notify_all();
  }

  void fail(const std::string& error) {
    std::scoped_lock lock(mutex_);
    error_ = error;
    done_ = true;
    ready_ = true;
    changed_.notify_all();
  }

  static constexpr size_t kPageRows{64};
  static constexpr size_t kPageSoftBytes{512 * 1024};
  static constexpr size_t kPageBytes{4 * 1024 * 1024};
  static constexpr size_t kMessageLimit{2 * 1024 * 1024};

  std::mutex mutex_;
  vlink::ConditionVariable changed_;
  std::shared_ptr<vlink::BagReader> reader_;
  std::shared_ptr<CacheSnapshot> page_;
  std::unordered_map<std::string, std::shared_ptr<std::vector<std::shared_ptr<const ReceivedFrame>>>> indexes_;
  std::string error_;
  uint64_t filtered_messages_{0};
  uint64_t filtered_bytes_{0};
  uint64_t begin_{0};
  uint64_t sequence_{0};
  size_t bytes_{0};
  size_t rows_{0};
  int64_t page_first_ns_{0};
  std::chrono::steady_clock::time_point page_started_;
  bool ready_{false};
  bool done_{false};
  bool closed_{false};
};

struct PlaybackRuntime::Impl final {
 public:
  explicit Impl(const PlaybackConfig& config)
      : proxy_config_(config.proxy),
        videos_(std::make_shared<VideoHub>(
            128 * 1024 * 1024, config.hardware_decode,
            config.video_transport == "nv12" ? VideoTransport::kDecoded : VideoTransport::kEncoded)) {
    const auto& sc = proxy_config_;

    max_bytes_ = config.queue_bytes;
    max_items_ = config.queue_items;
    config_.times = vlink::BagReader::kInfinite;

    if (!max_bytes_ || !max_items_) {
      VLINK_LOG_F("Queue bounds must be positive");
    }

    static constexpr auto kMaxPacketSizeMb{
        (static_cast<double>(std::numeric_limits<size_t>::max()) + 1.0) / (1024.0 * 1024.0),
    };

    if (!std::isfinite(sc.max_packet_size) || sc.max_packet_size < 0 || sc.max_packet_size >= kMaxPacketSizeMb) {
      VLINK_LOG_F("Invalid max packet size");
    }

    if (sc.iox_strategy < 1 || sc.iox_strategy > 4) {
      VLINK_LOG_F("Invalid IOX memory strategy");
    }

    bool expected = false;

    if (!owned.compare_exchange_strong(expected, true)) {
      VLINK_LOG_F(
          "ProxyServer may be initialized only once per "
          "process; restart the playback service");
    }

    RestoreUmask restore_umask;

    auto local_config = sc;
    native_ip_ = vlink::Utils::get_env("VLINK_DDS_NATIVE_IP");

    if (native_ip_.empty()) {
      native_ip_ = vlink::Utils::get_env("VLINK_DISCOVERY_NATIVE_IP");
    }

    if (native_ip_.empty()) {
      native_ip_ = "127.0.0.1";
    }

    if (sc.native_mode) {
      if (vlink::Utils::get_env("VLINK_DISCOVERY_IP").empty()) {
        if VUNLIKELY (!vlink::Utils::set_env("VLINK_DISCOVERY_IP", native_ip_)) {
          VLINK_LOG_F("Cannot configure local SDK discovery address");
        }
      }

      if VUNLIKELY (!vlink::Utils::set_env("VLINK_DISCOVERY_NATIVE", "1")) {
        VLINK_LOG_F("Cannot configure local SDK discovery");
      }
    } else if (vlink::Utils::get_env("VLINK_DISCOVERY_IP").empty()) {
      std::vector<std::string> interfaces{"127.0.0.1"};

      for (const auto& ip : vlink::Utils::get_all_ipv4_address()) {
        if (!ip.empty() && ip != "0.0.0.0" && std::ranges::find(interfaces, ip) == interfaces.end()) {
          interfaces.push_back(ip);
        }
      }

      std::string discovery_ip;

      for (const auto& ip : interfaces) {
        if (!discovery_ip.empty()) {
          discovery_ip += ',';
        }

        discovery_ip += ip;
      }

      if VUNLIKELY (!vlink::Utils::set_env("VLINK_DISCOVERY_IP", discovery_ip)) {
        VLINK_LOG_F("Cannot configure SDK discovery interfaces");
      }
    }

    local_config.callback_mode = true;
    server_config_ = local_config;
    server_ = std::make_unique<vlink::ProxyServer>(server_config_);
    register_observer();

    if (!server_->async_run()) {
      VLINK_LOG_F("Cannot start ProxyServer callbacks");
    }

    if (!start_observer()) {
      VLINK_LOG_F(error());
    }
  }

  ~Impl() {
    std::scoped_lock lock(control_);
    cleanup();
  }

  PlaybackStatus load(const std::string& path, const std::vector<std::string>& urls, bool native_mode) {
    {
      std::scoped_lock lock(control_);
      clear_error();

      if (!check()) {
        return {};
      }

      if (!unload()) {
        return {};
      }

      accepting_ = false;
      reader_ = vlink::BagReader::create(path, true, false);

      if (!reader_) {
        set_error("Cannot open bag");

        return {};
      }

      config_ = vlink::BagReader::Config{};
      config_.times = vlink::BagReader::kInfinite;
      loop_ = true;
      native_mode_ = native_mode;
      config_.skip_blank = true;
      config_.filter_urls.insert(urls.begin(), urls.end());

      try {
        if VUNLIKELY (!advertise()) {
          unload();

          return {};
        }

        if (!configure_observer()) {
          unload();

          return {};
        }

        reader_->register_output_callback([this](const vlink::Frame& received_frame) {
          const int64_t ts = received_frame.timestamp;
          const std::string& url = received_frame.url;
          const vlink::ActionType a = received_frame.action_type;
          const vlink::Bytes& bytes = received_frame.data;
          const bool stepping = step_position_ == kStepPending;
          bool emit = true;
          {
            std::scoped_lock lock(frame_mutex_);
            preceding_frame_ = ts / 1000 >= current_frame_.ms ? current_frame_ : FramePosition{};
            current_frame_.observe(ts / 1000);
            if (step_target_) {
              emit = current_frame_.matches(*step_target_);
              step_target_.reset();
            }
          }
          if (emit) {
            output(ts, url, a, bytes);
          }
          if (stepping) {
            {
              std::scoped_lock slock(step_mutex_);
              step_position_ = ts / 1000;
            }
            step_cv_.notify_all();
          }
        });

        reader_->register_finish_callback([this](bool interrupted) {
          const auto pass = passes_.load();

          if (!interrupted && loop_ && step_position_ == kNoStep &&
              server_->post_task([this, pass] { restart_loop(pass); })) {
            return;
          }

          {
            std::scoped_lock slock(step_mutex_);
            int64_t pending_step = kStepPending;
            if (step_position_.compare_exchange_strong(pending_step, kNoStep)) {
              step_interrupted_ = interrupted;
            }
            finished_ = !interrupted;
          }
          step_cv_.notify_all();

          if (!interrupted) {
            videos_->finish();
          }
        });

        if (!reader_->async_run()) {
          set_error("Cannot start BagReader");
          unload();

          return {};
        }

        if (!wait_ready()) {
          unload();

          return {};
        }

        path_ = path;
        published_bytes_ = 0;
        dropped_bytes_ = 0;
        dropped_ = 0;
        transport_received_ = 0;
        received_bytes_ = 0;
        received_ = 0;
        skipped_ = 0;
        failed_ = 0;
        published_ = 0;

        identity_old_generation_ = 0;
        identity_hash_mismatch_ = 0;
        identity_missing_pending_ = 0;
        identity_rejected_bytes_ = 0;
        identity_rejected_ = 0;

        {
          std::scoped_lock lock(queue_mutex_);
          sent_.reset_counters();
        }

        finished_ = false;
        accepting_ = true;
        observer_prepared_ = true;
      } catch (const std::exception& failure) {
        set_error(failure.what());
        cleanup_step("load", [this] { return unload(); });

        return {};
      }
    }

    return status();
  }

  PlaybackStatus observe_vehicle() {
    {
      std::scoped_lock lock(control_);
      clear_error();

      if (!check() || !unload()) {
        return {};
      }

      config_ = vlink::BagReader::Config{};
      config_.times = 1;
      loop_ = false;
      finished_ = false;

      {
        std::scoped_lock lock(queue_mutex_);
        cache_ = std::make_shared<ReceiveCache>(std::vector<TopicSpec>{}, 128 * 1024 * 1024, 60000000000, 20000, 80,
                                                cache_ ? cache_->allocation_counter() : nullptr);
        cache_->reset(generation_);
        vehicle_types_.clear();
        vehicle_started_ms_ = static_cast<int64_t>(vlink::ElapsedTimer::get_cpu_timestamp());
        vehicle_mode_ = true;
        native_mode_ = server_config_.native_mode;
        published_ = 0;
        published_bytes_ = 0;
        failed_ = 0;
        skipped_ = 0;
        received_ = 0;
        received_bytes_ = 0;
        transport_received_ = 0;
        dropped_ = 0;
        dropped_bytes_ = 0;
        identity_rejected_ = 0;
        identity_rejected_bytes_ = 0;
        identity_missing_pending_ = 0;
        identity_hash_mismatch_ = 0;
        identity_old_generation_ = 0;
      }

      {
        std::scoped_lock lock(info_mutex_);
        infos_.clear();
        ++infos_metadata_revision_;
      }

      vlink::ProxyAPI::Control control;
      control.mode = vlink::ProxyAPI::kObserveAll;
      accepting_ = true;

      if (!start_observer() || !apply_observer_control(control)) {
        accepting_ = false;
        cleanup_step("vehicle observation", [this] { return unload(); });

        return {};
      }
    }

    return status();
  }

  bool play(double rate, bool loop, int64_t position) {
    std::scoped_lock lock(control_);
    clear_error();

    if (!require_reader() || !validate(rate, position)) {
      return false;
    }

    if (!stop_until_idle(*reader_)) {
      set_error("Timed out waiting for BagReader read task to stop");

      return false;
    }

    if VUNLIKELY (!advertise()) {
      return false;
    }

    const bool rotate = !observer_prepared_.load();

    if (!barrier(rotate) || !wait_ready(rotate)) {
      return false;
    }

    ++passes_;
    loop_ = loop;
    config_.rate = rate;
    config_.begin_time = data_position(position);
    config_.times = pass_times(config_.begin_time);
    config_.auto_quit = false;
    config_.auto_pause = false;
    finished_ = false;

    reset_frame_cursor();
    paused_position_.reset();
    reader_->play(config_);

    return true;
  }

  bool pause() {
    std::scoped_lock lock(control_);
    clear_error();

    if (!require_reader()) {
      return false;
    }

    ++passes_;

    if (!pause_until_quiet(*reader_, vlink::BagReader::kPaused, vlink::BagReader::kStopped)) {
      set_error("Timed out waiting for BagReader pause acknowledgement");

      return false;
    }

    if (reader_->get_status() == vlink::BagReader::kPaused && !paused_position_) {
      paused_position_ = data_position(reader_->get_timestamp());
    }

    return true;
  }

  bool resume() {
    std::scoped_lock lock(control_);
    clear_error();

    if (!require_reader()) {
      return false;
    }

    // A timed-out output can still finish. Do not let it acknowledge a later
    // step after a resume; stop and seek already drain the reader first.
    if (step_position_ == kStepPending) {
      set_error("Still waiting for the previous single-frame request");
      return false;
    }
    step_position_ = kNoStep;
    paused_position_.reset();
    at_first_frame_ = false;
    reader_->resume();

    return true;
  }

  void reset_frame_cursor() {
    std::scoped_lock lock(frame_mutex_);
    current_frame_ = preceding_frame_ = {};
    step_target_.reset();
    at_first_frame_ = false;
    step_position_ = kNoStep;
  }

  bool step(bool backward) {
    std::scoped_lock lock(control_);
    clear_error();
    if (!require_reader()) {
      return false;
    }

    if (reader_->get_status() == vlink::BagReader::kPlaying &&
        !pause_until_quiet(*reader_, vlink::BagReader::kPaused, vlink::BagReader::kStopped)) {
      set_error("Timed out pausing before single-frame playback");
      return false;
    }
    if (reader_->get_status() != vlink::BagReader::kPaused && !(backward && finished_)) {
      set_error("Single-frame playback requires an active recording");
      return false;
    }

    if (step_position_ == kStepPending) {
      set_error("Still waiting for the previous single-frame request");
      return false;
    }
    if (backward) {
      return step_backward();
    }
    at_first_frame_ = false;
    return advance_one();
  }

  bool advance_one() {
    ++passes_;
    {
      std::scoped_lock slock(step_mutex_);
      step_interrupted_ = false;
      step_position_ = kStepPending;
    }
    reader_->pause_to_next();
    // Event-driven CV wakeup from output/finish callback (drops step latency from ~1.07 ms to ~0.02 ms)
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
    bool interrupted = false;
    {
      std::unique_lock slock(step_mutex_);
      const bool done =
          step_cv_.wait_until(slock, deadline, [this] { return step_position_ != kStepPending || finished_.load(); });
      if (!done) {
        set_error("Timed out waiting for the next recorded message");
        return false;
      }
      interrupted = step_interrupted_;
    }
    if (interrupted) {
      set_error("Single-frame playback was interrupted");
      return false;
    }
    if (finished_ && step_position_ == kStepPending) {
      step_position_ = kNoStep;
    }
    return true;
  }

  // After a seek the primary reader may have no predecessor in memory. Read a
  // bounded time window with the same SDK and topic filter, without publishing.
  bool find_preceding(int64_t before, FramePosition& target) {
    const auto first = data_position(0);
    if (before <= first) {
      return true;
    }

    int64_t upper = before;
    int64_t lower = first;
    std::atomic<bool> complete{false};
    auto probe = vlink::BagReader::create(path_, true, false);
    if (!probe) {
      set_error("Cannot open recording to locate the previous message");
      return false;
    }
    auto config = vlink::BagReader::Config{};
    config.filter_urls = config_.filter_urls;
    config.force_delay = 0;
    probe->register_output_callback([&](const vlink::Frame& received_frame) {
      const auto ms = received_frame.timestamp / 1000;
      if (ms >= lower && ms < upper) {
        target.observe(ms);
      }
    });
    probe->register_finish_callback([&](bool interrupted) { complete = !interrupted; });
    if (!probe->async_run()) {
      set_error("Cannot start previous-message lookup");
      return false;
    }
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    bool succeeded = true;
    int64_t span = 250;
    while (upper > first && target.ms < 0) {
      lower = std::max(first, upper - span);
      config.begin_time = lower;
      config.end_time = upper;
      complete = false;
      probe->play(config);
      const auto remaining =
          std::chrono::duration_cast<std::chrono::milliseconds>(deadline - std::chrono::steady_clock::now()).count();
      if (remaining <= 0 || !probe->wait_for_idle(static_cast<int>(remaining), false) || !complete) {
        succeeded = false;
        break;
      }
      upper = lower;
      span = span <= before / 2 ? span * 2 : before;
    }
    probe->stop();
    probe->quit(true);
    probe->wait_for_quit(-1, false);
    if (!succeeded) {
      set_error("Cannot finish previous-message lookup");
      return false;
    }
    return true;
  }

  bool step_backward() {
    FramePosition current;
    FramePosition target;
    {
      std::scoped_lock lock(frame_mutex_);
      current = current_frame_;
      target = preceding_frame_;
    }
    if (target.ms < 0 && !find_preceding(current.ms >= 0 ? current.ms : control_position(), target)) {
      return false;
    }
    if (target.ms < 0) {
      at_first_frame_ = true;
      return true;
    }
    if (!seek_locked(target.ms, config_.rate, false)) {
      return false;
    }

    // Re-establish the real SDK cursor. Earlier outputs in the same millisecond
    // are consumed silently; only the selected message reaches subscribers.
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    for (size_t ordinal = 0; ordinal <= target.ordinal; ++ordinal) {
      if (std::chrono::steady_clock::now() >= deadline) {
        std::scoped_lock lock(frame_mutex_);
        step_target_.reset();
        set_error("Timed out positioning the previous recording message");
        return false;
      }
      {
        std::scoped_lock lock(frame_mutex_);
        step_target_ = target;
      }
      if (!advance_one()) {
        std::scoped_lock lock(frame_mutex_);
        step_target_.reset();
        return false;
      }
      std::scoped_lock lock(frame_mutex_);
      if (current_frame_.ms != target.ms || current_frame_.ordinal != ordinal) {
        step_target_.reset();
        set_error("Previous recording position no longer matches");
        return false;
      }
    }
    return true;
  }

  bool stop() {
    std::scoped_lock lock(control_);
    clear_error();

    if (vehicle_mode_) {
      const auto started = vehicle_started_ms_.load();
      const auto position =
          accepting_ ? std::max<int64_t>(0, static_cast<int64_t>(vlink::ElapsedTimer::get_cpu_timestamp()) - started)
                     : std::max<int64_t>(0, published_watermark_.load());

      if (!unload()) {
        return false;
      }

      vehicle_started_ms_ = started;
      vehicle_mode_ = true;
      published_watermark_ = position;
      accepting_ = false;

      return true;
    }

    if (!require_reader()) {
      return false;
    }

    if (!stop_until_idle(*reader_)) {
      set_error("Timed out waiting for BagReader read task to stop");

      return false;
    }

    ++passes_;
    finished_ = false;
    paused_position_.reset();
    reset_frame_cursor();
    pubs_.clear();

    return barrier() && stop_observer();
  }

  bool seek(int64_t position, double rate, bool force_play) {
    std::scoped_lock lock(control_);
    clear_error();

    return seek_locked(position, rate, force_play);
  }

  bool seek_locked(int64_t position, double rate, bool force_play) {
    if (!require_reader() || !validate(rate, position)) {
      return false;
    }

    const bool playing = reader_->get_status() == vlink::BagReader::kPlaying;

    if (!stop_until_idle(*reader_)) {
      set_error("Timed out waiting for BagReader read task to stop before seek");

      return false;
    }

    if VUNLIKELY (!advertise()) {
      return false;
    }

    config_.rate = rate;
    config_.begin_time = data_position(position);
    finished_ = false;

    if (observer_ready_now()) {
      // Fast non-rotating seek barrier: keep ProxyServer's existing kObserveOne subscriptions intact,
      // bump generation_ & clear pending/cache/video state, drain queued pre-seek callbacks, and jump
      // immediately (avoids 1-2.5s DDS teardown/rediscovery + 1Hz InfoList timer stall!).
      if (!barrier(false, false) || !drain_observer()) {
        return false;
      }

      accepting_ = true;
      observer_prepared_ = true;
    } else {
      if (!barrier(true) || !wait_ready(false)) {
        return false;
      }
    }

    // Reader is already idle from stop_until_idle(*reader_) above — jump directly without redundant second stop!
    return jump_from_idle_and_wait(config_.begin_time, rate, pass_times(config_.begin_time), force_play || playing);
  }

  bool set_loop(bool loop) {
    std::scoped_lock lock(control_);
    clear_error();

    if (!require_reader()) {
      return false;
    }

    if (loop_ == loop) {
      return true;
    }

    loop_ = loop;

    if (loop || config_.times != vlink::BagReader::kInfinite) {
      return true;
    }

    config_.times = 1;

    if (finished_ || reader_->get_status() == vlink::BagReader::kStopped) {
      return true;
    }

    const int64_t position = data_position(control_position());
    config_.begin_time = position;

    return jump_and_wait(position, config_.rate, config_.times, reader_->get_status() == vlink::BagReader::kPlaying);
  }

  bool set_rate(double rate) {
    std::scoped_lock lock(control_);
    clear_error();

    if (!require_reader() || !validate(rate, control_position())) {
      return false;
    }

    if (config_.rate == rate) {
      return true;
    }

    config_.rate = rate;

    if (finished_ || reader_->get_status() == vlink::BagReader::kStopped) {
      return true;
    }

    config_.begin_time = data_position(control_position());

    return jump_and_wait(config_.begin_time, rate, pass_times(config_.begin_time),
                         reader_->get_status() == vlink::BagReader::kPlaying);
  }

  bool jump_and_wait(int64_t position, double rate, int times, bool playing) {
    if (!stop_until_idle(*reader_)) {
      set_error("Timed out waiting for BagReader read task to stop before jump");

      return false;
    }

    return jump_from_idle_and_wait(position, rate, times, playing);
  }

  bool jump_from_idle_and_wait(int64_t position, double rate, int times, bool playing) {
    ++passes_;
    config_.begin_time = position;
    config_.rate = rate;
    config_.times = times;
    config_.auto_pause = !playing;
    config_.auto_quit = false;
    reset_frame_cursor();
    reader_->play(config_);
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);

    while (true) {
      const auto state = reader_->get_status();
      const bool ready =
          playing ? state == vlink::BagReader::kPlaying || finished_.load() : state == vlink::BagReader::kPaused;
      if (ready && !reader_->is_jumping() && reader_->get_timestamp() >= std::max<int64_t>(0, position - 1)) {
        if (playing) {
          paused_position_.reset();
        } else {
          paused_position_ = position;
        }

        return true;
      }

      if (std::chrono::steady_clock::now() >= deadline) {
        set_error("Timed out waiting for BagReader jump acknowledgement");

        return false;
      }

      std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
  }

  bool close() {
    std::scoped_lock lock(control_);
    clear_error();

    if (!cleanup()) {
      set_error("Playback cleanup failed");

      return false;
    }

    return true;
  }

  std::string error() {
    std::scoped_lock lock(error_mutex_);

    return error_;
  }

  DisplayClock display_clock_locked(int64_t watermark, int64_t last_publish) const {
    if (vehicle_mode_) {
      const auto position = accepting_
                                ? std::max<int64_t>(0, static_cast<int64_t>(vlink::ElapsedTimer::get_cpu_timestamp()) -
                                                           vehicle_started_ms_.load())
                                : std::max<int64_t>(0, watermark);

      const auto observed = std::max(watermark, filtered_watermark_.load());
      const auto display = accepting_ && observed >= 0 ? std::min(position - 250, observed) : position - 250;

      return {.published_watermark_ms = position, .display_position_ms = std::max<int64_t>(0, display)};
    }

    if (step_position_ >= 0 && reader_ && reader_->get_status() == vlink::BagReader::kPaused) {
      return {.published_watermark_ms = watermark, .display_position_ms = step_position_.load()};
    }

    const bool advancing = reader_ && reader_->get_status() == vlink::BagReader::kPlaying && !finished_;
    const bool draining = static_cast<int64_t>(vlink::ElapsedTimer::get_cpu_timestamp()) - last_publish < 500;
    const auto observed = std::max(watermark, filtered_watermark_.load());
    const int64_t anchor = paused_position_.has_value() ? *paused_position_ : std::max<int64_t>(0, config_.begin_time);

    if (observed < 0) {
      return {.published_watermark_ms = watermark, .display_position_ms = std::max<int64_t>(0, anchor)};
    }

    const auto raw_display = advancing || draining ? observed - 250 : observed;
    const auto display = std::max(anchor, raw_display);

    return {.published_watermark_ms = watermark, .display_position_ms = std::max<int64_t>(0, display)};
  }

  DisplayClock display_clock() {
    std::scoped_lock lock(control_);
    int64_t watermark{0};
    int64_t last_publish{0};

    {
      std::scoped_lock qlock(queue_mutex_);
      watermark = published_watermark_.load();
      last_publish = last_publish_ms_.load();
    }

    return display_clock_locked(watermark, last_publish);
  }

  PlaybackStatus status(bool monitor = false) {
    std::vector<std::pair<std::string, std::variant<bool, int64_t, uint64_t, double, std::string>>> values;
    std::vector<std::vector<std::pair<std::string, std::variant<bool, int64_t, uint64_t, double, std::string>>>> topics;
    std::vector<std::vector<std::pair<std::string, std::variant<bool, int64_t, uint64_t, double, std::string>>>> infos;
    std::optional<PlaybackMonitor> observed;
    std::shared_ptr<const nlohmann::json> topic_metadata;

    {
      std::scoped_lock lock(control_);

      uint64_t generation{0};
      int64_t watermark{0};
      int64_t last_publish{0};

      {
        std::scoped_lock qlock(queue_mutex_);
        generation = generation_.load();
        watermark = published_watermark_.load();
        last_publish = last_publish_ms_.load();
      }

      const bool running = server_ && server_->is_running() && !server_->is_ready_to_quit();

      status_value(values, "proxy_mode", observer_mode_.load());
      status_value(values, "connected", running);

      if (monitor && server_) {
        observed.emplace();
        observed->config = server_config_;
        const auto hostname = vlink::Utils::get_host_name();
        const auto machine_id = vlink::Utils::get_machine_id();

        if (!hostname.empty()) {
          observed->hostnames.emplace(hostname);
        }

        if (!machine_id.empty()) {
          observed->machineids.emplace(machine_id);
        }

        status_value(values, "proxy_cpu", vlink::Utils::get_cpu_usage());
        status_value(values, "proxy_memory", vlink::Utils::get_memory_usage());

        if (sys_time_.load() > 0) {
          status_value(values, "proxy_sys_time", sys_time_.load());
          status_value(values, "proxy_boot_time", boot_time_.load());
        }

        status_value(values, "proxy_hostname", hostname);
        status_value(values, "proxy_machine_id", machine_id);
        status_value(values, "proxy_version", std::string(VLINK_VERSION));
      }

      status_value(values, "server_running", running);
      status_value(values, "source_mode", std::string(vehicle_mode_ ? "vehicle" : "recording"));
      status_value(values, "observing", vehicle_mode_ && accepting_);
      status_value(values, "loaded", static_cast<bool>(reader_) || (vehicle_mode_ && accepting_));
      status_value(values, "path", path_);
      status_value(values, "native_mode", native_mode_);
      status_value(values, "generation", generation);
      status_value(values, "rate", config_.rate);
      status_value(values, "loop", loop_.load());

      status_value(values, "published", published_.load());
      status_value(values, "published_bytes", published_bytes_.load());
      status_value(values, "failed", failed_.load());
      status_value(values, "skipped", skipped_.load());
      status_value(values, "received", received_.load());
      status_value(values, "received_bytes", received_bytes_.load());
      status_value(values, "transport_received", transport_received_.load());
      status_value(values, "queue_dropped", dropped_.load());
      status_value(values, "queue_dropped_bytes", dropped_bytes_.load());

      status_value(values, "identity_rejected_count", identity_rejected_.load());
      status_value(values, "identity_rejected_bytes", identity_rejected_bytes_.load());
      status_value(values, "identity_missing_pending_count", identity_missing_pending_.load());
      status_value(values, "identity_hash_mismatch_count", identity_hash_mismatch_.load());
      status_value(values, "identity_old_generation_count", identity_old_generation_.load());

      status_value(values, "finished", finished_.load());
      status_value(values, "reader_status", reader_ ? static_cast<int>(reader_->get_status()) : 0);
      if (reader_) {
        status_value(values, "at_first_frame", at_first_frame_);
      }
      status_value(values, "reader_timestamp_ms", reader_ ? reader_->get_timestamp() : 0);

      int64_t position = 0;

      if (reader_) {
        position = finished_ ? reader_->get_info().total_duration : control_position();
      }

      const auto clock = display_clock_locked(watermark, last_publish);

      status_value(values, "position_ms", vehicle_mode_ ? clock.display_position_ms : position);

      status_value(values, "published_watermark_ms", clock.published_watermark_ms);
      status_value(values, "display_position_ms", clock.display_position_ms);
      status_value(values, "real_timestamp_ms", reader_ ? reader_->get_real_timestamp() : 0);
      status_value(values, "jumping", reader_ && reader_->is_jumping());
      status_value(values, "split_index", reader_ ? reader_->get_split_index() : 0);
      status_value(values, "duration_ms", reader_ ? reader_->get_info().total_duration : 0);
      status_value(values, "blank_duration_ms", reader_ ? reader_->get_info().blank_duration : 0);
      status_value(values, "start_timestamp_ms", reader_ ? reader_->get_info().start_timestamp : 0);
      status_value(values, "timezone_minutes", reader_ ? reader_->get_info().timezone : 0);

      bool ready = running;

      for (auto& pub : pubs_) {
        ready = ready && pub.second->has_subscribers();
      }

      status_value(values, "ready_to_publish", ready && !pubs_.empty());

      if (reader_) {
        if (!topic_metadata_) {
          auto metadata = nlohmann::json::array();

          for (const auto& meta : reader_->get_info().url_metas) {
            nlohmann::json topic{
                {"url", meta.url},
                {"ser_type", meta.ser_type},
                {"url_type", meta.url_type},
                {"count", meta.count},
                {"publishable", pubs_.contains(meta.url)},
            };

            if (pubs_.contains(meta.url)) {
              topic["native_url"] = pubs_.at(meta.url)->get_url();
            }

            metadata.push_back(std::move(topic));
          }

          topic_metadata_ = std::make_shared<const nlohmann::json>(std::move(metadata));
        }

        topic_metadata = topic_metadata_;

        struct TopicLedgerSnapshot final {
          std::string url;
          uint64_t pending{0};
          bool complete{false};
          uint64_t dropped{0};
          uint64_t dropped_bytes{0};
          uint64_t rejected{0};
          uint64_t retired{0};
          uint64_t failed{0};
          uint64_t unknown{0};
        };
        const auto& url_metas = reader_->get_info().url_metas;
        std::vector<TopicLedgerSnapshot> ledger_rows;
        ledger_rows.reserve(url_metas.size());
        {
          // Snapshot compact numeric counters under ONE short queue_mutex_ acquisition, then format unlocked!
          std::scoped_lock qlock(queue_mutex_);
          for (const auto& meta : url_metas) {
            const auto loss = sent_.loss_counts(meta.url, generation);
            ledger_rows.push_back(TopicLedgerSnapshot{
                .url = meta.url,
                .pending = sent_.pending_count(meta.url, generation),
                .complete = loss.has_value(),
                .dropped = loss ? loss->dropped : 0,
                .dropped_bytes = loss ? loss->dropped_bytes : 0,
                .rejected = loss ? loss->rejected : 0,
                .retired = loss ? loss->retired : 0,
                .failed = loss ? loss->failed : 0,
                .unknown = loss ? loss->unknown : 0,
            });
          }
        }
        topics.reserve(ledger_rows.size());
        for (auto& snap : ledger_rows) {
          std::vector<std::pair<std::string, std::variant<bool, int64_t, uint64_t, double, std::string>>> t;
          t.reserve(14);
          status_value(t, "url", std::move(snap.url));
          status_value(t, "unobserved_published_count", snap.pending);
          status_value(t, "receive_loss_complete", snap.complete);
          status_value(t, "receive_loss_generation", generation);
          status_value(t, "receive_gap_count", snap.dropped);
          status_value(t, "receive_gap_bytes", snap.dropped_bytes);
          status_value(t, "receive_identity_rejected_count", snap.rejected);
          status_value(t, "receive_pending_retired_count", snap.retired);
          status_value(t, "receive_failed_publish_count", snap.failed);
          status_value(t, "receive_unknown_count", snap.unknown);
          topics.push_back(std::move(t));
        }
      }

      {
        std::scoped_lock ilock(info_mutex_);

        if (vehicle_mode_) {
          if (!topic_metadata_ || topic_metadata_revision_ != infos_metadata_revision_) {
            auto metadata = nlohmann::json::array();

            for (const auto& info : infos_) {
              if (metadata.size() >= 512) {
                break;
              }

              metadata.push_back({
                  {"url", info.url},
                  {"ser_type", info.ser},
                  {"roles", implementation_roles(vehicle_roles(info))},
                  {"count", 0},
                  {"publishable", false},
              });
            }

            topic_metadata_ = std::make_shared<const nlohmann::json>(std::move(metadata));
            topic_metadata_revision_ = infos_metadata_revision_;
          }

          topic_metadata = topic_metadata_;

          for (const auto& info : *topic_metadata) {
            topics.push_back({{"url", info.at("url").get<std::string>()}});
          }
        }

        if (observed) {
          observed->topics = infos_;
        } else {
          for (auto& info : infos_) {
            std::vector<std::pair<std::string, std::variant<bool, int64_t, uint64_t, double, std::string>>> i;

            status_value(i, "url", info.url);
            status_value(i, "type", info.type);
            status_value(i, "ser", info.ser);
            status_value(i, "status", static_cast<int>(info.status));

            infos.push_back(std::move(i));
          }
        }
      }

      std::scoped_lock qlock(queue_mutex_);
      status_value(values, "max_message_bytes", message_limit_.load());
      status_value(values, "filtered_watermark_ms", filtered_watermark_.load());
      status_value(values, "filtered_messages", filtered_messages_);
      status_value(values, "filtered_bytes", filtered_bytes_);
      status_value(values, "last_filtered_url", last_filtered_url_);
      status_value(values, "last_filtered_bytes", last_filtered_bytes_);

      for (auto* rows : {&topics, &infos}) {
        for (auto& row : *rows) {
          const auto field = std::ranges::find_if(row, [](const auto& v) { return v.first == "url"; });

          if (field == row.end()) {
            continue;
          }

          const auto* url = std::get_if<std::string>(&field->second);

          if (!url) {
            continue;
          }

          const auto found = filtered_topics_.find(*url);
          status_value(row, "filtered_messages", found == filtered_topics_.end() ? uint64_t{0} : found->second.first);
          status_value(row, "filtered_bytes", found == filtered_topics_.end() ? uint64_t{0} : found->second.second);
        }
      }

      status_value(values, "queue_bytes", queue_bytes_);
      status_value(values, "queue_items", queue_.size());
      status_value(values, "pending_retired_count", sent_.retired_count());

      uint64_t unobserved = 0;
      uint64_t fault_unobserved = 0;

      for (const auto& pub : pubs_) {
        const auto pending = sent_.pending_count(pub.first, generation);
        unobserved += pending;

        if (cache_ && cache_->is_fault(pub.first)) {
          fault_unobserved += pending;
        }
      }

      status_value(values, "unobserved_published_count", unobserved);

      if (cache_) {
        status_value(values, "fault_unobserved_published_count", fault_unobserved);
      }
    }

    return {
        .values = std::move(values),
        .topics = std::move(topics),
        .observed_topics = std::move(infos),
        .monitor = std::move(observed),
        .topic_metadata = std::move(topic_metadata),
    };
  }

  std::vector<ObservedFrame> drain(size_t max_items) {
    std::vector<ObservedFrame> frames;

    std::scoped_lock lock(queue_mutex_);

    while (!queue_.empty() && frames.size() < max_items) {
      queue_bytes_ -= queue_.front().data.size();
      frames.push_back(std::move(queue_.front()));
      queue_.pop_front();
    }

    return frames;
  }

  bool set_packet_limit(uint64_t bytes, bool reset) {
    std::scoped_lock lock(control_);
    clear_error();

    if (bytes > 1024ULL * 1024 * 1024) {
      set_error("Maximum message bytes must be between 0 and 1073741824");

      return false;
    }

    if (message_limit_ == bytes) {
      return true;
    }

    if (preview_) {
      if (!preview_->close()) {
        set_error("Cannot stop recording preview to change packet limit");

        return false;
      }

      preview_.reset();
    }

    if (!reset || (!reader_ && !vehicle_mode_)) {
      message_limit_ = bytes;

      return true;
    }

    const bool playing = reader_ && reader_->get_status() == vlink::BagReader::kPlaying;
    const bool stopped = reader_ ? reader_->get_status() == vlink::BagReader::kStopped : !accepting_.load();
    const auto position = reader_ ? control_position() : int64_t{0};

    if (reader_ && !stop_until_idle(*reader_)) {
      set_error("Timed out stopping reader to change packet limit");

      return false;
    }

    accepting_ = false;
    message_limit_ = bytes;

    if (!barrier(!vehicle_mode_ || !stopped, !stopped)) {
      return false;
    }

    if (!reader_) {
      return true;
    }

    if (stopped) {
      return true;
    }

    if (!wait_ready(false)) {
      return false;
    }

    return jump_from_idle_and_wait(position, config_.rate, config_.times, playing);
  }

  bool filter_message(const std::string& url, size_t bytes) {
    const auto limit = message_limit_.load();

    if (!limit || bytes <= limit) {
      return false;
    }

    uint64_t generation{0};
    {
      std::scoped_lock lock(queue_mutex_);
      ++filtered_messages_;
      filtered_bytes_ += bytes;

      if (filtered_topics_.size() < 512 || filtered_topics_.contains(url)) {
        auto& counters = filtered_topics_[url];
        ++counters.first;
        counters.second += bytes;
      }

      last_filtered_url_ = url;
      last_filtered_bytes_ = bytes;
      generation = generation_;
    }

    videos_->gap(url, generation);

    return true;
  }

  bool enable_cache(std::vector<TopicSpec> specs, size_t max_bytes, double window_seconds) {
    std::scoped_lock lock(control_, queue_mutex_);
    clear_error();

    if (!check()) {
      return false;
    }

    if (!std::isfinite(window_seconds) || window_seconds < 1e-9 || window_seconds > 86400 || !max_bytes ||
        max_bytes > std::numeric_limits<size_t>::max() / 2) {
      set_error("Invalid receive cache bounds");

      return false;
    }

    auto cache = std::make_shared<ReceiveCache>(std::move(specs), max_bytes, static_cast<int64_t>(window_seconds * 1e9),
                                                20000, 80, cache_ ? cache_->allocation_counter() : nullptr);
    cache->reset(generation_);
    cache_ = std::move(cache);

    queue_.clear();
    queue_bytes_ = 0;

    return true;
  }

  std::shared_ptr<CacheSnapshot> receive_snapshot(int64_t revision = -1, int64_t generation = -1, bool force = false) {
    std::shared_ptr<ReceiveCache> cache;

    {
      std::scoped_lock lock(queue_mutex_);
      cache = cache_;
    }

    if (!cache) {
      return nullptr;
    }

    return cache->snapshot(revision, generation, force);
  }

  std::shared_ptr<CacheSnapshot> recording_preview(const std::vector<std::string>& urls, uint64_t cursor,
                                                   int64_t revision, bool& has_more) {
    has_more = false;
    std::shared_ptr<RecordingPreview> preview;

    {
      std::scoped_lock lock(control_);
      clear_error();

      if (!check() || !reader_ || path_.empty()) {
        if (!has_error()) {
          set_error("No recording is available for preview");
        }

        return nullptr;
      }

      auto selection = urls;
      std::ranges::sort(selection);
      selection.erase(std::ranges::unique(selection).begin(), selection.end());

      if (selection.empty() || selection.size() > 512) {
        set_error("Invalid recording preview topic selection");

        return nullptr;
      }

      for (const auto& url : selection) {
        const auto& topics = reader_->get_info().url_metas;
        const auto found = std::ranges::find_if(
            topics, [&url](const auto& topic) { return topic.url == url && topic.url_type != "Method"; });

        if (found == topics.end() || found->ser_type.find("CameraFrame") != std::string::npos ||
            found->ser_type.find("PointCloud") != std::string::npos) {
          set_error("Recording preview requires known small-message topics");

          return nullptr;
        }
      }

      if (!preview_ || preview_->kUrls != selection || (cursor == 0 && revision < 0 && preview_->needs_restart())) {
        if (cursor != 0 || revision >= 0) {
          set_error("Recording preview selection or cursor is no longer available");

          return nullptr;
        }

        if (preview_ && !preview_->close()) {
          set_error("Recording preview shutdown was not confirmed");

          return nullptr;
        }

        preview_ = std::make_shared<RecordingPreview>(path_, selection, ++preview_revision_, message_limit_.load());
      }

      if (revision >= 0 && std::cmp_not_equal(revision, preview_->kRevision)) {
        set_error("Recording preview revision is no longer available");

        return nullptr;
      }

      preview = preview_;
    }

    std::string failure;
    auto page = preview->page(cursor, has_more, failure);

    if (!page) {
      std::scoped_lock lock(control_);
      set_error(failure);
    }

    return page;
  }

  std::string video_subscribe(const std::string& url, unsigned width, const std::string& format, bool compressed) {
    std::scoped_lock control(control_);
    clear_error();

    if (!check()) {
      return {};
    }

    std::scoped_lock lock(queue_mutex_);

    if (!cache_) {
      set_error("Native receive cache is not enabled");

      return {};
    }

    std::vector<std::shared_ptr<const ReceivedFrame>> warm;

    if (!cache_->warm_frames(url, warm)) {
      set_error("Video URL is not a received camera topic");

      return {};
    }

    auto token = videos_->subscribe(url, width, format, generation_, warm, compressed);

    if (token.empty()) {
      set_error(videos_->error());
    } else if (finished_) {
      videos_->finish();
    }

    return token;
  }

  VideoPacket video_frame(const std::string& token, int64_t after, int64_t through_ms) {
    std::shared_ptr<const DecodedVideoFrame> frame;
    uint64_t revision = 0;

    {
      frame = videos_->frame(token, after, through_ms);

      if (frame) {
        std::shared_ptr<ReceiveCache> cache;

        {
          std::scoped_lock lock(queue_mutex_);
          cache = cache_;
        }

        if (cache && frame->generation == generation_) {
          auto snapshot = cache->frame_snapshot(frame->url, frame->source_sequence, frame->position_ms * 1000000,
                                                frame->generation);

          if (snapshot) {
            revision = snapshot->revision;
          }
        }
      }
    }

    const auto failure = frame ? std::string{} : videos_->status(token).error;

    return {.frame = std::move(frame), .revision = revision, .error = failure};
  }

  void video_unsubscribe(const std::string& token) { videos_->unsubscribe(token); }

  VideoStatus video_status(const std::string& token) { return videos_->status(token); }

  void video_flush() { videos_->finish(); }

  void set_published_urls(std::vector<std::string> urls) {
    std::ranges::sort(urls);
    std::scoped_lock lock(info_mutex_);

    if (urls != published_urls_) {
      published_urls_ = std::move(urls);
      ++infos_metadata_revision_;
    }
  }

 private:
  uint32_t vehicle_roles(const vlink::ProxyAPI::Info& info) const {
    if VUNLIKELY (info.process_list.empty()) {
      return info.type;
    }

    const bool published = std::ranges::binary_search(published_urls_, info.url);
    uint32_t type = 0;

    for (const auto& process : info.process_list) {
      const bool own = process.pid == kPid && process.host == kHostName;

      if (own) {
        type |= published ? 0U : process.type & kPublishingRoles;
      } else {
        type |= process.type;
      }
    }

    return type;
  }

  void set_error(const std::string& error) {
    std::scoped_lock lock(error_mutex_);
    error_ = error;
  }

  void clear_error() {
    std::scoped_lock lock(error_mutex_);
    error_.clear();
  }

  bool has_error() const {
    std::scoped_lock lock(error_mutex_);

    return !error_.empty();
  }

  bool check() {
    if (!server_ || !server_->is_running() || server_->is_ready_to_quit()) {
      set_error("Playback service is closed");

      return false;
    }

    return true;
  }

  bool require_reader() {
    if (!check()) {
      return false;
    }

    if (!reader_) {
      set_error("No bag loaded");

      return false;
    }

    return true;
  }

  int64_t control_position() const {
    if (reader_->get_status() == vlink::BagReader::kPaused) {
      const auto stepped = step_position_.load();
      if (stepped >= 0) {
        return stepped;
      }
      if (paused_position_) {
        return *paused_position_;
      }
    }

    return reader_->get_timestamp();
  }

  int64_t data_position(int64_t position) const {
    return config_.skip_blank ? std::max(position, reader_->get_info().blank_duration) : position;
  }

  int pass_times(int64_t begin) const { return loop_ && begin <= data_position(0) ? vlink::BagReader::kInfinite : 1; }

  void restart_loop(uint64_t pass) {
    std::unique_lock lock(control_, std::try_to_lock);

    if VUNLIKELY (!lock.owns_lock() || (reader_ && reader_->is_busy())) {
      if (pass == passes_) {
        vlink::Timer::call_once(server_.get(), 5, [this, pass] { restart_loop(pass); });
      }

      return;
    }

    if VUNLIKELY (!reader_ || pass != passes_ || config_.times == vlink::BagReader::kInfinite) {
      return;
    }

    if VUNLIKELY (!loop_) {
      finished_ = true;
      videos_->finish();

      return;
    }

    config_.begin_time = data_position(0);
    config_.times = vlink::BagReader::kInfinite;
    config_.auto_pause = false;
    paused_position_.reset();
    ++passes_;
    reader_->play(config_);
  }

  bool validate(double rate, int64_t position) {
    if (!std::isfinite(rate) || rate < 0.1 || rate > 8 || position < 0 ||
        position > reader_->get_info().total_duration) {
      set_error("Invalid playback rate or position");

      return false;
    }

    return true;
  }

  void register_observer() {
    server_->register_info_callback([this](const std::vector<vlink::ProxyAPI::Info>& infos) {
      std::scoped_lock lock(info_mutex_);

      if (infos_.size() != infos.size() ||
          !std::equal(infos_.begin(), infos_.end(), infos.begin(), [](const auto& left, const auto& right) {
            return left.url == right.url && left.ser == right.ser && left.type == right.type &&
                   std::equal(left.process_list.begin(), left.process_list.end(), right.process_list.begin(),
                              right.process_list.end(), [](const auto& before, const auto& after) {
                                return before.type == after.type && before.pid == after.pid &&
                                       before.host == after.host;
                              });
          })) {
        ++infos_metadata_revision_;
      }

      infos_ = infos;
      observer_changed_.notify_all();
    });

    server_->register_data_callback([this](const vlink::ProxyAPI::Data& d) {
      const auto epoch = observer_epoch_.load();

      receive(d, epoch);
    });

    server_->register_time_callback([this](uint64_t sys_time, uint64_t boot_time) {
      sys_time_ = sys_time;
      boot_time_ = boot_time;
    });
  }

  bool apply_observer_control(const vlink::ProxyAPI::Control& control) {
    if (!server_ || !server_->send_control(control)) {
      set_error("ProxyServer observation control rejected");

      return false;
    }

    auto completed = std::make_shared<std::atomic<bool>>(false);

    if (!server_->post_task([this, completed, mode = control.mode] {
          std::scoped_lock lock(info_mutex_);
          observer_mode_ = static_cast<int64_t>(mode);
          completed->store(true);
          observer_changed_.notify_all();
        })) {
      set_error("ProxyServer observation barrier rejected");

      return false;
    }

    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(8);
    std::unique_lock lock(info_mutex_);

    while (!completed->load()) {
      if (observer_changed_.wait_until(lock, deadline) == std::cv_status::timeout && !completed->load()) {
        set_error("ProxyServer observation barrier timed out");

        return false;
      }
    }

    return true;
  }

  bool start_observer() {
    if (!check()) {
      return false;
    }

    ++observer_epoch_;

    return true;
  }

  bool stop_observer() {
    observer_prepared_ = false;
    accepting_ = false;

    if (!server_ || !server_->is_running()) {
      return true;
    }

    vlink::ProxyAPI::Control control;
    control.mode = vlink::ProxyAPI::kOffline;

    if (!apply_observer_control(control)) {
      return false;
    }

    ++observer_epoch_;

    return true;
  }

  bool advertise() {
    if (!pubs_.empty()) {
      return true;
    }

    try {
      for (const auto& meta : reader_->get_info().url_metas) {
        if (meta.url_type == "Method" || (!config_.filter_urls.empty() && !config_.filter_urls.contains(meta.url))) {
          continue;
        }

        if (vlink::Helpers::has_startwith(meta.url, "shm://")) {
          if (!proxy_config_.use_iox) {
            set_error("Bag uses SHM; enable IOX in the proxy configuration");
            pubs_.clear();

            return false;
          }

          init_shm_runtime();
        }

        auto pub = std::make_shared<vlink::Publisher<vlink::Bytes>>(meta.url, vlink::InitType::kWithoutInit);

        if (meta.url_type == "Field") {
          pub->mark_as_setter();
        }

        if (native_mode_) {
          pub->set_property("dds.ip", native_ip_);
          pub->set_property("dds.peer", "");
          pub->set_property("dds.tcp", "0");
          pub->set_property("discovery.native", "1");
        }

        pub->set_ser_type(meta.ser_type, meta.schema_type);
        pub->init();

        {
          std::scoped_lock lock(queue_mutex_);
          original_urls_[pub->get_url()] = meta.url;
          sent_.register_url(meta.url);
        }

        pubs_.emplace(meta.url, std::move(pub));
      }
    } catch (const std::exception& failure) {
      set_error(failure.what());
      pubs_.clear();

      return false;
    }

    return true;
  }

  bool configure_observer() {
    vlink::ProxyAPI::Control c;

    c.mode = vehicle_mode_ ? vlink::ProxyAPI::kObserveAll : vlink::ProxyAPI::kObserveOne;

    for (const auto& entry : pubs_) {
      c.url_meta_list.push_back({
          .url = entry.second->get_url(),
          .ser = reader_->get_ser_type(entry.first),
          .schema = reader_->get_schema_type(entry.first),
          .type = vlink::kSubscriber,
      });
    }

    return apply_observer_control(c);
  }

  bool observer_ready_now() {
    if (pubs_.empty() || !server_ || !server_->is_running() || server_->is_ready_to_quit()) {
      return false;
    }

    if (observer_mode_.load() != static_cast<int64_t>(vlink::ProxyAPI::kObserveOne)) {
      return false;
    }

    std::scoped_lock lock(info_mutex_);
    if (infos_.size() < pubs_.size()) {
      return false;
    }

    std::unordered_set<std::string_view> observed_urls;
    observed_urls.reserve(infos_.size());

    for (const auto& info : infos_) {
      observed_urls.emplace(info.url);
    }

    return std::ranges::all_of(pubs_, [&observed_urls](const auto& pub) {
      return pub.second->has_subscribers() && observed_urls.contains(pub.second->get_url());
    });
  }

  bool drain_observer() {
    if (!server_ || !server_->is_running() || server_->is_ready_to_quit()) {
      set_error("ProxyServer is unavailable during seek drain");

      return false;
    }

    auto completed = std::make_shared<std::atomic<bool>>(false);

    if (!server_->post_task([this, completed] {
          {
            std::scoped_lock lock(info_mutex_);
            completed->store(true);
          }

          observer_changed_.notify_all();
        })) {
      set_error("ProxyServer seek drain rejected");

      return false;
    }

    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
    std::unique_lock lock(info_mutex_);

    while (!completed->load()) {
      if (observer_changed_.wait_until(lock, deadline) == std::cv_status::timeout && !completed->load()) {
        set_error("ProxyServer seek drain timed out");

        return false;
      }
    }

    return true;
  }

  bool wait_ready(bool initial_settle = true) {
    if (pubs_.empty()) {
      set_error("Bag contains no selected publishable topics");

      return false;
    }

    auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(8);

    std::unique_lock lock(info_mutex_);

    std::unordered_set<std::string_view> observed_urls;
    do {
      bool ready = server_ && server_->is_running() && !server_->is_ready_to_quit();

      if (ready) {
        observed_urls.clear();
        observed_urls.reserve(infos_.size());
        for (const auto& info : infos_) {
          observed_urls.emplace(info.url);
        }

        for (auto& pub : pubs_) {
          if (!pub.second->has_subscribers() || !observed_urls.contains(pub.second->get_url())) {
            ready = false;
            break;
          }
        }
      }

      if (ready) {
        lock.unlock();

        if (initial_settle) {
          std::this_thread::sleep_for(std::chrono::milliseconds(250));
        }

        return true;
      }

      observer_changed_.wait_until(
          lock, std::min(deadline, std::chrono::steady_clock::now() + std::chrono::milliseconds(10)));
    } while (std::chrono::steady_clock::now() < deadline);

    set_error("Timed out waiting for ProxyServer observation subscriptions");

    return false;
  }

  bool barrier(bool rotate = false, bool resume = true) {
    observer_prepared_ = false;
    accepting_ = false;

    std::deque<ObservedFrame> detached_queue;
    std::shared_ptr<ReceiveCache> cache_to_reset;
    uint64_t next_gen = 0;

    {
      std::scoped_lock lock(queue_mutex_);
      next_gen = ++generation_;
      filtered_messages_ = filtered_bytes_ = last_filtered_bytes_ = 0;
      filtered_topics_.clear();
      last_filtered_url_.clear();
      std::swap(queue_, detached_queue);
      queue_bytes_ = 0;

      cache_to_reset = cache_;

      sent_.clear_pending();
      previous_position_ = -1;
      published_watermark_ = -1;
      filtered_watermark_ = -1;
      last_publish_ms_ = 0;
    }

    // Reset cache and videos outside queue_mutex_ (and let detached_queue deallocate unlocked)
    if (cache_to_reset) {
      cache_to_reset->reset(next_gen);
    }
    videos_->reset(next_gen);
    detached_queue.clear();

    if (rotate) {
      if (!stop_observer()) {
        return false;
      }

      {
        std::scoped_lock lock(info_mutex_);
        infos_.clear();
        ++infos_metadata_revision_;
      }

      if (!start_observer() || !configure_observer()) {
        return false;
      }
    }

    accepting_ = resume;

    return true;
  }

  void output(int64_t timestamp, const std::string& url, vlink::ActionType action, const vlink::Bytes& bytes) {
    if (!accepting_) {
      ++skipped_;

      return;
    }

    auto pub = pubs_.find(url);

    if (pub == pubs_.end() || action == vlink::ActionType::kClientRequest ||
        action == vlink::ActionType::kClientResponse || action == vlink::ActionType::kServerRequest ||
        action == vlink::ActionType::kServerResponse) {
      ++skipped_;

      return;
    }

    int64_t position = timestamp / 1000;
    uint64_t token{0};
    uint64_t publication_generation{0};
    bool looped = false;

    {
      std::scoped_lock lock(queue_mutex_);
      looped = previous_position_ >= 0 && position < previous_position_;
    }

    if (looped) {
      const bool loop_ready = observer_ready_now() ? (barrier(false, false) && drain_observer())
                                                   : (barrier(true) && wait_ready(false));

      if (!loop_ready) {
        accepting_ = false;
        ++failed_;

        return;
      }
    }

    {
      std::scoped_lock lock(queue_mutex_);
      previous_position_ = position;
    }

    if (filter_message(url, bytes.size())) {
      filtered_watermark_ = position;

      return;
    }

    const auto hash = digest(bytes);

    {
      std::scoped_lock lock(queue_mutex_);

      publication_generation = generation_.load();
      token = sent_.append(url, hash, bytes.size(), position, publication_generation);
    }

    bool success = false;
    observer_prepared_ = false;

    success = pub->second->publish(bytes, action == vlink::ActionType::kGet || action == vlink::ActionType::kSet);

    if VLIKELY (success) {
      ++published_;
      published_bytes_ += bytes.size();
      published_watermark_ = position;
      last_publish_ms_ = static_cast<int64_t>(vlink::ElapsedTimer::get_cpu_timestamp());
    } else {
      ++failed_;
    }

    if (!success) {
      std::scoped_lock lock(queue_mutex_);

      sent_.cancel(url, token);

      if (publication_generation == generation_) {
        sent_.record_failed(url, publication_generation);
      }
    }
  }

  void receive(const vlink::ProxyAPI::Data& d, uint64_t epoch) {
    ++transport_received_;

    if VUNLIKELY (!accepting_ || epoch != observer_epoch_) {
      return;
    }

    const bool vehicle = vehicle_mode_.load();

    if (vehicle && filter_message(d.url, d.raw.size())) {
      filtered_watermark_ = std::max<int64_t>(
          0, static_cast<int64_t>(vlink::ElapsedTimer::get_cpu_timestamp()) - vehicle_started_ms_.load());

      return;
    }

    const uint64_t hash = vehicle ? 0 : digest(d.raw);

    std::unique_lock lock(queue_mutex_);

    if VUNLIKELY (!accepting_ || epoch != observer_epoch_) {
      return;
    }

    std::string url = d.url;
    auto original = original_urls_.find(url);

    if (original != original_urls_.end()) {
      url = original->second;
    }

    IdentityMatch matched;

    if (vehicle) {
      matched.result = IdentityResult::kMatched;
      matched.identity.position = std::max<int64_t>(
          0, static_cast<int64_t>(vlink::ElapsedTimer::get_cpu_timestamp()) - vehicle_started_ms_.load());
      matched.identity.generation = generation_.load();
      published_watermark_ = matched.identity.position;
    } else {
      matched = sent_.take(url, hash, d.raw.size(), generation_.load());
    }

    if (matched.result == IdentityResult::kUnknownUrl) {
      return;
    }

    if (matched.result != IdentityResult::kMatched) {
      ++identity_rejected_;
      identity_rejected_bytes_ += d.raw.size();
      sent_.record_rejection(url, generation_);

      if (matched.result == IdentityResult::kMissingPending) {
        ++identity_missing_pending_;
      } else {
        ++identity_hash_mismatch_;
      }

      return;
    }

    if (matched.ambiguous_generation) {
      sent_.record_unknown(url, generation_);
    }

    ObservedFrame frame{
        .url = url,
        .ser = d.ser,
        .data = {},
        .timestamp = d.timestamp,
        .seq = d.seq,
        .position = matched.identity.position,
        .generation = matched.identity.generation,
        .exact = false,
    };

    ++received_;
    received_bytes_ += d.raw.size();

    if VUNLIKELY (frame.generation != generation_) {
      ++identity_rejected_;
      identity_rejected_bytes_ += d.raw.size();
      ++identity_old_generation_;

      return;
    }

    if VUNLIKELY (d.raw.size() > max_bytes_) {
      ++dropped_;
      dropped_bytes_ += d.raw.size();
      sent_.record_drop(frame.url, frame.generation, d.raw.size());

      lock.unlock();
      videos_->gap(frame.url, frame.generation);

      return;
    }

    auto cache = cache_;

    if (vehicle && cache && !configure_vehicle_topic(d, frame, cache)) {
      ++dropped_;
      dropped_bytes_ += d.raw.size();

      return;
    }

    lock.unlock();
    frame.data.assign(reinterpret_cast<const char*>(d.raw.data()), d.raw.size());
    lock.lock();

    if VUNLIKELY (!accepting_ || epoch != observer_epoch_) {
      return;
    }

    if VUNLIKELY (frame.generation != generation_) {
      ++identity_rejected_;
      identity_rejected_bytes_ += d.raw.size();
      ++identity_old_generation_;

      return;
    }

    if VUNLIKELY (cache != cache_) {
      return;
    }

    if (cache) {
      const bool fault = !vehicle && cache->is_fault(frame.url);

      std::string fault_payload;

      if (fault) {
        fault_payload = frame.data;
      }

      lock.unlock();

      bool stored = false;
      std::shared_ptr<const ReceivedFrame> observed;

      const bool had_payload = !frame.data.empty();
      auto payload = receive_payload(std::move(frame.data));

      if (!had_payload || !payload.empty()) {
        stored = cache->add(frame.url, std::move(payload), frame.position * 1000000, frame.generation, &observed);
      }

      lock.lock();

      if VUNLIKELY (!accepting_ || epoch != observer_epoch_ || frame.generation != generation_ || cache != cache_) {
        return;
      }

      lock.unlock();

      if (observed) {
        videos_->enqueue(frame.url, std::move(observed), frame.generation);
      } else if (!stored) {
        videos_->gap(frame.url, frame.generation);
      }

      if (stored && !fault) {
        return;
      }

      lock.lock();

      if VUNLIKELY (!accepting_ || epoch != observer_epoch_ || frame.generation != generation_ || cache != cache_) {
        return;
      }

      if (!stored && frame.generation == generation_) {
        ++dropped_;
        dropped_bytes_ += d.raw.size();
        sent_.record_drop(frame.url, frame.generation, d.raw.size());
      }

      if (!fault || !stored) {
        return;
      }

      frame.data = std::move(fault_payload);
    }

    while (!queue_.empty() && (queue_.size() >= max_items_ || queue_bytes_ + frame.data.size() > max_bytes_)) {
      queue_bytes_ -= queue_.front().data.size();
      dropped_bytes_ += queue_.front().data.size();

      if (queue_.front().generation == generation_) {
        sent_.record_drop(queue_.front().url, queue_.front().generation, queue_.front().data.size());
      }

      queue_.pop_front();
      ++dropped_;
    }

    queue_bytes_ += frame.data.size();
    queue_.push_back(std::move(frame));
  }

  bool configure_vehicle_topic(const vlink::ProxyAPI::Data& d, ObservedFrame& frame,
                               std::shared_ptr<ReceiveCache>& cache) {
    const auto known = vehicle_types_.find(frame.url);

    if (known != vehicle_types_.end() && known->second == d.ser) {
      return true;
    }

    if (known != vehicle_types_.end() && known->second != d.ser) {
      auto replacement = std::make_shared<ReceiveCache>(std::vector<TopicSpec>{}, 128 * 1024 * 1024, 60000000000, 20000,
                                                        80, cache->allocation_counter());
      ++generation_;
      replacement->reset(generation_);
      cache_ = std::move(replacement);
      cache = cache_;
      frame.generation = generation_;
      videos_->reset(generation_);
      queue_.clear();
      queue_bytes_ = 0;
      vehicle_types_.clear();
    }

    const auto is_type = [&d](const std::string& suffix) {
      return d.ser.size() >= suffix.size() && d.ser.ends_with(suffix);
    };
    const bool image = is_type("CameraFrame");
    const bool cloud = is_type("PointCloud");
    std::string kind = "signal";

    if (image) {
      kind = "image";
    } else if (cloud) {
      kind = "pointcloud";
    }

    const TopicSpec spec{
        .url = frame.url,
        .kind = std::move(kind),
        .context = !image && !cloud,
        .fault = false,
        .keyframe_offset = image ? 81 : -1,
        .keyframe_value = 1,
        .keyframe_bytes = 1,
        .format_offset = image ? 80 : -1,
    };

    if (!cache->add_topic(spec)) {
      return false;
    }

    vehicle_types_.emplace(frame.url, d.ser);

    return true;
  }

  bool unload() {
    ++passes_;
    paused_position_.reset();
    observer_prepared_ = false;
    accepting_ = false;

    if (preview_) {
      if (!preview_->close()) {
        set_error("Recording preview shutdown was not confirmed");

        return false;
      }

      preview_.reset();
    }

    if (reader_) {
      reader_->stop();
      reader_->quit(true);

      if (!reader_->wait_for_quit(-1, false)) {
        set_error("BagReader shutdown was not confirmed");

        return false;
      }

      reader_.reset();
    }

    reset_frame_cursor();

    if (!stop_observer()) {
      return false;
    }

    vehicle_mode_ = false;
    vehicle_started_ms_ = 0;

    pubs_.clear();

    {
      std::scoped_lock lock(queue_mutex_);
      original_urls_.clear();
      vehicle_types_.clear();
      sent_.clear();
    }

    path_.clear();
    topic_metadata_.reset();

    return barrier();
  }

  bool cleanup() noexcept {
    accepting_ = false;
    bool success = true;

    success = cleanup_step("video",
                           [this] {
                             videos_->close();

                             return true;
                           }) &&
              success;

    success = cleanup_step("reader", [this] { return unload(); }) && success;

    success = cleanup_step("observer", [this] { return stop_observer(); }) && success;

    success = cleanup_step("server",
                           [this] {
                             if (server_) {
                               server_->quit(true);

                               if (!server_->wait_for_quit(-1, false)) {
                                 return false;
                               }

                               server_->register_data_callback({});
                               server_->register_info_callback({});
                               server_->register_time_callback({});
                               server_.reset();
                             }

                             return true;
                           }) &&
              success;

    return success;
  }

  vlink::ProxyServer::Config proxy_config_{};
  vlink::ProxyServer::Config server_config_{};
  std::string native_ip_;
  bool native_mode_{true};

  std::atomic<int64_t> filtered_watermark_{-1};
  std::atomic<uint64_t> message_limit_{8 * 1024 * 1024};
  uint64_t filtered_messages_{0};
  uint64_t filtered_bytes_{0};
  uint64_t last_filtered_bytes_{0};
  std::map<std::string, std::pair<uint64_t, uint64_t>> filtered_topics_;
  std::string last_filtered_url_;
  size_t max_bytes_{0};
  size_t max_items_{0};
  size_t queue_bytes_{0};

  std::mutex control_;
  std::mutex queue_mutex_;
  std::mutex info_mutex_;
  mutable std::mutex error_mutex_;

  vlink::ConditionVariable observer_changed_;
  std::vector<vlink::ProxyAPI::Info> infos_;
  std::vector<std::string> published_urls_;
  const std::string kHostName{vlink::Utils::get_host_name()};
  const uint32_t kPid{static_cast<uint32_t>(vlink::Utils::get_pid())};
  uint64_t infos_metadata_revision_{0};
  uint64_t topic_metadata_revision_{0};
  std::shared_ptr<const nlohmann::json> topic_metadata_;

  std::unique_ptr<vlink::ProxyServer> server_;
  std::shared_ptr<vlink::BagReader> reader_;
  std::shared_ptr<RecordingPreview> preview_;
  uint64_t preview_revision_{0};
  std::unordered_map<std::string, std::shared_ptr<vlink::Publisher<vlink::Bytes>>> pubs_;

  SentLedger sent_;
  std::unordered_map<std::string, std::string> original_urls_;
  std::unordered_map<std::string, std::string> vehicle_types_;
  std::deque<ObservedFrame> queue_;
  std::shared_ptr<ReceiveCache> cache_;
  std::shared_ptr<VideoHub> videos_;

  std::string path_;
  std::string error_;
  vlink::BagReader::Config config_;
  std::optional<int64_t> paused_position_;
  static constexpr int64_t kNoStep{-2};
  static constexpr int64_t kStepPending{-1};
  std::atomic<int64_t> step_position_{kNoStep};
  std::mutex frame_mutex_;
  FramePosition current_frame_;
  FramePosition preceding_frame_;
  std::optional<FramePosition> step_target_;
  int64_t previous_position_{-1};

  std::atomic<uint64_t> observer_epoch_{0};
  std::atomic<int64_t> observer_mode_{vlink::ProxyAPI::kOffline};
  std::atomic<uint64_t> sys_time_{0};
  std::atomic<uint64_t> boot_time_{0};
  std::atomic<uint64_t> generation_{0};

  std::atomic<uint64_t> published_{0};
  std::atomic<int64_t> published_watermark_{-1};
  std::atomic<int64_t> last_publish_ms_{0};
  std::atomic<uint64_t> failed_{0};
  std::atomic<uint64_t> skipped_{0};

  std::atomic<uint64_t> received_{0};
  std::atomic<uint64_t> received_bytes_{0};
  std::atomic<uint64_t> transport_received_{0};

  std::atomic<uint64_t> dropped_{0};
  std::atomic<uint64_t> dropped_bytes_{0};
  std::atomic<uint64_t> published_bytes_{0};

  std::atomic<uint64_t> identity_rejected_{0};
  std::atomic<uint64_t> identity_rejected_bytes_{0};
  std::atomic<uint64_t> identity_missing_pending_{0};
  std::atomic<uint64_t> identity_hash_mismatch_{0};
  std::atomic<uint64_t> identity_old_generation_{0};

  std::atomic<uint64_t> passes_{0};
  std::mutex step_mutex_;
  std::condition_variable step_cv_;
  bool step_interrupted_{false};
  std::atomic<int64_t> vehicle_started_ms_{0};
  bool at_first_frame_{false};
  std::atomic<bool> observer_prepared_{false};
  std::atomic<bool> accepting_{true};
  std::atomic<bool> finished_{false};
  std::atomic<bool> loop_{true};
  std::atomic<bool> vehicle_mode_{false};
};

PlaybackRuntime::PlaybackRuntime(const PlaybackConfig& config) : impl_(std::make_unique<Impl>(config)) {}

PlaybackRuntime::~PlaybackRuntime() = default;

PlaybackStatus PlaybackRuntime::load(const std::string& path, const std::vector<std::string>& urls, bool native_mode) {
  return impl_->load(path, urls, native_mode);
}

PlaybackStatus PlaybackRuntime::observe_vehicle() { return impl_->observe_vehicle(); }

bool PlaybackRuntime::play(double rate, bool loop, int64_t position) { return impl_->play(rate, loop, position); }

bool PlaybackRuntime::pause() { return impl_->pause(); }

bool PlaybackRuntime::step(bool backward) { return impl_->step(backward); }

bool PlaybackRuntime::resume() { return impl_->resume(); }

bool PlaybackRuntime::stop() { return impl_->stop(); }

bool PlaybackRuntime::seek(int64_t position, double rate, bool force_play) {
  return impl_->seek(position, rate, force_play);
}

bool PlaybackRuntime::set_loop(bool loop) { return impl_->set_loop(loop); }

bool PlaybackRuntime::set_rate(double rate) { return impl_->set_rate(rate); }

bool PlaybackRuntime::set_packet_limit(uint64_t bytes, bool reset) { return impl_->set_packet_limit(bytes, reset); }

bool PlaybackRuntime::close() { return impl_->close(); }

std::string PlaybackRuntime::error() { return impl_->error(); }

PlaybackStatus PlaybackRuntime::status(bool monitor) { return impl_->status(monitor); }

DisplayClock PlaybackRuntime::display_clock() { return impl_->display_clock(); }

std::vector<ObservedFrame> PlaybackRuntime::drain(size_t max_items) { return impl_->drain(max_items); }

bool PlaybackRuntime::enable_cache(std::vector<TopicSpec> specs, size_t max_bytes, double window_seconds) {
  return impl_->enable_cache(std::move(specs), max_bytes, window_seconds);
}

std::shared_ptr<CacheSnapshot> PlaybackRuntime::receive_snapshot(int64_t revision, int64_t generation, bool force) {
  return impl_->receive_snapshot(revision, generation, force);
}

std::shared_ptr<CacheSnapshot> PlaybackRuntime::recording_preview(const std::vector<std::string>& urls, uint64_t cursor,
                                                                  int64_t revision, bool& has_more) {
  return impl_->recording_preview(urls, cursor, revision, has_more);
}

std::string PlaybackRuntime::video_subscribe(const std::string& url, unsigned width, const std::string& format,
                                             bool compressed) {
  return impl_->video_subscribe(url, width, format, compressed);
}

VideoPacket PlaybackRuntime::video_frame(const std::string& token, int64_t after_sequence, int64_t through_ms) {
  return impl_->video_frame(token, after_sequence, through_ms);
}

void PlaybackRuntime::video_unsubscribe(const std::string& token) { impl_->video_unsubscribe(token); }

VideoStatus PlaybackRuntime::video_status(const std::string& token) { return impl_->video_status(token); }

void PlaybackRuntime::video_flush() { impl_->video_flush(); }

void PlaybackRuntime::set_published_urls(std::vector<std::string> urls) { impl_->set_published_urls(std::move(urls)); }

}  // namespace vlink::viz
