/*
 * Copyright (C) 2026 VLink Viz. All rights reserved.
 *
 * VLink Viz Proxy
 *
 */

#include "pointcloud_processor.h"

#include <vlink/base/functional.h>
#include <vlink/base/logger.h>
#include <vlink/base/thread_pool.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

#include "media_compression.h"
#include "pointcloud_decoder.h"

namespace vlink::viz {

struct PointCloudProcessor::Impl final {
  using Key = std::tuple<uintptr_t, uint64_t, int64_t, size_t, uint8_t>;

  struct Waiter final {
    std::shared_ptr<std::atomic<bool>> active;
    Callback callback;
  };

  struct Job final {
    ReceivedFrame frame;
    size_t points{0};
    bool cancelled{false};
    std::optional<PointCloudLayout> compression;
    std::vector<Waiter> waiters;
  };

  struct Entry final {
    std::weak_ptr<const std::string> source;
    std::shared_ptr<const std::string> packet;
    uint64_t touched{0};
    PointCloudMetadata metadata;
  };

  static constexpr size_t kMaxJobs{8};
  static constexpr size_t kMaxWaiters{8};
  static constexpr size_t kMaxEntries{32};
  static constexpr size_t kMaxBytes{32 * 1024 * 1024};

  Impl(size_t workers, unsigned downsample)
      : pool(std::clamp<size_t>(workers, 1, 2)), kLidarDownsample(std::min(downsample, kMaxLidarDownsample)) {
    pool.set_name("viz-pointcloud");
  }

  bool cancelled(const std::shared_ptr<Job>& job) const {
    std::scoped_lock lock(mutex);

    return stopping || job->cancelled ||
           std::none_of(job->waiters.begin(), job->waiters.end(),
                        [](const Waiter& waiter) { return waiter.active && waiter.active->load(); });
  }

  bool request(const ReceivedFrame& frame, size_t points, std::shared_ptr<std::atomic<bool>> active, Callback callback,
               std::optional<PointCloudLayout> compression) {
    if (!frame.payload || !active || !callback || !points || points > 400000) {
      return false;
    }

    const Key key{reinterpret_cast<uintptr_t>(frame.payload.get()), frame.sequence, frame.at, points,
                  compression ? static_cast<uint8_t>(*compression) : uint8_t{0}};
    std::unique_lock lock(mutex);

    if (stopping) {
      return false;
    }

    if (!active->load()) {
      ++counts.cancelled;

      lock.unlock();

      callback(nullptr, "stale_generation", PointCloudMetadata{});

      return true;
    }

    const auto cached = cache.find(key);

    if (cached != cache.end()) {
      if (cached->second.source.lock() == frame.payload) {
        cached->second.touched = ++clock;

        auto packet = cached->second.packet;
        auto metadata = cached->second.metadata;
        ++counts.reused;
        lock.unlock();

        callback(std::move(packet), "", std::move(metadata));

        return true;
      }

      cache.erase(cached);
    }

    const auto found = jobs.find(key);

    if (found != jobs.end()) {
      if (found->second->cancelled || found->second->waiters.size() >= kMaxWaiters) {
        return false;
      }

      found->second->waiters.push_back({.active = std::move(active), .callback = std::move(callback)});
      ++counts.coalesced;

      return true;
    }

    if (jobs.size() >= kMaxJobs) {
      return false;
    }

    auto job = std::make_shared<Job>();

    job->frame.at = frame.at;
    job->frame.sequence = frame.sequence;
    job->frame.payload = frame.payload;
    job->frame.size = frame.size;
    job->frame.measurement_ns.store(frame.measurement_ns.load());
    job->points = points;
    job->compression = compression;
    job->waiters.push_back({.active = std::move(active), .callback = std::move(callback)});
    jobs.emplace(key, job);

    vlink::PostTaskOptions options;
    options.overflow_policy = vlink::TaskOverflowPolicy::kReject;
    options.drop_policy = vlink::TaskDropPolicy::kProtected;

    const auto handle = pool.post_task_handle([this, key, job] { run(key, job); }, options);

    if (!handle.valid() || handle.state() == vlink::TaskExecutionState::kRejected) {
      jobs.erase(key);

      return false;
    }

    return true;
  }

  void run(const Key& key, const std::shared_ptr<Job>& job) {
    const auto started = std::chrono::steady_clock::now();
    std::string error;

    // Check if canonical raw VLPC geometry for this exact (payload, seq, at, points) is already cached
    // under layout=0 so raw / byte_planes / delta_bitplanes never repeat 4 ms geometry decodes!
    const Key raw_key{std::get<0>(key), std::get<1>(key), std::get<2>(key), std::get<3>(key), uint8_t{0}};
    std::shared_ptr<const std::string> cached_raw_packet;
    PointCloudMetadata metadata;
    if (job->compression) {
      std::scoped_lock lock(mutex);
      const auto raw_it = cache.find(raw_key);
      if (raw_it != cache.end() && raw_it->second.source.lock() == job->frame.payload) {
        raw_it->second.touched = ++clock;
        cached_raw_packet = raw_it->second.packet;
        metadata = raw_it->second.metadata;
      }
    }

    std::string decoded;
    std::string raw_for_cache;
    std::shared_ptr<const std::string> aliased_packet;
    if (cached_raw_packet) {
#if VVP_ENABLE_LZ4
      if (!cancelled(job)) {
        auto compressed = compress_pointcloud_frame(*cached_raw_packet, *job->compression);
        if (!compressed.empty()) {
          decoded = std::move(compressed);
        } else {
          // Alias canonical raw shared_ptr directly with zero copy & zero duplicate budget charge!
          aliased_packet = cached_raw_packet;
        }
      }
#else
      aliased_packet = cached_raw_packet;
#endif
    } else {
      auto result =
          decode_pointcloud(job->frame, job->points, [this, job] { return cancelled(job); }, kLidarDownsample);
      decoded = std::move(result.packet);
      metadata = PointCloudMetadata{.downsample = result.downsample, .frame_id = std::move(result.frame_id)};
#if VVP_ENABLE_LZ4
      if (job->compression && !decoded.empty() && !cancelled(job)) {
        auto compressed = compress_pointcloud_frame(decoded, *job->compression);

        if (!compressed.empty()) {
          raw_for_cache = std::move(decoded);
          decoded = std::move(compressed);
        }
      }
#endif
    }

    std::vector<Waiter> waiters;
    std::shared_ptr<const std::string> packet;

    {
      std::scoped_lock lock(mutex);
      const bool abandoned = stopping || job->cancelled ||
                             std::none_of(job->waiters.begin(), job->waiters.end(),
                                          [](const Waiter& waiter) { return waiter.active && waiter.active->load(); });

      counts.decode_ms += std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - started).count();

      if (abandoned) {
        ++counts.cancelled;
        error = "stale_generation";
      } else if (aliased_packet) {
        ++counts.reused;
        packet = std::move(aliased_packet);
        cache[key] = Entry{
            .source = job->frame.payload,
            .packet = packet,
            .touched = ++clock,
            .metadata = metadata,
        };
      } else if (decoded.empty()) {
        error = "invalid_pointcloud";
      } else {
        ++counts.computed;
        const auto bytes = decoded.capacity();

        while (!cache.empty() && (cache.size() >= kMaxEntries || allocated->load() + bytes > kMaxBytes)) {
          const auto oldest = std::ranges::min_element(
              cache, [](const auto& left, const auto& right) { return left.second.touched < right.second.touched; });

          cache.erase(oldest);
        }

        if (bytes > kMaxBytes || allocated->load() > kMaxBytes - bytes) {
          error = "busy";
        } else {
          const auto counter = allocated;

          auto owned = std::make_unique<std::string>(std::move(decoded));

          allocated->fetch_add(bytes);

          packet = std::shared_ptr<const std::string>(owned.release(), [counter, bytes](const std::string* value) {
            delete value;
            counter->fetch_sub(bytes);
          });

          cache[key] = Entry{.source = job->frame.payload, .packet = packet, .touched = ++clock, .metadata = metadata};

          // Also retain canonical raw geometry under raw_key if within cache budget for sibling layouts
          if (!raw_for_cache.empty() && !cache.contains(raw_key)) {
            const auto raw_bytes = raw_for_cache.capacity();
            if (cache.size() < kMaxEntries && raw_bytes <= kMaxBytes && allocated->load() <= kMaxBytes - raw_bytes) {
              auto raw_owned = std::make_unique<std::string>(std::move(raw_for_cache));
              allocated->fetch_add(raw_bytes);
              auto raw_pkt =
                  std::shared_ptr<const std::string>(raw_owned.release(), [counter, raw_bytes](const std::string* v) {
                    delete v;
                    counter->fetch_sub(raw_bytes);
                  });
              cache[raw_key] = Entry{
                  .source = job->frame.payload,
                  .packet = std::move(raw_pkt),
                  .touched = ++clock,
                  .metadata = metadata,
              };
            }
          }
        }
      }

      waiters = std::move(job->waiters);

      jobs.erase(key);
    }

    for (auto& waiter : waiters) {
      if (waiter.active && waiter.active->load()) {
        waiter.callback(packet, error, packet ? metadata : PointCloudMetadata{});
      } else {
        waiter.callback(nullptr, "stale_generation", PointCloudMetadata{});
      }
    }
  }

  void clear() {
    std::scoped_lock lock(mutex);
    cache.clear();

    for (const auto& entry : jobs) {
      entry.second->cancelled = true;
    }
  }

  void close() {
    {
      std::scoped_lock lock(mutex);

      if (stopping) {
        return;
      }

      stopping = true;
      cache.clear();

      for (const auto& entry : jobs) {
        entry.second->cancelled = true;
      }
    }

    pool.shutdown();
  }

  mutable std::mutex mutex;
  vlink::ThreadPool pool;
  std::map<Key, std::shared_ptr<Job>> jobs;
  std::map<Key, Entry> cache;
  std::shared_ptr<std::atomic<size_t>> allocated{std::make_shared<std::atomic<size_t>>(0)};
  PointCloudProcessingStatus counts;
  uint64_t clock{0};
  bool stopping{false};
  const unsigned kLidarDownsample;
};

PointCloudProcessor::PointCloudProcessor(size_t workers, unsigned lidar_downsample)
    : impl_(std::make_unique<Impl>(workers, lidar_downsample)) {}

PointCloudProcessor::~PointCloudProcessor() { close(); }

bool PointCloudProcessor::request(const ReceivedFrame& frame, size_t points, std::shared_ptr<std::atomic<bool>> active,
                                  Callback callback, std::optional<PointCloudLayout> compression) {
  return impl_->request(frame, points, std::move(active), std::move(callback), compression);
}

unsigned PointCloudProcessor::lidar_downsample() const { return impl_->kLidarDownsample; }

void PointCloudProcessor::clear() { impl_->clear(); }

void PointCloudProcessor::close() { impl_->close(); }

PointCloudProcessingStatus PointCloudProcessor::status() const {
  std::scoped_lock lock(impl_->mutex);
  auto status = impl_->counts;
  status.pending = impl_->jobs.size();
  status.allocated_bytes = impl_->allocated->load();

  return status;
}

}  // namespace vlink::viz
