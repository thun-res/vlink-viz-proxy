/*
 * Copyright (C) 2026 VLink Viz. All rights reserved.
 *
 * VLink Viz Proxy
 *
 */

#pragma once

#include <vlink/base/logger.h>
#include <vlink/base/macros.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <queue>
#include <ranges>
#include <set>
#include <string>
#include <tuple>
#include <unordered_map>
#include <utility>
#include <vector>

namespace vlink::viz {

struct TopicSpec final {
  std::string url;
  std::string kind;

  bool context{false};
  bool fault{false};
  int keyframe_offset{-1};
  uint16_t keyframe_value{1};
  uint8_t keyframe_bytes{2};
  int format_offset{-1};
};

struct ReceivedFrame final {
  int64_t at{0};
  uint64_t sequence{0};
  std::shared_ptr<const std::string> payload;
  size_t size{0};
  mutable std::atomic<std::shared_ptr<const uint64_t>> measurement_ns{nullptr};
};

struct CameraStats final {
  int64_t last_ns{-1};
  double max_gap_ms{0};
  uint64_t count{0};
};

struct CacheSnapshot final {
  uint64_t revision{0};
  uint64_t generation{0};
  uint64_t sequence{0};
  uint64_t evicted{0};
  uint64_t preview_filtered_messages{0};
  uint64_t preview_filtered_bytes{0};
  bool preview_pending{false};

  size_t cache_bytes{0};
  size_t snapshot_bytes{0};
  std::vector<uint64_t> retained_revisions;
  int64_t watermark_ns{0};

  std::unordered_map<std::string, std::shared_ptr<const std::vector<std::shared_ptr<const ReceivedFrame>>>> indexes;
  std::unordered_map<std::string, int64_t> first_seen;
  std::unordered_map<std::string, uint64_t> evicted_through_sequence;
  std::map<std::string, uint64_t> kind_counts;
  std::map<std::string, uint64_t> kind_bytes;
  std::map<std::string, CameraStats> cameras;
  std::unordered_map<std::string, int64_t> first_keyframes;

  const std::vector<std::shared_ptr<const ReceivedFrame>>& index(const std::string& url) const {
    static const std::vector<std::shared_ptr<const ReceivedFrame>> kEmpty;
    auto found = indexes.find(url);

    return found == indexes.end() ? kEmpty : *found->second;
  }

  auto window(const std::string& url, int64_t low, int64_t high) const {
    const auto& frames = index(url);
    auto first = std::ranges::lower_bound(frames, low, {}, [](const auto& frame) { return frame->at; });

    if (first != frames.begin() && (first == frames.end() || (*first)->at != low)) {
      --first;
    }

    const auto last = std::ranges::upper_bound(frames, high, {}, [](const auto& frame) { return frame->at; });

    return std::make_pair(first, last);
  }

  std::shared_ptr<const ReceivedFrame> find(const std::string& url, uint64_t sequence) const {
    const auto& frames = sequence_index(url);
    const auto found =
        std::ranges::lower_bound(frames, sequence, {}, [](const auto& frame) { return frame->sequence; });

    return found != frames.end() && (*found)->sequence == sequence ? *found : nullptr;
  }

  // O(log N) lookup directly on the immutable time-ordered index without materializing secondary sequence indexes.
  std::shared_ptr<const ReceivedFrame> find_at(const std::string& url, int64_t at, uint64_t sequence) const {
    const auto& frames = index(url);
    const auto target = std::make_pair(at, sequence);
    const auto found = std::ranges::lower_bound(
        frames, target, {}, [](const auto& frame) { return std::make_pair(frame->at, frame->sequence); });

    return found != frames.end() && (*found)->at == at && (*found)->sequence == sequence ? *found : nullptr;
  }

  const std::vector<std::shared_ptr<const ReceivedFrame>>& sequence_index(const std::string& url) const {
    std::scoped_lock lock(lookup_mutex_);
    auto& lookup = lookups_[url];

    if (!lookup) {
      const auto found = indexes.find(url);

      if (found == indexes.end()) {
        return index(url);
      }

      const auto compare = [](const auto& left, const auto& right) { return left->sequence < right->sequence; };

      if (std::is_sorted(found->second->begin(), found->second->end(), compare)) {
        lookup = found->second;
      } else {
        auto ordered = std::make_shared<std::vector<std::shared_ptr<const ReceivedFrame>>>(*found->second);
        std::sort(ordered->begin(), ordered->end(), compare);
        lookup = std::move(ordered);
      }
    }

    return *lookup;
  }

 private:
  mutable std::mutex lookup_mutex_;
  mutable std::unordered_map<std::string, std::shared_ptr<const std::vector<std::shared_ptr<const ReceivedFrame>>>>
      lookups_;
};

class ReceiveCache final {
 public:
  ReceiveCache(std::vector<TopicSpec> specs, size_t max_bytes, int64_t window_ns, size_t max_frames = 20000,
               size_t max_snapshots = 80, std::shared_ptr<std::atomic<size_t>> allocated = {})
      : kMaxBytes(max_bytes),
        kMaxFrames(max_frames),
        kMaxSnapshots(max_snapshots),
        kWindowNs(window_ns),
        allocated_(allocated ? std::move(allocated) : std::make_shared<std::atomic<size_t>>(0)) {
    if (!max_bytes || max_bytes > std::numeric_limits<size_t>::max() / 2 || window_ns <= 0 || !max_frames ||
        !max_snapshots) {
      VLINK_LOG_F("Invalid receive cache bounds");
    }

    for (auto& spec : specs) {
      auto url = spec.url;

      topics_.emplace(std::move(url),
                      Topic{.spec = std::move(spec), .frames = {}, .frozen = {}, .retained = {}, .keyframes = {}});
    }
  }

  void reset(uint64_t generation) {
    // Detach heavy containers under mutex_ and destroy them outside the lock to avoid blocking writers/readers during
    // seek.
    std::vector<std::map<std::pair<int64_t, uint64_t>, std::shared_ptr<const ReceivedFrame>>> detached_frames;
    std::vector<std::shared_ptr<const std::vector<std::shared_ptr<const ReceivedFrame>>>> detached_frozen;
    std::vector<std::set<std::pair<int64_t, uint64_t>>> detached_keyframes;
    decltype(order_) detached_order;
    std::deque<std::shared_ptr<CacheSnapshot>> detached_snapshots;

    {
      std::scoped_lock lock(mutex_);

      generation_ = generation;

      detached_frames.reserve(topics_.size());
      detached_frozen.reserve(topics_.size());
      detached_keyframes.reserve(topics_.size());
      for (auto& entry : topics_) {
        if (!entry.second.frames.empty()) {
          detached_frames.push_back(std::move(entry.second.frames));
          entry.second.frames.clear();
        }
        if (entry.second.frozen) {
          detached_frozen.push_back(std::move(entry.second.frozen));
        }
        entry.second.retained.reset();
        if (!entry.second.keyframes.empty()) {
          detached_keyframes.push_back(std::move(entry.second.keyframes));
          entry.second.keyframes.clear();
        }
      }

      std::swap(order_, detached_order);
      std::swap(snapshots_, detached_snapshots);
      frame_count_ = 0;
      bytes_ = 0;
      watermark_ = 0;

      first_seen_.clear();
      evicted_through_sequence_.clear();
      kind_counts_.clear();
      kind_bytes_.clear();
      cameras_.clear();

      ++change_;
      frozen_change_ = ~static_cast<uint64_t>(0);
    }
  }

  bool add_topic(const TopicSpec& spec, size_t max_topics = 512) {
    std::scoped_lock lock(mutex_);

    if (topics_.contains(spec.url)) {
      return true;
    }

    if (topics_.size() >= max_topics) {
      return false;
    }

    topics_.emplace(spec.url, Topic{.spec = spec, .frames = {}, .frozen = {}, .retained = {}, .keyframes = {}});
    ++change_;

    return true;
  }

  bool is_fault(const std::string& url) const {
    std::scoped_lock lock(mutex_);
    auto topic = topics_.find(url);

    return topic != topics_.end() && topic->second.spec.fault;
  }

  bool add(const std::string& url, std::string payload, int64_t at, uint64_t generation,
           std::shared_ptr<const ReceivedFrame>* observed = nullptr) {
    if (observed) {
      observed->reset();
    }

    std::scoped_lock lock(mutex_);

    auto found = topics_.find(url);

    if VUNLIKELY (generation != generation_ || found == topics_.end()) {
      return false;
    }

    ++change_;

    auto& topic = found->second;
    const auto sequence = ++sequence_;
    const size_t size = payload.size();
    const size_t allocation = payload.capacity() > kInlinePayloadCapacity ? payload.capacity() : size;

    if VUNLIKELY (size > kMaxBytes) {
      record_eviction(topic, sequence);

      return false;
    }

    at = std::max<int64_t>(0, at);
    auto& first_seen = first_seen_.try_emplace(url, at).first->second;
    first_seen = std::min(first_seen, at);
    ++kind_counts_[topic.spec.kind];
    kind_bytes_[topic.spec.kind] += size;
    watermark_ = std::max(watermark_, at);

    if (!topic.spec.context && at < watermark_ - kWindowNs) {
      record_eviction(topic, sequence);

      return true;
    }

    if (topic.spec.context && !topic.frames.empty() && topic.frames.rbegin()->first.first > at) {
      record_eviction(topic, sequence);

      return true;
    }

    bool keyframe = false;

    if (topic.spec.keyframe_offset >= 0) {
      const auto offset = static_cast<size_t>(topic.spec.keyframe_offset);
      const auto* data = reinterpret_cast<const uint8_t*>(payload.data());

      if (topic.spec.keyframe_bytes == 1) {
        if (size >= std::max<size_t>(88, offset + 1)) {
          keyframe = static_cast<uint16_t>(data[offset]) == topic.spec.keyframe_value;

          if (!keyframe && topic.spec.format_offset >= 0) {
            const auto format_offset = static_cast<size_t>(topic.spec.format_offset);

            if (size > format_offset) {
              constexpr uint8_t kFormatJpeg{101};
              constexpr uint8_t kFormatMjpeg{104};
              const uint8_t format = data[format_offset];

              keyframe = format == kFormatJpeg || format == kFormatMjpeg;
            }
          }
        }
      } else if (size >= std::max<size_t>(64, offset + 2)) {
        keyframe = static_cast<uint16_t>(static_cast<unsigned>(data[offset]) |
                                         (static_cast<unsigned>(data[offset + 1]) << 8U)) == topic.spec.keyframe_value;
      }

      if (keyframe) {
        auto& camera = cameras_[url];

        if (camera.last_ns >= 0 && at >= camera.last_ns) {
          camera.max_gap_ms = std::max(camera.max_gap_ms, (at - camera.last_ns) / 1e6);
        }

        camera.last_ns = std::max(camera.last_ns, at);
        ++camera.count;
      }
    }

    if (topic.retained) {
      erase(topic, *topic.retained);
      topic.retained.reset();
    }

    auto frame = std::make_shared<ReceivedFrame>();
    frame->at = at;
    frame->sequence = sequence;
    frame->size = size;
    auto key = std::make_pair(at, frame->sequence);

    topic.frames.emplace(key, frame);

    if (keyframe) {
      topic.keyframes.insert(key);
    }

    topic.frozen.reset();
    order_.push(Ordered{.at = at, .sequence = frame->sequence, .url = url});
    bytes_ += size;
    ++frame_count_;

    prune();

    if (!topic.frames.contains(key)) {
      return topic.spec.kind != "image";
    }

    if VUNLIKELY (allocation > kMaxBytes * 2) {
      erase(topic, key);

      return false;
    }

    while (allocated_->load() > (kMaxBytes * 2) - allocation && !snapshots_.empty()) {
      snapshots_.pop_front();
    }

    if (allocated_->load() > (kMaxBytes * 2) - allocation) {
      erase(topic, key);

      return false;
    }

    auto* value = new std::string(std::move(payload));
    size_t allocated = allocated_->load();

    while (true) {
      if (allocated > (kMaxBytes * 2) - allocation) {
        delete value;
        erase(topic, key);

        return false;
      }

      if (allocated_->compare_exchange_weak(allocated, allocated + allocation)) {
        break;
      }
    }

    auto counter = allocated_;

    frame->payload = std::shared_ptr<const std::string>(value, [counter, allocation](const std::string* value) {
      delete value;
      counter->fetch_sub(allocation);
    });

    if (observed) {
      *observed = frame;
    }

    return true;
  }

  bool warm_frames(const std::string& url, std::vector<std::shared_ptr<const ReceivedFrame>>& frames) const {
    frames.clear();
    std::scoped_lock lock(mutex_);

    auto topic = topics_.find(url);

    if (topic == topics_.end() || topic->second.spec.kind != "image") {
      return false;
    }

    size_t bytes = 0;

    for (const auto& frame : std::views::reverse(topic->second.frames)) {
      if (frames.size() >= 128 || bytes + frame.second->size > 32 * 1024 * 1024) {
        break;
      }

      frames.push_back(frame.second);
      bytes += frame.second->size;
    }

    std::ranges::reverse(frames);

    return true;
  }

  std::shared_ptr<CacheSnapshot> snapshot(int64_t revision = -1, int64_t generation = -1, bool force = false) {
    std::scoped_lock lock(mutex_);

    if (generation >= 0 && std::cmp_not_equal(generation, generation_)) {
      return nullptr;
    }

    if (revision >= 0) {
      for (const auto& snapshot : snapshots_) {
        if (std::cmp_equal(snapshot->revision, revision)) {
          return snapshot;
        }
      }

      return nullptr;
    }

    const auto now = std::chrono::steady_clock::now();

    if (!force && !snapshots_.empty() &&
        (change_ == frozen_change_ || now - last_freeze_ < std::chrono::milliseconds(100))) {
      return snapshots_.back();
    }

    auto snapshot = std::make_shared<CacheSnapshot>();

    snapshot->revision = ++revision_;
    snapshot->generation = generation_;
    snapshot->sequence = sequence_;
    snapshot->evicted = evicted_;
    snapshot->cache_bytes = bytes_;
    snapshot->watermark_ns = watermark_;

    snapshot->first_seen = first_seen_;
    snapshot->evicted_through_sequence = evicted_through_sequence_;
    snapshot->kind_counts = kind_counts_;
    snapshot->kind_bytes = kind_bytes_;
    snapshot->cameras = cameras_;

    for (auto& entry : topics_) {
      auto& topic = entry.second;

      if (!topic.frozen) {
        auto frames = std::make_shared<std::vector<std::shared_ptr<const ReceivedFrame>>>();

        frames->reserve(topic.frames.size());

        for (const auto& row : topic.frames) {
          frames->push_back(row.second);
        }

        topic.frozen = std::move(frames);
      }

      snapshot->indexes.emplace(entry.first, topic.frozen);

      if (!topic.keyframes.empty()) {
        snapshot->first_keyframes.emplace(entry.first, topic.keyframes.begin()->first);
      }
    }

    snapshots_.push_back(snapshot);

    while (snapshots_.size() > kMaxSnapshots) {
      snapshots_.pop_front();
    }

    snapshot->snapshot_bytes = allocated_->load();

    for (const auto& retained : snapshots_) {
      snapshot->retained_revisions.push_back(retained->revision);
    }

    frozen_change_ = change_;
    last_freeze_ = now;

    return snapshot;
  }

  std::shared_ptr<CacheSnapshot> frame_snapshot(const std::string& url, uint64_t sequence, int64_t at,
                                                uint64_t generation) {
    auto current = snapshot();

    if (!current) {
      return nullptr;
    }

    auto source = current->find_at(url, at, sequence);
    std::vector<std::shared_ptr<CacheSnapshot>> candidates;

    {
      std::scoped_lock lock(mutex_);

      if (generation != generation_) {
        return nullptr;
      }

      if (current->generation == generation && source) {
        return current;
      }

      auto topic = topics_.find(url);

      if (topic == topics_.end()) {
        return nullptr;
      }

      if (!topic->second.frames.contains({at, sequence})) {
        // Pin candidate retained snapshots under lock, then binary-search outside mutex_!
        candidates.reserve(snapshots_.size());
        for (const auto& snapshot : std::views::reverse(snapshots_)) {
          if (snapshot->generation == generation) {
            candidates.push_back(snapshot);
          }
        }
      }
    }

    if (!candidates.empty()) {
      for (const auto& candidate : candidates) {
        if (candidate->find_at(url, at, sequence)) {
          std::scoped_lock lock(mutex_);
          return generation == generation_ ? candidate : nullptr;
        }
      }

      return nullptr;
    }

    current = snapshot(-1, -1, true);

    if (!current) {
      return nullptr;
    }

    source = current->find_at(url, at, sequence);

    return current->generation == generation && source ? current : nullptr;
  }

  size_t allocated_bytes() const { return allocated_->load(); }

  std::shared_ptr<std::atomic<size_t>> allocation_counter() const { return allocated_; }

  std::vector<uint64_t> revisions() const {
    std::scoped_lock lock(mutex_);

    std::vector<uint64_t> out;

    out.reserve(snapshots_.size());

    for (const auto& snapshot : snapshots_) {
      out.push_back(snapshot->revision);
    }

    return out;
  }

 private:
  struct Topic final {
    TopicSpec spec;
    std::map<std::pair<int64_t, uint64_t>, std::shared_ptr<const ReceivedFrame>> frames;
    std::shared_ptr<const std::vector<std::shared_ptr<const ReceivedFrame>>> frozen;
    std::unique_ptr<std::pair<int64_t, uint64_t>> retained;
    std::set<std::pair<int64_t, uint64_t>> keyframes;
  };

  struct Ordered final {
    int64_t at{0};
    uint64_t sequence{0};
    std::string url;

    bool operator<(const Ordered& other) const { return std::tie(at, sequence) > std::tie(other.at, other.sequence); }
  };

  void record_eviction(const Topic& topic, uint64_t sequence) {
    auto& through = evicted_through_sequence_[topic.spec.url];
    through = std::max(through, sequence);
    ++evicted_;
  }

  void erase(Topic& topic, const std::pair<int64_t, uint64_t>& key) {
    auto found = topic.frames.find(key);

    if (found == topic.frames.end()) {
      return;
    }

    bytes_ -= found->second->size;
    --frame_count_;
    record_eviction(topic, found->second->sequence);
    topic.frames.erase(found);
    topic.keyframes.erase(key);
    topic.frozen.reset();
  }

  void prune() {
    while (!order_.empty() && (bytes_ > kMaxBytes || frame_count_ > kMaxFrames ||
                               watermark_ - order_.top().at > kWindowNs || order_.size() > kMaxFrames * 2)) {
      auto oldest = order_.top();
      order_.pop();

      auto& topic = topics_.at(oldest.url);
      std::pair<int64_t, uint64_t> key{oldest.at, oldest.sequence};

      if (!topic.frames.contains(key)) {
        continue;
      }

      if (bytes_ <= kMaxBytes && frame_count_ <= kMaxFrames && topic.spec.context && topic.frames.size() == 1) {
        topic.retained = std::make_unique<std::pair<int64_t, uint64_t>>(key);
        continue;
      }

      erase(topic, key);
    }

    if (bytes_ > kMaxBytes) {
      for (auto& entry : topics_) {
        if (entry.second.retained) {
          erase(entry.second, *entry.second.retained);
          entry.second.retained.reset();

          if (bytes_ <= kMaxBytes) {
            break;
          }
        }
      }
    }
  }

  const size_t kMaxBytes{0};
  const size_t kMaxFrames{0};
  const size_t kMaxSnapshots{0};
  const int64_t kWindowNs{0};
  const size_t kInlinePayloadCapacity{std::string{}.capacity()};

  std::shared_ptr<std::atomic<size_t>> allocated_;
  mutable std::mutex mutex_;

  std::unordered_map<std::string, Topic> topics_;
  std::priority_queue<Ordered> order_;
  std::deque<std::shared_ptr<CacheSnapshot>> snapshots_;
  std::unordered_map<std::string, int64_t> first_seen_;
  std::unordered_map<std::string, uint64_t> evicted_through_sequence_;
  std::map<std::string, uint64_t> kind_counts_;
  std::map<std::string, uint64_t> kind_bytes_;
  std::map<std::string, CameraStats> cameras_;

  size_t bytes_{0};
  size_t frame_count_{0};
  uint64_t generation_{0};
  uint64_t sequence_{0};
  uint64_t revision_{0};
  uint64_t evicted_{0};
  uint64_t change_{0};
  uint64_t frozen_change_{~static_cast<uint64_t>(0)};
  int64_t watermark_{0};
  std::chrono::steady_clock::time_point last_freeze_;
};

}  // namespace vlink::viz
