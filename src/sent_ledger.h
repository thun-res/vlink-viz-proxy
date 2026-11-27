/*
 * Copyright (C) 2026 VLink Viz. All rights reserved.
 *
 * VLink Viz Proxy
 *
 */

#pragma once

#include <vlink/base/logger.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <optional>
#include <string>
#include <unordered_map>

namespace vlink::viz {

struct SentIdentity final {
  uint64_t token{0};
  uint64_t hash{0};
  uint64_t generation{0};
  size_t size{0};
  int64_t position{0};
};

enum class IdentityResult : uint8_t {
  kUnknownUrl,
  kMissingPending,
  kHashMismatch,
  kMatched,
};

struct IdentityMatch final {
  IdentityResult result{IdentityResult::kUnknownUrl};
  SentIdentity identity{};
  bool ambiguous_generation{false};
};

struct TopicReceiveLoss final {
  uint64_t generation{0};
  uint64_t dropped{0};
  uint64_t dropped_bytes{0};
  uint64_t rejected{0};
  uint64_t retired{0};
  uint64_t failed{0};
  uint64_t unknown{0};
};

class SentLedger final {
 public:
  explicit SentLedger(size_t limit = 256) : limit_(limit) {
    if (!limit) {
      VLINK_LOG_F("Publication ledger limit must be positive");
    }
  }

  void register_url(const std::string& url) {
    auto entry = pending_.try_emplace(url);

    if (entry.second && tracked_topics_ < kMaxTrackedTopics) {
      entry.first->second.loss.emplace();
      ++tracked_topics_;
    }
  }

  uint64_t append(const std::string& url, uint64_t hash, size_t size, int64_t position, uint64_t generation) {
    register_url(url);

    auto& topic = pending_.at(url);
    auto& pending = topic.pending;
    const uint64_t token = ++token_;

    ++topic.generations[generation];

    pending.push_back({.token = token, .hash = hash, .generation = generation, .size = size, .position = position});

    if (pending.size() > limit_) {
      if (pending.front().generation == generation) {
        if (auto* loss = current_loss(url, generation)) {
          ++loss->retired;
        }
      }

      remove_generation(topic, pending.front().generation);
      pending.pop_front();
      ++retired_;
    }

    return token;
  }

  bool cancel(const std::string& url, uint64_t token) {
    auto topic = pending_.find(url);

    if (topic == pending_.end()) {
      return false;
    }

    auto& pending = topic->second.pending;
    auto entry =
        std::ranges::find_if(pending, [token](const SentIdentity& identity) { return identity.token == token; });

    if (entry == pending.end()) {
      return false;
    }

    remove_generation(topic->second, entry->generation);
    pending.erase(entry);

    return true;
  }

  IdentityMatch take(const std::string& url, uint64_t hash, size_t size, uint64_t current_generation = 0) {
    auto topic = pending_.find(url);

    if (topic == pending_.end()) {
      return {.result = IdentityResult::kUnknownUrl};
    }

    if (topic->second.pending.empty()) {
      return {.result = IdentityResult::kMissingPending};
    }

    auto& pending = topic->second.pending;
    auto entry = std::ranges::find_if(
        pending, [hash, size](const SentIdentity& identity) { return identity.hash == hash && identity.size == size; });

    if (entry == pending.end()) {
      return {.result = IdentityResult::kHashMismatch};
    }

    auto identity = *entry;
    const bool ambiguous =
        identity.generation != current_generation &&
        std::ranges::any_of(pending, [hash, size, current_generation](const SentIdentity& candidate) {
          return candidate.generation == current_generation && candidate.hash == hash && candidate.size == size;
        });

    remove_generation(topic->second, entry->generation);
    pending.erase(entry);

    return {.result = IdentityResult::kMatched, .identity = identity, .ambiguous_generation = ambiguous};
  }

  void clear_pending() {
    for (auto& topic : pending_) {
      topic.second.pending.clear();
      topic.second.generations.clear();
    }
  }

  void clear() {
    pending_.clear();
    tracked_topics_ = 0;
  }

  void reset_counters() {
    retired_ = 0;

    for (auto& topic : pending_) {
      if (topic.second.loss) {
        topic.second.loss = TopicReceiveLoss{};
      }
    }
  }

  uint64_t retired_count() const { return retired_; }

  size_t pending_count(const std::string& url, int64_t generation = -1) const {
    auto found = pending_.find(url);

    if (found == pending_.end()) {
      return 0;
    }

    if (generation < 0) {
      return found->second.pending.size();
    }

    const auto count = found->second.generations.find(static_cast<uint64_t>(generation));

    return count == found->second.generations.end() ? 0 : count->second;
  }

  std::optional<TopicReceiveLoss> loss_counts(const std::string& url, uint64_t generation) const {
    const auto found = pending_.find(url);

    if (found == pending_.end() || !found->second.loss) {
      return std::nullopt;
    }

    return found->second.loss->generation == generation ? *found->second.loss
                                                        : TopicReceiveLoss{.generation = generation};
  }

  void record_drop(const std::string& url, uint64_t generation, size_t bytes) {
    if (auto* loss = current_loss(url, generation)) {
      ++loss->dropped;
      loss->dropped_bytes += bytes;
    }
  }

  void record_rejection(const std::string& url, uint64_t generation) {
    if (auto* loss = current_loss(url, generation)) {
      ++loss->rejected;
    }
  }

  void record_failed(const std::string& url, uint64_t generation) {
    if (auto* loss = current_loss(url, generation)) {
      ++loss->failed;
    }
  }

  void record_unknown(const std::string& url, uint64_t generation) {
    if (auto* loss = current_loss(url, generation)) {
      ++loss->unknown;
    }
  }

 private:
  struct Topic final {
    std::deque<SentIdentity> pending;
    std::unordered_map<uint64_t, size_t> generations;
    std::optional<TopicReceiveLoss> loss;
  };

  static void remove_generation(Topic& topic, uint64_t generation) {
    const auto found = topic.generations.find(generation);

    if (found != topic.generations.end() && --found->second == 0) {
      topic.generations.erase(found);
    }
  }

  TopicReceiveLoss* current_loss(const std::string& url, uint64_t generation) {
    auto found = pending_.find(url);

    if (found == pending_.end() || !found->second.loss || generation < found->second.loss->generation) {
      return nullptr;
    }

    if (generation != found->second.loss->generation) {
      found->second.loss = TopicReceiveLoss{.generation = generation};
    }

    return &*found->second.loss;
  }

  static constexpr size_t kMaxTrackedTopics{512};

  size_t limit_{256};

  uint64_t token_{0};
  uint64_t retired_{0};

  size_t tracked_topics_{0};

  std::unordered_map<std::string, Topic> pending_;
};

}  // namespace vlink::viz
