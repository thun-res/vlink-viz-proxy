/*
 * Copyright (C) 2026 VLink Viz. All rights reserved.
 *
 * VLink Viz Proxy
 *
 */

#pragma once

#include <vlink/base/bytes.h>
#include <vlink/base/message_loop.h>
#include <vlink/client.h>
#include <vlink/getter.h>
#include <vlink/publisher.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include "publish_protocol.h"

namespace vlink::viz {

class PublishRuntime final {
 public:
  explicit PublishRuntime(bool use_iox);
  ~PublishRuntime();

  PublishRuntime(const PublishRuntime&) = delete;
  PublishRuntime& operator=(const PublishRuntime&) = delete;

  bool start();
  bool stop();

  PublishOutcome advertise(uint64_t epoch, const PublishCommand& command, bool create);
  PublishOutcome publish(uint64_t epoch, const PublishCommand& command);
  void unadvertise(uint64_t epoch, int64_t channel);
  void reset();
  void release();
  uint64_t channels_revision() const;
  std::vector<std::string> urls() const;

  void discard_releases(uint64_t epoch);

  bool request(uint64_t epoch, PublishCommand command, std::function<void(PublishOutcome)> done);
  bool reset_requests(uint64_t epoch);
  void interrupt_stale();

 private:
  friend class PublishRuntimeProbe;
  friend class PublishReleaseProbe;
  friend class PublishCacheProbe;

  struct Channel final {
    std::shared_ptr<vlink::Publisher<vlink::Bytes>> publisher;
    std::string url;
    std::string ser_type;
    PublishKind kind{PublishKind::kEvent};
    vlink::Bytes release_message;
  };

  template <typename NodeT>
  struct Cached final {
    std::shared_ptr<NodeT> node;
    uint64_t used{0};
  };

  using CallClient = vlink::Client<vlink::Bytes, vlink::Bytes>;
  using FieldGetter = vlink::Getter<vlink::Bytes>;

  bool current(uint64_t epoch);
  void write_releases();
  bool current_requests(uint64_t epoch);
  bool watch(uint64_t epoch, std::function<void()> interrupt);
  void interrupt();
  PublishOutcome call(uint64_t epoch, const PublishCommand& command, std::chrono::steady_clock::time_point deadline);
  PublishOutcome field_get(uint64_t epoch, const PublishCommand& command,
                           std::chrono::steady_clock::time_point deadline);

  bool use_iox_{false};
  std::atomic<uint64_t> epoch_{0};
  uint64_t channels_revision_{0};
  std::map<int64_t, Channel> channels_;

  vlink::MessageLoop requests_;
  uint64_t request_epoch_{0};
  std::atomic<uint64_t> reset_epoch_{0};
  std::atomic<uint64_t> discard_epoch_{0};
  uint64_t releases_written_{0};
  std::atomic<bool> reset_pending_{false};
  uint64_t request_uses_{0};
  std::map<std::string, Cached<CallClient>> clients_;
  std::map<std::string, Cached<FieldGetter>> getters_;
  std::mutex interrupt_mutex_;
  std::function<void()> interrupt_;
  uint64_t interrupt_epoch_{0};
  std::atomic<bool> stopping_{false};
};

}  // namespace vlink::viz
