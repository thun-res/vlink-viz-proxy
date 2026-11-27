/*
 * Copyright (C) 2026 VLink Viz. All rights reserved.
 *
 * VLink Viz Proxy
 *
 */

#include "publish_runtime.h"

#include <vlink/base/bytes.h>
#include <vlink/base/exception.h>
#include <vlink/base/helpers.h>
#include <vlink/base/logger.h>
#include <vlink/base/macros.h>
#include <vlink/base/message_loop.h>
#include <vlink/client.h>
#include <vlink/getter.h>
#include <vlink/impl/types.h>
#include <vlink/impl/url.h>
#include <vlink/publisher.h>

#include <algorithm>
#include <chrono>
#include <exception>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <utility>
#include <vector>

#include "playback_runtime.h"
#include "publish_protocol.h"

namespace vlink::viz {

static constexpr int kInterruptRetryMs{50};

static bool prepare_shm(const std::string& url, bool use_iox) {
  if (!vlink::Helpers::has_startwith(url, "shm://")) {
    return true;
  }

  if VUNLIKELY (!use_iox) {
    return false;
  }

  init_shm_runtime();

  return true;
}

static bool valid_url(const std::string& url, vlink::ImplType type) {
  try {
    const vlink::Url conf(url);

    return conf.parse(type) && conf.is_valid();
  } catch (const vlink::Exception::RuntimeError&) {
    return false;
  }
}

static PublishOutcome publish_error(const char* code, const std::string& message) {
  PublishOutcome outcome;
  outcome.code = code;
  outcome.message = message;

  return outcome;
}

template <typename CacheT, typename CreateT>
static auto cached_node(CacheT& cache, const std::string& key, uint64_t use, CreateT&& create) -> decltype(create()) {
  const auto found = cache.find(key);

  if (found != cache.end()) {
    found->second.used = use;

    return found->second.node;
  }

  auto created = create();

  if VUNLIKELY (!created) {
    return created;
  }

  if VUNLIKELY (cache.size() >= kPublishMaxClients) {
    cache.erase(std::min_element(cache.begin(), cache.end(), [](const auto& left, const auto& right) {
      return left.second.used < right.second.used;
    }));
  }

  cache.emplace(key, typename CacheT::mapped_type{created, use});

  return created;
}

PublishRuntime::PublishRuntime(bool use_iox) : use_iox_(use_iox) {}

PublishRuntime::~PublishRuntime() { static_cast<void>(stop()); }

bool PublishRuntime::start() {
  requests_.set_name("viz-publish");
  requests_.set_strategy(vlink::MessageLoop::kBlockStrategy);
  requests_.register_end_handler([this] {
    clients_.clear();
    getters_.clear();
  });

  return requests_.async_run();
}

bool PublishRuntime::stop() {
  {
    std::scoped_lock lock(interrupt_mutex_);

    if (stopping_.exchange(true)) {
      return !requests_.is_running();
    }
  }

  if (!requests_.is_running()) {
    return true;
  }

  if VUNLIKELY (!requests_.quit(true)) {
    VLINK_LOG_E("Publish request loop shutdown was not confirmed");

    return false;
  }

  do {
    interrupt();
  } while (!requests_.wait_for_quit(kInterruptRetryMs));

  return true;
}

PublishOutcome PublishRuntime::advertise(uint64_t epoch, const PublishCommand& command, bool create) {
  if VUNLIKELY (!current(epoch)) {
    return publish_error("unknown_channel", "Publishing was reset");
  }

  const auto found = channels_.find(command.channel);

  if (found != channels_.end()) {
    if VUNLIKELY (found->second.url != command.url || found->second.ser_type != command.ser_type ||
                  found->second.kind != command.kind) {
      return publish_error("channel_conflict", "Channel is advertised with different parameters");
    }

    return {};
  }

  if VUNLIKELY (!create) {
    return publish_error("unknown_channel", "Channel advertisement failed");
  }

  if VUNLIKELY (channels_.size() >= kPublishMaxChannels) {
    return publish_error("too_many_channels", "Channel limit reached");
  }

  const auto role = command.kind == PublishKind::kField ? vlink::kSetter : vlink::kPublisher;

  if VUNLIKELY (!valid_url(command.url, role)) {
    return publish_error("invalid_request", "Invalid topic URL");
  }

  if VUNLIKELY (!prepare_shm(command.url, use_iox_)) {
    return publish_error("shm_unavailable", "SHM URL requires IOX in the proxy configuration");
  }

  try {
    auto publisher = std::make_shared<vlink::Publisher<vlink::Bytes>>(command.url, vlink::InitType::kWithoutInit);

    if (command.kind == PublishKind::kField) {
      publisher->mark_as_setter();
    }

    publisher->set_ser_type(command.ser_type);

    if VUNLIKELY (!publisher->init()) {
      return publish_error("publish_failed", "Cannot initialize the publisher");
    }

    channels_.emplace(command.channel, Channel{
                                           .publisher = std::move(publisher),
                                           .url = command.url,
                                           .ser_type = command.ser_type,
                                           .kind = command.kind,
                                       });
    ++channels_revision_;
  } catch (const std::exception& error) {
    VLINK_LOG_E("Cannot advertise ", command.url, ": ", error.what());

    return publish_error("publish_failed", "Cannot create the publisher");
  }

  return {};
}

PublishOutcome PublishRuntime::publish(uint64_t epoch, const PublishCommand& command) {
  if VUNLIKELY (!current(epoch)) {
    return publish_error("unknown_channel", "Publishing was reset");
  }

  const auto found = channels_.find(command.channel);

  if VUNLIKELY (found == channels_.end()) {
    return publish_error("unknown_channel", "Channel is not advertised");
  }

  PublishOutcome outcome;
  const auto& publisher = found->second.publisher;
  const bool field = found->second.kind == PublishKind::kField;
  outcome.bytes = command.payload.size();
  outcome.subscribers = publisher->has_subscribers();

  if (command.has_release) {
    found->second.release_message = command.release;
  }

  try {
    outcome.delivered = publisher->publish(command.payload, field);
  } catch (const std::exception& error) {
    VLINK_LOG_E("Cannot publish ", found->second.url, ": ", error.what());

    return publish_error("publish_failed", "Publish failed");
  }

  if VUNLIKELY (!outcome.delivered && (field || (outcome.subscribers && publisher->has_subscribers()))) {
    return publish_error("publish_failed", "Publish failed");
  }

  return outcome;
}

void PublishRuntime::unadvertise(uint64_t epoch, int64_t channel) {
  if (current(epoch) && channels_.erase(channel) != 0) {
    ++channels_revision_;
  }
}

void PublishRuntime::reset() { static_cast<void>(current(reset_epoch_)); }

void PublishRuntime::release() {
  write_releases();

  channels_.clear();
  ++channels_revision_;
}

void PublishRuntime::discard_releases(uint64_t epoch) {
  uint64_t discarded = discard_epoch_.load();

  do {
    if (discarded >= epoch || discarded == epoch_ + 1) {
      return;
    }
  } while (!discard_epoch_.compare_exchange_weak(discarded, epoch));
}

void PublishRuntime::write_releases() {
  if (discard_epoch_.load() == epoch_ + 1) {
    return;
  }

  for (auto& channel : channels_) {
    if VLIKELY (channel.second.release_message.empty()) {
      continue;
    }

    try {
      const auto& publisher = channel.second.publisher;
      const bool field = channel.second.kind == PublishKind::kField;
      const bool subscribers = publisher->has_subscribers();
      const bool written = publisher->publish(channel.second.release_message, field);

      if VUNLIKELY (!written && (field || (subscribers && publisher->has_subscribers()))) {
        VLINK_LOG_E("Cannot write the release message of ", channel.second.url);
      } else {
        VLINK_LOG_I("Wrote the release message of ", channel.second.url, written ? "" : " (no subscriber)");
        ++releases_written_;
      }
    } catch (const std::exception& error) {
      VLINK_LOG_E("Cannot write the release message of ", channel.second.url, ": ", error.what());
    }

    channel.second.release_message = vlink::Bytes();
  }
}

uint64_t PublishRuntime::channels_revision() const { return channels_revision_; }

std::vector<std::string> PublishRuntime::urls() const {
  std::vector<std::string> result;
  result.reserve(channels_.size());

  for (const auto& channel : channels_) {
    result.push_back(channel.second.publisher->get_url());
  }

  return result;
}

bool PublishRuntime::request(uint64_t epoch, PublishCommand command, std::function<void(PublishOutcome)> done) {
  if VUNLIKELY (stopping_ || !requests_.is_running()) {
    return false;
  }

  const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(command.timeout_ms);

  return requests_.post_task([this, epoch, deadline, command = std::move(command), done = std::move(done)] {
    const char* failure = command.type == "call" ? "call_failed" : "field_failed";

    if VUNLIKELY (!current_requests(epoch)) {
      done(publish_error(failure, "Publishing was reset"));

      return;
    }

    PublishOutcome outcome;

    try {
      outcome = command.type == "call" ? call(epoch, command, deadline) : field_get(epoch, command, deadline);
    } catch (const std::exception& error) {
      static_cast<void>(watch(epoch, nullptr));
      VLINK_LOG_E("Publish request failed for ", command.url, ": ", error.what());
      outcome = publish_error(failure, "Request failed");
    }

    if VUNLIKELY (!outcome.code.empty() && epoch < reset_epoch_) {
      outcome = publish_error(failure, "Publishing was reset");
    }

    done(std::move(outcome));
  });
}

bool PublishRuntime::reset_requests(uint64_t epoch) {
  {
    std::scoped_lock lock(interrupt_mutex_);
    reset_epoch_ = epoch;
  }

  interrupt();

  if VUNLIKELY (stopping_ || !requests_.is_running()) {
    return false;
  }

  if (reset_pending_.exchange(true)) {
    return true;
  }

  return requests_.post_task([this] {
    reset_pending_ = false;
    static_cast<void>(current_requests(reset_epoch_));
  });
}

bool PublishRuntime::current(uint64_t epoch) {
  if VUNLIKELY (epoch < epoch_ || epoch < reset_epoch_) {
    return false;
  }

  if (epoch > epoch_) {
    if (!channels_.empty()) {
      write_releases();

      channels_.clear();
      ++channels_revision_;
    }

    epoch_ = epoch;
  }

  return true;
}

bool PublishRuntime::current_requests(uint64_t epoch) {
  if VUNLIKELY (epoch < reset_epoch_) {
    return false;
  }

  if (epoch > request_epoch_) {
    clients_.clear();
    getters_.clear();
    request_epoch_ = epoch;
  }

  return true;
}

bool PublishRuntime::watch(uint64_t epoch, std::function<void()> interrupt) {
  std::scoped_lock lock(interrupt_mutex_);

  if VUNLIKELY (interrupt && (stopping_ || epoch < reset_epoch_)) {
    return false;
  }

  interrupt_ = std::move(interrupt);
  interrupt_epoch_ = epoch;

  return true;
}

void PublishRuntime::interrupt() {
  std::scoped_lock lock(interrupt_mutex_);

  if (interrupt_) {
    interrupt_();
  }
}

void PublishRuntime::interrupt_stale() {
  std::scoped_lock lock(interrupt_mutex_);

  if VUNLIKELY (interrupt_ && interrupt_epoch_ < reset_epoch_) {
    interrupt_();
  }
}

PublishOutcome PublishRuntime::call(uint64_t epoch, const PublishCommand& command,
                                    std::chrono::steady_clock::time_point deadline) {
  const auto started = std::chrono::steady_clock::now();
  const auto remaining = [deadline] {
    return std::chrono::duration_cast<std::chrono::milliseconds>(deadline - std::chrono::steady_clock::now());
  };

  if VUNLIKELY (started >= deadline) {
    return publish_error("call_timeout", "No response before the timeout");
  }

  if VUNLIKELY (!valid_url(command.url, vlink::kClient)) {
    return publish_error("invalid_request", "Invalid service URL");
  }

  if VUNLIKELY (!prepare_shm(command.url, use_iox_)) {
    return publish_error("shm_unavailable", "SHM URL requires IOX in the proxy configuration");
  }

  const auto client = cached_node(clients_, command.url + "\n" + command.ser_type, ++request_uses_, [&command] {
    auto created = std::make_shared<CallClient>(command.url, vlink::InitType::kWithoutInit);
    created->set_ser_type(command.ser_type);

    return created->init() ? created : nullptr;
  });

  if VUNLIKELY (!client) {
    return publish_error("call_failed", "Cannot initialize the client");
  }

  const bool watched = watch(epoch, [client] { client->interrupt(); });

  if VUNLIKELY (!watched) {
    return publish_error("call_failed", stopping_ ? "Proxy is shutting down" : "Publishing was reset");
  }

  const auto wait = remaining();
  const bool connected = client->is_connected() || (wait.count() > 0 && client->wait_for_connected(wait));
  const auto left = remaining();
  vlink::Bytes response;
  const bool received =
      connected && left.count() > 0 && epoch >= reset_epoch_ && client->invoke(command.payload, response, left);
  static_cast<void>(watch(epoch, nullptr));

  const auto finished = std::chrono::steady_clock::now();
  const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(finished - started);

  if VUNLIKELY (!received && (!connected || finished >= deadline)) {
    return publish_error("call_timeout", "No response before the timeout");
  }

  if VUNLIKELY (!received) {
    return publish_error("call_failed", "Call failed");
  }

  if VUNLIKELY (response.size() > kPublishMaxBytes) {
    return publish_error("call_failed", "Response exceeds max_bytes");
  }

  PublishOutcome outcome;
  outcome.payload = vlink::Bytes::encode_to_base64(response);
  outcome.bytes = response.size();
  outcome.elapsed_ms = elapsed.count();

  return outcome;
}

PublishOutcome PublishRuntime::field_get(uint64_t epoch, const PublishCommand& command,
                                         std::chrono::steady_clock::time_point deadline) {
  if VUNLIKELY (std::chrono::steady_clock::now() >= deadline) {
    return publish_error("field_timeout", "No field value before the timeout");
  }

  if VUNLIKELY (!valid_url(command.url, vlink::kGetter)) {
    return publish_error("invalid_request", "Invalid field URL");
  }

  if VUNLIKELY (!prepare_shm(command.url, use_iox_)) {
    return publish_error("shm_unavailable", "SHM URL requires IOX in the proxy configuration");
  }

  const auto getter = cached_node(getters_, command.url + "\n" + command.ser_type, ++request_uses_, [&command] {
    auto created = std::make_shared<FieldGetter>(command.url, vlink::InitType::kWithoutInit);
    created->set_ser_type(command.ser_type);

    return created->init() ? created : nullptr;
  });

  if VUNLIKELY (!getter) {
    return publish_error("field_failed", "Cannot initialize the getter");
  }

  const bool watched = watch(epoch, [getter] { getter->interrupt(); });

  if VUNLIKELY (!watched) {
    return publish_error("field_failed", stopping_ ? "Proxy is shutting down" : "Publishing was reset");
  }

  const auto wait = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - std::chrono::steady_clock::now());
  const bool ready = wait.count() > 0 && getter->wait_for_value(wait);
  static_cast<void>(watch(epoch, nullptr));

  if VUNLIKELY (!ready) {
    return publish_error("field_timeout", "No field value before the timeout");
  }

  const auto value = getter->get();

  if VUNLIKELY (!value || value->size() > kPublishMaxBytes) {
    return publish_error("field_failed", value ? "Field value exceeds max_bytes" : "Field value is unavailable");
  }

  PublishOutcome outcome;
  outcome.payload = vlink::Bytes::encode_to_base64(*value);
  outcome.bytes = value->size();

  return outcome;
}

}  // namespace vlink::viz
