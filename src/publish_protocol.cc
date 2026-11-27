/*
 * Copyright (C) 2026 VLink Viz. All rights reserved.
 *
 * VLink Viz Proxy
 *
 */

#include "publish_protocol.h"

#include <vlink/base/bytes.h>
#include <vlink/base/macros.h>
#include <vlink/impl/types.h>

#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <map>
#include <nlohmann/json.hpp>
#include <string>
#include <string_view>
#include <utility>

#include "http_utils.h"
#include "media_wire.h"

namespace vlink::viz {

static bool publish_string(const nlohmann::json& request, const char* key, size_t max_size, bool required_value,
                           std::string& text, RequestFailure& failure) {
  if VUNLIKELY (!request.contains(key) || !request[key].is_string()) {
    failure = RequestFailure(400, "invalid_request", std::string("Expected string field: ") + key);

    return false;
  }

  const auto& value = request[key].get_ref<const std::string&>();

  if VUNLIKELY (value.size() > max_size || (required_value && value.empty())) {
    failure = RequestFailure(400, "invalid_request", std::string("Invalid string length: ") + key);

    return false;
  }

  text = value;

  return true;
}

static bool publish_integer(const nlohmann::json& request, const char* key, int64_t minimum, int64_t maximum,
                            int64_t& number, RequestFailure& failure) {
  if VUNLIKELY (!request.contains(key) || !request[key].is_number_integer()) {
    failure = RequestFailure(400, "invalid_request", std::string("Expected integer field: ") + key);

    return false;
  }

  const auto& value = request[key];
  const bool in_range = value.is_number_unsigned() ? value.get<uint64_t>() <= static_cast<uint64_t>(maximum) &&
                                                         value.get<uint64_t>() >= static_cast<uint64_t>(minimum)
                                                   : value.get<int64_t>() >= minimum && value.get<int64_t>() <= maximum;

  if VUNLIKELY (!in_range) {
    failure = RequestFailure(400, "invalid_request", std::string("Integer field is out of range: ") + key);

    return false;
  }

  number = value.get<int64_t>();

  return true;
}

static bool publish_payload(const nlohmann::json& request, const std::string_view* frame_payload, vlink::Bytes& payload,
                            RequestFailure& failure) {
  if (frame_payload != nullptr) {
    if VUNLIKELY (request.contains("payload")) {
      failure = RequestFailure(400, "invalid_request", "A binary frame carries its payload after the metadata");

      return false;
    }

    if VUNLIKELY (frame_payload->size() > kPublishMaxBytes) {
      failure = RequestFailure(413, "payload_too_large", "Payload exceeds max_bytes");

      return false;
    }

    const auto* data = reinterpret_cast<const uint8_t*>(frame_payload->data());
    payload = frame_payload->empty() ? vlink::Bytes() : vlink::Bytes::shallow_copy(data, frame_payload->size());

    return true;
  }

  if VUNLIKELY (!request.contains("payload") || !request["payload"].is_string()) {
    failure = RequestFailure(400, "invalid_request", "Expected string field: payload");

    return false;
  }

  const auto& text = request["payload"].get_ref<const std::string&>();

  if VUNLIKELY (text.size() > kPublishMaxPayloadText) {
    failure = RequestFailure(413, "payload_too_large", "Payload exceeds max_bytes");

    return false;
  }

  payload = text.empty() ? vlink::Bytes() : vlink::Bytes::decode_from_base64(text);

  if VUNLIKELY (!text.empty() && payload.empty()) {
    failure = RequestFailure(400, "invalid_payload", "Payload is not valid base64");

    return false;
  }

  if VUNLIKELY (payload.size() > kPublishMaxBytes) {
    failure = RequestFailure(413, "payload_too_large", "Payload exceeds max_bytes");

    return false;
  }

  return true;
}

static bool publish_release(const nlohmann::json& value, vlink::Bytes& release, RequestFailure& failure) {
  if VUNLIKELY (!value.is_string()) {
    failure = RequestFailure(400, "invalid_request", "Expected string field: release");

    return false;
  }

  const auto& text = value.get_ref<const std::string&>();

  if VUNLIKELY (text.size() > kPublishMaxReleaseText) {
    failure = RequestFailure(413, "payload_too_large", "Release payload exceeds max_release_bytes");

    return false;
  }

  release = text.empty() ? vlink::Bytes() : vlink::Bytes::decode_from_base64(text);

  if VUNLIKELY (!text.empty() && release.empty()) {
    failure = RequestFailure(400, "invalid_payload", "Release payload is not valid base64");

    return false;
  }

  if VUNLIKELY (release.size() > kPublishMaxReleaseBytes) {
    failure = RequestFailure(413, "payload_too_large", "Release payload exceeds max_release_bytes");

    return false;
  }

  return true;
}

PublishRegistry::Admission PublishRegistry::advertise(int64_t channel, const std::string& url,
                                                      const std::string& ser_type, PublishKind kind,
                                                      uint64_t& revision) {
  const auto found = channels_.find(channel);

  if (found != channels_.end()) {
    if VUNLIKELY (found->second.url != url || found->second.ser_type != ser_type || found->second.kind != kind) {
      return Admission::kConflict;
    }

    revision = found->second.revision;

    return Admission::kExisting;
  }

  if VUNLIKELY (channels_.size() >= kPublishMaxChannels) {
    return Admission::kFull;
  }

  revision = ++next_revision_;

  Channel entry;
  entry.url = url;
  entry.ser_type = ser_type;
  entry.kind = kind;
  entry.revision = revision;
  channels_.emplace(channel, std::move(entry));

  return Admission::kAdded;
}

const PublishRegistry::Channel* PublishRegistry::find(int64_t channel) const {
  const auto found = channels_.find(channel);

  return found == channels_.end() ? nullptr : &found->second;
}

bool PublishRegistry::admit(int64_t channel, std::chrono::steady_clock::time_point now, uint64_t& sequence) {
  const auto found = channels_.find(channel);

  if VUNLIKELY (found == channels_.end()) {
    return false;
  }

  auto& accepted = found->second.accepted;

  while (!accepted.empty() && now - accepted.front() >= std::chrono::seconds(1)) {
    accepted.pop_front();
  }

  if VUNLIKELY (accepted.size() >= kPublishMaxRateHz) {
    return false;
  }

  accepted.push_back(now);
  sequence = ++found->second.sequence;

  return true;
}

bool PublishRegistry::remove(int64_t channel, uint64_t revision) {
  const auto found = channels_.find(channel);

  if VUNLIKELY (found == channels_.end() || (revision != 0 && found->second.revision != revision)) {
    return false;
  }

  channels_.erase(found);

  return true;
}

size_t PublishRegistry::clear() {
  const auto removed = channels_.size();
  channels_.clear();

  return removed;
}

size_t PublishRegistry::size() const { return channels_.size(); }

bool publish_command(const std::string& type) {
  return type == "advertise" || type == "publish" || type == "unadvertise" || type == "call" || type == "field_get" ||
         type == "stop_all";
}

const char* publish_kind_name(PublishKind kind) { return kind == PublishKind::kField ? "field" : "event"; }

nlohmann::json publish_capability() {
  return {
      {"version", kPublishVersion},
      {"max_rate_hz", kPublishMaxRateHz},
      {"max_bytes", kPublishMaxBytes},
      {"max_channels", kPublishMaxChannels},
      {"call_timeout_ms", kPublishCallTimeoutMs},
      {"event", true},
      {"field", true},
      {"method", true},
      {"binary_payload", true},
      {"release", true},
      {"max_release_bytes", kPublishMaxReleaseBytes},
  };
}

nlohmann::json implementation_roles(uint32_t type) {
  static constexpr std::array<std::pair<uint32_t, const char*>, 6> kRoles{
      std::pair<uint32_t, const char*>{vlink::kPublisher, "publisher"},
      std::pair<uint32_t, const char*>{vlink::kSubscriber, "subscriber"},
      std::pair<uint32_t, const char*>{vlink::kSetter, "setter"},
      std::pair<uint32_t, const char*>{vlink::kGetter, "getter"},
      std::pair<uint32_t, const char*>{vlink::kServer, "server"},
      std::pair<uint32_t, const char*>{vlink::kClient, "client"},
  };
  auto roles = nlohmann::json::array();

  for (const auto& role : kRoles) {
    if ((type & role.first) != 0) {
      roles.push_back(role.second);
    }
  }

  return roles;
}

bool publish_request_id(const nlohmann::json& request, std::string& id) {
  if VUNLIKELY (!request.contains("request_id") || !request["request_id"].is_string()) {
    return false;
  }

  const auto& value = request["request_id"].get_ref<const std::string&>();

  if VUNLIKELY (value.empty() || value.size() > kPublishMaxRequestId) {
    return false;
  }

  id = value;

  return true;
}

bool publish_frame(const std::string& message, std::string_view& metadata, std::string_view& payload,
                   RequestFailure& failure) {
  failure = RequestFailure(400, "invalid_request", "Invalid binary publish frame");

  if VUNLIKELY (message.size() < kMediaPrefixBytes || message.compare(0, 4, "VLWS") != 0) {
    return false;
  }

  const auto get = [&message](size_t offset, unsigned bytes) {
    uint64_t value = 0;

    for (unsigned i = 0; i < bytes; ++i) {
      value |= static_cast<uint64_t>(static_cast<unsigned char>(message[offset + i])) << (8 * i);
    }

    return value;
  };

  const auto metadata_size = get(8, 4);
  const auto payload_size = get(12, 8);

  if VUNLIKELY (get(4, 2) != 1 || get(6, 2) != 0 || metadata_size == 0 || metadata_size > kPublishMaxFrameMetadata ||
                payload_size > message.size() || message.size() - kMediaPrefixBytes != metadata_size + payload_size) {
    return false;
  }

  const std::string_view frame(message);
  metadata = frame.substr(kMediaPrefixBytes, metadata_size);
  payload = frame.substr(kMediaPrefixBytes + metadata_size);

  return true;
}

bool parse_publish_command(const std::string& type, const nlohmann::json& request, PublishCommand& command,
                           RequestFailure& failure, const std::string_view* frame_payload) {
  command = PublishCommand{};
  command.type = type;

  if VUNLIKELY (!publish_command(type)) {
    failure = RequestFailure(422, "invalid_request", "Unknown publish command");

    return false;
  }

  if VUNLIKELY (!publish_request_id(request, command.request_id)) {
    failure = RequestFailure(400, "invalid_request", "request_id must contain 1 to 64 characters");

    return false;
  }

  if (type == "advertise" || type == "publish" || type == "unadvertise") {
    if VUNLIKELY (!publish_integer(request, "channel", 1, kPublishMaxChannel, command.channel, failure)) {
      return false;
    }
  }

  if (type == "advertise" || type == "call" || type == "field_get") {
    if VUNLIKELY (!publish_string(request, "url", kPublishMaxUrl, true, command.url, failure) ||
                  !publish_string(request, "ser_type", kPublishMaxSerType, false, command.ser_type, failure)) {
      return false;
    }
  }

  if (type == "advertise") {
    std::string kind;

    if VUNLIKELY (!publish_string(request, "kind", 16, true, kind, failure)) {
      return false;
    }

    if VUNLIKELY (kind != "event" && kind != "field") {
      failure = RequestFailure(400, "invalid_request", "kind must be event or field");

      return false;
    }

    command.kind = kind == "field" ? PublishKind::kField : PublishKind::kEvent;
  }

  if (type == "publish" || type == "call") {
    if VUNLIKELY (!publish_payload(request, frame_payload, command.payload, failure)) {
      return false;
    }
  }

  if (type == "publish" && request.contains("release")) {
    if VUNLIKELY (!publish_release(request["release"], command.release, failure)) {
      return false;
    }

    command.has_release = true;
  }

  if ((type == "call" || type == "field_get") && request.contains("timeout_ms")) {
    if VUNLIKELY (!publish_integer(request, "timeout_ms", kPublishMinTimeoutMs, kPublishCallTimeoutMs,
                                   command.timeout_ms, failure)) {
      return false;
    }
  }

  return true;
}

nlohmann::json publish_success(const std::string& request_id, const nlohmann::json& fields) {
  nlohmann::json reply{{"api_version", 1}, {"type", "publish_result"}, {"request_id", request_id}, {"ok", true}};

  for (const auto& field : fields.items()) {
    reply[field.key()] = field.value();
  }

  return reply;
}

nlohmann::json publish_failure(const std::string& request_id, const std::string& code, const std::string& message) {
  return {
      {"api_version", 1},
      {"type", "publish_result"},
      {"request_id", request_id},
      {"ok", false},
      {"error", {{"code", code}, {"message", message}}},
  };
}

nlohmann::json publish_result(const PublishCommand& command, const PublishOutcome& outcome, uint64_t sequence) {
  if (!outcome.code.empty()) {
    return publish_failure(command.request_id, outcome.code, outcome.message);
  }

  if (command.type == "advertise") {
    return publish_success(
        command.request_id,
        {{"channel", command.channel}, {"url", command.url}, {"kind", publish_kind_name(command.kind)}});
  }

  if (command.type == "publish") {
    return publish_success(command.request_id, {
                                                   {"channel", command.channel},
                                                   {"bytes", outcome.bytes},
                                                   {"subscribers", outcome.subscribers},
                                                   {"delivered", outcome.delivered},
                                                   {"sequence", sequence},
                                               });
  }

  if (command.type == "call") {
    return publish_success(
        command.request_id,
        {{"payload", outcome.payload}, {"bytes", outcome.bytes}, {"elapsed_ms", outcome.elapsed_ms}});
  }

  if (command.type == "field_get") {
    return publish_success(command.request_id, {{"payload", outcome.payload}, {"bytes", outcome.bytes}});
  }

  return publish_success(command.request_id, {{"channel", command.channel}});
}

}  // namespace vlink::viz
