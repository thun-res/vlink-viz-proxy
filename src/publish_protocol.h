/*
 * Copyright (C) 2026 VLink Viz. All rights reserved.
 *
 * VLink Viz Proxy
 *
 */

#pragma once

#include <vlink/base/bytes.h>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <map>
#include <memory>
#include <nlohmann/json.hpp>
#include <string>
#include <string_view>

#include "http_utils.h"

namespace vlink::viz {

static constexpr unsigned kPublishVersion{1};
static constexpr unsigned kPublishMaxRateHz{50};
static constexpr size_t kPublishMaxBytes{1024 * 1024};
static constexpr size_t kPublishMaxChannels{64};
static constexpr int64_t kPublishCallTimeoutMs{10000};
static constexpr int64_t kPublishMinTimeoutMs{100};
static constexpr unsigned kPublishFrameLimit{512};
static constexpr size_t kPublishMaxCalls{4};
static constexpr size_t kPublishMaxClients{16};
static constexpr size_t kPublishMaxUrl{512};
static constexpr size_t kPublishMaxSerType{256};
static constexpr size_t kPublishMaxRequestId{64};
static constexpr int64_t kPublishMaxChannel{2147483647};
static constexpr size_t kPublishMaxPayloadText{((kPublishMaxBytes + 2) / 3) * 4};
static constexpr size_t kPublishMaxMessage{kPublishMaxPayloadText + (64 * 1024)};
static constexpr size_t kPublishMaxFrameMetadata{64 * 1024};
static constexpr size_t kPublishMaxReleaseBytes{32 * 1024};
static constexpr size_t kPublishMaxReleaseText{((kPublishMaxReleaseBytes + 2) / 3) * 4};

enum class PublishKind : uint8_t {
  kEvent,
  kField,
};

struct PublishCommand final {
  std::string type;
  std::string request_id;
  int64_t channel{0};
  std::string url;
  std::string ser_type;
  PublishKind kind{PublishKind::kEvent};
  vlink::Bytes payload;
  std::shared_ptr<const void> payload_owner;
  bool has_release{false};
  vlink::Bytes release;
  int64_t timeout_ms{kPublishCallTimeoutMs};
};

struct PublishOutcome final {
  std::string code;
  std::string message;
  bool subscribers{false};
  bool delivered{false};
  std::string payload;
  size_t bytes{0};
  int64_t elapsed_ms{0};
};

class PublishRegistry final {
 public:
  enum class Admission : uint8_t {
    kAdded,
    kExisting,
    kConflict,
    kFull,
  };

  struct Channel final {
    std::string url;
    std::string ser_type;
    PublishKind kind{PublishKind::kEvent};
    uint64_t revision{0};
    uint64_t sequence{0};
    std::deque<std::chrono::steady_clock::time_point> accepted;
  };

  Admission advertise(int64_t channel, const std::string& url, const std::string& ser_type, PublishKind kind,
                      uint64_t& revision);
  const Channel* find(int64_t channel) const;
  bool admit(int64_t channel, std::chrono::steady_clock::time_point now, uint64_t& sequence);
  bool remove(int64_t channel, uint64_t revision = 0);
  size_t clear();
  size_t size() const;

 private:
  std::map<int64_t, Channel> channels_;
  uint64_t next_revision_{0};
};

bool publish_command(const std::string& type);

const char* publish_kind_name(PublishKind kind);

nlohmann::json publish_capability();

nlohmann::json implementation_roles(uint32_t type);

bool publish_request_id(const nlohmann::json& request, std::string& id);

bool publish_frame(const std::string& message, std::string_view& metadata, std::string_view& payload,
                   RequestFailure& failure);

bool parse_publish_command(const std::string& type, const nlohmann::json& request, PublishCommand& command,
                           RequestFailure& failure, const std::string_view* frame_payload = nullptr);

nlohmann::json publish_success(const std::string& request_id, const nlohmann::json& fields);

nlohmann::json publish_failure(const std::string& request_id, const std::string& code, const std::string& message);

nlohmann::json publish_result(const PublishCommand& command, const PublishOutcome& outcome, uint64_t sequence = 0);

}  // namespace vlink::viz
