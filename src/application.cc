/*
 * Copyright (C) 2026 VLink Viz. All rights reserved.
 *
 * VLink Viz Proxy
 *
 */

#include "application.h"

#include <vlink/base/bytes.h>
#include <vlink/base/logger.h>
#include <vlink/base/macros.h>
#include <vlink/extension/bag_reader.h>
#include <vlink/zerocopy/camera_frame.h>

#include <algorithm>
#include <charconv>
#include <cmath>
#include <cstring>
#include <exception>
#include <filesystem>
#include <map>
#include <memory>
#include <optional>
#include <queue>
#include <set>
#include <stdexcept>
#include <string>
#include <system_error>
#include <unordered_set>
#include <utility>

#include "application_impl.h"
#include "http_utils.h"
#include "media_compression.h"
#include "publish_protocol.h"

namespace vlink::viz {

Application::Application(const ApplicationConfig& config)
    : config_(config), instance_(random_hex(16)), latest_status_(nlohmann::json::object()) {
  std::error_code root_error;
  config_.data_root = std::filesystem::canonical(config_.data_root, root_error);

  if (root_error) {
    VLINK_CLOG_F("Cannot resolve the recording root: %s", root_error.message().c_str());
  }

  const bool root_is_directory = std::filesystem::is_directory(config_.data_root, root_error);

  if (root_error || !root_is_directory) {
    VLINK_CLOG_F("Recording root is not an accessible directory");
  }

  if (!config_.allowed_origin.empty()) {
    config_.allowed_origin = normalize_origin(config_.allowed_origin);

    if (config_.allowed_origin.empty() || !is_bootstrap_origin(config_.allowed_origin)) {
      VLINK_CLOG_F("Website Origin must be a valid HTTP or HTTPS Origin");
    }
  }

  impl_ = std::make_unique<ApplicationImpl>(*this);
}

Application::~Application() = default;

int Application::run() {
  impl_->start();
  impl_->run();

  return impl_->finish();
}

void Application::quit(bool force) { impl_->quit(force); }

nlohmann::json Application::error_body(const RequestFailure& error) {
  return {{"error_code", error.code}, {"detail", error.detail}};
}

std::string Application::topic_kind(const std::string& type) {
  for (const auto& entry : {
           std::pair<const char*, const char*>{"CameraFrame", "image"},
           std::pair<const char*, const char*>{"PointCloud", "pointcloud"},
       }) {
    const auto length = std::strlen(entry.first);

    if (type.size() >= length && type.compare(type.size() - length, length, entry.first) == 0) {
      return entry.second;
    }
  }

  return "signal";
}

bool Application::recording_allowed(const ApplicationConfig& config) { return config.mode != "preview"; }

bool Application::vehicle_allowed(const ApplicationConfig& config) { return config.mode != "playback"; }

bool Application::publish_allowed(const ApplicationConfig& config) {
  return config.allow_publish && vehicle_allowed(config);
}

nlohmann::json Application::capabilities(const ApplicationConfig& config) {
  const bool recording = recording_allowed(config);
  const bool vehicle = vehicle_allowed(config);
  auto source_modes = nlohmann::json::array();

  if (vehicle) {
    source_modes.push_back("vehicle");
  }

  if (recording) {
    source_modes.push_back("recording");
  }

  auto layouts = nlohmann::json::array();

  if (media_compression_enabled()) {
    layouts = {
        pointcloud_layout_name(PointCloudLayout::kBytePlanes),
        pointcloud_layout_name(PointCloudLayout::kDeltaBitplanes),
    };
  }

  nlohmann::json result{
      {"create", true},
      {"control", true},
      {"status", true},
      {"files", recording},
      {"recording_info", recording},
      {"single_frame", recording},
      {"previous_frame", recording},
      {"recording_storage_cache", recording},
      {"operations", true},
      {"config_read", true},
      {"config_write", false},
      {"views", true},
      {"video", true},
      {"video_lz4", media_compression_enabled() && config.playback.video_transport == "nv12"},
      {"video_transport", config.playback.video_transport},
      {"pointcloud_lz4", media_compression_enabled()},
      {"pointcloud_layouts", std::move(layouts)},
      {"lidar_downsample", config.lidar_downsample},
      {"stream_channels", {"video", "pointcloud"}},
      {"pointcloud", true},
      {"scene", false},
      {"camera_overlay", false},
      {"fields", false},
      {"faults", false},
      {"recording_preview", recording},
      {"vehicle_observation", vehicle},
      {"proxy_mode", config.mode},
      {"pair_code", !config.no_pair_code},
      {"source_modes", std::move(source_modes)},
      {"media_envelope", true},
      {"schema_reuse", true},
      {"row_reuse", true},
      {"message_size_filter", true},
      {"snapshot_metadata", true},
      {"snapshot_latest", true},
      {"message_inspection", true},
      {"receive_loss_by_topic", true},
      {"multi_viewer", true},
      {"max_clients", 8},
  };

  if (publish_allowed(config)) {
    result["publish"] = publish_capability();
  }

  return result;
}

bool Application::identity_number(const nlohmann::json& request, const char* key, int64_t& number,
                                  RequestFailure& failure) {
  if (!request.contains(key) || !request[key].is_string()) {
    failure = RequestFailure(400, "invalid_request", std::string("Expected decimal identity: ") + key);

    return false;
  }

  const auto& value = request[key].get_ref<const std::string&>();

  if (value.empty() || value.size() > 19 ||
      !std::ranges::all_of(value, [](unsigned char ch) { return ch >= '0' && ch <= '9'; })) {
    failure = RequestFailure(400, "invalid_request", "Invalid decimal identity");

    return false;
  }

  const auto result = std::from_chars(value.data(), value.data() + value.size(), number);

  if (result.ec != std::errc() || result.ptr != value.data() + value.size()) {
    failure = RequestFailure(400, "invalid_request", "Identity exceeds the supported range");

    return false;
  }

  return true;
}

bool Application::string_field(const nlohmann::json& value, const char* key, std::string& text, RequestFailure& failure,
                               size_t max_size) {
  if (!value.contains(key) || !value[key].is_string()) {
    failure = RequestFailure(400, "invalid_request", std::string("Expected string field: ") + key);

    return false;
  }

  text = value[key].get<std::string>();

  if (text.size() > max_size) {
    failure = RequestFailure(400, "invalid_request", "Request string is too long");

    return false;
  }

  return true;
}

bool Application::request_id(const nlohmann::json& request, std::string& id, RequestFailure& failure) {
  if (!string_field(request, "request_id", id, failure, 128)) {
    return false;
  }

  if (id.empty() || !std::ranges::all_of(id, [](unsigned char ch) {
        return (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') || ch == '-' ||
               ch == '_' || ch == '.';
      })) {
    failure = RequestFailure(400, "invalid_request", "request_id must contain 1 to 128 URL-safe ASCII characters");

    return false;
  }

  return true;
}

bool Application::sequence_view_snapshot(const CacheSnapshot& received, const nlohmann::json& params,
                                         const std::vector<std::string>& urls, nlohmann::json& result,
                                         RequestFailure& failure) const {
  const auto display = catalog();

  std::string cursor_text;

  if (!string_field(params, "since_sequence", cursor_text, failure, 20)) {
    return false;
  }

  if (cursor_text.empty() ||
      !std::ranges::all_of(cursor_text, [](unsigned char ch) { return ch >= '0' && ch <= '9'; })) {
    failure = RequestFailure(400, "invalid_request", "Expected a decimal sequence cursor");

    return false;
  }

  uint64_t cursor = 0;

  const auto parsed = std::from_chars(cursor_text.data(), cursor_text.data() + cursor_text.size(), cursor);

  if (parsed.ec != std::errc() || parsed.ptr != cursor_text.data() + cursor_text.size()) {
    failure = RequestFailure(400, "invalid_request", "Sequence cursor exceeds the supported range");

    return false;
  }

  if (urls.empty() || cursor > received.sequence) {
    failure = RequestFailure(400, "invalid_request", "Invalid sequence cursor or empty topic selection");

    return false;
  }

  struct Cursor final {
    const nlohmann::json* topic{nullptr};
    const std::vector<std::shared_ptr<const ReceivedFrame>>* frames{nullptr};
    size_t position{0};

    bool operator<(const Cursor& other) const {
      return (*frames)[position]->sequence > (*other.frames)[other.position]->sequence;
    }
  };

  std::priority_queue<Cursor> candidates;
  std::optional<uint64_t> earliest;
  uint64_t evicted_through = 0;

  for (const auto& url : urls) {
    const auto topic = std::find_if(display->topics.begin(), display->topics.end(),
                                    [&url](const nlohmann::json& row) { return row["url"] == url; });

    if (topic == display->topics.end()) {
      failure = RequestFailure(404, "topic_missing", "Received topic is unknown");

      return false;
    }

    if ((*topic)["kind"] != "signal") {
      failure = RequestFailure(400, "invalid_request", "Sequence pagination requires small-message topics");

      return false;
    }

    const auto evicted = received.evicted_through_sequence.find(url);

    if (evicted != received.evicted_through_sequence.end()) {
      evicted_through = std::max(evicted_through, evicted->second);
    }

    const auto& frames = received.sequence_index(url);

    if (!frames.empty()) {
      earliest = earliest ? std::min(*earliest, frames.front()->sequence) : frames.front()->sequence;
    }

    const auto first = std::ranges::upper_bound(frames, cursor, {}, [](const auto& frame) { return frame->sequence; });

    if (first != frames.end()) {
      candidates.push(
          Cursor{.topic = &*topic, .frames = &frames, .position = static_cast<size_t>(first - frames.begin())});
    }
  }

  result["has_more"] = false;
  result["through_sequence"] = std::to_string(cursor);
  result["earliest_sequence"] = earliest ? nlohmann::json(std::to_string(*earliest)) : nlohmann::json(nullptr);
  result["coverage_gap"] = evicted_through > cursor;
  result["coverage_unknown"] = false;
  result["evicted_through_sequence"] = std::to_string(evicted_through);
  size_t bytes = result.dump().size();

  while (!candidates.empty()) {
    auto candidate = candidates.top();
    candidates.pop();
    const auto& frame = (*candidate.frames)[candidate.position++];

    if (candidate.position != candidate.frames->size()) {
      candidates.push(candidate);
    }

    if (!frame->payload || frame->payload->size() > kSnapshotMessageLimit) {
      failure = RequestFailure(422, "response_limit", "A selected message cannot fit the sequence response");

      return false;
    }

    if (result["rows"].size() >= 512) {
      result["has_more"] = true;
      break;
    }

    const auto& payload = *frame->payload;
    nlohmann::json row{
        {"url", (*candidate.topic)["url"]},
        {"ser_type", (*candidate.topic)["type"]},
        {"at", std::to_string(frame->at)},
        {"source_sequence", std::to_string(frame->sequence)},
        {"payload_base64", ""},
    };
    const auto encoded_bytes = ((payload.size() + 2) / 3) * 4;
    const auto row_bytes = row.dump().size() + encoded_bytes + 1;

    if (bytes > kMaxOutput - 4096 || row_bytes > kMaxOutput - 4096 - bytes) {
      if (result["rows"].empty()) {
        failure = RequestFailure(422, "response_limit", "Snapshot metadata leaves no room for a selected message");

        return false;
      }

      result["has_more"] = true;
      break;
    }

    auto encoded = payload.empty() ? std::string{}
                                   : vlink::Bytes::encode_to_base64(vlink::Bytes::shallow_copy(
                                         reinterpret_cast<const uint8_t*>(payload.data()), payload.size()));

    if (!payload.empty() && encoded.empty()) {
      failure = RequestFailure(500, "encoding_failed", "Cannot encode the received message");

      return false;
    }

    bytes += row_bytes;
    row["payload_base64"] = std::move(encoded);
    result["rows"].push_back(std::move(row));
    result["through_sequence"] = std::to_string(frame->sequence);
  }

  if (!result["has_more"].get<bool>()) {
    result["through_sequence"] = std::to_string(received.sequence);
  }

  return true;
}

bool Application::snapshot_history(const nlohmann::json& params, const std::vector<std::string>& urls,
                                   std::vector<std::string>& history, int64_t& sample_window, RequestFailure& failure) {
  if (!parameter_integer(params, "sample_window_ms", 0, 0, 2000, sample_window, failure)) {
    return false;
  }

  if (params.contains("sample_window_ms") && (!sample_window || params.contains("since_sequence"))) {
    failure = RequestFailure(400, "invalid_request", "Invalid snapshot sample window");

    return false;
  }

  if (!params.contains("history_urls")) {
    return true;
  }

  const auto& selected = params["history_urls"];

  if (!sample_window || !selected.is_array() || selected.size() > urls.size()) {
    failure = RequestFailure(400, "invalid_request", "Invalid snapshot history selection");

    return false;
  }

  for (const auto& url : selected) {
    if (!url.is_string() || !std::ranges::binary_search(urls, url.get_ref<const std::string&>())) {
      failure = RequestFailure(400, "invalid_request", "Snapshot history topic must be selected");

      return false;
    }

    history.push_back(url.get_ref<const std::string&>());
  }

  std::ranges::sort(history);

  return true;
}

// NOLINTNEXTLINE(readability-function-size)
bool Application::raw_view_snapshot(const CacheSnapshot& received, const nlohmann::json& params, nlohmann::json& result,
                                    RequestFailure& failure) const {
  const auto display = catalog();

  int64_t anchor = 0;
  int64_t window_ms = 0;

  if (!parameter_seconds(params, "t", received.watermark_ns / 1e9, anchor, failure) ||
      !parameter_integer(params, "window_ms", 1000, 0, 1000, window_ms, failure)) {
    return false;
  }

  const auto window = window_ms * 1000000;
  std::vector<std::string> urls;

  if (params.contains("urls")) {
    if (!params["urls"].is_array() || params["urls"].size() > 512) {
      failure = RequestFailure(400, "invalid_request", "Invalid snapshot topic selection");

      return false;
    }

    for (const auto& url : params["urls"]) {
      if (!url.is_string()) {
        failure = RequestFailure(400, "invalid_request", "Invalid snapshot topic selection");

        return false;
      }

      urls.push_back(url.get<std::string>());
    }

    std::ranges::sort(urls);
    urls.erase(std::ranges::unique(urls).begin(), urls.end());
  }

  std::vector<std::string> history_urls;
  int64_t sample_window = 0;

  if (!snapshot_history(params, urls, history_urls, sample_window, failure)) {
    return false;
  }

  std::vector<std::string> latest_urls;
  int64_t latest_at = 0;

  if (params.contains("latest_urls") || params.contains("latest_at_ns")) {
    if VUNLIKELY (!params.contains("latest_urls") || !params["latest_urls"].is_array() ||
                  params["latest_urls"].size() > urls.size() || params.contains("since_sequence") ||
                  params.contains("inspection") || params.contains("selection") ||
                  !identity_number(params, "latest_at_ns", latest_at, failure)) {
      failure = RequestFailure(400, "invalid_request", "Invalid latest-frame snapshot selection");

      return false;
    }

    for (const auto& value : params["latest_urls"]) {
      if VUNLIKELY (!value.is_string() || !std::ranges::binary_search(urls, value.get<std::string>())) {
        failure = RequestFailure(400, "invalid_request", "Invalid latest-frame snapshot selection");

        return false;
      }

      latest_urls.push_back(value.get<std::string>());
    }

    std::ranges::sort(latest_urls);

    if VUNLIKELY (std::ranges::adjacent_find(latest_urls) != latest_urls.end()) {
      failure = RequestFailure(400, "invalid_request", "Invalid latest-frame snapshot selection");

      return false;
    }
  }

  const bool inspection = params.contains("inspection");
  int64_t byte_offset = 0;
  int64_t byte_length = 0;
  std::vector<std::pair<uint64_t, size_t>> byte_ranges;

  if VUNLIKELY (inspection &&
                (urls.size() != 1 || !params["inspection"].is_object() || params.contains("since_sequence") ||
                 params.contains("history_urls") || params.contains("sample_window_ms") ||
                 !parameter_integer(params["inspection"], "byte_offset", 0, 0, std::numeric_limits<int64_t>::max(),
                                    byte_offset, failure) ||
                 !parameter_integer(params["inspection"], "byte_length", 0, 0, 65536, byte_length, failure))) {
    if (failure.code.empty()) {
      failure = RequestFailure(400, "invalid_request", "Invalid message inspection projection");
    }

    return false;
  }

  if (inspection && params["inspection"].contains("byte_ranges")) {
    const auto& projection = params["inspection"];
    const auto& ranges = projection["byte_ranges"];

    if VUNLIKELY (projection.contains("byte_offset") || projection.contains("byte_length") || !ranges.is_array() ||
                  ranges.empty() || ranges.size() > 16) {
      failure = RequestFailure(400, "invalid_request", "Invalid message byte ranges");

      return false;
    }

    size_t total = 0;

    for (const auto& range : ranges) {
      int64_t offset = 0;
      int64_t length = 0;

      if VUNLIKELY (!range.is_object() || !range.contains("offset") || !range.contains("length") ||
                    !parameter_integer(range, "offset", 0, 0, std::numeric_limits<int64_t>::max(), offset, failure) ||
                    !parameter_integer(range, "length", 0, 1, 65536, length, failure) ||
                    static_cast<size_t>(length) > 65536 - total) {
        if (failure.code.empty()) {
          failure = RequestFailure(400, "invalid_request", "Message byte ranges exceed the inspection budget");
        }

        return false;
      }

      total += static_cast<size_t>(length);
      byte_ranges.emplace_back(static_cast<uint64_t>(offset), static_cast<size_t>(length));
    }
  } else if (inspection && byte_length) {
    byte_ranges.emplace_back(static_cast<uint64_t>(byte_offset), static_cast<size_t>(byte_length));
  }

  bool full_payload = false;

  if (inspection && params["inspection"].contains("full_payload")) {
    const auto& projection = params["inspection"];

    if VUNLIKELY (!projection["full_payload"].is_boolean() ||
                  (projection["full_payload"].get<bool>() &&
                   (projection.contains("byte_offset") || projection.contains("byte_length") ||
                    projection.contains("byte_ranges")))) {
      failure = RequestFailure(400, "invalid_request", "Invalid message inspection payload request");

      return false;
    }

    full_payload = projection["full_payload"].get<bool>();
  }

  if VUNLIKELY (inspection && std::none_of(display->topics.begin(), display->topics.end(),
                                           [&](const auto& topic) { return topic["url"] == urls.front(); })) {
    failure = RequestFailure(400, "invalid_request", "Message inspection requires a known topic");

    return false;
  }

  std::string selected_url;
  std::shared_ptr<const ReceivedFrame> selected_frame;

  if (params.contains("selection")) {
    const auto& selection = params["selection"];
    int64_t sequence = 0;

    if (!selection.is_object() || params.contains("since_sequence") || !selection.contains("url") ||
        !selection["url"].is_string() || !identity_number(selection, "source_sequence", sequence, failure)) {
      if (failure.code.empty()) {
        failure = RequestFailure(400, "invalid_request", "Invalid snapshot frame selection");
      }

      return false;
    }

    selected_url = selection["url"].get<std::string>();
    const auto topic = std::find_if(display->topics.begin(), display->topics.end(),
                                    [&](const nlohmann::json& row) { return row["url"] == selected_url; });

    if (!std::ranges::binary_search(urls, selected_url) || topic == display->topics.end() ||
        (!inspection && (*topic)["kind"] != "signal")) {
      failure = RequestFailure(400, "invalid_request", "Selected frame requires a selected small-message topic");

      return false;
    }

    selected_frame = received.find(selected_url, static_cast<uint64_t>(sequence));

    if (!selected_frame || !selected_frame->payload) {
      failure = RequestFailure(404, "frame_missing", "Selected source sequence is absent from this revision");

      return false;
    }
  }

  result = {
      {"origin_ns", "0"},
      {"topics", nlohmann::json::array()},
      {"schemas", nlohmann::json::array()},
      {"rows", nlohmann::json::array()},
      {"cameras", nlohmann::json::array()},
  };

  for (const auto& topic : display->topics) {
    if (urls.empty() || std::ranges::binary_search(urls, topic["url"].get_ref<const std::string&>())) {
      result["topics"].push_back(topic);
    }
  }

  size_t bytes = result.dump().size();

  if (bytes > kMaxOutput - 4096) {
    failure = RequestFailure(422, "response_limit", "Snapshot metadata exceeds the response limit");

    return false;
  }

  static constexpr const char* kKnownSchemas{"known_schemas"};
  std::vector<std::string> known_schemas;
  const bool reuse_schemas = params.contains(kKnownSchemas);

  if (reuse_schemas) {
    const auto& known = params[kKnownSchemas];

    if (!known.is_array() || known.size() > 64) {
      failure = RequestFailure(400, "invalid_parameters", "Known schemas must be an array of at most 64 names");

      return false;
    }

    for (const auto& name : known) {
      if (!name.is_string() || name.get_ref<const std::string&>().size() > 1024 ||
          !display->schemas.contains(name.get_ref<const std::string&>())) {
        failure = RequestFailure(400, "invalid_parameters", "Known schema is absent from this recording");

        return false;
      }

      known_schemas.push_back(name.get<std::string>());
    }

    result["schema_refs"] = nlohmann::json::array();
  }

  std::unordered_set<std::string> selected_types;
  selected_types.reserve(result["topics"].size());

  for (const auto& topic : result["topics"]) {
    selected_types.emplace(topic["type"].get_ref<const std::string&>());
  }

  size_t selected_schemas = 0;

  for (const auto& schema : display->schemas) {
    if (!selected_types.contains(schema.first) || display->encodings.at(schema.first) != "protobuf") {
      continue;
    }

    if (++selected_schemas > 64) {
      failure = RequestFailure(422, "response_limit", "Selected schemas exceed the snapshot count limit");

      return false;
    }

    if (reuse_schemas) {
      if (schema.first.size() + 8 > kMaxOutput - bytes) {
        failure = RequestFailure(422, "response_limit", "Recording schemas exceed the snapshot response limit");

        return false;
      }

      result["schema_refs"].push_back(schema.first);
      bytes += schema.first.size() + 8;

      if (std::ranges::find(known_schemas, schema.first) != known_schemas.end()) {
        continue;
      }
    }

    if (schema.second.size() + schema.first.size() + 128 > kMaxOutput - bytes) {
      failure = RequestFailure(422, "response_limit", "Recording schemas exceed the snapshot response limit");

      return false;
    }

    bytes += schema.second.size() + schema.first.size() + 128;
    nlohmann::json row{{"name", schema.first}, {"encoding", display->encodings.at(schema.first)}};
    row["data_base64"] = schema.second;
    result["schemas"].push_back(std::move(row));
  }

  if (params.contains("since_sequence")) {
    return sequence_view_snapshot(received, params, urls, result, failure);
  }

  std::vector<std::pair<std::string_view, uint64_t>> known_rows;
  const bool has_known_rows_param = params.contains("known_rows");

  if (has_known_rows_param) {
    const auto& known = params["known_rows"];

    if (!known.is_array() || known.size() > 512) {
      failure = RequestFailure(400, "invalid_parameters", "Known rows must contain at most 512 identities");

      return false;
    }

    known_rows.reserve(known.size());

    for (const auto& row : known) {
      int64_t sequence = 0;

      if (!row.is_object() || !row.contains("url") || !row["url"].is_string() ||
          row["url"].get_ref<const std::string&>().size() > 4096 ||
          !identity_number(row, "source_sequence", sequence, failure) || sequence < 0) {
        failure = RequestFailure(400, "invalid_parameters", "Invalid known message identity");

        return false;
      }

      known_rows.emplace_back(row["url"].get_ref<const std::string&>(), static_cast<uint64_t>(sequence));
    }

    std::ranges::sort(known_rows);
  }

  for (const auto& topic : display->topics) {
    const auto& url = topic["url"].get_ref<const std::string&>();

    if (!urls.empty() && !std::ranges::binary_search(urls, url)) {
      continue;
    }

    if (inspection) {
      const auto& frames = received.index(url);
      auto frame = selected_frame;

      if (!frame) {
        const auto next = std::ranges::upper_bound(frames, anchor, {}, [](const auto& value) { return value->at; });

        if VLIKELY (next != frames.begin()) {
          frame = *std::prev(next);
        }
      }

      if VUNLIKELY (!frame || !frame->payload) {
        failure = RequestFailure(404, "frame_missing", "No received message exists at this playback time");

        return false;
      }

      const auto& payload = *frame->payload;
      const auto& kind = topic["type"].get_ref<const std::string&>();
      const auto encoding = display->encodings.find(kind);
      const bool protobuf = encoding == display->encodings.end() ? full_payload : encoding->second == "protobuf";
      const auto encode = [&](size_t offset, size_t length) {
        if (!length) {
          return std::string{};
        }

        return vlink::Bytes::encode_to_base64(
            vlink::Bytes::shallow_copy(reinterpret_cast<const uint8_t*>(payload.data()) + offset, length));
      };
      nlohmann::json row{
          {"url", url},
          {"ser_type", kind},
          {"at", std::to_string(frame->at)},
          {"source_sequence", std::to_string(frame->sequence)},
      };

      if (protobuf) {
        const size_t encoded_len = ((payload.size() + 2) / 3) * 4;
        if VUNLIKELY (payload.size() > kSnapshotMessageLimit ||
                      encoded_len + url.size() + kind.size() + 256 > kMaxOutput - bytes) {
          failure = RequestFailure(422, "response_limit", "Selected protobuf message exceeds the inspection budget");

          return false;
        }

        row["payload_base64"] = encode(0, payload.size());

        if VUNLIKELY (!payload.empty() && row["payload_base64"].get_ref<const std::string&>().empty()) {
          failure = RequestFailure(500, "encoding_failed", "Cannot encode the selected message");

          return false;
        }

        result["rows"].push_back(std::move(row));
      } else {
        if VUNLIKELY (static_cast<uint64_t>(byte_offset) > payload.size() ||
                      std::ranges::any_of(byte_ranges,
                                          [&](const auto& range) { return range.first > payload.size(); })) {
          failure = RequestFailure(400, "invalid_request", "Message byte offset exceeds its payload length");

          return false;
        }

        const auto prefix = std::min<size_t>(512, payload.size());
        const auto tail = std::min<size_t>(16, payload.size());
        row["byte_length"] = std::to_string(payload.size());
        row["prefix_base64"] = encode(0, prefix);
        row["tail_base64"] = encode(payload.size() - tail, tail);
        row["byte_windows"] = nlohmann::json::array();

        for (const auto& range : byte_ranges) {
          const auto length = std::min<size_t>(range.second, payload.size() - range.first);

          if (length) {
            row["byte_windows"].push_back(
                {{"offset", std::to_string(range.first)}, {"data_base64", encode(range.first, length)}});
          }
        }

        if VUNLIKELY ((prefix && row["prefix_base64"].get_ref<const std::string&>().empty()) ||
                      (tail && row["tail_base64"].get_ref<const std::string&>().empty()) ||
                      std::any_of(row["byte_windows"].begin(), row["byte_windows"].end(),
                                  [](const auto& window) { return window["data_base64"] == ""; })) {
          failure = RequestFailure(500, "encoding_failed", "Cannot encode the selected message projection");

          return false;
        }

        if VUNLIKELY (row.dump().size() + 32 > kMaxOutput - bytes) {
          failure = RequestFailure(422, "response_limit", "Message projection exceeds the snapshot response budget");

          return false;
        }

        result["raw_rows"] = nlohmann::json::array({std::move(row)});
      }

      return true;
    }

    const bool sampled = sample_window != 0 && !std::ranges::binary_search(history_urls, url);
    const int64_t low = sampled ? anchor - (sample_window * 500000) : anchor - window;
    const int64_t high = sampled ? low + (sample_window * 1000000) : anchor + window;
    auto range = received.window(url, low, high);

    if (range.first != range.second && std::ranges::binary_search(latest_urls, url)) {
      // Index is strictly sorted ascending by (at, sequence); preserve first-row fallback when all rows > latest_at!
      const auto next = std::ranges::upper_bound(range.first, range.second, latest_at, {},
                                                 [](const auto& value) { return value->at; });
      const auto selected = next == range.first ? range.first : std::prev(next);
      range.first = selected;
      range.second = std::next(selected);
    }

    if (topic["kind"] == "image") {
      for (auto row = range.first; row != range.second; ++row) {
        const auto& frame = *row;

        if (!frame->payload || frame->payload->size() < 64) {
          continue;
        }

        if (result["cameras"].size() >= 512) {
          failure = RequestFailure(422, "response_limit", "Snapshot camera headers exceed the row limit");

          return false;
        }

        const auto& payload = *frame->payload;
        vlink::zerocopy::CameraFrame camera;
        const auto bytes = vlink::Bytes::shallow_copy(reinterpret_cast<const uint8_t*>(payload.data()), payload.size());

        if (!(camera << bytes)) {
          failure = RequestFailure(422, "invalid_camera", "Cannot parse the received camera frame");

          return false;
        }

        result["cameras"].push_back({
            {"url", url},
            {"at", std::to_string(frame->at)},
            {"source_sequence", std::to_string(frame->sequence)},
            {"measurement_ns", std::to_string(camera.header.time_meas)},
            {"channel", camera.channel()},
            {"height", camera.height()},
            {"width", camera.width()},
            {"type", static_cast<uint8_t>(camera.format())},
            {"stream", static_cast<uint8_t>(camera.stream())},
        });
      }

      continue;
    }

    if (topic["kind"] != "signal") {
      continue;
    }

    auto emit_signal_frame = [&](const std::shared_ptr<const ReceivedFrame>& frame) -> bool {
      if (!frame || !frame->payload) {
        return true;
      }

      if (frame->payload->size() > kSnapshotMessageLimit || result["rows"].size() >= 512) {
        failure = RequestFailure(422, "response_limit", "Snapshot message size or row count exceeds the limit");

        return false;
      }

      const auto& payload = *frame->payload;
      const bool reuse =
          !known_rows.empty() &&
          std::ranges::binary_search(known_rows, std::pair<std::string_view, uint64_t>{url, frame->sequence});
      const size_t encoded_bytes = reuse ? 0 : ((payload.size() + 2) / 3) * 4;

      if (encoded_bytes + url.size() + 256 > kMaxOutput - bytes) {
        failure = RequestFailure(422, "response_limit", "Snapshot messages exceed the response limit");

        return false;
      }

      auto encoded = reuse || payload.empty() ? std::string{}
                                              : vlink::Bytes::encode_to_base64(vlink::Bytes::shallow_copy(
                                                    reinterpret_cast<const uint8_t*>(payload.data()), payload.size()));

      if (!reuse && !payload.empty() && encoded.empty()) {
        failure = RequestFailure(500, "encoding_failed", "Cannot encode the received message");

        return false;
      }

      bytes += encoded.size() + url.size() + 256;
      nlohmann::json row{
          {"url", url},
          {"ser_type", topic["type"]},
          {"at", std::to_string(frame->at)},
          {"source_sequence", std::to_string(frame->sequence)},
      };
      if (has_known_rows_param) {
        row["payload_bytes"] = payload.size();
      }

      if (reuse) {
        row["payload_ref"] = true;
      } else {
        row["payload_base64"] = std::move(encoded);
      }

      result["rows"].push_back(std::move(row));
      return true;
    };

    if (url == selected_url) {
      if (!emit_signal_frame(selected_frame)) {
        return false;
      }
    } else {
      for (auto item = range.first; item != range.second; ++item) {
        if (!emit_signal_frame(*item)) {
          return false;
        }
      }
    }
  }

  return true;
}

std::shared_ptr<const Application::DisplayCatalog> Application::catalog() const {
  std::scoped_lock lock(catalog_mutex_);

  return catalog_;
}

void Application::publish_catalog(std::shared_ptr<const DisplayCatalog> next) {
  std::scoped_lock lock(catalog_mutex_);
  catalog_ = std::move(next);
}

bool Application::configure_display(const RecordingFiles& files, const nlohmann::json& info, RequestFailure& failure) {
  const auto reader = vlink::BagReader::create(files.path.string(), true, false);

  if (!reader) {
    failure = RequestFailure(422, "unreadable_recording", "Cannot inspect recording schemas");

    return false;
  }

  publish_catalog(std::make_shared<const DisplayCatalog>());

  auto next = std::make_shared<DisplayCatalog>();
  size_t schema_bytes = 0;

  for (const auto& schema : reader->detect_schema()) {
    if (schema.data.size() > (8 * 1024 * 1024) - schema_bytes) {
      failure = RequestFailure(422, "response_limit", "Recording schemas exceed their configured limit");

      return false;
    }

    schema_bytes += schema.data.size();
    const bool encode = schema.encoding == "protobuf" && !schema.data.empty();
    auto encoded = encode ? vlink::Bytes::encode_to_base64(schema.data) : std::string{};

    if (encode && encoded.empty()) {
      failure = RequestFailure(500, "encoding_failed", "Cannot encode the recording schema");

      return false;
    }

    next->schemas.emplace(schema.name, std::move(encoded));
    next->encodings[schema.name] = schema.encoding;
  }

  std::vector<TopicSpec> specs;

  if (info["topics"].size() > 512) {
    failure = RequestFailure(422, "response_limit", "Recording topic count exceeds the configured limit");

    return false;
  }

  for (const auto& topic : info["topics"]) {
    const auto url = topic.at("url").get<std::string>();
    const auto type = topic.at("ser_type").get<std::string>();
    const auto kind = topic_kind(type);

    specs.push_back({
        .url = url,
        .kind = kind,
        .context = kind == "signal",
        .fault = false,
        .keyframe_offset = kind == "image" ? 81 : -1,
        .keyframe_value = 1,
        .keyframe_bytes = 1,
        .format_offset = kind == "image" ? 80 : -1,
    });
    next->topics.push_back({{"url", url}, {"type", type}, {"kind", kind}, {"count", topic["count"]}});
  }

  if (!verify_recording(files, failure)) {
    return false;
  }

  publish_catalog(std::move(next));

  if (!impl_->runtime().enable_cache(std::move(specs))) {
    failure = RequestFailure(422, "view_failed", impl_->runtime().error());

    return false;
  }

  return true;
}

bool Application::configure_vehicle_display(const nlohmann::json& status, RequestFailure& failure) {
  if (!status.contains("topics") || !status["topics"].is_array() || status["topics"].size() > 512) {
    failure = RequestFailure(422, "response_limit", "Observed topic metadata exceeds the configured limit");

    return false;
  }

  const auto current = catalog();

  if (status["topics"].size() == current->topics.size() &&
      std::equal(status["topics"].begin(), status["topics"].end(), current->topics.begin(),
                 [](const nlohmann::json& topic, const nlohmann::json& previous) {
                   return topic.at("url") == previous.at("url") && topic.at("ser_type") == previous.at("type") &&
                          topic.value("roles", nlohmann::json::array()) ==
                              previous.value("roles", nlohmann::json::array());
                 })) {
    return true;
  }

  auto next = std::make_shared<DisplayCatalog>();
  next->schemas = current->schemas;
  next->encodings = current->encodings;
  auto& topics = next->topics;

  for (const auto& topic : status["topics"]) {
    const auto& url = topic.at("url").get_ref<const std::string&>();
    const auto& type = topic.at("ser_type").get_ref<const std::string&>();

    topics.push_back({
        {"url", url},
        {"type", type},
        {"ser_type", type},
        {"roles", topic.value("roles", nlohmann::json::array())},
        {"kind", topic_kind(type)},
        {"count", 0},
    });
  }

  publish_catalog(std::move(next));

  return true;
}

bool Application::view_identity(const nlohmann::json& request, nlohmann::json& identity,
                                RequestFailure& failure) const {
  if (!ready_ || session_id_.empty()) {
    failure = RequestFailure(503, "not_ready", "No source is available for display");

    return false;
  }

  std::string instance;
  std::string session;
  std::string generation;
  std::string epoch;
  std::string origin;

  if (!string_field(request, "instance_id", instance, failure, 128) ||
      !string_field(request, "session_id", session, failure, 128) ||
      !string_field(request, "generation", generation, failure, 128) ||
      !string_field(request, "view_epoch", epoch, failure, 128) ||
      !string_field(request, "data_origin", origin, failure, 32)) {
    return false;
  }

  if (instance != instance_ || session != session_id_ || generation != latest_status_.value("generation", "0") ||
      epoch != std::to_string(view_epoch_) || (origin != "proxy_received" && origin != "recording_preview")) {
    failure = RequestFailure(409, "stale_generation", "Display binding changed");

    return false;
  }

  if (origin == "recording_preview" && latest_status_.value("source_mode", "recording") != "recording") {
    failure = RequestFailure(422, "unsupported", "Vehicle observation has no recording preview");

    return false;
  }

  identity = {
      {"instance_id", instance_},
      {"session_id", session_id_},
      {"generation", latest_status_.value("generation", "0")},
      {"view_epoch", std::to_string(view_epoch_)},
      {"data_origin", origin},
  };

  return true;
}

bool Application::current_view(const nlohmann::json& identity) const {
  return identity["session_id"] == session_id_ && identity["view_epoch"] == std::to_string(view_epoch_) &&
         identity["generation"] == latest_status_.value("generation", "0");
}

bool Application::preview_selection(const std::string& view, const nlohmann::json& params,
                                    std::vector<std::string>& preview_urls, int64_t& preview_cursor,
                                    RequestFailure& failure) const {
  const auto display = catalog();

  if (view != "view_snapshot" || !params.contains("urls") || !params["urls"].is_array() || params["urls"].empty() ||
      params["urls"].size() > 512 || !identity_number(params, "since_sequence", preview_cursor, failure)) {
    if (failure.code.empty()) {
      failure = RequestFailure(400, "invalid_request", "Recording preview requires topics and a sequence cursor");
    }

    return false;
  }

  for (const auto& selected : params["urls"]) {
    if (!selected.is_string()) {
      failure = RequestFailure(400, "invalid_request", "Invalid recording preview topic selection");

      return false;
    }

    const auto url = selected.get<std::string>();
    const auto topic = std::find_if(display->topics.begin(), display->topics.end(),
                                    [&url](const auto& row) { return row["url"] == url && row["kind"] == "signal"; });

    if (topic == display->topics.end()) {
      failure = RequestFailure(400, "invalid_request", "Recording preview requires known small-message topics");

      return false;
    }

    preview_urls.push_back(url);
  }

  return true;
}

bool Application::parameter_integer(const nlohmann::json& params, const char* key, int64_t fallback, int64_t minimum,
                                    int64_t maximum, int64_t& value, RequestFailure& failure) {
  value = fallback;

  if (params.contains(key)) {
    const auto& parameter = params[key];

    if (parameter.is_string()) {
      const auto& text = parameter.get_ref<const std::string&>();
      const auto parsed = std::from_chars(text.data(), text.data() + text.size(), value);

      if (parsed.ec != std::errc() || parsed.ptr != text.data() + text.size()) {
        failure = RequestFailure(400, "invalid_request", "Invalid integer view parameter");

        return false;
      }
    } else if (parameter.is_number_integer()) {
      if (parameter.is_number_unsigned() && parameter.get<uint64_t>() > static_cast<uint64_t>(INT64_MAX)) {
        failure = RequestFailure(400, "invalid_request", "Invalid integer view parameter");

        return false;
      }

      value = parameter.get<int64_t>();
    } else {
      failure = RequestFailure(400, "invalid_request", "Invalid integer view parameter");

      return false;
    }
  }

  if (value < minimum || value > maximum) {
    failure = RequestFailure(400, "invalid_request", "View parameter is out of range");

    return false;
  }

  return true;
}

bool Application::parameter_seconds(const nlohmann::json& params, const char* key, double fallback,
                                    int64_t& nanoseconds, RequestFailure& failure) {
  double value = fallback;

  if (params.contains(key)) {
    const auto& parameter = params[key];

    if (parameter.is_string()) {
      const auto& text = parameter.get_ref<const std::string&>();
      const auto parsed = std::from_chars(text.data(), text.data() + text.size(), value);

      if (parsed.ec != std::errc() || parsed.ptr != text.data() + text.size()) {
        failure = RequestFailure(400, "invalid_request", "Invalid view time");

        return false;
      }
    } else if (parameter.is_number()) {
      value = parameter.get<double>();
    } else {
      failure = RequestFailure(400, "invalid_request", "Invalid view time");

      return false;
    }
  }

  if (!std::isfinite(value) || value < 0 || value > 86400 * 365) {
    failure = RequestFailure(400, "invalid_request", "View time is out of range");

    return false;
  }

  nanoseconds = static_cast<int64_t>(value * 1e9);

  return true;
}

nlohmann::json Application::session_snapshot(const nlohmann::json& status) const {
  if (session_id_.empty()) {
    return nullptr;
  }

  nlohmann::json result = status;
  result["id"] = session_id_;
  result["session_id"] = session_id_;
  result["instance_id"] = instance_;

  if (latest_status_.value("source_mode", "recording") == "recording") {
    result["path"] = logical_path_;
  }

  result["control_version"] = std::to_string(control_version_);
  result["revision"] = std::to_string(revision_);
  result["view_epoch"] = std::to_string(view_epoch_);
  result["data_origin"] = "proxy_received";
  result["generation"] = latest_status_.value("generation", "0");

  return result;
}

nlohmann::json Application::snapshot(const char* type, const nlohmann::json& status, bool partial) const {
  nlohmann::json result{
      {"api_version", 1},
      {"type", type},
      {"authenticated", true},
      {"sdk_ready", ready_},
      {"publication_uncertain", publication_uncertain_},
      {
          "detail",
          initialization_error_.empty() && initialized_ && !ready_ ? "Local SDK is not ready." : initialization_error_,
      },
      {"instance_id", instance_},
      {"session", session_snapshot(status)},
      {"session_delta", partial},
      {"control_version", std::to_string(control_version_)},
      {"revision", std::to_string(revision_)},
  };

  if (!partial) {
    result["capabilities"] = capabilities(config_);
  }

  return result;
}

bool Application::observe_vehicle(nlohmann::json& actual, RequestFailure& failure) {
  recording_.reset();
  publish_catalog(std::make_shared<const DisplayCatalog>());

  const auto observed = impl_->runtime().observe_vehicle();

  if (observed.values.empty()) {
    failure = RequestFailure(422, "sdk_operation_failed", impl_->runtime().error());

    return false;
  }

  recording_cache_lease_.reset();
  retained_cache_leases_.clear();

  actual = status_json(observed);

  return configure_vehicle_display(actual, failure);
}

bool Application::validate_control(const nlohmann::json& request, RequestFailure& failure) const {
  std::string session;
  std::string generation;
  std::string action;

  if (!string_field(request, "session_id", session, failure, 128) ||
      !string_field(request, "generation", generation, failure, 128) ||
      !string_field(request, "action", action, failure, 32)) {
    return false;
  }

  if (session_id_.empty() || session != session_id_ || generation != latest_status_.value("generation", "0")) {
    failure = RequestFailure(409, "stale_generation", "Playback session or generation changed");

    return false;
  }

  if (action == "set_packet_limit" || request.contains("max_message_bytes")) {
    int64_t limit = 0;

    if (!request.contains("max_message_bytes") || !request["max_message_bytes"].is_number_integer()) {
      failure = RequestFailure(400, "invalid_request", "Expected integer maximum message bytes");

      return false;
    }

    if (!parameter_integer(request, "max_message_bytes", 8388608, 0, 1073741824, limit, failure)) {
      return false;
    }
  }

  if (latest_status_.value("source_mode", "recording") == "vehicle") {
    if (action != "stop" && action != "clear" && action != "set_packet_limit") {
      failure = RequestFailure(422, "unsupported", "Vehicle observation cannot control playback");

      return false;
    }

    for (const auto* key : {"rate", "loop", "position_ms", "force_play"}) {
      if (request.contains(key)) {
        failure = RequestFailure(400, "invalid_request", "Vehicle observation does not accept playback parameters");

        return false;
      }
    }

    if (action == "clear" &&
        (latest_status_.value("status", "") != "observing" || !latest_status_.value("observing", false))) {
      failure = RequestFailure(409, "invalid_state", "Vehicle observation is not active");

      return false;
    }

    return true;
  }

  if (action != "play" && action != "pause" && action != "resume" && action != "step" && action != "previous_frame" &&
      action != "stop" && action != "seek" && action != "rate" && action != "loop" && action != "set_packet_limit") {
    failure = RequestFailure(422, "unsupported", "Unknown playback control");

    return false;
  }

  if ((action == "rate" && !request.contains("rate")) || (request.contains("rate") && !request["rate"].is_number())) {
    failure = RequestFailure(400, "invalid_request", "Expected a numeric playback rate");

    return false;
  }

  if ((action == "loop" && !request.contains("loop")) || (request.contains("loop") && !request["loop"].is_boolean()) ||
      (request.contains("force_play") && !request["force_play"].is_boolean())) {
    failure = RequestFailure(400, "invalid_request", "Expected a boolean loop or force_play field");

    return false;
  }

  if ((action == "seek" && !request.contains("position_ms")) ||
      (request.contains("position_ms") && !request["position_ms"].is_number_integer())) {
    failure = RequestFailure(400, "invalid_request", "Expected an integer playback position");

    return false;
  }

  if (request.contains("position_ms") && request["position_ms"].is_number_unsigned() &&
      request["position_ms"].get<uint64_t>() > static_cast<uint64_t>(INT64_MAX)) {
    failure = RequestFailure(400, "invalid_request", "Playback position is out of range");

    return false;
  }

  if (action == "rate" || action == "play" || action == "seek") {
    const double rate = request.value("rate", latest_status_.value("rate", 1.0));

    if (!std::isfinite(rate) || rate < 0.1 || rate > 8) {
      failure = RequestFailure(400, "invalid_request", "Playback rate must be between 0.1 and 8");

      return false;
    }
  }

  if (action == "seek" || action == "play") {
    const auto position = request.value("position_ms", int64_t{0});

    if (position < 0 || position > latest_status_.value("duration_ms", int64_t{0})) {
      failure = RequestFailure(400, "invalid_request", "Playback position is out of range");

      return false;
    }
  }

  return true;
}

bool Application::validate_runtime_control(const nlohmann::json& request, const nlohmann::json& before,
                                           bool& source_invalidated, RequestFailure& operation_failure) {
  if (request["generation"] != before.value("generation", "0")) {
    operation_failure = RequestFailure(409, "stale_generation", "Playback generation changed before execution");

    return false;
  }

  const auto action = request["action"].get<std::string>();

  if (before.value("source_mode", "recording") == "vehicle") {
    if (action != "stop" && action != "clear" && action != "set_packet_limit") {
      operation_failure = RequestFailure(422, "unsupported", "Vehicle observation cannot control playback");

      return false;
    }

    if (action == "clear" && (before.value("status", "") != "observing" || !before.value("observing", false))) {
      operation_failure = RequestFailure(409, "invalid_state", "Vehicle observation is not active");

      return false;
    }

    return true;
  }

  if (action == "clear") {
    operation_failure = RequestFailure(422, "unsupported", "Unknown playback control");

    return false;
  }

  if (action != "pause" && action != "stop") {
    if (!recording_) {
      source_invalidated = true;
      operation_failure = RequestFailure(409, "source_changed", "Recording binding is unavailable");

      return false;
    }

    if (!verify_recording(*recording_, operation_failure)) {
      source_invalidated = true;
      recording_.reset();

      return false;
    }

    if (recording_cache_lease_ && !recording_cache_lease_->unchanged()) {
      source_invalidated = true;
      recording_.reset();
      operation_failure = RequestFailure(409, "source_changed", "Buffered recording changed");

      return false;
    }
  }

  if ((action == "step" || (action == "previous_frame" && before.value("status", "") != "finished")) &&
      before.value("status", "") != "paused" && before.value("status", "") != "playing") {
    operation_failure = RequestFailure(409, "invalid_state", "Single-frame playback requires an active recording");

    return false;
  }

  if (action == "resume" && before.value("status", "") != "paused") {
    operation_failure = RequestFailure(409, "invalid_state", "Only a paused recording can resume");

    return false;
  }

  if (action == "pause" && before.value("status", "") != "playing") {
    operation_failure = RequestFailure(409, "invalid_state", "Only a playing recording can pause");

    return false;
  }

  return true;
}

bool Application::validate_create(const nlohmann::json& request, std::string& next_path, RequestFailure& failure) {
  if (request.contains("source_mode") && !request["source_mode"].is_string()) {
    failure = RequestFailure(400, "invalid_request", "Expected a string source mode");

    return false;
  }

  const auto mode = request.value("source_mode", "recording");

  if (mode != "recording" && mode != "vehicle") {
    failure = RequestFailure(422, "unsupported", "Unknown source mode");

    return false;
  }

  if VUNLIKELY (mode == "recording" && !recording_allowed(config_)) {
    failure = RequestFailure(403, "mode_disallowed",
                             "Recording playback is disabled; this proxy was started with --mode preview");

    return false;
  }

  if VUNLIKELY (mode == "vehicle" && !vehicle_allowed(config_)) {
    failure = RequestFailure(403, "mode_disallowed",
                             "Live vehicle preview is disabled; this proxy was started with --mode playback");

    return false;
  }

  if (request.contains("native_mode") && !request["native_mode"].is_boolean()) {
    failure = RequestFailure(400, "invalid_request", "Expected a boolean native playback mode");

    return false;
  }

  if (request.contains("allow_slow_source") && !request["allow_slow_source"].is_boolean()) {
    failure = RequestFailure(400, "invalid_request", "Expected a boolean slow source override");

    return false;
  }

  if (!request.contains("session_id") ||
      (session_id_.empty() ? !request["session_id"].is_null() : request["session_id"] != session_id_)) {
    failure = RequestFailure(409, "source_changed", "Current session changed");

    return false;
  }

  const auto status = latest_status_.value("status", "stopped");

  if (!session_id_.empty() &&
      (status == "playing" || status == "paused" || status == "jumping" || status == "observing")) {
    failure = RequestFailure(409, "busy", "Stop the current source before replacing it");

    return false;
  }

  int64_t message_limit = 0;

  if (request.contains("max_message_bytes") && !request["max_message_bytes"].is_number_integer()) {
    failure = RequestFailure(400, "invalid_request", "Expected integer maximum message bytes");

    return false;
  }

  if (!parameter_integer(request, "max_message_bytes", 8388608, 0, 1073741824, message_limit, failure)) {
    return false;
  }

  if (mode == "vehicle") {
    for (const auto* key :
         {"path", "urls", "native_mode", "rate", "loop", "position_ms", "force_play", "allow_slow_source"}) {
      if (request.contains(key)) {
        failure = RequestFailure(400, "invalid_request", "Vehicle observation does not accept recording parameters");

        return false;
      }
    }

    next_path.clear();

    return true;
  }

  if (!string_field(request, "path", next_path, failure)) {
    return false;
  }

  if (request.contains("urls") && (!request["urls"].is_array() || request["urls"].size() > 512)) {
    failure = RequestFailure(400, "invalid_request", "Topic selection exceeds its limit");

    return false;
  }

  if (request.contains("urls")) {
    for (const auto& url : request["urls"]) {
      if (!url.is_string() || url.get_ref<const std::string&>().size() > 4096) {
        failure = RequestFailure(400, "invalid_request", "Invalid topic URL");

        return false;
      }
    }
  }

  return true;
}

bool Application::check_playback_source(const nlohmann::json& request, const std::string& next_path,
                                        RecordingFiles& files, nlohmann::json& info, std::vector<std::string>& urls,
                                        RequestFailure& operation_failure) const {
  if (!checked_recording(config_.data_root, next_path, files, operation_failure) ||
      !recording_info(files, info, operation_failure)) {
    return false;
  }

  if (!info.value("has_completed", false)) {
    operation_failure = RequestFailure(422, "incomplete_recording", "Recording is not complete");

    return false;
  }

  if (request.contains("urls")) {
    urls = request["urls"].get<std::vector<std::string>>();
  }

  for (const auto& url : urls) {
    if (std::none_of(info["topics"].begin(), info["topics"].end(),
                     [&url](const auto& topic) { return topic["url"] == url && topic["url_type"] != "Method"; })) {
      operation_failure = RequestFailure(400, "invalid_request", "Selected topic is not publishable in this recording");
      return false;
    }
  }

  if (!verify_recording(files, operation_failure)) {
    return false;
  }

  return true;
}

nlohmann::json Application::operation_session() const {
  if (session_id_.empty()) {
    return nullptr;
  }

  const auto state = session_snapshot(latest_status_);
  nlohmann::json result = nlohmann::json::object();

  for (const auto* key : {
           "id",
           "session_id",
           "instance_id",
           "source_mode",
           "observing",
           "path",
           "generation",
           "control_version",
           "revision",
           "status",
           "position_ms",
           "duration_ms",
           "published",
           "received",
       }) {
    if (state.contains(key)) {
      result[key] = state[key];
    }
  }

  return result;
}

Application::OperationOutcome Application::execute_operation(const nlohmann::json& request, const std::string& type,
                                                             const std::string& next_path, double previous_rate,
                                                             bool previous_loop) {
  OperationOutcome outcome;

  RequestFailure operation_failure;

  try {
    const auto execute = [&]() -> bool {
      if (type == "create") {
        if (!impl_->runtime().set_packet_limit(request.value("max_message_bytes", uint64_t{8388608}), false)) {
          operation_failure = RequestFailure(400, "invalid_request", impl_->runtime().error());

          return false;
        }

        if (request.value("source_mode", "recording") == "vehicle") {
          outcome.load_attempted = true;

          return observe_vehicle(outcome.actual, operation_failure);
        }

        RecordingFiles files;
        nlohmann::json info;
        std::vector<std::string> urls;

        if (!check_playback_source(request, next_path, files, info, urls, operation_failure)) {
          return false;
        }

        const auto lease = impl_->recording_cache().get_ready(files);

        if (!lease && impl_->recording_cache().should_cache(files) && !request.value("allow_slow_source", false)) {
          operation_failure = RequestFailure(409, "recording_not_prepared", "Buffer this recording before playback");
          return false;
        }

        if (lease && !lease->unchanged()) {
          operation_failure = RequestFailure(409, "source_changed", "Buffered recording changed");

          return false;
        }

        const auto& playback_files = lease ? lease->kFiles : files;

        if (retained_cache_leases_.size() >= 8) {
          operation_failure = RequestFailure(503, "sdk_operation_failed",
                                             "Recording shutdown was not confirmed; restart the local service");
          return false;
        }

        outcome.load_attempted = true;
        recording_.reset();

        if (recording_cache_lease_ && std::ranges::none_of(retained_cache_leases_, [this](const auto& old) {
              return old->kFiles.path == recording_cache_lease_->kFiles.path;
            })) {
          retained_cache_leases_.push_back(recording_cache_lease_);
        }

        recording_cache_lease_ = lease;
        const auto loaded =
            impl_->runtime().load(playback_files.path.string(), urls, request.value("native_mode", true));

        if (loaded.values.empty()) {
          operation_failure = RequestFailure(422, "sdk_operation_failed", impl_->runtime().error());

          return false;
        }

        retained_cache_leases_.clear();

        if (!verify_recording(files, operation_failure) || (lease && !lease->unchanged())) {
          if (operation_failure.code.empty()) {
            operation_failure = RequestFailure(409, "source_changed", "Buffered recording changed");
          }

          return false;
        }

        if (!configure_display(playback_files, info, operation_failure) ||
            !verify_recording(files, operation_failure) || (lease && !lease->unchanged())) {
          if (operation_failure.code.empty()) {
            operation_failure = RequestFailure(409, "source_changed", "Buffered recording changed");
          }

          return false;
        }

        recording_ = files;
      } else {
        const auto before = status_json(impl_->runtime().status());

        if (!validate_runtime_control(request, before, outcome.source_invalidated, operation_failure)) {
          return false;
        }

        const auto action = request["action"].get<std::string>();

        bool applied = false;

        if (action == "play") {
          applied = impl_->runtime().play(request.value("rate", previous_rate), request.value("loop", previous_loop),
                                          request.value("position_ms", int64_t{0}));
        } else if (action == "pause") {
          applied = impl_->runtime().pause();
        } else if (action == "step" || action == "previous_frame") {
          applied = impl_->runtime().step(action == "previous_frame");
        } else if (action == "resume") {
          applied = impl_->runtime().resume();
        } else if (action == "stop") {
          applied = impl_->runtime().stop();
        } else if (action == "clear") {
          outcome.load_attempted = true;

          return observe_vehicle(outcome.actual, operation_failure);
        } else if (action == "seek") {
          applied = impl_->runtime().seek(request.value("position_ms", int64_t{0}),
                                          request.value("rate", previous_rate), request.value("force_play", false));
        } else if (action == "rate") {
          applied = impl_->runtime().set_rate(request.at("rate").get<double>());
        } else if (action == "set_packet_limit") {
          applied = impl_->runtime().set_packet_limit(request.at("max_message_bytes").get<uint64_t>());
        } else if (action == "loop") {
          applied = impl_->runtime().set_loop(request.at("loop").get<bool>());
        }

        if (!applied) {
          operation_failure = RequestFailure(422, "sdk_operation_failed", impl_->runtime().error());

          return false;
        }
      }

      outcome.actual = status_json(impl_->runtime().status());

      return true;
    };

    outcome.success = execute();

    if (!outcome.success) {
      outcome.result = error_body(operation_failure);
    }
  } catch (const std::invalid_argument& failure) {
    outcome.result = {{"error_code", "invalid_request"}, {"detail", failure.what()}};
  } catch (const std::exception& failure) {
    VLINK_LOG_E("Playback operation failed: ", failure.what());
    outcome.result = {
        {"error_code", "sdk_operation_failed"},
        {"detail", "Playback operation failed; inspect the local terminal"},
    };
  }

  if (!outcome.success && (outcome.load_attempted || outcome.source_invalidated)) {
    recording_.reset();

    if (!impl_->runtime().stop()) {
      outcome.stop_failed = true;
      VLINK_LOG_E("Playback recovery stop failed: ", impl_->runtime().error());
    }
  }

  if (!outcome.success) {
    outcome.actual = status_json(impl_->runtime().status());
  }

  if (outcome.actual.is_object() && !outcome.actual.value("loaded", false)) {
    outcome.stop_failed = false;
  }

  if (outcome.stop_failed) {
    outcome.success = false;
    outcome.result = {
        {"error_code", "stop_failed"},
        {"detail", "Playback stop was not confirmed; shut down the local service before retrying"},
    };
  }

  return outcome;
}

}  // namespace vlink::viz
