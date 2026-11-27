/*
 * Copyright (C) 2026 VLink Viz. All rights reserved.
 *
 * VLink Viz Proxy
 *
 */

#include "http_utils.h"

#include <arpa/inet.h>
#include <dirent.h>
#include <fcntl.h>
#include <sys/random.h>
#include <sys/stat.h>
#include <unistd.h>
#include <vlink/base/bytes.h>
#include <vlink/base/logger.h>
#include <vlink/base/macros.h>
#include <vlink/extension/bag_reader.h>

#include <algorithm>
#include <array>
#include <cctype>
#include <cerrno>
#include <charconv>
#include <chrono>
#include <cstdint>
#include <exception>
#include <fstream>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <regex>
#include <set>
#include <string>
#include <system_error>
#include <type_traits>
#include <unordered_map>
#include <utility>
#include <variant>
#include <vector>

#include "playback_runtime.h"

namespace vlink::viz {

template <class Process>
static auto append_process_address(nlohmann::json& output, const Process& process, int)
    -> decltype(process.ip_list, void()) {
  output["ip_list"] = process.ip_list;
}

template <class Process>
static auto append_process_address(nlohmann::json& output, const Process& process, int64_t)
    -> decltype(process.ip, void()) {
  output["ip"] = process.ip;
}

nlohmann::json status_json(const PlaybackStatus& status) {
  const auto row_json =
      [](const std::vector<std::pair<std::string, std::variant<bool, int64_t, uint64_t, double, std::string>>>& row,
         nlohmann::json output = nlohmann::json::object()) {
        for (const auto& item : row) {
          const bool identity = item.first == "generation" || item.first == "receive_loss_generation" ||
                                item.first == "revision" || item.first == "source_sequence" ||
                                item.first == "proxy_sys_time" || item.first == "proxy_boot_time" ||
                                item.first == "proxy_latency";
          std::visit(
              [&](const auto& value) {
                if constexpr (std::is_integral_v<std::decay_t<decltype(value)>> &&
                              !std::is_same_v<std::decay_t<decltype(value)>, bool>) {
                  if (identity) {
                    output[item.first] = std::to_string(value);
                  } else {
                    output[item.first] = value;
                  }
                } else {
                  output[item.first] = value;
                }
              },
              item.second);
        }

        return output;
      };

  nlohmann::json output = row_json(status.values);
  output["topics"] = status.topic_metadata ? *status.topic_metadata : nlohmann::json::array();

  size_t topic_index = 0;

  for (const auto& row : status.topics) {
    if (status.topic_metadata && topic_index < output["topics"].size()) {
      auto& topic = output["topics"][topic_index++];
      topic = row_json(row, std::move(topic));
    } else {
      output["topics"].push_back(row_json(row));
    }
  }

  output["observed_topics"] = nlohmann::json::array();

  if (!status.monitor) {
    for (const auto& row : status.observed_topics) {
      output["observed_topics"].push_back(row_json(row));
    }
  }

  if (status.monitor) {
    const auto& monitor = *status.monitor;

    for (const auto& info : monitor.topics) {
      nlohmann::json processes = nlohmann::json::array();

      for (const auto& process : info.process_list) {
        nlohmann::json row = {
            {"type", process.type},
            {"host", process.host},
            {"pid", process.pid},
            {"name", process.name},
        };
        append_process_address(row, process, 0);
        processes.push_back(std::move(row));
      }

      output["observed_topics"].push_back({
          {"url", info.url},
          {"type", info.type},
          {"ser", info.ser},
          {"status", static_cast<int>(info.status)},
          {"freq", info.freq},
          {"rate", info.rate},
          {"loss", info.loss},
          {"latency", info.latency},
          {"process_list", std::move(processes)},
      });
    }

    const auto& config = monitor.config;
    output["proxy_config"] = {
        {"callback_mode", config.callback_mode},     {"native", config.native_mode},
        {"max_packet_size", config.max_packet_size}, {"use_iox", config.use_iox},
        {"iox_monitoring", config.iox_monitoring},   {"iox_strategy", config.iox_strategy},
    };
    output["proxy_lost"] = monitor.lost ? nlohmann::json{
                                              {"total", std::to_string(monitor.lost->total)},
                                              {"lost", std::to_string(monitor.lost->lost)},
                                          }
                                        : nlohmann::json(nullptr);
    output["proxy_hostnames"] = monitor.hostnames;
    output["proxy_machineids"] = monitor.machineids;

    std::sort(output["proxy_hostnames"].begin(), output["proxy_hostnames"].end());
    std::sort(output["proxy_machineids"].begin(), output["proxy_machineids"].end());
  }

  if (output.value("source_mode", std::string{}) == "vehicle") {
    output["status"] = output.value("observing", false) ? "observing" : "stopped";

    for (const auto* field : {
             "path",
             "duration_ms",
             "progress",
             "rate",
             "loop",
             "published",
             "published_bytes",
             "published_urls",
             "reader_status",
             "jumping",
             "finished",
             "blank_duration_ms",
             "reader_timestamp_ms",
             "real_timestamp_ms",
             "split_index",
             "start_timestamp_ms",
             "timezone_minutes",
             "ready_to_publish",
         }) {
      output.erase(field);
    }
  } else if (output.value("jumping", false)) {
    output["status"] = "jumping";
  } else if (output.value("finished", false)) {
    output["status"] = "finished";
  } else if (!output.value("loaded", false)) {
    output["status"] = "stopped";
  } else {
    const int current = output.value("reader_status", 0);

    if (current == vlink::BagReader::kPlaying) {
      output["status"] = "playing";
    } else if (current == vlink::BagReader::kPaused) {
      output["status"] = "paused";
    } else if (current == vlink::BagReader::kStopped) {
      output["status"] = "stopped";
    } else {
      output["status"] = "failed";
    }
  }

  return output;
}

void coalesce_status(nlohmann::json& pending, const nlohmann::json& value) {
  if (pending.empty() || !value.value("session_delta", false)) {
    pending = value;

    return;
  }

  const bool partial = pending.value("session_delta", false);
  auto session = std::move(pending["session"]);
  auto updates = session.contains("topic_updates") ? std::move(session["topic_updates"]) : nlohmann::json::array();
  session.erase("topic_updates");
  const auto& next = value["session"];

  for (auto field = next.begin(); field != next.end(); ++field) {
    if (field.key() != "topic_updates") {
      session[field.key()] = field.value();
    }
  }

  if (next.contains("topics")) {
    updates.clear();
  }

  if (next.contains("topic_updates")) {
    std::unordered_map<std::string, size_t> positions;
    positions.reserve(updates.size() + next["topic_updates"].size());

    for (size_t index = 0; index < updates.size(); ++index) {
      positions.emplace(updates[index]["url"].get_ref<const std::string&>(), index);
    }

    for (const auto& row : next["topic_updates"]) {
      const auto& url = row["url"].get_ref<const std::string&>();
      const auto existing = positions.find(url);

      if (existing == positions.end()) {
        positions.emplace(url, updates.size());
        updates.push_back(row);
      } else {
        updates[existing->second].update(row);
      }
    }
  }

  if (session.contains("topics") && !updates.empty()) {
    std::unordered_multimap<std::string, nlohmann::json*> topics;
    topics.reserve(session["topics"].size());

    for (auto& topic : session["topics"]) {
      topics.emplace(topic["url"].get_ref<const std::string&>(), &topic);
    }

    for (const auto& row : updates) {
      const auto matching = topics.equal_range(row["url"].get_ref<const std::string&>());

      for (auto topic = matching.first; topic != matching.second; ++topic) {
        topic->second->update(row);
      }
    }
  } else if (!updates.empty()) {
    session["topic_updates"] = std::move(updates);
  }

  auto capabilities = pending.contains("capabilities") && !value.contains("capabilities")
                          ? std::move(pending["capabilities"])
                          : nlohmann::json();

  pending = value;
  pending["session"] = std::move(session);
  pending["session_delta"] = partial;

  if (!capabilities.is_null()) {
    pending["capabilities"] = std::move(capabilities);
  }
}

static bool decode_query(const std::string& value, std::string& decoded, RequestFailure& failure) {
  std::string result;

  for (size_t index = 0; index < value.size(); ++index) {
    if (value[index] == '+') {
      result.push_back(' ');
    } else if (value[index] == '%') {
      if (index + 2 >= value.size()) {
        failure = RequestFailure(400, "invalid_query", "Invalid URL encoding");

        return false;
      }

      const auto digit = [](char ch) -> int {
        if (ch >= '0' && ch <= '9') {
          return ch - '0';
        }

        if (ch >= 'a' && ch <= 'f') {
          return ch - 'a' + 10;
        }

        if (ch >= 'A' && ch <= 'F') {
          return ch - 'A' + 10;
        }

        return -1;
      };

      const int high = digit(value[index + 1]);
      const int low = digit(value[index + 2]);

      if (high < 0 || low < 0) {
        failure = RequestFailure(400, "invalid_query", "Invalid URL encoding");

        return false;
      }

      result.push_back(static_cast<char>((high * 16) + low));
      index += 2;
    } else {
      result.push_back(value[index]);
    }
  }

  if (result.find('\0') != std::string::npos) {
    failure = RequestFailure(400, "invalid_query", "Invalid query value");

    return false;
  }

  decoded = std::move(result);
  failure = {};

  return true;
}

static bool recording_suffix(const std::filesystem::path& path) {
  const auto suffix = path.extension().string();

  return suffix == ".vcap" || suffix == ".vcapx" || suffix == ".vdb" || suffix == ".vdbx";
}

static bool file_identity(const std::filesystem::path& path, RecordingFiles::Identity& identity,
                          RequestFailure& failure) {
  struct stat info{};

  if (::lstat(path.c_str(), &info) != 0 || !S_ISREG(info.st_mode)) {
    failure = RequestFailure(409, "source_changed", "Recording is no longer a regular file");

    return false;
  }

  if (info.st_size < 0) {
    failure = RequestFailure(409, "source_changed", "Recording has an invalid size");

    return false;
  }

  identity = {
      .size = static_cast<uintmax_t>(info.st_size),
      .modified_seconds = static_cast<int64_t>(info.st_mtim.tv_sec),
      .modified_nanoseconds = static_cast<int64_t>(info.st_mtim.tv_nsec),
      .device = static_cast<uint64_t>(info.st_dev),
      .inode = static_cast<uint64_t>(info.st_ino),
  };
  failure = {};

  return true;
}

RequestFailure::RequestFailure(int status_value, const std::string& code_value, const std::string& detail_value)
    : status(status_value), code(code_value), detail(detail_value) {}

bool parse_target(const std::string& resource, HttpTarget& target, RequestFailure& failure) {
  if (resource.size() > 8192) {
    failure = RequestFailure(400, "invalid_query", "Request target is too long");

    return false;
  }

  const auto question = resource.find('?');
  HttpTarget result{.path = resource.substr(0, question), .query = {}};

  if (question == std::string::npos) {
    target = std::move(result);
    failure = {};

    return true;
  }

  size_t begin = question + 1;

  while (begin < resource.size()) {
    const auto end = resource.find('&', begin);
    const auto field = resource.substr(begin, end == std::string::npos ? end : end - begin);
    const auto equal = field.find('=');
    std::string key;
    std::string value;

    if (!decode_query(field.substr(0, equal), key, failure)) {
      return false;
    }

    if (equal != std::string::npos && !decode_query(field.substr(equal + 1), value, failure)) {
      return false;
    }

    if (key.empty() || !result.query.emplace(key, value).second) {
      failure = RequestFailure(400, "invalid_query", "Duplicate or empty query parameter");

      return false;
    }

    if (end == std::string::npos) {
      break;
    }

    begin = end + 1;
  }

  target = std::move(result);
  failure = {};

  return true;
}

static std::string ipv6_host(const in6_addr& address) {
  std::array<uint16_t, 8> pieces{};

  for (size_t i = 0; i < pieces.size(); ++i) {
    pieces[i] = static_cast<uint16_t>((static_cast<unsigned>(address.s6_addr[2 * i]) << 8U) |
                                      static_cast<unsigned>(address.s6_addr[(2 * i) + 1]));
  }

  size_t longest_start = pieces.size();
  size_t longest_length = 1;

  for (size_t start = 0; start < pieces.size();) {
    if (pieces[start] != 0) {
      ++start;
      continue;
    }

    size_t end = start;

    while (end < pieces.size() && pieces[end] == 0) {
      ++end;
    }

    if (end - start > longest_length) {
      longest_start = start;
      longest_length = end - start;
    }

    start = end;
  }

  std::string host = "[";

  for (size_t i = 0; i < pieces.size();) {
    if (i == longest_start) {
      host += "::";
      i += longest_length;
      continue;
    }

    if (host.back() != '[' && host.back() != ':') {
      host += ':';
    }

    std::array<char, 4> text{};
    const auto converted = std::to_chars(text.data(), text.data() + text.size(), pieces[i], 16);
    host.append(text.data(), static_cast<size_t>(converted.ptr - text.data()));
    ++i;
  }

  return host + ']';
}

std::string normalize_origin(const std::string& origin) {
  if (origin.size() > 512) {
    return {};
  }

  static const std::regex kPattern(R"(^(https?)://([A-Za-z0-9.-]+|\[[A-Fa-f0-9:.]+\])(?::([0-9]{1,5}))?$)",
                                   std::regex::icase);
  std::smatch match;

  if (!std::regex_match(origin, match, kPattern)) {
    return {};
  }

  std::string host = match[2].str();

  if (host.front() == '[') {
    struct in6_addr address{};
    const auto literal = host.substr(1, host.size() - 2);

    if (::inet_pton(AF_INET6, literal.c_str(), &address) != 1) {
      return {};
    }

    host = ipv6_host(address);
  }

  std::ranges::transform(host, host.begin(), [](unsigned char ch) { return std::tolower(ch); });

  std::string scheme = match[1].str();
  std::ranges::transform(scheme, scheme.begin(), [](unsigned char ch) { return std::tolower(ch); });

  const unsigned default_port = scheme == "https" ? 443 : 80;
  unsigned port = default_port;

  if (match[3].matched) {
    const auto text = match[3].str();
    const auto parsed = std::from_chars(text.data(), text.data() + text.size(), port);

    if (parsed.ec != std::errc() || parsed.ptr != text.data() + text.size()) {
      return {};
    }
  }

  if (port == 0 || port > 65535) {
    return {};
  }

  return scheme + "://" + host +
         ((port == 443 && scheme == "https") || (port == 80 && scheme == "http") ? "" : ":" + std::to_string(port));
}

bool is_bootstrap_origin(const std::string& origin) { return !normalize_origin(origin).empty(); }

std::string random_hex(size_t bytes) {
  std::string raw(bytes, '\0');
  size_t offset = 0;

  while (offset < raw.size()) {
    const auto count = ::getrandom(raw.data() + offset, raw.size() - offset, 0);

    if (count < 0) {
      if (errno == EINTR) {
        continue;
      }

      VLINK_LOG_F("Cannot obtain secure operating-system randomness");
    }

    if (count == 0) {
      VLINK_LOG_F("Operating-system random source returned no data");
    }

    offset += static_cast<size_t>(count);
  }

  auto result = vlink::Bytes::convert_to_hex_str(reinterpret_cast<const uint8_t*>(raw.data()), raw.size());
  result.erase(std::ranges::remove(result, ' ').begin(), result.end());

  std::ranges::transform(result, result.begin(),
                         [](unsigned char value) { return static_cast<char>(std::tolower(value)); });

  if VUNLIKELY (result.size() != raw.size() * 2) {
    VLINK_LOG_F("Cannot format secure random bytes");
  }

  return result;
}

bool constant_time_equal(const std::string& left, const std::string& right) {
  size_t difference = left.size() ^ right.size();

  for (size_t index = 0; index < std::max(left.size(), right.size()); ++index) {
    difference |= static_cast<size_t>(static_cast<unsigned char>(index < left.size() ? left[index] : 0)) ^
                  static_cast<size_t>(static_cast<unsigned char>(index < right.size() ? right[index] : 0));
  }

  return difference == 0;
}

bool checked_path(const std::filesystem::path& root, const std::string& logical, std::filesystem::path& path,
                  RequestFailure& failure, bool directory) {
  if (logical.size() > 4096 || logical.find('\0') != std::string::npos || logical.find('\\') != std::string::npos) {
    failure = RequestFailure(400, "invalid_path", "Invalid recording path");

    return false;
  }

  std::error_code error;
  const auto root_status = std::filesystem::symlink_status(root, error);

  if (error) {
    failure = RequestFailure(404, "source_missing", "Recording root is unavailable");

    return false;
  }

  if (std::filesystem::is_symlink(root_status)) {
    failure = RequestFailure(403, "path_denied", "Recording root changed to a symbolic link");

    return false;
  }

  const std::filesystem::path relative(logical);

  if (relative.is_absolute()) {
    failure = RequestFailure(403, "path_denied", "Use a path within the configured recording root");

    return false;
  }

  std::filesystem::path candidate = root;

  for (const auto& component : relative) {
    if (component.empty() || component == "." || component == "..") {
      failure = RequestFailure(403, "path_denied", "Recording path leaves its root");

      return false;
    }

    candidate /= component;

    const auto component_status = std::filesystem::symlink_status(candidate, error);

    if (error) {
      failure = RequestFailure(404, "source_missing", "Recording path is unavailable");

      return false;
    }

    if (std::filesystem::is_symlink(component_status)) {
      failure = RequestFailure(403, "path_denied", "Symbolic links are not recording sources");

      return false;
    }
  }

  const auto resolved = std::filesystem::canonical(candidate, error);

  if (error) {
    failure = RequestFailure(404, "source_missing", "Recording path is unavailable");

    return false;
  }

  auto root_part = root.begin();
  auto source_part = resolved.begin();

  while (root_part != root.end() && source_part != resolved.end() && *root_part == *source_part) {
    ++root_part;
    ++source_part;
  }

  if (root_part != root.end()) {
    failure = RequestFailure(403, "path_denied", "Recording path leaves its root");

    return false;
  }

  const auto resolved_status = std::filesystem::status(resolved, error);

  if (error || (directory ? !std::filesystem::is_directory(resolved_status)
                          : !std::filesystem::is_regular_file(resolved_status))) {
    failure = RequestFailure(404, "source_missing", "Recording path has the wrong type");

    return false;
  }

  path = resolved;
  failure = {};

  return true;
}

bool checked_recording(const std::filesystem::path& root, const std::string& logical, RecordingFiles& files,
                       RequestFailure& failure) {
  RecordingFiles result;
  result.root = root;

  if (!checked_path(root, logical, result.path, failure)) {
    return false;
  }

  if (!recording_suffix(result.path)) {
    failure = RequestFailure(422, "unsupported", "Unsupported recording format");

    return false;
  }

  result.parts.push_back(result.path);
  RecordingFiles::Identity original_identity;

  if (!file_identity(result.path, original_identity, failure)) {
    return false;
  }

  const auto suffix = result.path.extension().string();

  if (suffix == ".vcapx" || suffix == ".vdbx") {
    static constexpr size_t kManifestLimit{8 * 1024 * 1024};

    if (original_identity.size > kManifestLimit) {
      failure = RequestFailure(422, "invalid_manifest", "Recording manifest exceeds 8 MiB");

      return false;
    }

    std::ifstream input(result.path, std::ios::binary);

    if (!input) {
      failure = RequestFailure(422, "invalid_manifest", "Cannot read recording manifest");

      return false;
    }

    std::string contents;
    char chunk[8192];

    while (input) {
      input.read(chunk, sizeof(chunk));
      const auto count = static_cast<size_t>(input.gcount());

      if (count > kManifestLimit - contents.size()) {
        failure = RequestFailure(422, "invalid_manifest", "Recording manifest exceeds 8 MiB");

        return false;
      }

      contents.append(chunk, count);
    }

    if (!input.eof()) {
      failure = RequestFailure(422, "invalid_manifest", "Cannot read recording manifest");

      return false;
    }

    const auto manifest = nlohmann::json::parse(contents, nullptr, false);

    if (manifest.is_discarded() || !manifest.is_object() || !manifest.contains("VLinkFiles") ||
        !manifest["VLinkFiles"].is_array() || manifest["VLinkFiles"].empty() || manifest["VLinkFiles"].size() > 4096) {
      failure = RequestFailure(422, "invalid_manifest", "Invalid recording manifest");

      return false;
    }

    std::set<std::filesystem::path> unique;
    auto parent = result.path.parent_path().lexically_relative(root);

    if (parent == ".") {
      parent.clear();
    }

    for (const auto& name : manifest["VLinkFiles"]) {
      if (!name.is_string()) {
        failure = RequestFailure(422, "invalid_manifest", "Invalid split filename");

        return false;
      }

      const std::filesystem::path relative(name.get<std::string>());

      if (relative.empty() || relative.is_absolute()) {
        failure = RequestFailure(403, "path_denied", "Invalid split path");

        return false;
      }

      std::filesystem::path part;

      if (!checked_path(root, (parent / relative).generic_string(), part, failure)) {
        return false;
      }

      if (part.extension() != (suffix == ".vdbx" ? ".vdb" : ".vcap") || !unique.insert(part).second) {
        failure = RequestFailure(422, "invalid_manifest", "Duplicate or incompatible recording split");

        return false;
      }

      result.parts.push_back(part);
    }
  }

  for (const auto& path : result.parts) {
    RecordingFiles::Identity identity;

    if (!file_identity(path, identity, failure)) {
      return false;
    }

    result.identities.push_back(identity);
  }

  result.identities.front() = original_identity;

  if (!verify_recording(result, failure)) {
    return false;
  }

  files = std::move(result);
  failure = {};

  return true;
}

bool verify_recording(const RecordingFiles& files, RequestFailure& failure) {
  if (files.parts.empty() || files.parts.front() != files.path || files.identities.size() != files.parts.size()) {
    failure = RequestFailure(409, "source_changed", "Recording binding is incomplete or inconsistent");

    return false;
  }

  for (size_t index = 0; index < files.parts.size(); ++index) {
    std::filesystem::path path;

    if (!checked_path(files.root, files.parts[index].lexically_relative(files.root).generic_string(), path, failure)) {
      failure = RequestFailure(409, "source_changed", "Recording path changed while being read");

      return false;
    }

    RecordingFiles::Identity identity;

    if (path != files.parts[index] || !file_identity(path, identity, failure) || identity != files.identities[index]) {
      failure = RequestFailure(409, "source_changed", "Recording changed while being read");

      return false;
    }
  }

  failure = {};

  return true;
}

bool recording_info(const RecordingFiles& files, nlohmann::json& info_result, RequestFailure& failure) {
  if (!verify_recording(files, failure)) {
    return false;
  }

  try {
    const auto reader = vlink::BagReader::create(files.path.string(), true, false);

    if (!reader) {
      failure = RequestFailure(422, "unreadable_recording", "Cannot open recording");

      return false;
    }

    const auto& info = reader->get_info();

    nlohmann::json result{
        {"file_name", info.file_name},
        {"tag_name", info.tag_name},
        {"process_name", info.process_name},
        {"date_time", info.date_time},
        {"timezone_minutes", info.timezone},
        {"time_accuracy", info.time_accuracy},
        {"file_size", info.file_size},
        {"total_raw_size", info.total_raw_size},
        {"version", info.version},
        {"storage_type", info.storage_type},
        {"compression_type", info.compression_type},
        {"start_timestamp_ms", info.start_timestamp},
        {"duration_ms", info.total_duration},
        {"blank_duration_ms", info.blank_duration},
        {"message_count", info.message_count},
        {"has_completed", info.has_completed},
        {"has_idx_elapsed", info.has_idx_elapsed},
        {"has_idx_url", info.has_idx_url},
        {"has_schema", info.has_schema},
        {"split_count", info.split_count},
        {"split_by_size", info.split_by_size},
        {"split_by_time", info.split_by_time},
        {"topics", nlohmann::json::array()},
    };

    for (const auto& meta : info.url_metas) {
      result["topics"].push_back({
          {"url", meta.url},
          {"ser_type", meta.ser_type},
          {"url_type", meta.url_type},
          {"count", meta.count},
          {"size", meta.size},
          {"loss", meta.loss},
          {"valid", meta.valid},
          {"freq", meta.freq},
      });
    }

    if (!verify_recording(files, failure)) {
      return false;
    }

    info_result = std::move(result);
    failure = {};

    return true;
  } catch (const std::exception&) {
    if (!verify_recording(files, failure)) {
      return false;
    }

    failure = RequestFailure(422, "unreadable_recording", "Cannot read recording information");

    return false;
  }
}

struct DirectoryStream final {
  explicit DirectoryStream(DIR* directory) : value(directory) {}

  ~DirectoryStream() {
    if (value) {
      ::closedir(value);
    }
  }

  DIR* value{nullptr};
  std::mutex mutex;
};

using DirectoryOffset = decltype(::telldir(std::declval<DIR*>()));

struct DirectoryCursor final {
  std::shared_ptr<DirectoryStream> stream;
  std::filesystem::path directory;
  std::string search;
  std::string revision;
  DirectoryOffset offset{0};
  std::chrono::steady_clock::time_point touched;
};

class DirectoryCursorPool final {
 public:
  std::shared_ptr<DirectoryStream> get(uint64_t id, const std::filesystem::path& directory, const std::string& search,
                                       const std::string& revision, DirectoryOffset& offset) {
    std::scoped_lock lock(mutex_);
    expire();
    const auto found = entries_.find(id);

    if (found == entries_.end() || found->second.directory != directory || found->second.search != search ||
        found->second.revision != revision) {
      return nullptr;
    }

    found->second.touched = std::chrono::steady_clock::now();
    offset = found->second.offset;

    return found->second.stream;
  }

  uint64_t put(DirectoryCursor cursor) {
    std::scoped_lock lock(mutex_);
    expire();

    while (entries_.size() >= 64) {
      const auto oldest = std::ranges::min_element(
          entries_, [](const auto& left, const auto& right) { return left.second.touched < right.second.touched; });
      entries_.erase(oldest);
    }

    do {
      ++next_;
    } while (next_ == 0 || entries_.contains(next_));

    const auto id = next_;
    cursor.touched = std::chrono::steady_clock::now();
    entries_.emplace(id, std::move(cursor));

    return id;
  }

 private:
  void expire() {
    const auto now = std::chrono::steady_clock::now();

    for (auto entry = entries_.begin(); entry != entries_.end();) {
      if (now - entry->second.touched > std::chrono::minutes(10)) {
        entry = entries_.erase(entry);
      } else {
        ++entry;
      }
    }
  }

  std::mutex mutex_;
  std::map<uint64_t, DirectoryCursor> entries_;
  uint64_t next_{0};
};

static DirectoryCursorPool& directory_cursors() {
  static DirectoryCursorPool pool;

  return pool;
}

bool browse_files(const std::filesystem::path& root, const std::string& logical, nlohmann::json& result,
                  RequestFailure& failure, const std::string& search, uint64_t cursor,
                  const std::string& directory_revision) {
  std::filesystem::path directory;

  if (!checked_path(root, logical, directory, failure, true)) {
    return false;
  }

  if (search.size() > 256 || (cursor != 0 && directory_revision.empty())) {
    failure = RequestFailure(400, "invalid_query", "Invalid directory search or cursor");

    return false;
  }

  DirectoryOffset offset = 0;
  auto owner = cursor ? directory_cursors().get(cursor, directory, search, directory_revision, offset) : nullptr;

  if (cursor && !owner) {
    failure = RequestFailure(409, "source_changed", "Directory cursor expired or its search changed");

    return false;
  }

  if (!owner) {
    const int descriptor = ::open(directory.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
    DIR* opened = descriptor < 0 ? nullptr : ::fdopendir(descriptor);

    if (!opened) {
      if (descriptor >= 0) {
        ::close(descriptor);
      }

      failure = RequestFailure(404, "source_missing", "Recording directory is unavailable");

      return false;
    }

    std::unique_ptr<DIR, void (*)(DIR*)> guarded(opened, [](DIR* value) { ::closedir(value); });
    owner = std::make_shared<DirectoryStream>(nullptr);
    owner->value = guarded.release();
  }

  std::scoped_lock listing_lock(owner->mutex);
  auto* stream = owner->value;
  const auto descriptor = ::dirfd(stream);

  if (descriptor < 0) {
    failure = RequestFailure(404, "source_missing", "Recording directory descriptor is unavailable");

    return false;
  }

  const auto revision = [](const struct stat& value) {
    return std::to_string(value.st_dev) + ":" + std::to_string(value.st_ino) + ":" +
           std::to_string(value.st_mtim.tv_sec) + ":" + std::to_string(value.st_mtim.tv_nsec) + ":" +
           std::to_string(value.st_ctim.tv_sec) + ":" + std::to_string(value.st_ctim.tv_nsec);
  };
  struct stat original{};
  struct stat named{};

  if (::fstat(descriptor, &original) != 0 || ::lstat(directory.c_str(), &named) != 0 ||
      revision(original) != revision(named) ||
      (!directory_revision.empty() && directory_revision != revision(original))) {
    failure = RequestFailure(409, "source_changed", "Recording directory changed; restart browsing");

    return false;
  }

  if (cursor != 0) {
    ::seekdir(stream, offset);
  }

  const auto ascii = [](const std::string& value) {
    return std::ranges::all_of(value, [](unsigned char character) { return character < 128; });
  };
  const auto lowercase = [](std::string value) {
    for (auto& character : value) {
      if (character >= 'A' && character <= 'Z') {
        character = static_cast<char>(character + ('a' - 'A'));
      }
    }

    return value;
  };
  const auto query = lowercase(search);
  const bool ascii_query = ascii(search);
  nlohmann::json entries = nlohmann::json::array();
  bool truncated = false;
  uint64_t next_cursor = 0;
  DirectoryOffset resume_offset = 0;
  size_t seen = 0;

  for (;;) {
    const auto before = ::telldir(stream);

    if (before < 0) {
      failure = RequestFailure(503, "unavailable", "Recording directory does not support resumable browsing");

      return false;
    }

    errno = 0;
    const auto* entry = ::readdir(stream);

    if (!entry) {
      if (errno != 0) {
        failure = RequestFailure(404, "source_missing", "Recording directory is unavailable");

        return false;
      }

      break;
    }

    const std::string name(entry->d_name);

    if (name == "." || name == "..") {
      continue;
    }

    if (++seen > 10000) {
      truncated = true;
      resume_offset = before;
      break;
    }

    if (!query.empty() && ascii_query && ascii(name) && lowercase(name).find(query) == std::string::npos) {
      continue;
    }

    struct stat info{};

    if (::fstatat(descriptor, name.c_str(), &info, AT_SYMLINK_NOFOLLOW) != 0) {
      failure = RequestFailure(409, "source_changed", "Recording directory changed while being read");

      return false;
    }

    const bool is_directory = S_ISDIR(info.st_mode);

    if (!is_directory && (!S_ISREG(info.st_mode) || !recording_suffix(std::filesystem::path(name)))) {
      continue;
    }

    if (entries.size() >= 2000) {
      truncated = true;
      resume_offset = before;
      break;
    }

    entries.push_back({
        {"name", name},
        {"path", (std::filesystem::path(logical) / name).generic_string()},
        {"directory", is_directory},
        {"size", is_directory ? nlohmann::json(nullptr) : nlohmann::json(info.st_size)},
    });
  }

  struct stat current{};

  if (::fstat(descriptor, &current) != 0 || revision(current) != revision(original)) {
    failure = RequestFailure(409, "source_changed", "Recording directory changed while being read");

    return false;
  }

  if (truncated) {
    next_cursor = directory_cursors().put(DirectoryCursor{
        .stream = owner,
        .directory = directory,
        .search = search,
        .revision = revision(original),
        .offset = resume_offset,
        .touched = {},
    });
  }

  std::ranges::sort(entries.get_ref<nlohmann::json::array_t&>(), [](const nlohmann::json& a, const nlohmann::json& b) {
    if (a["directory"] != b["directory"]) {
      return a["directory"].get<bool>();
    }

    return a["name"].get_ref<const std::string&>() < b["name"].get_ref<const std::string&>();
  });

  result = {
      {"path", logical},
      {"parent", std::filesystem::path(logical).parent_path().generic_string()},
      {"entries", std::move(entries)},
      {"search_candidates", !search.empty()},
      {"truncated", truncated},
      {"next_cursor", truncated ? nlohmann::json(std::to_string(next_cursor)) : nlohmann::json(nullptr)},
      {"directory_revision", revision(original)},
  };
  failure = {};

  return true;
}

}  // namespace vlink::viz
