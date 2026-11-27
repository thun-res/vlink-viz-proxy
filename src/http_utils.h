/*
 * Copyright (C) 2026 VLink Viz. All rights reserved.
 *
 * VLink Viz Proxy
 *
 */

#pragma once

#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <map>
#include <nlohmann/json.hpp>
#include <string>
#include <vector>

namespace vlink::viz {

struct PlaybackStatus;

struct RequestFailure final {
  RequestFailure() = default;
  RequestFailure(int status, const std::string& code, const std::string& detail);

  int status{0};
  std::string code;
  std::string detail;
};

struct HttpTarget final {
  std::string path;
  std::map<std::string, std::string> query;
};

struct RecordingFiles final {
  struct Identity final {
    uintmax_t size{0};
    int64_t modified_seconds{0};
    int64_t modified_nanoseconds{0};
    uint64_t device{0};
    uint64_t inode{0};

    bool operator==(const Identity& other) const {
      return size == other.size && modified_seconds == other.modified_seconds &&
             modified_nanoseconds == other.modified_nanoseconds && device == other.device && inode == other.inode;
    }

    bool operator!=(const Identity& other) const { return !(*this == other); }
  };

  std::filesystem::path root;
  std::filesystem::path path;

  std::vector<std::filesystem::path> parts;
  std::vector<Identity> identities;
};

nlohmann::json status_json(const PlaybackStatus& status);

void coalesce_status(nlohmann::json& pending, const nlohmann::json& value);

bool parse_target(const std::string& resource, HttpTarget& target, RequestFailure& failure);

std::string normalize_origin(const std::string& origin);
bool is_bootstrap_origin(const std::string& origin);

std::string random_hex(size_t bytes);
bool constant_time_equal(const std::string& left, const std::string& right);

bool checked_path(const std::filesystem::path& root, const std::string& logical, std::filesystem::path& path,
                  RequestFailure& failure, bool directory = false);
bool checked_recording(const std::filesystem::path& root, const std::string& logical, RecordingFiles& files,
                       RequestFailure& failure);
bool verify_recording(const RecordingFiles& files, RequestFailure& failure);

bool recording_info(const RecordingFiles& files, nlohmann::json& info, RequestFailure& failure);
bool browse_files(const std::filesystem::path& root, const std::string& logical, nlohmann::json& result,
                  RequestFailure& failure, const std::string& search = {}, uint64_t cursor = 0,
                  const std::string& directory_revision = {});

}  // namespace vlink::viz
