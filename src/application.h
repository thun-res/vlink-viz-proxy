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
#include <memory>
#include <mutex>
#include <nlohmann/json.hpp>
#include <optional>
#include <string>
#include <vector>

#include "http_utils.h"
#include "playback_runtime.h"
#include "receive_cache.h"
#include "recording_storage_cache.h"

namespace vlink::viz {

struct ApplicationConfig final {
  PlaybackConfig playback;
  RecordingStorageCache::Config recording_cache;

  std::string mode{"both"};
  unsigned lidar_downsample{8};

  std::string bind_ip{"0.0.0.0"};
  uint16_t bind_port{8067};
  std::string allowed_origin;
  bool no_pair_code{false};
  bool allow_publish{false};
  std::filesystem::path data_root{"."};
};

class ApplicationImpl;

class Application final {
 public:
  explicit Application(const ApplicationConfig& config);
  ~Application();

  Application(const Application&) = delete;
  Application& operator=(const Application&) = delete;

  int run();
  void quit(bool force = true);

 private:
  friend class ApplicationImpl;

  struct OperationOutcome final {
    nlohmann::json result;
    nlohmann::json actual;
    bool success{false};
    bool load_attempted{false};
    bool source_invalidated{false};
    bool stop_failed{false};
  };

  struct DisplayCatalog final {
    nlohmann::json topics = nlohmann::json::array();
    std::map<std::string, std::string> schemas;
    std::map<std::string, std::string> encodings;
  };

  static constexpr size_t kMaxOutput{8 * 1024 * 1024};
  static constexpr size_t kSnapshotMessageLimit{2 * 1024 * 1024};

  static nlohmann::json error_body(const RequestFailure& error);

  static std::string topic_kind(const std::string& type);

  static nlohmann::json capabilities(const ApplicationConfig& config);

  static bool recording_allowed(const ApplicationConfig& config);

  static bool vehicle_allowed(const ApplicationConfig& config);

  static bool publish_allowed(const ApplicationConfig& config);

  static bool identity_number(const nlohmann::json& request, const char* key, int64_t& number, RequestFailure& failure);

  static bool string_field(const nlohmann::json& value, const char* key, std::string& text, RequestFailure& failure,
                           size_t max_size = 4096);

  static bool request_id(const nlohmann::json& request, std::string& id, RequestFailure& failure);

  bool sequence_view_snapshot(const CacheSnapshot& received, const nlohmann::json& params,
                              const std::vector<std::string>& urls, nlohmann::json& result,
                              RequestFailure& failure) const;

  static bool snapshot_history(const nlohmann::json& params, const std::vector<std::string>& urls,
                               std::vector<std::string>& history, int64_t& sample_window, RequestFailure& failure);

  bool raw_view_snapshot(const CacheSnapshot& received, const nlohmann::json& params, nlohmann::json& result,
                         RequestFailure& failure) const;

  std::shared_ptr<const DisplayCatalog> catalog() const;

  void publish_catalog(std::shared_ptr<const DisplayCatalog> next);

  bool configure_display(const RecordingFiles& files, const nlohmann::json& info, RequestFailure& failure);

  bool configure_vehicle_display(const nlohmann::json& status, RequestFailure& failure);

  bool view_identity(const nlohmann::json& request, nlohmann::json& identity, RequestFailure& failure) const;

  bool current_view(const nlohmann::json& identity) const;

  bool preview_selection(const std::string& view, const nlohmann::json& params, std::vector<std::string>& preview_urls,
                         int64_t& preview_cursor, RequestFailure& failure) const;

  static bool parameter_integer(const nlohmann::json& params, const char* key, int64_t fallback, int64_t minimum,
                                int64_t maximum, int64_t& value, RequestFailure& failure);

  static bool parameter_seconds(const nlohmann::json& params, const char* key, double fallback, int64_t& nanoseconds,
                                RequestFailure& failure);

  nlohmann::json session_snapshot(const nlohmann::json& status) const;

  nlohmann::json snapshot(const char* type, const nlohmann::json& status, bool partial = false) const;

  bool observe_vehicle(nlohmann::json& actual, RequestFailure& failure);

  bool validate_control(const nlohmann::json& request, RequestFailure& failure) const;

  bool validate_runtime_control(const nlohmann::json& request, const nlohmann::json& before, bool& source_invalidated,
                                RequestFailure& operation_failure);

  bool validate_create(const nlohmann::json& request, std::string& next_path, RequestFailure& failure);

  bool check_playback_source(const nlohmann::json& request, const std::string& next_path, RecordingFiles& files,
                             nlohmann::json& info, std::vector<std::string>& urls,
                             RequestFailure& operation_failure) const;

  nlohmann::json operation_session() const;

  OperationOutcome execute_operation(const nlohmann::json& request, const std::string& type,
                                     const std::string& next_path, double previous_rate, bool previous_loop);

  ApplicationConfig config_;
  std::string instance_;
  std::string session_id_;
  std::string logical_path_;
  bool publication_uncertain_{false};
  std::string initialization_error_;
  bool initialized_{false};
  bool ready_{false};
  uint64_t control_version_{0};
  uint64_t revision_{0};
  uint64_t view_epoch_{0};
  nlohmann::json latest_status_;
  std::shared_ptr<const RecordingStorageCache::Lease> recording_cache_lease_;
  std::vector<std::shared_ptr<const RecordingStorageCache::Lease>> retained_cache_leases_;
  std::optional<RecordingFiles> recording_;
  mutable std::mutex catalog_mutex_;
  std::shared_ptr<const DisplayCatalog> catalog_{std::make_shared<const DisplayCatalog>()};

  std::unique_ptr<ApplicationImpl> impl_;
};

}  // namespace vlink::viz
