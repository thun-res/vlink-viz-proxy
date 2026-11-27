/*
 * Copyright (C) 2026 VLink Viz. All rights reserved.
 *
 * VLink Viz Proxy
 *
 */

#pragma once

#include <vlink/base/functional.h>

#include <cstdint>
#include <filesystem>
#include <memory>
#include <string>

#include "http_utils.h"

namespace vlink::viz {

class RecordingStorageCache final {
 public:
  struct Config final {
    std::filesystem::path root;
    uint64_t budget_bytes{32ULL * 1024 * 1024 * 1024};
    uint64_t free_margin_bytes{1024ULL * 1024 * 1024};
  };

  struct Status final {
    std::string id;
    std::string status;
    uint64_t bytes{0};
    uint64_t total{0};
    std::string error;
    bool cache_hit{false};
    std::filesystem::path cached_path;
  };

  class Lease final {
   public:
    const RecordingFiles kFiles;
    bool unchanged() const;

   private:
    struct Guard;
    Lease(RecordingFiles value, std::shared_ptr<Guard> guard);
    std::shared_ptr<Guard> guard_;
    friend class RecordingStorageCache;
  };

  RecordingStorageCache();
  explicit RecordingStorageCache(Config config);
  ~RecordingStorageCache();
  RecordingStorageCache(const RecordingStorageCache&) = delete;
  RecordingStorageCache& operator=(const RecordingStorageCache&) = delete;

  bool should_cache(const RecordingFiles& files) const;
  Status begin(const RecordingFiles& files, vlink::Function<void(const RecordingStorageCache::Status&)> callback = {},
               bool force = false);
  Status status(const std::string& id) const;
  bool cancel(const std::string& id);
  std::shared_ptr<const Lease> get_ready(const RecordingFiles& files);
  std::filesystem::path root() const;

 private:
  struct Impl;

  std::unique_ptr<Impl> impl_;
};

}  // namespace vlink::viz
