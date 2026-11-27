/*
 * Copyright (C) 2026 VLink Viz. All rights reserved.
 *
 * VLink Viz Proxy
 *
 */

#pragma once

#include <vlink/base/functional.h>

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>

#include "media_compression.h"
#include "pointcloud_decoder.h"
#include "receive_cache.h"

namespace vlink::viz {

struct PointCloudProcessingStatus final {
  uint64_t computed{0};
  uint64_t reused{0};
  uint64_t coalesced{0};
  uint64_t cancelled{0};
  size_t pending{0};
  size_t allocated_bytes{0};
  double decode_ms{0};
};

class PointCloudProcessor final {
 public:
  using Callback =
      vlink::MoveFunction<void(std::shared_ptr<const std::string>, const std::string&, PointCloudMetadata)>;

  explicit PointCloudProcessor(size_t workers = 2, unsigned lidar_downsample = 0);
  ~PointCloudProcessor();

  PointCloudProcessor(const PointCloudProcessor&) = delete;
  PointCloudProcessor& operator=(const PointCloudProcessor&) = delete;

  bool request(const ReceivedFrame& frame, size_t points, std::shared_ptr<std::atomic<bool>> active, Callback callback,
               std::optional<PointCloudLayout> compression = std::nullopt);
  unsigned lidar_downsample() const;
  void clear();
  void close();
  PointCloudProcessingStatus status() const;

 private:
  struct Impl;

  std::unique_ptr<Impl> impl_;
};

}  // namespace vlink::viz
