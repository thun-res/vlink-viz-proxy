/*
 * Copyright (C) 2026 VLink Viz. All rights reserved.
 *
 * VLink Viz Proxy
 *
 */

#pragma once

#include <vlink/base/functional.h>

#include <cstddef>
#include <cstdint>
#include <string>

#include "receive_cache.h"

namespace vlink::viz {

static constexpr unsigned kMaxLidarDownsample{255};

struct PointCloudDownsample final {
  unsigned lidar{0};
  unsigned voxel{0};
  unsigned producer{0};
};

struct PointCloudMetadata final {
  PointCloudDownsample downsample;
  std::string frame_id;
};

struct DecodedPointCloud final {
  std::string packet;
  std::string frame_id;
  PointCloudDownsample downsample;
};

uint64_t pointcloud_measurement_ns(const ReceivedFrame& frame);

DecodedPointCloud decode_pointcloud(const ReceivedFrame& frame, size_t max_points = 120000,
                                    const vlink::Function<bool()>& cancelled = {}, unsigned lidar_downsample = 0);

}  // namespace vlink::viz
