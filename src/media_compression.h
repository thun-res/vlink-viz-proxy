/*
 * Copyright (C) 2026 VLink Viz. All rights reserved.
 *
 * VLink Viz Proxy
 *
 */

#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>

#ifndef VVP_ENABLE_LZ4
#define VVP_ENABLE_LZ4 0
#endif

namespace vlink::viz {

constexpr bool media_compression_enabled() { return VVP_ENABLE_LZ4 != 0; }

std::shared_ptr<const std::string> compress_video_frame(const std::string& packet,
                                                        const std::shared_ptr<std::atomic<size_t>>& allocated,
                                                        size_t limit);

enum class PointCloudLayout : uint8_t {
  kBytePlanes = 1,
  kDeltaBitplanes = 2,
};

const char* pointcloud_layout_name(PointCloudLayout layout);

size_t pointcloud_layout_bytes(size_t points, PointCloudLayout layout);

std::string compress_pointcloud_frame(const std::string& packet,
                                      PointCloudLayout layout = PointCloudLayout::kBytePlanes);

std::string expand_pointcloud_frame(const std::string& compressed, PointCloudLayout layout);

}  // namespace vlink::viz
