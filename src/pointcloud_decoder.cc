/*
 * Copyright (C) 2026 VLink Viz. All rights reserved.
 *
 * VLink Viz Proxy
 *
 */

#include "pointcloud_decoder.h"

#include <vlink/base/bytes.h>
#include <vlink/base/macros.h>
#include <vlink/zerocopy/header.h>
#include <vlink/zerocopy/point_cloud.h>

#include <algorithm>
#include <atomic>
#include <cctype>
#include <cmath>
#include <cstddef>
#include <cstring>
#include <limits>
#include <memory>
#include <ranges>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>

namespace vlink::viz {

static uint64_t cache_measurement(const ReceivedFrame& frame, uint64_t measurement) {
  auto cached = frame.measurement_ns.load();

  if (cached) {
    return *cached;
  }

  auto value = std::make_shared<const uint64_t>(measurement);

  if (!frame.measurement_ns.compare_exchange_strong(cached, value)) {
    return *cached;
  }

  return measurement;
}

static bool read_pointcloud_header_measurement(const vlink::Bytes& bytes, uint64_t& time_meas) {
  static constexpr size_t kMagicBeginSize{sizeof(uint32_t)};
  static constexpr size_t kWireVersionSize{sizeof(vlink::zerocopy::kWireVersion)};
  static constexpr size_t kMagicEndSize{sizeof(uint32_t)};
  static constexpr size_t kHeaderOffset{kMagicBeginSize + kWireVersionSize};
  static constexpr size_t kSerializedOverhead{kHeaderOffset + sizeof(vlink::zerocopy::PointCloud) + kMagicEndSize};
  static constexpr size_t kProtocolSizeNumOffset{kHeaderOffset + 40};
  static constexpr size_t kProtocolTypeNumOffset{kHeaderOffset + 48};
  static constexpr size_t kSizeOffset{kHeaderOffset + 224};
  static constexpr size_t kPackSizeOffset{kHeaderOffset + 240};
  static constexpr size_t kExtentOffset{kHeaderOffset + 242};
  static constexpr size_t kVerticalOffset{kHeaderOffset + 246};
  static_assert(sizeof(vlink::zerocopy::Header) == 40, "Unexpected Header wire size.");
  static_assert(offsetof(vlink::zerocopy::Header, time_meas) == 24, "Unexpected Header::time_meas offset.");
  static_assert(std::is_standard_layout_v<vlink::zerocopy::Header>, "Header must be standard-layout.");

  if VUNLIKELY (!vlink::zerocopy::PointCloud::check_valid(bytes)) {
    return false;
  }

  if constexpr (sizeof(vlink::zerocopy::PointCloud) == 256 && sizeof(size_t) == 8) {
    const auto* data = bytes.data();
    const uint8_t vertical_raw = data[kVerticalOffset];

    if VUNLIKELY (vertical_raw > 1) {
      return false;
    }

    size_t point_count{0};
    uint16_t pack_size{0};
    uint16_t extent{0};
    uint64_t size_num{0};
    uint64_t type_num{0};
    std::memcpy(&point_count, data + kSizeOffset, sizeof(point_count));
    std::memcpy(&pack_size, data + kPackSizeOffset, sizeof(pack_size));
    std::memcpy(&extent, data + kExtentOffset, sizeof(extent));
    std::memcpy(&size_num, data + kProtocolSizeNumOffset, sizeof(size_num));
    std::memcpy(&type_num, data + kProtocolTypeNumOffset, sizeof(type_num));

    if VUNLIKELY (point_count == 0 || pack_size == 0) {
      return false;
    }

    if VUNLIKELY (point_count > (std::numeric_limits<size_t>::max() - kSerializedOverhead) / pack_size) {
      return false;
    }

    if VUNLIKELY (bytes.size() != kSerializedOverhead + (point_count * pack_size)) {
      return false;
    }

    uint16_t field_offset{0};
    size_t field_count{0};
    bool leading_zero{true};
    bool xyz_quantized_valid{true};

    for (unsigned nibble = 16; nibble > 0; --nibble) {
      const unsigned shift = (nibble - 1U) * 4U;
      const auto field_size = static_cast<uint8_t>((size_num >> shift) & 0xFU);

      if (leading_zero && field_size == 0) {
        continue;
      }

      leading_zero = false;

      if (field_count < 3) {
        const auto field_type = static_cast<uint8_t>((type_num >> shift) & 0xFU);

        if (field_size != sizeof(int16_t) || field_type != vlink::zerocopy::PointCloud::kInt16Type) {
          xyz_quantized_valid = false;
        }
      }

      ++field_count;
      field_offset = static_cast<uint16_t>(field_offset + field_size);
    }

    if VUNLIKELY (field_offset != pack_size) {
      return false;
    }

    if VUNLIKELY (extent != 0 && (field_count < 3 || !xyz_quantized_valid)) {
      return false;
    }

    std::memcpy(&time_meas, data + kHeaderOffset + offsetof(vlink::zerocopy::Header, time_meas), sizeof(time_meas));

    return true;
  } else {
    vlink::zerocopy::PointCloud cloud;

    if VUNLIKELY (!(cloud << bytes) || !cloud.is_valid()) {
      return false;
    }

    time_meas = cloud.header.time_meas;

    return true;
  }
}

uint64_t pointcloud_measurement_ns(const ReceivedFrame& frame) {
  const auto cached = frame.measurement_ns.load();

  if (cached) {
    return *cached;
  }

  if VUNLIKELY (!frame.payload || frame.payload->empty()) {
    return 0;
  }

  if VUNLIKELY (frame.payload->size() > 64 * 1024 * 1024) {
    return cache_measurement(frame, 0);
  }

  const auto* data = reinterpret_cast<const uint8_t*>(frame.payload->data());
  const auto bytes = vlink::Bytes::shallow_copy(data, frame.payload->size());
  uint64_t time_meas{0};

  if VUNLIKELY (!read_pointcloud_header_measurement(bytes, time_meas)) {
    return cache_measurement(frame, 0);
  }

  return cache_measurement(frame, time_meas);
}

template <typename T>
static float read_as(const vlink::zerocopy::PointCloud& cloud, size_t index, uint16_t offset) {
  T raw{};
  cloud.get_value<T>(raw, index, offset);

  return static_cast<float>(raw);
}

static float read_number(const vlink::zerocopy::PointCloud& cloud, size_t index, uint16_t offset, uint8_t type) {
  switch (type) {
    case vlink::zerocopy::PointCloud::kBoolType:
    case vlink::zerocopy::PointCloud::kUint8Type:
      return read_as<uint8_t>(cloud, index, offset);
    case vlink::zerocopy::PointCloud::kInt8Type:
      return read_as<int8_t>(cloud, index, offset);
    case vlink::zerocopy::PointCloud::kInt16Type:
      return read_as<int16_t>(cloud, index, offset);
    case vlink::zerocopy::PointCloud::kUint16Type:
      return read_as<uint16_t>(cloud, index, offset);
    case vlink::zerocopy::PointCloud::kInt32Type:
      return read_as<int32_t>(cloud, index, offset);
    case vlink::zerocopy::PointCloud::kUint32Type:
      return read_as<uint32_t>(cloud, index, offset);
    case vlink::zerocopy::PointCloud::kInt64Type:
      return read_as<int64_t>(cloud, index, offset);
    case vlink::zerocopy::PointCloud::kUint64Type:
      return read_as<uint64_t>(cloud, index, offset);
    case vlink::zerocopy::PointCloud::kFloatType:
      return read_as<float>(cloud, index, offset);
    case vlink::zerocopy::PointCloud::kDoubleType:
      return read_as<double>(cloud, index, offset);
    default:
      return 0.F;
  }
}

static void packet_u32(std::string& packet, size_t offset, uint32_t value) {
  for (size_t i = 0; i < 4; ++i) {
    packet[offset + i] = static_cast<char>(value >> (8 * i));
  }
}

static void packet_float(std::string& packet, size_t offset, float value) {
  uint32_t bits{0};

  std::memcpy(&bits, &value, sizeof(bits));
  packet_u32(packet, offset, bits);
}

static int16_t centimetres(float value) {
  return static_cast<int16_t>(std::max(-32767.F, std::min(32767.F, std::nearbyint(value * 100.F))));
}

enum class IntensitySource : uint8_t {
  kNone = 0,
  kIntensity,
  kRcs,
  kSnr,
};

static bool contains_case_insensitive(std::string_view text, std::string_view needle) {
  if (needle.empty() || text.size() < needle.size()) {
    return false;
  }

  return !std::ranges::search(text, needle, [](char left, char right) {
            return std::tolower(static_cast<unsigned char>(left)) == std::tolower(static_cast<unsigned char>(right));
          }).empty();
}

static uint8_t intensity_byte(float value) {
  if (std::isnan(value)) {
    return 0;
  }

  return static_cast<uint8_t>(std::max(0.F, std::min(255.F, std::nearbyint(value))));
}

static uint8_t mapped_intensity_byte(float value, IntensitySource source) {
  if (std::isnan(value)) {
    return 0;
  }

  switch (source) {
    case IntensitySource::kRcs:
      return intensity_byte((value + 40.F) * (255.F / 100.F));
    case IntensitySource::kSnr:
      return intensity_byte(value * (255.F / 60.F));
    case IntensitySource::kIntensity:
      return intensity_byte(value);
    default:
      return 0;
  }
}

DecodedPointCloud decode_pointcloud(const ReceivedFrame& frame, size_t max_points,
                                    const vlink::Function<bool()>& cancelled, unsigned lidar_downsample) {
  if (cancelled && cancelled()) {
    return {};
  }

  if VUNLIKELY (!frame.payload || frame.payload->empty() || frame.payload->size() > 64 * 1024 * 1024) {
    return {};
  }

  if VUNLIKELY (max_points == 0 || max_points > 400000 || lidar_downsample > kMaxLidarDownsample) {
    return {};
  }

  const auto* data = reinterpret_cast<const uint8_t*>(frame.payload->data());
  vlink::Bytes bytes = vlink::Bytes::shallow_copy(data, frame.payload->size());
  vlink::zerocopy::PointCloud decoded;

  if VUNLIKELY (!vlink::zerocopy::PointCloud::check_valid(bytes) || !(decoded << bytes) || !decoded.is_valid()) {
    cache_measurement(frame, 0);

    return {};
  }

  cache_measurement(frame, decoded.header.time_meas);
  const auto frame_id_view = decoded.header.frame_id_view();

  const size_t total = decoded.size();
  vlink::zerocopy::PointCloud::KeyList keys;
  const auto key_map = decoded.get_key_map(&keys);
  const auto intensity_it = key_map.find("intensity");
  const auto rcs_it = key_map.find("rcs");
  const auto snr_it = key_map.find("snr");
  vlink::zerocopy::PointCloud owned;
  vlink::zerocopy::PointCloud* cloud = &decoded;
  const bool radar = (decoded.get_reserved() & 3U) != 0 || contains_case_insensitive(frame_id_view, "radar") ||
                     (intensity_it == key_map.end() && (rcs_it != key_map.end() || snr_it != key_map.end()));
  const unsigned producer = decoded.get_downsample();
  const unsigned lidar_level = radar || producer >= lidar_downsample ? 0 : lidar_downsample;
  PointCloudDownsample applied;
  applied.producer = producer;

  if ((lidar_level != 0 || (total > max_points && producer < kMaxLidarDownsample)) && decoded.get_extent() != 0) {
    if (!decoded.is_owner() && owned.deep_copy(decoded)) {
      cloud = &owned;
    }

    if (cloud->is_owner()) {
      if (lidar_level != 0 && cloud->downsample(static_cast<uint8_t>(lidar_level))) {
        applied.lidar = lidar_level;
        applied.voxel = lidar_level;
      }

      for (unsigned level = 2; cloud->size() > max_points; level = level < 128 ? level * 2 : 255) {
        if (level > std::max(applied.voxel, producer)) {
          if (cancelled && cancelled()) {
            return {};
          }

          if (!cloud->downsample(static_cast<uint8_t>(level))) {
            break;
          }

          applied.voxel = level;
        }

        if (level == 255) {
          break;
        }
      }
    }
  }

  IntensitySource intensity_source{IntensitySource::kNone};
  uint16_t intensity_offset{0};
  std::string_view intensity_name;

  if (intensity_it != key_map.end()) {
    intensity_source = IntensitySource::kIntensity;
    intensity_offset = intensity_it->second;
    intensity_name = "intensity";
  } else if (rcs_it != key_map.end()) {
    intensity_source = IntensitySource::kRcs;
    intensity_offset = rcs_it->second;
    intensity_name = "rcs";
  } else if (snr_it != key_map.end()) {
    intensity_source = IntensitySource::kSnr;
    intensity_offset = snr_it->second;
    intensity_name = "snr";
  }

  uint8_t intensity_type{0};

  if (intensity_source != IntensitySource::kNone) {
    for (const auto& key : keys) {
      if (key.name == intensity_name) {
        intensity_type = key.type;
        break;
      }
    }
  }

  const size_t size = cloud->size();
  const size_t step = size > max_points ? (size + max_points - 1) / max_points : 1;
  const size_t count = (size + step - 1) / step;
  std::string packet(24 + (count * 7), '\0');
  size_t kept{0};

  for (size_t index = 0; index < size; index += step) {
    if (index % 1024 == 0 && cancelled && cancelled()) {
      return {};
    }

    float x{0};
    float y{0};
    float z{0};

    if (!cloud->get_value_v3f(x, y, z, index) || !std::isfinite(x) || !std::isfinite(y) || !std::isfinite(z)) {
      continue;
    }

    const int16_t coords[] = {centimetres(x), centimetres(y), centimetres(z)};

    for (size_t axis = 0; axis < 3; ++axis) {
      const auto bits = static_cast<uint16_t>(coords[axis]);
      packet[24 + (kept * 6) + (axis * 2)] = static_cast<char>(bits);
      packet[25 + (kept * 6) + (axis * 2)] = static_cast<char>(static_cast<unsigned>(bits) >> 8U);
    }

    if (intensity_source != IntensitySource::kNone) {
      packet[24 + (count * 6) + kept] = static_cast<char>(
          mapped_intensity_byte(read_number(*cloud, index, intensity_offset, intensity_type), intensity_source));
    }

    ++kept;
  }

  if (kept != count) {
    std::memmove(packet.data() + 24 + (kept * 6), packet.data() + 24 + (count * 6), kept);
  }

  packet.resize(24 + (kept * 7));
  std::memcpy(packet.data(), "VLPC", 4);
  packet_u32(packet, 4, static_cast<uint32_t>(kept));
  packet_u32(packet, 8, static_cast<uint32_t>(total));
  packet_float(packet, 12, .01f);
  packet_u32(packet, 16, intensity_source != IntensitySource::kNone && kept ? 1 : 0);
  packet_float(packet, 20, static_cast<float>(frame.at / 1e6));

  return DecodedPointCloud{
      .packet = std::move(packet),
      .frame_id = std::string(frame_id_view),
      .downsample = applied,
  };
}

}  // namespace vlink::viz
