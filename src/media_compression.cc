/*
 * Copyright (C) 2026 VLink Viz. All rights reserved.
 *
 * VLink Viz Proxy
 *
 */

#include "media_compression.h"

#include <vlink/base/macros.h>

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <utility>

#if VVP_ENABLE_LZ4
#include <lz4/lz4.h>
#include <vlink/base/helpers.h>

#include "video_output_budget.h"
#endif

namespace vlink::viz {

const char* pointcloud_layout_name(PointCloudLayout layout) {
  return layout == PointCloudLayout::kDeltaBitplanes ? "delta_bitplanes" : "byte_planes";
}

size_t pointcloud_layout_bytes(size_t points, PointCloudLayout layout) {
  return layout == PointCloudLayout::kDeltaBitplanes ? 56 * ((points + 7) / 8) : points * 7;
}

#if VVP_ENABLE_LZ4
static inline uint64_t transpose_bits(uint64_t x) {
  uint64_t t = (x ^ (x >> 7U)) & 0x00AA00AA00AA00AAULL;
  x = x ^ t ^ (t << 7U);
  t = (x ^ (x >> 14U)) & 0x0000CCCC0000CCCCULL;
  x = x ^ t ^ (t << 14U);
  t = (x ^ (x >> 28U)) & 0x00000000F0F0F0F0ULL;

  return x ^ t ^ (t << 28U);
}

static size_t packet_points(const std::string& packet) {
  size_t points = 0;

  for (unsigned i = 0; i < 4; ++i) {
    points |= static_cast<size_t>(static_cast<unsigned char>(packet[4 + i])) << (i * 8);
  }

  return points;
}

static void byte_planes(const std::string& packet, size_t points, std::string& columns) {
  columns.resize(points * 7);
  auto* dst = columns.data();
  const auto* src = packet.data() + 24;

  for (size_t i = 0; i < points; ++i) {
    const auto* pt = src + (i * 6);
    dst[i] = pt[0];
    dst[points + i] = pt[1];
    dst[(points * 2) + i] = pt[2];
    dst[(points * 3) + i] = pt[3];
    dst[(points * 4) + i] = pt[4];
    dst[(points * 5) + i] = pt[5];
  }

  std::memcpy(dst + (points * 6), src + (points * 6), points);
}

static void delta_bitplanes(const std::string& packet, size_t points, std::string& columns) {
  const size_t blocks = (points + 7) / 8;
  columns.resize(56 * blocks);
  const auto* source = reinterpret_cast<const uint8_t*>(packet.data() + 24);
  auto* target = reinterpret_cast<uint8_t*>(columns.data());
  uint16_t previous[3]{};

  for (size_t block = 0; block < blocks; ++block) {
    uint64_t planes[7]{};
    const size_t first = block * 8;
    const size_t count = std::min<size_t>(8, points - first);

    for (size_t j = 0; j < count; ++j) {
      const auto* point = source + ((first + j) * 6);

      for (size_t axis = 0; axis < 3; ++axis) {
        const auto value = static_cast<uint16_t>(static_cast<unsigned>(point[axis * 2]) |
                                                 (static_cast<unsigned>(point[(axis * 2) + 1]) << 8U));
        const auto delta = static_cast<uint16_t>(value - previous[axis]);
        const auto zigzag = static_cast<uint16_t>((static_cast<unsigned>(delta) << 1U) ^
                                                  ((static_cast<unsigned>(delta) & 0x8000U) ? 0xffffU : 0U));
        previous[axis] = value;
        planes[axis * 2] |= static_cast<uint64_t>(static_cast<unsigned>(zigzag) & 0xffU) << (8U * j);
        planes[(axis * 2) + 1] |= static_cast<uint64_t>(static_cast<unsigned>(zigzag) >> 8U) << (8U * j);
      }

      planes[6] |= static_cast<uint64_t>(source[(points * 6) + first + j]) << (8 * j);
    }

    for (size_t plane = 0; plane < 7; ++plane) {
      const auto bits = transpose_bits(planes[plane]);

      for (size_t bit = 0; bit < 8; ++bit) {
        target[(((plane * 8) + bit) * blocks) + block] = static_cast<uint8_t>(bits >> (8 * bit));
      }
    }
  }
}
#endif

std::string compress_pointcloud_frame(const std::string& packet, PointCloudLayout layout) {
#if VVP_ENABLE_LZ4
  if (packet.size() < 24 + 4096 || packet.size() > 24 + (400000 * 7) ||
      !vlink::Helpers::has_startwith(packet, "VLPC")) {
    return {};
  }

  const size_t points = packet_points(packet);

  if VUNLIKELY (!points || packet.size() != 24 + (points * 7)) {
    return {};
  }

  const auto plain_size = static_cast<int>(points * 7);
  thread_local std::string columns;
  thread_local std::string scratch;

  if (layout == PointCloudLayout::kDeltaBitplanes) {
    delta_bitplanes(packet, points, columns);
  } else {
    byte_planes(packet, points, columns);
  }

  const auto input_size = static_cast<int>(columns.size());
  const auto bound = static_cast<size_t>(LZ4_compressBound(input_size));
  if (scratch.size() < bound) {
    scratch.resize(bound);
  }
  const int size = LZ4_compress_fast(columns.data(), scratch.data(), input_size, static_cast<int>(bound), 1);

  if VUNLIKELY (size <= 0 || size > plain_size - (plain_size / 20) || plain_size - size < 256) {
    return {};
  }

  std::string compressed;
  compressed.resize(24 + static_cast<size_t>(size));
  std::memcpy(compressed.data(), packet.data(), 24);
  std::memcpy(compressed.data() + 24, scratch.data(), static_cast<size_t>(size));

  return compressed;
#else
  static_cast<void>(packet);
  static_cast<void>(layout);

  return {};
#endif
}

std::string expand_pointcloud_frame(const std::string& compressed, PointCloudLayout layout) {
#if VVP_ENABLE_LZ4
  if VUNLIKELY (compressed.size() < 25 || compressed.size() > 24 + (500000 * 7) ||
                !vlink::Helpers::has_startwith(compressed, "VLPC")) {
    return {};
  }

  const size_t points = packet_points(compressed);

  if VUNLIKELY (!points || points > 500000) {
    return {};
  }

  std::string columns(pointcloud_layout_bytes(points, layout), '\0');
  const int size = LZ4_decompress_safe(compressed.data() + 24, columns.data(), static_cast<int>(compressed.size() - 24),
                                       static_cast<int>(columns.size()));

  if VUNLIKELY (std::cmp_not_equal(size, columns.size())) {
    return {};
  }

  std::string packet(24 + (points * 7), '\0');
  std::memcpy(packet.data(), compressed.data(), 24);
  auto* target = reinterpret_cast<uint8_t*>(packet.data() + 24);
  const auto* source = reinterpret_cast<const uint8_t*>(columns.data());

  if (layout == PointCloudLayout::kBytePlanes) {
    for (size_t field = 0; field < 6; ++field) {
      for (size_t i = 0; i < points; ++i) {
        target[(i * 6) + field] = source[(field * points) + i];
      }
    }

    std::memcpy(target + (points * 6), source + (points * 6), points);

    return packet;
  }

  const size_t blocks = (points + 7) / 8;
  uint16_t previous[3]{};

  for (size_t block = 0; block < blocks; ++block) {
    uint64_t planes[7]{};

    for (size_t plane = 0; plane < 7; ++plane) {
      uint64_t bits = 0;

      for (size_t bit = 0; bit < 8; ++bit) {
        bits |= static_cast<uint64_t>(source[(((plane * 8) + bit) * blocks) + block]) << (8 * bit);
      }

      planes[plane] = transpose_bits(bits);
    }

    const size_t first = block * 8;
    const size_t count = std::min<size_t>(8, points - first);

    for (size_t j = 0; j < count; ++j) {
      auto* point = target + ((first + j) * 6);

      for (size_t axis = 0; axis < 3; ++axis) {
        const auto zigzag = static_cast<uint16_t>(((planes[axis * 2] >> (8U * j)) & 0xffU) |
                                                  (((planes[(axis * 2) + 1] >> (8U * j)) & 0xffU) << 8U));
        const auto delta = static_cast<uint16_t>((static_cast<unsigned>(zigzag) >> 1U) ^
                                                 ((static_cast<unsigned>(zigzag) & 1U) ? 0xffffU : 0U));
        previous[axis] = static_cast<uint16_t>(previous[axis] + delta);
        point[axis * 2] = static_cast<uint8_t>(previous[axis]);
        point[(axis * 2) + 1] = static_cast<uint8_t>(static_cast<unsigned>(previous[axis]) >> 8U);
      }

      target[(points * 6) + first + j] = static_cast<uint8_t>(planes[6] >> (8 * j));
    }
  }

  return packet;
#else
  static_cast<void>(compressed);
  static_cast<void>(layout);

  return {};
#endif
}

std::shared_ptr<const std::string> compress_video_frame(const std::string& packet,
                                                        const std::shared_ptr<std::atomic<size_t>>& allocated,
                                                        size_t limit) {
#if VVP_ENABLE_LZ4
  if (packet.size() < 80 + 4096 || packet.size() > 80 + (12 * 1024 * 1024) ||
      !vlink::Helpers::has_startwith(packet, "VLVF") || static_cast<unsigned char>(packet[6]) != 1) {
    return {};
  }

  const auto input_size = static_cast<int>(packet.size() - 80);
  const auto bound = static_cast<size_t>(LZ4_compressBound(input_size));
  thread_local std::string scratch;

  if (scratch.size() < bound) {
    scratch.resize(bound);
  }

  const int size = LZ4_compress_fast(packet.data() + 80, scratch.data(), input_size, static_cast<int>(bound), 1);

  if (size <= 0 || size > input_size - (input_size / 20) || input_size - size < 256) {
    return {};
  }

  const auto exact = 80 + static_cast<size_t>(size);

  if VUNLIKELY (!reserve_video_output(*allocated, exact, limit, [] {})) {
    return {};
  }

  auto* storage = new std::string();

  std::shared_ptr<const std::string> compressed(storage, [allocated, exact](const std::string* value) {
    delete value;
    allocated->fetch_sub(exact);
  });

  storage->reserve(exact);
  storage->append(packet.data(), 80);
  storage->append(scratch.data(), static_cast<size_t>(size));
  (*storage)[9] = static_cast<char>(static_cast<unsigned char>(packet[9]) | 2U);

  for (unsigned i = 0; i < 4; ++i) {
    (*storage)[20 + i] = static_cast<char>(static_cast<unsigned>(size) >> (i * 8));
  }

  return compressed;
#else
  return {};
#endif
}

}  // namespace vlink::viz
