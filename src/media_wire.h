/*
 * Copyright (C) 2026 VLink Viz. All rights reserved.
 *
 * VLink Viz Proxy
 *
 */

#pragma once

#include <vlink/base/macros.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <map>
#include <nlohmann/json.hpp>
#include <string>
#include <utility>

namespace vlink::viz {

static constexpr size_t kMediaPrefixBytes{20};
static constexpr size_t kMediaMetadataLimit{4096};
static constexpr size_t kMediaMessageLimit{32 * 1024 * 1024};

inline std::string media_envelope(const nlohmann::json& metadata, const std::string& payload) {
  const auto encoded = metadata.dump(-1, ' ', false, nlohmann::json::error_handler_t::replace);

  if VUNLIKELY (encoded.size() > kMediaMetadataLimit || payload.size() > kMediaMessageLimit - kMediaPrefixBytes ||
                encoded.size() > kMediaMessageLimit - kMediaPrefixBytes - payload.size()) {
    return {};
  }

  std::string output;
  output.reserve(kMediaPrefixBytes + encoded.size() + payload.size());
  output.resize(kMediaPrefixBytes, '\0');
  output.replace(0, 4, "VLWS");
  output[4] = 1;

  const auto put = [&output](size_t offset, uint64_t value, unsigned bytes) {
    for (unsigned i = 0; i < bytes; ++i) {
      output[offset + i] = static_cast<char>((value >> (8 * i)) & 0xffU);
    }
  };

  put(8, encoded.size(), 4);
  put(12, payload.size(), 8);

  output.append(encoded);
  output.append(payload);

  return output;
}

class MediaOrder final {
 public:
  uint64_t accept() { return ++accepted_; }

  bool admit(const std::string& kind, const std::string& url, uint64_t order) {
    const auto found = latest_.find({kind, url});

    if VLIKELY (found != latest_.end()) {
      if VUNLIKELY (order <= found->second) {
        return false;
      }

      found->second = order;

      return true;
    }

    if VUNLIKELY (latest_.size() >= kMaxKeys) {
      latest_.erase(std::ranges::min_element(
          latest_, [](const auto& left, const auto& right) { return left.second < right.second; }));
    }

    latest_.emplace(std::make_pair(kind, url), order);

    return true;
  }

  void clear() { latest_.clear(); }

  size_t size() const { return latest_.size(); }

  static constexpr size_t kMaxKeys{512};

 private:
  uint64_t accepted_{0};
  std::map<std::pair<std::string, std::string>, uint64_t> latest_;
};

}  // namespace vlink::viz
