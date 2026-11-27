/*
 * Copyright (C) 2026 VLink Viz. All rights reserved.
 *
 * VLink Viz Proxy
 *
 */

#pragma once

#include <atomic>
#include <cstddef>

namespace vlink::viz {

template <class Retire>
bool reserve_video_output(std::atomic<size_t>& allocated, size_t size, size_t limit, Retire retire) {
  auto reserve = [&] {
    size_t used = allocated.load();

    while (used <= limit && size <= limit - used) {
      if (allocated.compare_exchange_weak(used, used + size)) {
        return true;
      }
    }

    return false;
  };

  if (reserve()) {
    return true;
  }

  retire();

  return reserve();
}

}  // namespace vlink::viz
