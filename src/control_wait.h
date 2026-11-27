/*
 * Copyright (C) 2026 VLink Viz. All rights reserved.
 *
 * VLink Viz Proxy
 *
 */

#pragma once

#include <chrono>
#include <thread>

namespace vlink::viz {

template <class Reader>
bool pause_until_quiet(Reader& reader, int paused, int stopped, int timeout_ms = 2000) {
  reader.pause();

  const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);

  while (true) {
    const int status = static_cast<int>(reader.get_status());

    if (status == paused || status == stopped) {
      return true;
    }

    if (std::chrono::steady_clock::now() >= deadline) {
      return false;
    }

    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
}

template <class Reader>
bool stop_until_idle(Reader& reader, int timeout_ms = 2000) {
  reader.stop();

  return reader.wait_for_idle(timeout_ms, false);
}

}  // namespace vlink::viz
