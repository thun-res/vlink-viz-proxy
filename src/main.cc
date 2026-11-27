/*
 * Copyright (C) 2026 VLink Viz. All rights reserved.
 *
 * VLink Viz Proxy
 *
 */

#include <vlink/base/helpers.h>
#include <vlink/base/logger.h>
#include <vlink/base/macros.h>
#include <vlink/base/utils.h>

#include <any>
#include <argparse/argparse.hpp>
#include <asio/ip/address.hpp>
#include <cmath>
#include <exception>
#include <fstream>
#include <iostream>
#include <limits>
#include <set>
#include <stdexcept>
#include <string>
#include <system_error>
#include <type_traits>
#include <utility>

#include "application.h"
#include "http_utils.h"
#include "pointcloud_decoder.h"
#include "video_decoder.h"

namespace vlink::viz {

template <typename ValueT>
static bool read_config_option(const argparse::ArgumentParser& program, const nlohmann::json& root, const char* key,
                               ValueT& value, bool command_line = true) {
  const std::string option = std::string("--") + key;
  const auto iter = root.find(key);

  if (command_line && program.is_used(option)) {
    try {
      value = program.get<ValueT>(option);
    } catch (const std::bad_any_cast&) {
      throw std::runtime_error("Too few arguments for '" + option + "'.");
    }

    return true;
  }

  if (iter == root.end()) {
    if (command_line) {
      value = program.get<ValueT>(option);
    }

    return true;
  }

  if constexpr (std::is_integral_v<ValueT> && !std::is_same_v<ValueT, bool>) {
    if (!iter->is_number_integer()) {
      return false;
    }

    if (iter->is_number_unsigned()) {
      if (iter->get<uint64_t>() > static_cast<uint64_t>(std::numeric_limits<ValueT>::max())) {
        return false;
      }
    } else {
      const auto number = iter->get<int64_t>();

      if (number < static_cast<int64_t>(std::numeric_limits<ValueT>::min()) ||
          number > static_cast<int64_t>(std::numeric_limits<ValueT>::max())) {
        return false;
      }
    }
  } else if constexpr (std::is_same_v<ValueT, bool>) {
    if (!iter->is_boolean()) {
      return false;
    }
  } else if constexpr (std::is_floating_point_v<ValueT>) {
    if (!iter->is_number()) {
      return false;
    }
  } else if constexpr (std::is_same_v<ValueT, std::string>) {
    if (!iter->is_string()) {
      return false;
    }
  }

  iter->get_to(value);

  return true;
}

static bool check_integer(unsigned value, unsigned minimum, unsigned maximum, const char* name) {
  if (value < minimum || value > maximum) {
    std::cerr << "Invalid configuration: " << name << " must be an integer in [" << minimum << ", " << maximum
              << "]\nUse --help for usage.\n";
    return false;
  }

  return true;
}

static bool check_data_root(std::filesystem::path& directory) {
  std::error_code error;
  auto resolved = std::filesystem::canonical(directory, error);

  const bool valid = !error && std::filesystem::is_directory(resolved, error);

  if (error) {
    std::cerr << "Invalid configuration: Cannot read --data_root '" << directory.string() << "': " << error.message()
              << "\nUse --help for usage.\n";
    return false;
  }

  if (!valid) {
    std::cerr << "Invalid configuration: --data_root must be an existing directory: " << directory.string()
              << "\nUse --help for usage.\n";
    return false;
  }

  directory = std::move(resolved);

  return true;
}

static bool check_iox_file(const std::string& file) {
  std::error_code error;
  const bool valid = std::filesystem::is_regular_file(file, error);

  if (error) {
    std::cerr << "Invalid configuration: Cannot read --iox_config '" << file << "': " << error.message()
              << "\nUse --help for usage.\n";
    return false;
  }

  if (!valid) {
    std::cerr << "Invalid configuration: --iox_config must be an existing regular file: " << file
              << "\nUse --help for usage.\n";
    return false;
  }

  return true;
}

}  // namespace vlink::viz

int main(int argc, char* argv[]) {
  try {
    vlink::Utils::set_console_utf8_output();

    vlink::viz::ApplicationConfig config;

    argparse::ArgumentParser program("vlink-viz-proxy", VVP_VERSION, argparse::default_arguments::all, false);
    program.add_description("Standalone VLink Viz playback and vehicle preview bridge");

    program.add_argument("-n", "--native").help("Observe only local hosts").default_value(false).implicit_value(true);

    program.add_argument("--config").help("Proxy JSON configuration file").default_value(std::string{});

    program.add_argument("-x", "--max_packet_size")
        .help("SDK callback packet limit in MiB (0: unlimited)")
        .scan<'g', double>()
        .default_value(0.0);

    program.add_argument("-c", "--iox-config", "--iox_config").help("IOX config path").default_value(std::string{});

    program.add_argument("-l", "--iox_strategy")
        .help("IOX Memory Strategy (1: Mini, 2: Low, 3: Middle, 4: High)")
        .scan<'d', int>()
        .default_value(3);

    program.add_argument("-m", "--iox_monitoring")
        .help("IOX enable monitoring mode('on'/'off'), default is 'on'")
        .default_value(std::string{"on"});

    program.add_argument("-b", "--bind_ip")
        .help("HTTP and WebSocket listen IP (IPv4 or IPv6)")
        .default_value(config.bind_ip)
        .nargs(1);

    program.add_argument("-p", "--bind_port")
        .help("Web bridge port [1..65535]")
        .scan<'u', unsigned>()
        .default_value(static_cast<unsigned>(config.bind_port))
        .nargs(1);

    program.add_argument("-r", "--data_root")
        .help("Existing local data directory (default: current directory)")
        .default_value(config.data_root.string())
        .nargs(1);

    program.add_argument("--origin")
        .help("Exact trusted HTTP or HTTPS website Origin; default: any valid Origin")
        .default_value(config.allowed_origin)
        .nargs(1);

    program.add_argument("--recording_cache_dir")
        .help("Fast disk cache directory (default: user cache directory)")
        .default_value(std::string{})
        .nargs(1);

    program.add_argument("--recording_cache_gb")
        .help("Recording disk cache budget in GiB (0: disabled)")
        .scan<'u', unsigned>()
        .default_value(32U)
        .nargs(1);

    program.add_argument("--video_decoder")
        .help("Proxy video decoder for --video_transport nv12: hardware (falls back to software) or software")
        .choices("hardware", "software")
        .default_value(std::string{config.playback.hardware_decode ? "hardware" : "software"})
        .nargs(1);

    program.add_argument("--mode")
        .help("Allowed sources: preview (vehicle only), playback (recordings only) or both")
        .choices("preview", "playback", "both")
        .default_value(config.mode)
        .nargs(1);

    program.add_argument("--video_transport")
        .help(
            "Camera transport: h265 passes encoded packets (no proxy decoding) or nv12 decodes on the proxy (needs an "
            "FFmpeg build); --mode preview defaults to h265")
        .choices("h265", "nv12")
        .default_value(std::string{vlink::viz::video_decoding_enabled() ? "nv12" : "h265"})
        .nargs(1);

    program.add_argument("--lidar_downsample")
        .help("vlink PointCloud::downsample target lidar level, not stacked on source [0..255] (0: point budget only)")
        .scan<'u', unsigned>()
        .default_value(config.lidar_downsample)
        .nargs(1);

    program.add_argument("--no_shm")
        .help("Disable SHM; overrides IOX options")
        .default_value(false)
        .implicit_value(true);

    program.add_argument("--no_pair_code")
        .help("Pair allowed websites without a terminal pairing code")
        .default_value(false)
        .implicit_value(true);

    program.add_argument("--allow_publish")
        .help("Allow message publishing from the website")
        .default_value(false)
        .implicit_value(true);

    program.add_epilog(
        "Examples:\n  vlink-viz-proxy -l 3\n  vlink-viz-proxy --mode preview --video_transport h265 --lidar_downsample "
        "4");

    try {
      program.parse_args(argc, argv);
    } catch (const std::exception& error) {
      std::cerr << error.what() << '\n';

      return 1;
    }

    if (program.get<bool>("--help") || program.get<bool>("--version")) {
      return 0;
    }

    auto& proxy_config = config.playback.proxy;
    const auto config_path = std::filesystem::path(program.get<std::string>("--config"));
    auto root = nlohmann::json::object();

    if (program.is_used("--config")) {
      std::ifstream file(config_path);

      if (!file.is_open()) {
        std::cerr << "Cannot open proxy config file." << '\n';

        return 1;
      }

      root = nlohmann::json::parse(file, nullptr, false);

      if (root.is_discarded()) {
        std::cerr << "Invalid proxy JSON." << '\n';

        return 1;
      }

      if (!root.is_object()) {
        std::cerr << "Proxy config root must be a JSON object." << '\n';

        return 1;
      }
    }

    std::set<std::string> config_fields;

    const auto read = [&](const char* key, auto& value, bool command_line = true) {
      config_fields.emplace(key);

      if (!vlink::viz::read_config_option(program, root, key, value, command_line)) {
        std::cerr << "Invalid proxy config field: " << key << '\n';

        return false;
      }

      return true;
    };

    std::string iox_monitoring;
    unsigned bind_port = config.bind_port;
    std::string data_root = config.data_root.string();
    std::string origin = config.allowed_origin;
    std::string video_decoder;
    std::string recording_cache_dir;
    unsigned recording_cache_gb = 32;
    bool no_shm = false;
    bool no_pair_code = false;
    bool allow_publish = false;
    std::string mode;
    std::string video_transport;
    unsigned lidar_downsample = config.lidar_downsample;

    if (!read("native", proxy_config.native_mode) || !read("max_packet_size", proxy_config.max_packet_size) ||
        !read("iox_config", proxy_config.iox_config) || !read("iox_strategy", proxy_config.iox_strategy) ||
        !read("iox_monitoring", iox_monitoring) || !read("bind_ip", config.bind_ip) || !read("bind_port", bind_port) ||
        !read("data_root", data_root) || !read("origin", origin) || !read("video_decoder", video_decoder) ||
        !read("no_shm", no_shm) || !read("recording_cache_dir", recording_cache_dir) ||
        !read("recording_cache_gb", recording_cache_gb) || !read("mode", mode) ||
        !read("video_transport", video_transport) || !read("lidar_downsample", lidar_downsample) ||
        !read("no_pair_code", no_pair_code) || !read("allow_publish", allow_publish)) {
      return 1;
    }

    if (mode == "preview" && !program.is_used("--video_transport") && !root.contains("video_transport")) {
      video_transport = "h265";
    }

    if VUNLIKELY (mode != "preview" && mode != "playback" && mode != "both") {
      std::cerr << "Invalid mode; expected preview, playback or both.\n";

      return 1;
    }

    if VUNLIKELY (video_transport != "h265" && video_transport != "nv12") {
      std::cerr << "Invalid video transport; expected h265 or nv12.\n";

      return 1;
    }

    if VUNLIKELY (!vlink::viz::video_decoding_enabled() && video_transport == "nv12") {
      VLINK_LOG_W("--video_transport nv12 is not supported by this build without FFmpeg; using h265");
      video_transport = "h265";
    }

    if VUNLIKELY (!vlink::viz::check_integer(lidar_downsample, 0, vlink::viz::kMaxLidarDownsample,
                                             "lidar_downsample")) {
      return 1;
    }

    config.mode = mode;
    config.playback.video_transport = video_transport;
    config.lidar_downsample = lidar_downsample;
    config.no_pair_code = no_pair_code;
    config.allow_publish = allow_publish;

    if (!vlink::viz::check_integer(recording_cache_gb, 0, 1024, "recording_cache_gb")) {
      return 1;
    }

    config.recording_cache.root = std::filesystem::path(recording_cache_dir);
    config.recording_cache.budget_bytes = static_cast<uint64_t>(recording_cache_gb) * 1024 * 1024 * 1024;

    proxy_config.use_iox =
        program.is_used("-c") || program.is_used("-l") || root.contains("iox_config") || root.contains("iox_strategy");

    if (root.contains("bridge_domain_id")) {
      vlink::ProxyAPI::Config remote;

      if (!read("bridge_domain_id", remote.domain_id, false) ||
          !read("bridge_security_key", remote.security_key, false) ||
          !read("bridge_allow_ip", remote.allow_ip, false) || !read("bridge_peer_ip", remote.peer_ip, false) ||
          !read("bridge_dds_impl", remote.dds_impl, false) || !read("bridge_reliable", remote.reliable, false) ||
          !read("bridge_enable_tcp", remote.enable_tcp, false) ||
          !read("bridge_filter", proxy_config.bridge_filter, false) ||
          !read("bridge_subscribe", proxy_config.bridge_subscribe, false)) {
        return 1;
      }

      if (remote.dds_impl.empty()) {
        remote.dds_impl = vlink::ProxyAPI::Config{}.dds_impl;
      }

      if (remote.domain_id < 0 || remote.domain_id > 255 || remote.domain_id == proxy_config.domain_id) {
        std::cerr << "Bridge requires a different remote domain (0~255)." << '\n';

        return 1;
      }

      proxy_config.bridge = std::move(remote);
    }

    for (const auto& field : root.items()) {
      if (!config_fields.contains(field.key())) {
        std::cerr << "Unsupported proxy config field: " << field.key() << '\n';

        return 1;
      }
    }

    if (proxy_config.iox_strategy < 1 || proxy_config.iox_strategy > 4) {
      std::cerr << "Invalid IOX memory strategy." << '\n' << program << '\n';

      return 1;
    }

    static constexpr auto kMaxPacketMb =
        (static_cast<double>(std::numeric_limits<size_t>::max()) + 1.0) / (1024.0 * 1024.0);

    if (!std::isfinite(proxy_config.max_packet_size) || proxy_config.max_packet_size < 0.0 ||
        proxy_config.max_packet_size >= kMaxPacketMb) {
      std::cerr << "Invalid max packet size." << '\n' << program << '\n';

      return 1;
    }

    if (!program.is_used("-c") && !proxy_config.iox_config.empty()) {
      proxy_config.iox_config =
          vlink::Helpers::path_to_string(config_path.parent_path() / std::filesystem::path(proxy_config.iox_config));
    }

    if (no_shm) {
      proxy_config.use_iox = false;
      proxy_config.iox_config.clear();
    }

#ifdef VLINK_SUPPORT_SHM
    if (iox_monitoring == "on" || iox_monitoring == "ON" || iox_monitoring == "On") {
      proxy_config.iox_monitoring = true;
    } else if (iox_monitoring == "off" || iox_monitoring == "OFF" || iox_monitoring == "Off") {
      proxy_config.iox_monitoring = false;
    } else {
      std::cerr << "Invalid input for [-m, --iox_monitoring]." << '\n' << program << '\n';

      return 1;
    }
#else
    static_cast<void>(iox_monitoring);

    if (proxy_config.use_iox) {
      std::cerr << "RouDi for shm is not supported." << '\n';

      return 1;
    }
#endif

    if (!proxy_config.iox_config.empty() && !vlink::viz::check_iox_file(proxy_config.iox_config)) {
      return 2;
    }

    if (!vlink::viz::check_integer(bind_port, 1, 65535, "--bind_port")) {
      return 2;
    }

    config.bind_port = static_cast<uint16_t>(bind_port);

    asio::error_code bind_error;
    asio::ip::make_address(config.bind_ip, bind_error);

    if (bind_error || config.bind_ip.find('\0') != std::string::npos) {
      std::cerr << "Invalid configuration: --bind_ip must be an IPv4 or IPv6 address\nUse --help for usage.\n";

      return 2;
    }

    config.data_root = std::filesystem::path(data_root);

    if (root.contains("data_root") && !program.is_used("--data_root") && !data_root.empty()) {
      config.data_root = config_path.parent_path() / config.data_root;
    }

    if (program.is_used("--origin") || !origin.empty()) {
      const auto normalized = vlink::viz::normalize_origin(origin);

      if (normalized.empty() || !vlink::viz::is_bootstrap_origin(normalized)) {
        std::cerr << "Invalid configuration: Website Origin must be a valid HTTP or HTTPS Origin"
                  << "\nUse --help for usage.\n";
        return 2;
      }

      config.allowed_origin = normalized;
    }

    if (video_decoder != "hardware" && video_decoder != "software") {
      std::cerr << "Invalid video decoder; expected hardware or software.\n";

      return 1;
    }

    config.playback.hardware_decode = video_decoder == "hardware";

    if (!vlink::viz::check_data_root(config.data_root)) {
      return 2;
    }

    if VUNLIKELY (!vlink::Utils::check_singleton("vlink-viz-proxy")) {
      std::cerr << "vlink-viz-proxy has already started or its singleton lock is unavailable.\n";

      return 1;
    }

    vlink::Logger::init("vlink-viz-proxy");
    vlink::viz::Application application(config);
    vlink::Utils::register_terminate_signal([&application](int) { application.quit(true); });

    const int result = application.run();
    vlink::Utils::register_terminate_signal(nullptr);

    return result;
  } catch (const std::exception& error) {
    std::cerr << "Fatal: " << error.what() << '\n';

    return 1;
  }
}
