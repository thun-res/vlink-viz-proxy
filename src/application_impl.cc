/*
 * Copyright (C) 2026 VLink Viz. All rights reserved.
 *
 * VLink Viz Proxy
 *
 */

#include "application_impl.h"

#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <unistd.h>
#include <vlink/base/bytes.h>
#include <vlink/base/helpers.h>
#include <vlink/base/logger.h>
#include <vlink/base/macros.h>
#include <vlink/base/message_loop.h>
#include <vlink/base/timer.h>
#include <vlink/zerocopy/camera_frame.h>

#include <algorithm>
#include <asio.hpp>
#include <atomic>
#include <cctype>
#include <charconv>
#include <chrono>
#include <exception>
#include <istream>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <vector>
#include <websocketpp/config/asio_no_tls.hpp>
#include <websocketpp/server.hpp>

#include "http_utils.h"
#include "media_compression.h"
#include "media_wire.h"
#include "pointcloud_decoder.h"

namespace vlink::viz {

ApplicationImpl::ApplicationImpl(Application& application)
    : application_(application),
      timer_(20, vlink::Timer::kInfinite),
      terminal_(io_),
      pointclouds_(2, application.config_.lidar_downsample),
      recording_cache_(application_.config_.recording_cache),
      publish_runtime_(application_.config_.playback.proxy.use_iox) {
  server_.clear_access_channels(websocketpp::log::alevel::all);
  server_.clear_error_channels(websocketpp::log::elevel::all);
  server_.init_asio(&io_);
  server_.set_reuse_addr(true);
  server_.set_max_message_size(kMaxJson);
  server_.set_max_http_body_size(kMaxJson);
  server_.set_open_handshake_timeout(5000);
  server_.set_close_handshake_timeout(1000);
  server_.set_listen_backlog(kMaxConnections);

  server_.set_tcp_pre_init_handler([this](websocketpp::connection_hdl handle) {
    for (auto it = connections_.begin(); it != connections_.end();) {
      if (it->first.expired()) {
        it = connections_.erase(it);
      } else {
        ++it;
      }
    }

    const auto connection = server_.get_con_from_hdl(handle);
    asio::error_code delay_error;

    if (connection->get_socket().set_option(asio::ip::tcp::no_delay(true), delay_error)) {
      VLINK_LOG_W("Cannot enable TCP_NODELAY: ", delay_error.message());
    }

#ifdef TCP_NOTSENT_LOWAT
    const int low_water = kNotSentLowWater;

    if VUNLIKELY (::setsockopt(connection->get_socket().native_handle(), IPPROTO_TCP, TCP_NOTSENT_LOWAT, &low_water,
                               sizeof(low_water)) != 0) {
      VLINK_LOG_W("Cannot bound unsent socket bytes");
    }
#endif

    if (connections_.size() >= kMaxConnections || stopping_) {
      asio::error_code error;

      if (connection->get_socket().close(error)) {
        VLINK_LOG_E("Rejected socket close failed: ", error.message());
      }

      return;
    }

    connections_.emplace(handle, std::chrono::steady_clock::now());
  });

  server_.set_http_handler([this](websocketpp::connection_hdl handle) { on_http(handle); });

  server_.set_validate_handler([this](websocketpp::connection_hdl handle) { return validate_upgrade(handle); });

  server_.set_open_handler(
      [this](websocketpp::connection_hdl handle) { clients_.at(handle).opened = std::chrono::steady_clock::now(); });

  server_.set_close_handler([this](websocketpp::connection_hdl handle) {
    release_client(handle);
    connections_.erase(handle);
  });

  server_.set_fail_handler([this](websocketpp::connection_hdl handle) {
    release_client(handle);
    connections_.erase(handle);
  });

  server_.set_message_handler(
      [this](websocketpp::connection_hdl handle, websocketpp::server<websocketpp::config::asio>::message_ptr message) {
        on_message(handle, message);
      });
}

ApplicationImpl::~ApplicationImpl() {
  shutdown();
  stop_worker();
  pointclouds_.close();
}

void ApplicationImpl::start() {
  websocketpp::lib::error_code error;
  const asio::ip::tcp::endpoint endpoint(asio::ip::make_address(application_.config_.bind_ip),
                                         application_.config_.bind_port);

  server_.listen(endpoint, error);

  if (error) {
    VLINK_CLOG_F("Cannot listen on %s port %u: %s", application_.config_.bind_ip.c_str(),
                 static_cast<unsigned>(application_.config_.bind_port), error.message().c_str());
  }

  server_.start_accept(error);

  if (error) {
    VLINK_CLOG_F("Cannot accept playback connections: %s", error.message().c_str());
  }

  VLINK_LOG_I("Playback HTTP/WebSocket listening on ", endpoint);

  worker_.set_name("viz-sdk");
  worker_.set_strategy(vlink::MessageLoop::kBlockStrategy);
  worker_.register_end_handler([this] {
    publish_runtime_.release();

    if (runtime_) {
      if (!runtime_->close()) {
        cleanup_failed_ = true;
        VLINK_LOG_E("SDK shutdown failed: ", runtime_->error());
      }

      runtime_.reset();
    }
  });

  if (!worker_.async_run()) {
    VLINK_CLOG_F("Cannot start the SDK message loop");
  }

  if (Application::publish_allowed(application_.config_)) {
    if (!publish_runtime_.start()) {
      VLINK_CLOG_F("Cannot start the publish request loop");
    }

    VLINK_LOG_W(
        "Message publishing is enabled by --allow_publish; the paired website can publish, call and read fields");
  } else if (application_.config_.allow_publish) {
    VLINK_LOG_W("--allow_publish has no effect with --mode playback");
  }

  timer_loop_.set_name("viz-network");
  timer_loop_.set_strategy(vlink::MessageLoop::kBlockStrategy);

  if (!timer_.attach(&timer_loop_) || !timer_loop_.async_run()) {
    VLINK_CLOG_F("Cannot start the network timer message loop");
  }

  const bool initialization_queued = enqueue([this] {
    runtime_ = std::make_unique<PlaybackRuntime>(application_.config_.playback);
    auto initial = status_json(runtime_->status());

    asio::post(io_, [this, initial = std::move(initial)]() mutable {
      application_.initialized_ = true;
      update_status(std::move(initial));
    });
  });

  if (!initialization_queued) {
    VLINK_CLOG_F("Cannot queue SDK initialization");
  }

  start_terminal();
  timer_.start([this] {
    if (stopping_ || tick_pending_.exchange(true)) {
      return;
    }

    asio::post(io_, [this] {
      tick_pending_ = false;

      if (!stopping_) {
        tick();
      }
    });
  });

  tick();
}

void ApplicationImpl::run() { io_.run(); }

PlaybackRuntime& ApplicationImpl::runtime() { return *runtime_; }

RecordingStorageCache& ApplicationImpl::recording_cache() { return recording_cache_; }

int ApplicationImpl::finish() {
  stop_worker();

  return cleanup_failed_ ? 1 : 0;
}

void ApplicationImpl::quit(bool force) {
  asio::post(io_, [this, force] { shutdown(force); });
}

bool ApplicationImpl::bootstrap_allowed(const std::string& origin) const {
  const auto normalized = normalize_origin(origin);

  if (!is_bootstrap_origin(normalized)) {
    return false;
  }

  return application_.config_.allowed_origin.empty() || normalized == application_.config_.allowed_origin;
}

bool ApplicationImpl::paired(const std::string& origin) const {
  return std::ranges::any_of(grants_, [&](const auto& grant) { return grant.second.origin == origin; });
}

bool ApplicationImpl::has_authenticated_client() const { return authenticated_client_count() > 0; }

size_t ApplicationImpl::authenticated_client_count() const {
  return static_cast<size_t>(std::ranges::count_if(clients_, [](const auto& entry) {
    return entry.second.authenticated && entry.second.channel.empty() && !entry.second.closing;
  }));
}

bool ApplicationImpl::is_controller(websocketpp::connection_hdl handle) const {
  if (controller_.expired() || handle.expired()) {
    return false;
  }

  return !controller_.owner_before(handle) && !handle.owner_before(controller_);
}

void ApplicationImpl::ensure_controller() {
  if (!controller_.expired()) {
    const auto found = clients_.find(controller_);

    if (found != clients_.end() && found->second.authenticated && found->second.channel.empty() &&
        !found->second.closing) {
      return;
    }
  }

  controller_.reset();

  for (const auto& entry : clients_) {
    if (entry.second.authenticated && entry.second.channel.empty() && !entry.second.closing) {
      controller_ = entry.first;

      break;
    }
  }
}

void ApplicationImpl::notify_client_roles() {
  ensure_controller();
  const size_t count = authenticated_client_count();
  std::vector<websocketpp::connection_hdl> handles;

  for (const auto& entry : clients_) {
    if (entry.second.authenticated && entry.second.channel.empty() && !entry.second.closing) {
      handles.push_back(entry.first);
    }
  }

  for (const auto& hdl : handles) {
    send(hdl, {
                  {"api_version", 1},
                  {"type", "client_role"},
                  {"instance_id", application_.instance_},
                  {"client_role", is_controller(hdl) ? "controller" : "viewer"},
                  {"active_clients", count},
                  {"max_clients", kMaxPrimaryClients},
              });
  }
}

void ApplicationImpl::handle_take_control(websocketpp::connection_hdl handle, const std::string& id) {
  if (operation_busy_ || publish_closing_) {
    send_request_error(handle, id, RequestFailure(409, "busy", "Another playback operation is pending"));

    return;
  }

  if (!is_controller(handle)) {
    reset_publishing();
  }

  controller_ = handle;
  const size_t count = authenticated_client_count();
  send(handle, {
                   {"api_version", 1},
                   {"type", "operation"},
                   {"instance_id", application_.instance_},
                   {"request_id", id},
                   {"state", "completed"},
                   {"control_version", std::to_string(application_.control_version_)},
                   {"client_role", "controller"},
                   {"active_clients", count},
                   {"max_clients", kMaxPrimaryClients},
                   {"session", application_.session_snapshot(application_.latest_status_)},
               });
  notify_client_roles();
}

bool ApplicationImpl::authorize(const std::string& origin, const std::string& token, RequestFailure& failure) const {
  if (!bootstrap_allowed(origin) || token.empty()) {
    failure = RequestFailure(401, "authorization", "Pair this website with the local service");

    return false;
  }

  for (const auto& grant : grants_) {
    if (constant_time_equal(token, grant.first) && grant.second.origin == origin) {
      return true;
    }
  }

  failure = RequestFailure(401, "authorization", "Local authorization is invalid or has been revoked");

  return false;
}

nlohmann::json ApplicationImpl::health() const {
  const char* phase = application_.ready_ ? "ready" : "failed";

  if (!application_.ready_ && application_.initialization_error_.empty()) {
    phase = application_.initialized_ ? "not_ready" : "initializing";
  }

  return {
      {"program", "vlink-viz-proxy"},
      {"version", VVP_VERSION},
      {"api_version", 1},
      {"instance_id", application_.instance_},
      {"http_ready", true},
      {"sdk_ready", application_.ready_},
      {"publication_uncertain", application_.publication_uncertain_},
      {"phase", phase},
      {
          "detail",
          application_.initialization_error_.empty() && application_.initialized_ && !application_.ready_
              ? "Local SDK is not ready."
              : application_.initialization_error_,
      },
      {"capabilities", Application::capabilities(application_.config_)},
      {"active_clients", authenticated_client_count()},
      {"max_clients", kMaxPrimaryClients},
  };
}

void ApplicationImpl::cors(const websocketpp::server<websocketpp::config::asio>::connection_ptr& connection,
                           const std::string& origin) {
  connection->replace_header("Access-Control-Allow-Origin", origin);
  connection->replace_header("Vary", "Origin");
  connection->replace_header("Access-Control-Allow-Methods", "GET, POST, DELETE, OPTIONS");
  connection->replace_header("Access-Control-Allow-Headers", "Authorization, Content-Type");
  connection->replace_header("Access-Control-Max-Age", "60");
}

void ApplicationImpl::respond(const websocketpp::server<websocketpp::config::asio>::connection_ptr& connection,
                              int status, const nlohmann::json& value, bool deferred) {
  if (status == 422) {
    connection->set_status(websocketpp::http::status_code::unsupported_media_type);
  } else {
    connection->set_status(static_cast<websocketpp::http::status_code::value>(status));
  }

  connection->replace_header("Content-Type", "application/json; charset=utf-8");
  connection->replace_header("Cache-Control", "no-store");
  connection->replace_header("Connection", "close");
  std::string body = value.dump(-1, ' ', false, nlohmann::json::error_handler_t::replace);

  if (body.size() > Application::kMaxOutput) {
    connection->set_status(websocketpp::http::status_code::request_entity_too_large);
    body = R"({"error_code":"response_limit","detail":"Response exceeds the configured limit"})";
  }

  connection->set_body(std::move(body));

  if (deferred) {
    websocketpp::lib::error_code error;
    connection->send_http_response(error);

    if (error) {
      VLINK_LOG_E("Deferred HTTP response failed: ", error.message());
    }
  }
}

std::string ApplicationImpl::bearer(const websocketpp::server<websocketpp::config::asio>::connection_ptr& connection) {
  const auto& header = connection->get_request_header("Authorization");

  return header.starts_with("Bearer ") ? header.substr(7) : "";
}

nlohmann::json ApplicationImpl::preparation_status(const std::string& id, Preparation& preparation) {
  if (!preparation.job.empty() && !preparation.cancelled->load()) {
    preparation.status = recording_cache_.status(preparation.job);
  }

  preparation.touched = std::chrono::steady_clock::now();
  auto& status = preparation.status;

  if (status.status == "busy" || status.status == "missing") {
    status.error = status.status == "busy" ? "Recording preparation queue is full" : "Recording preparation expired";
    status.status = "failed";
  }

  return {
      {"id", id},
      {"status", preparation.cancelled->load() ? "cancelled" : status.status},
      {"bytes", status.bytes},
      {"total", status.total},
      {"error", status.error},
      {"cache_hit", status.cache_hit},
  };
}

void ApplicationImpl::cancel_unowned_preparations() {
  for (const auto& entry : preparations_) {
    const auto& preparation = entry.second;

    if (!preparation.cancelled->load() || preparation.job.empty()) {
      continue;
    }

    const bool owned = std::ranges::any_of(preparations_, [&](const auto& other) {
      const auto& candidate = other.second;

      return !candidate.cancelled->load() &&
             (candidate.job == preparation.job || (candidate.job.empty() && candidate.status.status == "queued"));
    });

    if (!owned) {
      recording_cache_.cancel(preparation.job);
    }
  }
}

void ApplicationImpl::cancel_preparations(const std::string& token) {
  const auto prefix = token.empty() ? "" : token + "\n";

  for (auto& entry : preparations_) {
    if (vlink::Helpers::has_startwith(entry.first, prefix)) {
      entry.second.cancelled->store(true);
    }
  }

  cancel_unowned_preparations();
}

void ApplicationImpl::prune_preparations() {
  const auto now = std::chrono::steady_clock::now();

  for (auto iter = preparations_.begin(); iter != preparations_.end();) {
    const auto& preparation = iter->second;
    const auto status = preparation.job.empty() ? preparation.status : recording_cache_.status(preparation.job);
    const bool active = status.status == "queued" || status.status == "copying";

    if (!active && now - preparation.touched > kResultLifetime) {
      iter = preparations_.erase(iter);
    } else {
      ++iter;
    }
  }

  while (preparations_.size() >= 64) {
    auto oldest = preparations_.end();

    for (auto iter = preparations_.begin(); iter != preparations_.end(); ++iter) {
      const auto& preparation = iter->second;
      const auto status = preparation.job.empty() ? preparation.status : recording_cache_.status(preparation.job);
      const bool active = status.status == "queued" || status.status == "copying";
      const bool recent_cancel = preparation.cancelled->load() && now - preparation.touched < std::chrono::seconds(20);

      if (!active && !recent_cancel &&
          (oldest == preparations_.end() || preparation.touched < oldest->second.touched)) {
        oldest = iter;
      }
    }

    if (oldest == preparations_.end()) {
      break;
    }

    preparations_.erase(oldest);
  }
}

void ApplicationImpl::prepare_recording(
    const websocketpp::server<websocketpp::config::asio>::connection_ptr& connection, const HttpTarget& target,
    const std::string& token) {
  const auto& method = connection->get_request().get_method();
  RequestFailure failure;
  std::string id;
  std::string path;

  if (method == "POST") {
    if (!connection->get_request_header("Content-Type").starts_with("application/json")) {
      respond(connection, 400, {{"error_code", "invalid_request"}, {"detail", "Expected JSON preparation"}});

      return;
    }

    const auto request = nlohmann::json::parse(connection->get_request_body(), nullptr, false);

    if (!request.is_object() || !Application::request_id(request, id, failure) ||
        !Application::string_field(request, "path", path, failure)) {
      respond(connection, 400, {{"error_code", "invalid_request"}, {"detail", "Invalid preparation request"}});

      return;
    }
  } else if (method == "GET" || method == "DELETE") {
    const auto parameter = target.query.find("id");

    if (parameter == target.query.end() || !Application::request_id({{"request_id", parameter->second}}, id, failure)) {
      respond(connection, 400, {{"error_code", "invalid_request"}, {"detail", "Invalid preparation ID"}});

      return;
    }
  } else {
    respond(connection, 405, {{"error_code", "unsupported"}, {"detail", "This HTTP method is not implemented"}});

    return;
  }

  const auto key = token + "\n" + id;
  auto found = preparations_.find(key);

  if (found != preparations_.end()) {
    if (method == "POST" && !found->second.path.empty() && found->second.path != path) {
      respond(connection, 409, {{"error_code", "request_id_conflict"}, {"detail", "Preparation ID has another path"}});
      return;
    }

    if (method == "DELETE") {
      found->second.cancelled->store(true);
      cancel_unowned_preparations();
    }

    respond(connection, 200, preparation_status(id, found->second));

    return;
  }

  if (method == "DELETE") {
    prune_preparations();

    if (preparations_.size() >= 64) {
      respond(connection, 429, {{"error_code", "busy"}, {"detail", "Too many preparation requests"}});

      return;
    }

    Preparation preparation;
    preparation.status.status = "cancelled";
    preparation.cancelled->store(true);
    preparations_.emplace(key, std::move(preparation));
    respond(connection, 200, preparation_status(id, preparations_.at(key)));

    return;
  }

  if (method != "POST") {
    respond(connection, 404, {{"error_code", "preparation_missing"}, {"detail", "Preparation is unknown or expired"}});
    return;
  }

  if (!application_.ready_ || stopping_) {
    respond(connection, 503, {{"error_code", "not_ready"}, {"detail", "SDK is not ready"}});

    return;
  }

  prune_preparations();

  if (preparations_.size() >= 64) {
    respond(connection, 429, {{"error_code", "busy"}, {"detail", "Too many preparation requests"}});

    return;
  }

  Preparation preparation;
  preparation.path = path;
  preparation.status.status = "queued";
  const auto cancelled = preparation.cancelled;
  preparations_.emplace(key, std::move(preparation));

  if (!enqueue([this, key, path, cancelled] {
        RecordingStorageCache::Status status;

        try {
          RecordingFiles files;
          nlohmann::json info;
          RequestFailure query_failure;

          if (cancelled->load()) {
            status.status = "cancelled";
          } else if (!checked_recording(application_.config_.data_root, path, files, query_failure) ||
                     !recording_info(files, info, query_failure)) {
            status.status = "failed";
            status.error = query_failure.detail;
          } else if (!info.value("has_completed", false)) {
            status.status = "failed";
            status.error = "Recording is not complete";
          } else {
            status = recording_cache_.begin(files);
          }
        } catch (const std::exception& error) {
          VLINK_LOG_E("Recording preparation failed: ", error.what());
          status.status = "failed";
          status.error = "Cannot buffer this recording";
        }

        asio::post(io_, [this, key, status = std::move(status)]() mutable {
          const auto preparation = preparations_.find(key);

          if (preparation == preparations_.end()) {
            if (!status.id.empty()) {
              recording_cache_.cancel(status.id);
            }

            return;
          }

          preparation->second.job = status.id;
          preparation->second.status = std::move(status);

          cancel_unowned_preparations();
        });
      })) {
    preparations_.erase(key);
    respond(connection, 429, {{"error_code", "busy"}, {"detail", "Local work queue is full"}});

    return;
  }

  respond(connection, 202, preparation_status(id, preparations_.at(key)));
}

void ApplicationImpl::on_http(websocketpp::connection_hdl handle) {
  const auto connection = server_.get_con_from_hdl(handle);

  try {
    HttpTarget target;
    RequestFailure failure;

    if (!parse_target(connection->get_resource(), target, failure)) {
      respond(connection, failure.status, Application::error_body(failure));

      return;
    }

    const auto origin = normalize_origin(connection->get_request_header("Origin"));
    const bool bootstrap = target.path == "/health" || target.path == "/pair";

    if (!bootstrap_allowed(origin) || (!bootstrap && !paired(origin))) {
      failure = RequestFailure(403, "origin", "Website Origin is not allowed");
      respond(connection, failure.status, Application::error_body(failure));

      return;
    }

    cors(connection, origin);
    const auto& method = connection->get_request().get_method();

    if (method == "OPTIONS") {
      if (!bootstrap && target.path != "/pair-code" && target.path != "/disconnect" && target.path != "/config" &&
          target.path != "/session" && target.path != "/status" && target.path != "/files" &&
          target.path != "/files/info" && target.path != "/files/prepare" && !target.path.starts_with("/operations/")) {
        failure = RequestFailure(404, "unsupported", "HTTP endpoint is not implemented");
        respond(connection, failure.status, Application::error_body(failure));

        return;
      }

      const auto& requested = connection->get_request_header("Access-Control-Request-Method");

      const bool post = target.path == "/pair" || target.path == "/pair-code" || target.path == "/disconnect";

      const bool preparation = target.path == "/files/prepare";

      if ((preparation && requested != "POST" && requested != "GET" && requested != "DELETE") ||
          (!preparation && ((post && requested != "POST") || (!post && requested != "GET")))) {
        failure = RequestFailure(403, "origin", "Preflight method is not allowed");
        respond(connection, failure.status, Application::error_body(failure));

        return;
      }

      const auto headers = connection->get_request_header("Access-Control-Request-Headers");

      std::string normalized = headers;
      std::ranges::transform(normalized, normalized.begin(), [](unsigned char ch) { return std::tolower(ch); });
      size_t begin = 0;

      while (begin < normalized.size()) {
        const auto end = normalized.find(',', begin);
        auto part = normalized.substr(begin, end == std::string::npos ? end : end - begin);
        part.erase(std::ranges::remove_if(part, [](unsigned char ch) { return std::isspace(ch); }).begin(), part.end());

        if (part != "authorization" && part != "content-type") {
          failure = RequestFailure(403, "origin", "Preflight header is not allowed");
          respond(connection, failure.status, Application::error_body(failure));

          return;
        }

        if (end == std::string::npos) {
          break;
        }

        begin = end + 1;
      }

      connection->set_status(websocketpp::http::status_code::no_content);

      return;
    }

    if (target.path == "/health" && method == "GET") {
      respond(connection, 200, health());

      return;
    }

    if (target.path == "/pair" && method == "POST") {
      if (!application_.ready_ || stopping_) {
        failure = RequestFailure(503, "not_ready", "SDK is not ready");
        respond(connection, failure.status, Application::error_body(failure));

        return;
      }

      if (!connection->get_request_header("Content-Type").starts_with("application/json")) {
        failure = RequestFailure(400, "invalid_request", "Pairing requires JSON");
        respond(connection, failure.status, Application::error_body(failure));

        return;
      }

      const auto request = nlohmann::json::parse(connection->get_request_body(), nullptr, false);
      nlohmann::json response;

      if VUNLIKELY (request.is_discarded()) {
        respond(connection, 400, {{"error_code", "invalid_request"}, {"detail", "Invalid JSON request"}});

        return;
      }

      if (!pair(origin, request, response, failure)) {
        respond(connection, failure.status, Application::error_body(failure));

        return;
      }

      respond(connection, 200, response);

      return;
    }

    if (!authorize(origin, bearer(connection), failure)) {
      respond(connection, failure.status, Application::error_body(failure));

      return;
    }

    if VUNLIKELY (!Application::recording_allowed(application_.config_) &&
                  (target.path == "/files" || vlink::Helpers::has_startwith(target.path, "/files/"))) {
      failure = RequestFailure(403, "mode_disallowed",
                               "Recording files are disabled; this proxy was started with --mode preview");
      respond(connection, failure.status, Application::error_body(failure));

      return;
    }

    if (target.path == "/files/prepare") {
      prepare_recording(connection, target, bearer(connection));

      return;
    }

    if (target.path == "/pair-code") {
      if (method != "POST") {
        failure = RequestFailure(405, "unsupported", "This HTTP method is not implemented");
        respond(connection, failure.status, Application::error_body(failure));

        return;
      }

      if (!application_.ready_ || stopping_) {
        failure = RequestFailure(503, "not_ready", "SDK is not ready");
        respond(connection, failure.status, Application::error_body(failure));

        return;
      }

      if (authenticated_client_count() >= kMaxPrimaryClients && std::ranges::none_of(clients_, [&](const auto& entry) {
            return entry.second.authenticated && entry.second.origin == origin &&
                   constant_time_equal(entry.second.token, bearer(connection));
          })) {
        failure = RequestFailure(409, "busy", "Maximum concurrent clients reached for this playback service.");
        respond(connection, failure.status, Application::error_body(failure));

        return;
      }

      regenerate_pair();
      respond(connection, 200,
              {
                  {"api_version", 1},
                  {"instance_id", application_.instance_},
                  {"generated", !application_.config_.no_pair_code},
              });

      return;
    }

    if (target.path == "/disconnect") {
      if (method != "POST") {
        failure = RequestFailure(405, "unsupported", "This HTTP method is not implemented");
        respond(connection, failure.status, Application::error_body(failure));

        return;
      }

      const auto token = bearer(connection);
      std::vector<websocketpp::connection_hdl> handles;
      size_t other_primary_clients = 0;

      for (const auto& entry : clients_) {
        if (!entry.second.authenticated) {
          continue;
        }

        if (entry.second.origin == origin && constant_time_equal(entry.second.token, token)) {
          handles.push_back(entry.first);
        } else if (entry.second.channel.empty() && !entry.second.closing) {
          ++other_primary_clients;
        }
      }

      const auto status = application_.latest_status_.value("status", "stopped");

      if (other_primary_clients == 0 &&
          (operation_busy_ || application_.publication_uncertain_ || status == "playing" || status == "paused" ||
           status == "jumping" || status == "observing")) {
        failure = RequestFailure(409, "busy", "Stop the current source before disconnecting");
        respond(connection, failure.status, Application::error_body(failure));

        return;
      }

      cancel_preparations(token);
      grants_.erase(token);

      for (auto it = pair_results_.begin(); it != pair_results_.end();) {
        if (it->second.response.value("token", "") == token) {
          it = pair_results_.erase(it);
        } else {
          ++it;
        }
      }

      for (const auto& handle : handles) {
        close(handle, "Disconnected by the connected page");
        release_client(handle);
      }

      respond(connection, 200, {{"api_version", 1}, {"instance_id", application_.instance_}, {"disconnected", true}});

      return;
    }

    if (method != "GET") {
      failure = RequestFailure(405, "unsupported", "This HTTP method is not implemented");
      respond(connection, failure.status, Application::error_body(failure));

      return;
    }

    if (target.path == "/session" || target.path == "/status") {
      respond(connection, 200,
              {
                  {"instance_id", application_.instance_},
                  {"session", application_.session_snapshot(application_.latest_status_)},
              });

      return;
    }

    if (target.path == "/config") {
      respond(connection, 200,
              {
                  {"bind_ip", application_.config_.bind_ip},
                  {"port", application_.config_.bind_port},
                  {"data_root", application_.config_.data_root.string()},
                  {"allowed_origin", application_.config_.allowed_origin},
                  {"use_shm", application_.config_.playback.proxy.use_iox},
                  {"native_mode", true},
                  {"mode", application_.config_.mode},
                  {"video_transport", application_.config_.playback.video_transport},
                  {"lidar_downsample", application_.config_.lidar_downsample},
                  {"restart_required", false},
                  {"writable", false},
              });
      return;
    }

    if (vlink::Helpers::has_startwith(target.path, "/operations/")) {
      prune_results();
      const auto id = target.path.substr(12);
      const auto found = operations_.find(bearer(connection) + "\n" + id);

      if (found == operations_.end()) {
        failure = RequestFailure(404, "operation_missing", "Operation is unknown or expired");
        respond(connection, failure.status, Application::error_body(failure));

        return;
      }

      respond(connection, 200, found->second.result);

      return;
    }

    if (target.path != "/files" && target.path != "/files/info") {
      failure = RequestFailure(404, "unsupported", "HTTP endpoint is not implemented");
      respond(connection, failure.status, Application::error_body(failure));

      return;
    }

    if (!application_.ready_) {
      failure = RequestFailure(503, "not_ready", "SDK is not ready");
      respond(connection, failure.status, Application::error_body(failure));

      return;
    }

    const auto path = target.query.contains("path") ? target.query.at("path") : "";
    const bool info = target.path == "/files/info";
    const auto search = target.query.contains("search") ? target.query.at("search") : "";
    const auto directory_revision =
        target.query.contains("directory_revision") ? target.query.at("directory_revision") : "";
    uint64_t cursor = 0;

    if (const auto parameter = target.query.find("cursor"); parameter != target.query.end()) {
      const auto& value = parameter->second;
      const auto parsed = std::from_chars(value.data(), value.data() + value.size(), cursor);

      if (value.empty() || parsed.ec != std::errc() || parsed.ptr != value.data() + value.size()) {
        respond(connection, 400, {{"error_code", "invalid_query"}, {"detail", "Invalid directory cursor"}});

        return;
      }
    }

    const auto deferred_error = connection->defer_http_response();

    if (deferred_error) {
      failure = RequestFailure(503, "busy", "Cannot defer HTTP response");
      respond(connection, failure.status, Application::error_body(failure));

      return;
    }

    auto completed = std::make_shared<bool>(false);
    auto deadline = std::make_shared<vlink::Timer>(15000, 1);

    if (!deadline->attach(&timer_loop_)) {
      failure = RequestFailure(503, "busy", "Cannot start recording query deadline");
      respond(connection, failure.status, Application::error_body(failure), true);

      return;
    }

    const auto finish = [connection, completed, deadline](int status, const nlohmann::json& result) {
      if (*completed) {
        return;
      }

      *completed = true;
      deadline->stop();
      respond(connection, status, result, true);
    };

    deadline->start([this, connection, completed, weak = std::weak_ptr<vlink::Timer>(deadline)] {
      if (stopping_) {
        return;
      }

      asio::post(io_, [connection, completed, weak] {
        if (*completed) {
          return;
        }

        *completed = true;

        if (const auto timeout = weak.lock()) {
          timeout->stop();
        }

        respond(connection, 503, {{"error_code", "query_timeout"}, {"detail", "Recording query timed out"}}, true);
      });
    });

    if (!enqueue([this, finish, path, info, search, cursor, directory_revision] {
          try {
            nlohmann::json result;
            RequestFailure query_failure;
            RecordingFiles files;
            const bool success = info ? checked_recording(application_.config_.data_root, path, files, query_failure) &&
                                            recording_info(files, result, query_failure)
                                      : browse_files(application_.config_.data_root, path, result, query_failure,
                                                     search, cursor, directory_revision);
            const int status = success ? 200 : query_failure.status;

            if (!success) {
              result = Application::error_body(query_failure);
            }

            asio::post(io_, [finish, result = std::move(result), status] { finish(status, result); });
          } catch (const std::exception& failure) {
            VLINK_LOG_E("Recording query failed: ", failure.what());

            asio::post(io_, [finish] {
              finish(422, {{"error_code", "unreadable_recording"}, {"detail", "Cannot read this recording"}});
            });
          }
        })) {
      finish(429, {{"error_code", "busy"}, {"detail", "Local work queue is full"}});
    }
  } catch (const nlohmann::json::exception&) {
    respond(connection, 400, {{"error_code", "invalid_request"}, {"detail", "Invalid JSON request"}});
  } catch (const std::exception& failure) {
    VLINK_LOG_E("HTTP request failed: ", failure.what());
    respond(connection, 500, {{"error_code", "internal_error"}, {"detail", "Local request failed"}});
  }
}

bool ApplicationImpl::pair(const std::string& origin, const nlohmann::json& request, nlohmann::json& response,
                           RequestFailure& failure) {
  if VUNLIKELY (!request.is_object()) {
    failure = RequestFailure(400, "invalid_request", "Expected a JSON object");

    return false;
  }

  std::string id;
  std::string code;

  if (!Application::request_id(request, id, failure) ||
      !Application::string_field(request, "code", code, failure, 128)) {
    return false;
  }

  prune_results();
  const auto key = origin + "\n" + id;
  const auto found = pair_results_.find(key);

  if (found != pair_results_.end()) {
    if (!constant_time_equal(found->second.code, code) || found->second.fingerprint != request.dump()) {
      failure = RequestFailure(409, "request_id_conflict", "Pair request_id has different parameters");

      return false;
    }

    response = found->second.response;

    return true;
  }

  if (authenticated_client_count() >= kMaxPrimaryClients) {
    failure = RequestFailure(409, "busy", "Maximum concurrent clients reached for this playback service.");

    return false;
  }

  const auto now = std::chrono::steady_clock::now();

  if (now - pair_attempt_window_ > std::chrono::minutes(1)) {
    pair_attempt_window_ = now;
    pair_attempts_ = 0;
  }

  if (++pair_attempts_ > 10) {
    failure = RequestFailure(429, "busy", "Too many pairing attempts; wait before retrying");

    return false;
  }

  if VUNLIKELY (!application_.config_.no_pair_code &&
                (pair_code_.empty() || now > pair_expiry_ || !constant_time_equal(pair_code_, code))) {
    failure = RequestFailure(401, "authorization", "Pair code is invalid or expired; type pair in the local terminal");

    return false;
  }

  const auto token = random_hex(32);
  const bool will_control = !has_authenticated_client();
  response = {
      {"token", token},
      {"instance_id", application_.instance_},
      {"origin", origin},
      {"api_version", 1},
      {"client_role", will_control ? "controller" : "viewer"},
      {"active_clients", authenticated_client_count()},
      {"max_clients", kMaxPrimaryClients},
  };

  while (grants_.size() >= kMaxGrants) {
    auto oldest = grants_.end();

    for (auto it = grants_.begin(); it != grants_.end(); ++it) {
      const bool in_use = std::ranges::any_of(clients_, [&](const auto& entry) {
        return entry.second.authenticated && constant_time_equal(entry.second.token, it->first);
      });

      if (!in_use && (oldest == grants_.end() || it->second.created < oldest->second.created)) {
        oldest = it;
      }
    }

    if (oldest == grants_.end()) {
      break;
    }

    const std::string evicted_token = oldest->first;
    cancel_preparations(evicted_token);
    grants_.erase(oldest);

    for (auto pit = pair_results_.begin(); pit != pair_results_.end();) {
      if (pit->second.response.value("token", "") == evicted_token) {
        pit = pair_results_.erase(pit);
      } else {
        ++pit;
      }
    }
  }

  grants_.emplace(token, Grant{.origin = origin, .created = now});
  pair_results_.emplace(key, PairResult{
                                 .code = code,
                                 .fingerprint = request.dump(),
                                 .response = response,
                                 .expiry = now + std::chrono::seconds(60),
                             });

  if (!application_.config_.no_pair_code) {
    pair_code_.clear();
  }

  return true;
}

bool ApplicationImpl::validate_upgrade(websocketpp::connection_hdl handle) {
  const auto connection = server_.get_con_from_hdl(handle);
  const auto origin = normalize_origin(connection->get_request_header("Origin"));

  if (connection->get_resource() != "/stream" || !bootstrap_allowed(origin) || !paired(origin)) {
    connection->set_status(websocketpp::http::status_code::forbidden);

    return false;
  }

  if (clients_.size() >= kMaxConnections || stopping_) {
    connection->set_status(websocketpp::http::status_code::service_unavailable);

    return false;
  }

  Client client;
  client.origin = origin;
  clients_.emplace(handle, std::move(client));

  return true;
}

void ApplicationImpl::send(websocketpp::connection_hdl handle, const nlohmann::json& value, std::string body,
                           bool media_priority) {
  const auto found = clients_.find(handle);

  if (found == clients_.end() || found->second.closing) {
    return;
  }

  websocketpp::lib::error_code error;
  const auto connection = server_.get_con_from_hdl(handle, error);

  if (error) {
    return;
  }

  const bool serialized = body.empty();

  if (serialized) {
    body = value.dump(-1, ' ', false, nlohmann::json::error_handler_t::replace);
  }

  const auto queued = connection->get_buffered_amount();
  const auto type = value.value("type", "");

  if (type == "view_result" && (media_priority || body.size() > kMaxJson)) {
    queue_view(handle, value, std::move(body), media_priority);

    return;
  }

  if (type == "status" && ((queued == 0 && !found->second.pending_status.empty()) ||
                           (queued != 0 && body.size() <= Application::kMaxOutput))) {
    const bool merged = !found->second.pending_status.empty() && value.value("session_delta", false);
    coalesce_status(found->second.pending_status, value);

    if (merged || (queued == 0 && !serialized)) {
      body = found->second.pending_status.dump(-1, ' ', false, nlohmann::json::error_handler_t::replace);
    }

    if (queued != 0) {
      if (body.size() > Application::kMaxOutput) {
        close(handle, "Client is too slow");
      }

      return;
    }
  }

  if (type == "reset" || (type == "status" && queued == 0)) {
    found->second.pending_status.clear();
  }

  size_t media_bytes = 0;

  for (const auto& media : found->second.media) {
    if (media && media->channel == kControlChannel && media->message.use_count() > 1) {
      media_bytes += media->message->get_payload().size();
    }
  }

  const auto& delivery = found->second.view_delivery;
  const auto view_bytes = delivery && delivery->message.use_count() > 1 ? delivery->message->get_payload().size() : 0;
  const auto data_bytes = media_bytes + view_bytes;
  const auto control_queued = queued > data_bytes ? queued - data_bytes : 0;

  if (body.size() > Application::kMaxOutput || control_queued > Application::kMaxOutput - body.size()) {
    close(handle, "Client is too slow");

    return;
  }

  if (queued != 0 && found->second.write_started == std::chrono::steady_clock::time_point()) {
    found->second.write_started = std::chrono::steady_clock::now();
  }

  server_.send(handle, body, websocketpp::frame::opcode::text, error);

  if (error) {
    handle_send_error(handle, error, "Send failed");
  }
}

void ApplicationImpl::handle_send_error(websocketpp::connection_hdl handle, const websocketpp::lib::error_code& error,
                                        const std::string& reason) {
  if (error == websocketpp::error::invalid_state) {
    websocketpp::lib::error_code lookup_error;
    const auto connection = server_.get_con_from_hdl(handle, lookup_error);

    if (lookup_error || connection->get_state() == websocketpp::session::state::closing ||
        connection->get_state() == websocketpp::session::state::closed) {
      const auto found = clients_.find(handle);

      if (found != clients_.end()) {
        found->second.closing = true;
        found->second.view_active->store(false);
      }

      return;
    }
  }

  VLINK_LOG_E("WebSocket send failed (", reason, "): ", error.message());
  close(handle, reason);
}

void ApplicationImpl::send_delivery(websocketpp::connection_hdl handle,
                                    const websocketpp::server<websocketpp::config::asio>::message_ptr& message,
                                    websocketpp::lib::error_code& error) {
  const auto active = output_active_;
  websocketpp::server<websocketpp::config::asio>::message_ptr delivery(message.get(), [this, message, active](auto*) {
    if VLIKELY (active->load()) {
      asio::post(io_, [this, active] {
        if VLIKELY (active->load()) {
          flush_output();
        }
      });
    }
  });
  server_.send(handle, delivery, error);
}

void ApplicationImpl::flush_output() {
  for (auto& entry : clients_) {
    auto& client = entry.second;

    if (client.closing || client.pending_status.empty()) {
      continue;
    }

    websocketpp::lib::error_code error;
    const auto connection = server_.get_con_from_hdl(entry.first, error);

    if (error || connection->get_buffered_amount() != 0) {
      continue;
    }

    server_.send(entry.first, client.pending_status.dump(-1, ' ', false, nlohmann::json::error_handler_t::replace),
                 websocketpp::frame::opcode::text, error);
    client.pending_status.clear();

    if (error) {
      handle_send_error(entry.first, error, "Status send failed");
    }
  }

  poll_views();
  poll_media();
}

void ApplicationImpl::queue_view(websocketpp::connection_hdl handle, const nlohmann::json& response, std::string body,
                                 bool media_priority) {
  auto& client = clients_.at(handle);
  nlohmann::json identity{{"api_version", 1}};

  for (const auto* key : {"request_id", "instance_id", "session_id", "generation", "data_origin", "view_epoch"}) {
    identity[key] = response.at(key);
  }

  if (body.size() > Application::kMaxOutput) {
    send_view_error(handle, identity, "response_limit", "Received view exceeds the response limit");

    return;
  }

  const auto capacity = body.capacity();

  if (client.pending_views.size() >= 4 || capacity > kPendingViewBudget - client.pending_view_bytes) {
    send_view_error(handle, identity, "busy", "Received view delivery queue is full");

    return;
  }

  if (!reserve_network(capacity)) {
    send_view_error(handle, identity, "busy", "Display transport memory is full");

    return;
  }

  client.pending_views.emplace_back(std::move(identity), std::move(body), network_bytes_, capacity,
                                    std::chrono::steady_clock::now(), media_priority);
  client.pending_view_bytes += capacity;
  poll_views();
}

void ApplicationImpl::poll_views() {
  for (auto it = retired_views_.begin(); it != retired_views_.end();) {
    if (it->message.use_count() == 1) {
      network_bytes_->fetch_sub(it->bytes);
      it = retired_views_.erase(it);
    } else {
      ++it;
    }
  }

  for (auto& entry : clients_) {
    auto& client = entry.second;

    if (client.closing || !client.authenticated || !client.channel.empty()) {
      continue;
    }

    if (client.view_delivery) {
      if (client.view_delivery->message.use_count() == 1) {
        network_bytes_->fetch_sub(client.view_delivery->bytes);
        client.view_delivery.reset();
      } else if (std::chrono::steady_clock::now() - client.view_delivery->admitted >= std::chrono::seconds(5)) {
        close(entry.first, "View delivery timed out");
        continue;
      } else {
        continue;
      }
    }

    if (client.pending_views.empty()) {
      continue;
    }

    const bool video_waiting =
        !client.video_pending && std::ranges::any_of(client.subscriptions, [&](const auto& entry) {
          const auto& subscription = entry.second;
          return !subscription.busy && !subscription.token.empty() && subscription.poll_epoch != video_poll_epoch_ &&
                 std::none_of(client.media.begin(), client.media.end(), [&](const auto& media) {
                   return media && media->identity.value("subscription_id", "") == subscription.id;
                 });
        });

    websocketpp::connection_hdl ignored;
    const bool shared_clouds = !client.pending_media.empty() && !media_full(client, kPointcloudChannel) &&
                               media_channel(client, kPointcloudChannel, ignored) == kControlChannel;
    const bool shared_video = video_waiting && !media_full(client, kVideoChannel) &&
                              media_channel(client, kVideoChannel, ignored) == kControlChannel;

    if (client.view_burst >= kViewBurst && !operation_busy_ && application_.ready_ && (shared_clouds || shared_video)) {
      continue;
    }

    // Prefer signals, but give an already queued media snapshot a turn after four signals.
    auto selected = std::ranges::find_if(client.pending_views, [&](const PendingView& view) {
      return view.media_priority == (!operation_busy_ && client.signal_burst >= kViewBurst);
    });

    if (selected == client.pending_views.end()) {
      selected = client.pending_views.begin();
    }

    auto& pending = *selected;

    if (pending.media_priority && operation_busy_) {
      continue;
    }

    if VUNLIKELY (!application_.current_view(pending.identity)) {
      send_view_error(entry.first, pending.identity, "stale_generation", "Received view binding changed");
      client.pending_view_bytes -= pending.reserved_bytes;
      client.pending_views.erase(selected);

      continue;
    }

    if VUNLIKELY (std::chrono::steady_clock::now() - pending.queued >= std::chrono::seconds(5)) {
      send_view_error(entry.first, pending.identity, "busy", "Received view timed out in the delivery queue");
      client.pending_view_bytes -= pending.reserved_bytes;
      client.pending_views.erase(selected);

      continue;
    }

    websocketpp::lib::error_code error;
    const auto connection = server_.get_con_from_hdl(entry.first, error);

    if (error || connection->get_buffered_amount() != 0 || !client.pending_status.empty()) {
      continue;
    }

    // Zero-copy move of the already-reserved JSON string directly into the WebSocket message buffer!
    const auto bytes = pending.body.size();
    const auto reserved = pending.take_reservation();
    const bool media_priority = pending.media_priority;

    auto message = connection->get_message(websocketpp::frame::opcode::text, 0);
    message->get_raw_payload() = std::move(pending.body);
    message->set_header(websocketpp::frame::prepare_header(
        websocketpp::frame::basic_header(websocketpp::frame::opcode::text, bytes, true, false),
        websocketpp::frame::extended_header(bytes)));
    message->set_prepared(true);

    client.view_delivery =
        ViewDelivery{.message = message, .admitted = std::chrono::steady_clock::now(), .bytes = reserved};
    client.pending_view_bytes -= reserved;
    client.pending_views.erase(selected);
    send_delivery(entry.first, message, error);

    if (error) {
      handle_send_error(entry.first, error, "View send failed");
    } else {
      client.view_burst = std::min(kViewBurst, client.view_burst + 1);
      client.signal_burst = media_priority ? 0 : std::min(kViewBurst, client.signal_burst + 1);
    }
  }
}

void ApplicationImpl::close(websocketpp::connection_hdl handle, const std::string& reason) {
  const auto client = clients_.find(handle);

  if (client == clients_.end() || client->second.closing) {
    return;
  }

  VLINK_LOG_W("WebSocket connection closed: ", reason);

  client->second.closing = true;
  client->second.view_active->store(false);

  websocketpp::lib::error_code error;
  server_.close(handle, websocketpp::close::status::policy_violation, reason, error);

  if (error && error != websocketpp::error::invalid_state) {
    VLINK_LOG_E("WebSocket close failed: ", error.message());
  }
}

void ApplicationImpl::broadcast(const nlohmann::json& value) {
  std::vector<websocketpp::connection_hdl> handles;

  for (const auto& entry : clients_) {
    if (entry.second.authenticated && entry.second.channel.empty()) {
      handles.push_back(entry.first);
    }
  }

  if (handles.empty()) {
    return;
  }

  const auto body = value.dump(-1, ' ', false, nlohmann::json::error_handler_t::replace);

  for (const auto& handle : handles) {
    send(handle, value, body);
  }
}

void ApplicationImpl::send_request_error(websocketpp::connection_hdl handle, const std::string& id,
                                         const RequestFailure& failure) {
  const auto found = clients_.find(handle);

  if (found == clients_.end()) {
    return;
  }

  if (!found->second.authenticated) {
    close(handle, "Authentication failed");

    return;
  }

  auto response = Application::error_body(failure);
  response["api_version"] = 1;
  response["type"] = "error";
  response["request_id"] = id;

  if (failure.code == "stale_control_version") {
    response["session"] = application_.session_snapshot(application_.latest_status_);
  }

  send(handle, response);
}

void ApplicationImpl::on_message(websocketpp::connection_hdl handle,
                                 const websocketpp::server<websocketpp::config::asio>::message_ptr& message) {
  auto found = clients_.find(handle);

  if (found == clients_.end() || found->second.closing) {
    return;
  }

  const auto now = std::chrono::steady_clock::now();

  if (now - found->second.request_window >= std::chrono::seconds(1)) {
    found->second.request_window = now;
    found->second.requests = 0;
    found->second.acknowledgements = 0;
    found->second.view_requests = 0;
    found->second.publish_requests = 0;
  }

  std::string id;
  RequestFailure failure;

  try {
    const bool publish_frames = Application::publish_allowed(application_.config_) && found->second.authenticated &&
                                found->second.channel.empty();
    const auto message_limit = publish_frames ? kPublishMaxMessage : kMaxJson;

    const bool binary = message->get_opcode() == websocketpp::frame::opcode::binary;

    if VUNLIKELY ((message->get_opcode() != websocketpp::frame::opcode::text && !(binary && publish_frames)) ||
                  message->get_payload().size() > message_limit) {
      send_request_error(handle, id, RequestFailure(400, "invalid_request", "Expected a bounded JSON message"));

      return;
    }

    std::string_view metadata(message->get_payload());
    std::string_view frame_payload;

    if VUNLIKELY (binary && !publish_frame(message->get_payload(), metadata, frame_payload, failure)) {
      send_request_error(handle, id, failure);

      return;
    }

    const auto request = nlohmann::json::parse(metadata.begin(), metadata.end(), nullptr, false);

    if VUNLIKELY (request.is_discarded()) {
      if (!found->second.authenticated) {
        close(handle, "Invalid hello");
      } else {
        send_request_error(handle, id, RequestFailure(400, "invalid_request", "Invalid JSON message"));
      }

      return;
    }

    if VUNLIKELY (!request.is_object()) {
      send_request_error(handle, id, RequestFailure(400, "invalid_request", "Expected a JSON object"));

      return;
    }

    std::string type;

    if (!Application::string_field(request, "type", type, failure, 64)) {
      send_request_error(handle, id, failure);

      return;
    }

    if VUNLIKELY (message->get_payload().size() > kMaxJson && type != "publish" && type != "call") {
      send_request_error(handle, id, RequestFailure(400, "invalid_request", "Expected a bounded JSON message"));

      return;
    }

    if VUNLIKELY (binary && type != "publish" && type != "call") {
      send_request_error(handle, id,
                         RequestFailure(400, "invalid_request", "Binary frames carry only publish and call"));

      return;
    }

    const bool display_request =
        type == "subscribe" || type == "unsubscribe" || type == "update_view" || type == "view_request";

    if (display_request && found->second.authenticated) {
      if (++found->second.view_requests > 128) {
        if (!Application::request_id(request, id, failure)) {
          send_request_error(handle, id, failure);

          return;
        }

        send_request_error(handle, id,
                           RequestFailure(429, "busy", "Display request rate exceeds the configured limit"));
        return;
      }
    } else if (publish_command(type) && found->second.authenticated) {
      if VUNLIKELY (++found->second.publish_requests > kPublishFrameLimit) {
        static_cast<void>(publish_request_id(request, id));
        send(handle, publish_failure(id, "rate_limited", "Publish request rate exceeds the configured limit"));

        return;
      }
    } else {
      auto& input_count =
          type == "media_ack" || type == "pong" ? found->second.acknowledgements : found->second.requests;
      const unsigned input_limit = type == "media_ack" || type == "pong" ? 256 : 32;

      if (++input_count > input_limit) {
        close(handle, "Input message limit exceeded");

        return;
      }
    }

    if (!found->second.authenticated) {
      if (type != "hello" || std::chrono::steady_clock::now() - found->second.opened > std::chrono::seconds(5)) {
        close(handle, "hello required");

        return;
      }

      std::string instance;

      if (!Application::string_field(request, "instance_id", instance, failure, 128)) {
        send_request_error(handle, id, failure);

        return;
      }

      if (!request.contains("api_version") || request["api_version"] != 1 || instance != application_.instance_) {
        close(handle, "Protocol or instance mismatch");

        return;
      }

      std::string token;

      if (!Application::string_field(request, "token", token, failure, 128) ||
          !authorize(found->second.origin, token, failure)) {
        send_request_error(handle, id, failure);

        return;
      }

      if (request.contains("channel")) {
        found->second.token = token;
        std::string channel;

        if VUNLIKELY (!Application::string_field(request, "channel", channel, failure, 16) ||
                      !attach_channel(handle, request, channel, failure)) {
          send(handle, {
                           {"api_version", 1},
                           {"type", "error"},
                           {"instance_id", application_.instance_},
                           {"error_code", failure.code},
                           {"detail", failure.detail},
                       });
          close(handle, failure.detail);
        }

        return;
      }

      if (authenticated_client_count() >= kMaxPrimaryClients) {
        const std::string detail = "Maximum concurrent clients reached for this playback service.";
        send(handle, {
                         {"api_version", 1},
                         {"type", "error"},
                         {"instance_id", application_.instance_},
                         {"error_code", "busy"},
                         {"detail", detail},
                     });
        close(handle, detail);

        return;
      }

      found->second.token = token;
      found->second.authenticated = true;
      found->second.last_message = std::chrono::steady_clock::now();
      found->second.channel_key = random_hex(32);

      if (Application::publish_allowed(application_.config_)) {
        websocketpp::lib::error_code connection_error;
        const auto connection = server_.get_con_from_hdl(handle, connection_error);

        if VLIKELY (!connection_error) {
          connection->set_max_message_size(kPublishMaxMessage);
        }
      }

      ensure_controller();
      auto reply = application_.snapshot("snapshot", application_.latest_status_);
      reply["channel_key"] = found->second.channel_key;
      reply["client_role"] = is_controller(handle) ? "controller" : "viewer";
      reply["active_clients"] = authenticated_client_count();
      reply["max_clients"] = kMaxPrimaryClients;
      send(handle, reply);
      if (authenticated_client_count() > 1) {
        notify_client_roles();
      }

      return;
    }

    if (!authorize(found->second.origin, found->second.token, failure)) {
      send_request_error(handle, id, failure);

      return;
    }

    found->second.last_message = std::chrono::steady_clock::now();

    if VUNLIKELY (!found->second.channel.empty() && type != "ping" && type != "pong") {
      close(handle, "Media connections accept no requests");

      return;
    }

    if (!request.contains("api_version") || request["api_version"] != 1) {
      send_request_error(handle, id, RequestFailure(400, "unsupported", "Unsupported API version"));

      return;
    }

    if (type == "ping") {
      send(handle, {{"api_version", 1}, {"type", "pong"}});

      return;
    }

    if (type == "pong") {
      return;
    }

    if (type == "media_ack") {
      if (!acknowledge(handle, request, failure)) {
        send_request_error(handle, id, failure);
      }

      return;
    }

    if (publish_command(type)) {
      if (!is_controller(handle)) {
        static_cast<void>(publish_request_id(request, id));
        send(handle, publish_failure(id, "viewer_readonly", "Viewer mode cannot publish; click Take Control first"));

        return;
      }

      request_publish(handle, type, request, binary ? &frame_payload : nullptr, binary ? message : nullptr);

      return;
    }

    if (!Application::request_id(request, id, failure)) {
      send_request_error(handle, id, failure);

      return;
    }

    if (type == "take_control") {
      handle_take_control(handle, id);

      return;
    }

    if (type == "subscribe" || type == "unsubscribe" || type == "update_view" || type == "view_request") {
      if (!request_view(handle, id, type, request, failure)) {
        send_request_error(handle, id, failure);
      }

      return;
    }

    if (type != "create" && type != "control") {
      send_request_error(handle, id, RequestFailure(422, "unsupported", "This view is not implemented"));

      return;
    }

    if (!is_controller(handle)) {
      send_request_error(
          handle, id,
          RequestFailure(403, "viewer_readonly", "You are in viewer mode; click Take Control to operate playback"));

      return;
    }

    if (!start_operation(handle, found->second.token, id, type, request, failure)) {
      send_request_error(handle, id, failure);
    }
  } catch (const nlohmann::json::exception&) {
    if (!found->second.authenticated) {
      close(handle, "Invalid hello");
    } else {
      send(handle, {
                       {"api_version", 1},
                       {"type", "error"},
                       {"error_code", "invalid_request"},
                       {"request_id", id},
                       {"detail", "Invalid JSON message"},
                   });
    }
  }
}

bool ApplicationImpl::attach_channel(websocketpp::connection_hdl handle, const nlohmann::json& request,
                                     const std::string& channel, RequestFailure& failure) {
  size_t index{0};

  if (channel == "video") {
    index = kVideoChannel;
  } else if (channel == "pointcloud") {
    index = kPointcloudChannel;
  }

  std::string key;

  if VUNLIKELY (index == 0 || !Application::string_field(request, "channel_key", key, failure, 128)) {
    failure = RequestFailure(400, "invalid_request", "Unknown media connection");

    return false;
  }

  auto& client = clients_.at(handle);
  const auto primary = std::ranges::find_if(clients_, [&](const auto& entry) {
    return entry.second.authenticated && entry.second.channel.empty() && !entry.second.closing &&
           entry.second.origin == client.origin && constant_time_equal(entry.second.token, client.token) &&
           !entry.second.channel_key.empty() && constant_time_equal(entry.second.channel_key, key);
  });

  if VUNLIKELY (primary == clients_.end()) {
    failure = RequestFailure(409, "channel_unavailable", "The control connection for this media connection ended");

    return false;
  }

  auto& previous = primary->second.channels[index - 1];

  if VUNLIKELY (!previous.expired() && clients_.contains(previous)) {
    close(previous, "Media connection replaced");
  }

  previous = handle;
  client.authenticated = true;
  client.channel = channel;
  client.primary = primary->first;
  client.last_message = std::chrono::steady_clock::now();
  send(handle,
       {{"api_version", 1}, {"type", "channel"}, {"channel", channel}, {"instance_id", application_.instance_}});
  flush_output();

  return true;
}

void ApplicationImpl::release_channel(websocketpp::connection_hdl handle, Client& channel) {
  const auto primary = channel.primary.expired() ? clients_.end() : clients_.find(channel.primary);

  if VUNLIKELY (primary == clients_.end()) {
    return;
  }

  auto& owner = primary->second;
  const size_t index = channel.channel == "video" ? kVideoChannel : kPointcloudChannel;
  const auto same = [](const websocketpp::connection_hdl& left, const websocketpp::connection_hdl& right) {
    return !left.owner_before(right) && !right.owner_before(left);
  };

  if (same(owner.channels[index - 1], handle)) {
    owner.channels[index - 1].reset();
  }

  for (auto& media : owner.media) {
    if VLIKELY (!media || media->channel != index || !same(media->target, handle)) {
      continue;
    }

    if (!media->acknowledged && media->identity.contains("request_id")) {
      send_view_error(primary->first, media->identity, "busy", "Point cloud connection closed before delivery");
    }

    if (!media->acknowledged && media->identity.contains("subscription_id")) {
      const auto subscription = owner.subscriptions.find(media->identity["subscription_id"].get<std::string>());

      if VLIKELY (subscription != owner.subscriptions.end()) {
        subscription->second.sequence = -1;
      }
    }

    retired_media_.push_back(std::move(*media));
    media.reset();
  }
}

void ApplicationImpl::finish_release_client(websocketpp::connection_hdl handle) {
  const auto found = clients_.find(handle);

  if (found == clients_.end()) {
    return;
  }

  const bool authenticated = found->second.authenticated && found->second.channel.empty();
  const bool was_controller = is_controller(handle);
  clients_.erase(found);

  if (was_controller) {
    controller_.reset();
  }

  if (authenticated && !stopping_) {
    if (has_authenticated_client()) {
      ensure_controller();
      notify_client_roles();
    } else if (pair_code_.empty() || std::chrono::steady_clock::now() >= pair_expiry_) {
      pair_expiry_ = {};

      if (application_.ready_) {
        regenerate_pair();
      }
    }
  }
}

void ApplicationImpl::release_client(websocketpp::connection_hdl handle) {
  const auto found = clients_.find(handle);

  if (found == clients_.end() || found->second.release_pending) {
    return;
  }

  if (!found->second.channel.empty()) {
    found->second.closing = true;
    release_channel(handle, found->second);
    clients_.erase(found);
    flush_output();

    return;
  }

  found->second.view_active->store(false);

  for (const auto& channel : found->second.channels) {
    if (!channel.expired() && clients_.contains(channel)) {
      close(channel, "Control connection closed");
    }
  }

  for (const auto& subscription : found->second.subscriptions) {
    if (!subscription.second.token.empty()) {
      retired_tokens_.push_back(subscription.second.token);
    }
  }

  for (auto& media : found->second.media) {
    if (media) {
      retired_media_.push_back(std::move(*media));
      media.reset();
    }
  }

  if (found->second.view_delivery) {
    retired_views_.push_back(std::move(*found->second.view_delivery));
    found->second.view_delivery.reset();
  }

  found->second.subscriptions.clear();
  found->second.pending_media.clear();
  found->second.pending_views.clear();
  found->second.pending_view_bytes = 0;
  found->second.pending_status = nlohmann::json();

  const bool was_controller = is_controller(handle);
  const bool has_other_clients = std::ranges::any_of(clients_, [&](const auto& entry) {
    return entry.second.authenticated && entry.second.channel.empty() && !entry.second.closing &&
           (entry.first.owner_before(handle) || handle.owner_before(entry.first));
  });

  if (found->second.authenticated && (was_controller || !has_other_clients)) {
    reset_publishing();
  }

  if (!found->second.authenticated || stopping_ || !application_.initialized_ || !found->second.stop_on_release ||
      has_other_clients) {
    finish_release_client(handle);

    return;
  }

  found->second.closing = true;
  found->second.release_pending = true;
  const bool acquired_stop_guard = !operation_busy_;
  operation_busy_ = true;

  if (!enqueue(
          [this, handle, acquired_stop_guard] {
            nlohmann::json actual;
            bool attempted = false;
            bool stopped = true;

            actual = status_json(runtime_->status());

            if (actual.value("loaded", false) && actual.value("source_mode", "recording") == "recording" &&
                actual.value("status", "stopped") != "stopped") {
              attempted = true;
              stopped = runtime_->stop();
              actual = status_json(runtime_->status());

              if (!stopped) {
                VLINK_LOG_E("Cannot stop disconnected playback: ", runtime_->error());
              }
            }

            asio::post(
                io_, [this, handle, acquired_stop_guard, actual = std::move(actual), attempted, stopped]() mutable {
                  if (acquired_stop_guard) {
                    operation_busy_ = false;
                  }

                  if (attempted) {
                    ++application_.control_version_;
                  }

                  if (!stopped) {
                    application_.publication_uncertain_ = true;
                    application_.ready_ = false;
                    application_.initialization_error_ = "Playback stop was not confirmed; inspect the local terminal";
                  }

                  if (actual.is_object()) {
                    update_status(std::move(actual));
                  }

                  finish_release_client(handle);
                });
          },
          true)) {
    if (acquired_stop_guard) {
      operation_busy_ = false;
    }

    application_.publication_uncertain_ = true;
    application_.ready_ = false;
    application_.initialization_error_ = "Playback stop was not scheduled; inspect the local terminal";
    VLINK_LOG_E("Cannot schedule disconnected playback stop");
    finish_release_client(handle);
  }
}

void ApplicationImpl::reset_subscriptions() {
  for (auto& entry : clients_) {
    entry.second.view_active->store(false);
    entry.second.view_active = std::make_shared<std::atomic<bool>>(!entry.second.closing);

    for (const auto& subscription : entry.second.subscriptions) {
      if (!subscription.second.token.empty()) {
        retired_tokens_.push_back(subscription.second.token);
      }
    }

    for (const auto& media : entry.second.pending_media) {
      send_view_error(entry.first, media.identity, "stale_generation", "Display binding changed");
    }

    for (const auto& view : entry.second.pending_views) {
      send_view_error(entry.first, view.identity, "stale_generation", "Display binding changed");
    }

    entry.second.pending_views.clear();
    entry.second.pending_view_bytes = 0;
    entry.second.pending_media.clear();
    entry.second.media_order.clear();
    entry.second.subscriptions.clear();
    entry.second.video_pending = false;
    entry.second.video_turn = true;
    entry.second.view_burst = 0;
    entry.second.signal_burst = 0;
  }

  pointclouds_.clear();
}

bool ApplicationImpl::reserve_network(size_t bytes) {
  size_t used = network_bytes_->load();

  while (used <= kNetworkBudget && bytes <= kNetworkBudget - used) {
    if (network_bytes_->compare_exchange_weak(used, used + bytes)) {
      return true;
    }
  }

  return false;
}

std::shared_ptr<const std::string> ApplicationImpl::own_payload(std::string payload) {
  auto owned = std::make_unique<std::string>(std::move(payload));
  const auto bytes = owned->capacity();

  if (owned->size() > kMediaMessageLimit || !reserve_network(bytes)) {
    return nullptr;
  }

  const auto counter = network_bytes_;

  return std::shared_ptr<const std::string>(owned.release(), [counter, bytes](const std::string* value) {
    delete value;
    counter->fetch_sub(bytes);
  });
}

std::shared_ptr<const std::string> ApplicationImpl::own_payload(std::shared_ptr<const std::string> payload) {
  const auto bytes = payload->capacity();

  if (!reserve_network(bytes)) {
    return nullptr;
  }

  const auto counter = network_bytes_;
  const auto* value = payload.get();

  return std::shared_ptr<const std::string>(
      value, [payload = std::move(payload), counter, bytes](const std::string*) { counter->fetch_sub(bytes); });
}

bool ApplicationImpl::media_writing(const Client& client, size_t channel) {
  return std::ranges::any_of(client.media, [channel](const std::optional<Media>& media) {
    return media && media->channel == channel && media->message.use_count() > 1;
  });
}

bool ApplicationImpl::media_full(const Client& client, size_t kind_channel) {
  size_t used = 0;
  size_t kind = 0;

  for (const auto& media : client.media) {
    if (media) {
      ++used;
      kind += (media->identity.value("kind", "") == "video_frame") == (kind_channel == kVideoChannel) ? 1 : 0;
    }
  }

  return used >= kMediaWindow || kind >= (kind_channel == kVideoChannel ? kVideoWindow : kPointcloudWindow);
}

void ApplicationImpl::release_media(Client& client) {
  for (auto& media : client.media) {
    if (media && media->acknowledged && media->message.use_count() == 1) {
      network_bytes_->fetch_sub(media->bytes);
      media.reset();
    }
  }
}

size_t ApplicationImpl::media_channel(const Client& client, size_t requested, websocketpp::connection_hdl& target) {
  if (requested == kVideoChannel || requested == kPointcloudChannel) {
    const auto& handle = client.channels[requested - 1];
    const auto found = handle.expired() ? clients_.end() : clients_.find(handle);

    if VLIKELY (found != clients_.end() && found->second.authenticated && !found->second.closing) {
      target = handle;

      return requested;
    }
  }

  target = {};

  return kControlChannel;
}

bool ApplicationImpl::media_ready(websocketpp::connection_hdl target, const Client& client, size_t channel,
                                  websocketpp::server<websocketpp::config::asio>::connection_ptr& connection,
                                  RequestFailure& failure, size_t kind_channel) {
  if (operation_busy_) {
    failure = RequestFailure(429, "busy", "Playback control is being processed");

    return false;
  }

  if (media_full(client, kind_channel) || media_writing(client, channel)) {
    failure = RequestFailure(429, "busy", "Display frames are being delivered or awaiting acknowledgement");

    return false;
  }

  websocketpp::lib::error_code error;
  connection = server_.get_con_from_hdl(target, error);

  if (error || connection->get_buffered_amount() != 0 ||
      (channel == kControlChannel && (!client.pending_status.empty() || client.view_delivery))) {
    failure = RequestFailure(429, "busy", "Control or received view messages are being delivered");

    return false;
  }

  return true;
}

bool ApplicationImpl::send_media(websocketpp::connection_hdl handle, nlohmann::json metadata,
                                 const std::string& payload, RequestFailure& failure, size_t requested_channel) {
  const auto found = clients_.find(handle);

  if (found == clients_.end() || found->second.closing || !application_.current_view(metadata)) {
    failure = RequestFailure(409, "stale_generation", "Display binding changed");

    return false;
  }

  websocketpp::connection_hdl target;
  const auto channel = media_channel(found->second, requested_channel, target);

  if (channel == kControlChannel) {
    target = handle;
  }

  websocketpp::server<websocketpp::config::asio>::connection_ptr connection;

  if (!media_ready(target, found->second, channel, connection, failure,
                   metadata.value("kind", "") == "video_frame" ? kVideoChannel : kPointcloudChannel)) {
    return false;
  }

  websocketpp::lib::error_code error;
  metadata["media_id"] = std::to_string(++found->second.next_media_id);
  size_t bytes = payload.size() + kMediaPrefixBytes + kMediaMetadataLimit;

  if (!reserve_network(bytes)) {
    failure = RequestFailure(429, "busy", "Display transport memory is full");

    return false;
  }

  auto message = connection->get_message(websocketpp::frame::opcode::binary, 0);

  message->get_raw_payload() = media_envelope(metadata, payload);

  if VUNLIKELY (message->get_raw_payload().empty()) {
    failure = RequestFailure(422, "response_limit", "Media message exceeds the configured limit");
    message.reset();
    network_bytes_->fetch_sub(bytes);

    return false;
  }

  const auto capacity = message->get_raw_payload().capacity();

  if (capacity > bytes) {
    if (!reserve_network(capacity - bytes)) {
      failure = RequestFailure(429, "busy", "Display transport memory is full");
      message.reset();
      network_bytes_->fetch_sub(bytes);

      return false;
    }
  } else {
    network_bytes_->fetch_sub(bytes - capacity);
  }

  bytes = capacity;
  const auto size = message->get_payload().size();

  message->set_header(websocketpp::frame::prepare_header(
      websocketpp::frame::basic_header(websocketpp::frame::opcode::binary, size, true, false),
      websocketpp::frame::extended_header(size)));
  message->set_prepared(true);
  auto* const slot = std::find_if(found->second.media.begin(), found->second.media.end(),
                                  [](const std::optional<Media>& media) { return !media; });
  *slot = Media{
      .message = message,
      .identity = metadata,
      .admitted = std::chrono::steady_clock::now(),
      .bytes = bytes,
      .acknowledged = false,
      .channel = channel,
      .target = target,
  };

  send_delivery(target, message, error);

  if (error) {
    retired_media_.push_back(std::move(**slot));
    slot->reset();
    failure = RequestFailure(500, "media_failed", "Media send failed");
    handle_send_error(target, error, "Media send failed");

    return false;
  }

  if (channel == kControlChannel) {
    found->second.view_burst = 0;
  }

  return true;
}

bool ApplicationImpl::acknowledge(websocketpp::connection_hdl handle, const nlohmann::json& request,
                                  RequestFailure& failure) {
  auto& client = clients_.at(handle);

  std::string media_id;

  if (!Application::string_field(request, "media_id", media_id, failure, 128)) {
    return false;
  }

  auto* const slot = std::ranges::find_if(client.media, [&](const std::optional<Media>& media) {
    return media && media->identity.at("media_id") == media_id;
  });

  if (slot == client.media.end() || (*slot)->acknowledged) {
    failure = RequestFailure(409, "stale_media", "Media acknowledgement is unknown or duplicated");

    return false;
  }

  for (const auto* key : {"media_id", "instance_id", "session_id", "generation", "data_origin", "view_epoch"}) {
    std::string value;

    if (!Application::string_field(request, key, value, failure, 128)) {
      return false;
    }

    if ((*slot)->identity.at(key) != value) {
      failure = RequestFailure(409, "stale_media", "Media acknowledgement identity does not match");

      return false;
    }
  }

  (*slot)->acknowledged = true;
  release_media(client);
  flush_output();

  return true;
}

bool ApplicationImpl::subscribe_video(websocketpp::connection_hdl handle, const nlohmann::json& request,
                                      const nlohmann::json& identity, const std::string& subscription,
                                      RequestFailure& failure) {
  auto& client = clients_.at(handle);
  std::string kind;
  std::string format;
  std::string url;
  int64_t requested_width = 0;

  if (!Application::string_field(request, "kind", kind, failure, 32) ||
      !Application::string_field(request, "format", format, failure, 16) ||
      !Application::string_field(request, "url", url, failure) ||
      !Application::parameter_integer(request, "width", 960, 64, 4096, requested_width, failure)) {
    return false;
  }

  if (kind != "video_frame" || (format != "nv12" && format != "encoded")) {
    failure = RequestFailure(422, "unsupported", "Only received NV12 or encoded camera subscriptions are supported");

    return false;
  }

  const auto& transport = application_.config_.playback.video_transport;

  if VUNLIKELY ((transport == "h265" && format != "encoded") || (transport == "nv12" && format != "nv12")) {
    send_view_error(handle, identity, "video_transport",
                    transport == "h265" ? "This proxy sends encoded camera video (--video_transport h265); restart it "
                                          "with --video_transport nv12 for proxy-decoded NV12"
                                        : "This proxy sends proxy-decoded NV12 video (--video_transport nv12); restart "
                                          "it with --video_transport h265 for encoded video");

    return true;
  }

  bool lz4 = false;

  if (!requested_compression(request, format == "nv12", lz4, failure)) {
    return false;
  }

  const auto width = static_cast<unsigned>(requested_width);

  if (subscription.empty() || subscription.size() > 128 ||
      (client.subscriptions.size() >= 8 && !client.subscriptions.contains(subscription)) ||
      retired_tokens_.size() >= kMaxPrimaryClients * 32) {
    failure = RequestFailure(400, "invalid_request", "Invalid camera subscription or display limit exceeded");

    return false;
  }

  const auto version = ++client.next_subscription_version;
  const auto previous = client.subscriptions.find(subscription);
  const auto previous_token = previous == client.subscriptions.end() ? "" : previous->second.token;
  const auto active = client.view_active;

  if (!enqueue([this, handle, identity, subscription, url, width, format, version, active, lz4] {
        if (!active->load()) {
          post_view_error(handle, identity, "stale_generation", "Display binding changed");

          return;
        }

        std::string token;
        std::string detail;

        token = runtime_->video_subscribe(url, width, format, lz4);

        if (token.empty()) {
          detail = runtime_->error();
        }

        asio::post(io_, [this, handle, identity, subscription, url, token, format, version, detail, lz4] {
          const auto found = clients_.find(handle);

          if (found == clients_.end()) {
            if (!token.empty()) {
              retired_tokens_.push_back(token);
            }

            return;
          }

          if (found->second.view_pending != 0) {
            --found->second.view_pending;
          }

          auto& subscriptions = found->second.subscriptions;

          if (found->second.closing || !application_.current_view(identity) || !subscriptions.contains(subscription) ||
              subscriptions.at(subscription).version != version) {
            if (!token.empty()) {
              retired_tokens_.push_back(token);
            }

            send_view_error(handle, identity, "stale_generation", "Camera subscription was cancelled or replaced");

            return;
          }

          if (token.empty()) {
            subscriptions.erase(subscription);
            send_view_error(handle, identity, "video_unavailable", detail);

            return;
          }

          if (!subscriptions.at(subscription).token.empty()) {
            retired_tokens_.push_back(subscriptions.at(subscription).token);
          }

          subscriptions[subscription] = Subscription{
              .id = subscription,
              .url = url,
              .token = token,
              .sequence = -1,
              .busy = false,
              .version = version,
              .format = format,
              .poll_epoch = 0,
              .lz4 = lz4,
          };
          auto response = identity;
          response["body"] = {{"subscribed", true}};
          send(handle, response);
        });
      })) {
    failure = RequestFailure(429, "busy", "Local work queue is full");

    return false;
  }

  if (!previous_token.empty()) {
    retired_tokens_.push_back(previous_token);
  }

  client.subscriptions[subscription] = Subscription{
      .id = subscription,
      .url = url,
      .token = "",
      .sequence = -1,
      .busy = true,
      .version = version,
      .format = format,
      .poll_epoch = 0,
      .lz4 = lz4,
  };
  ++client.view_pending;

  return true;
}

bool ApplicationImpl::requested_compression(const nlohmann::json& request, bool supported, bool& lz4,
                                            RequestFailure& failure) {
  std::string compression{"none"};

  if (request.contains("compression") && !Application::string_field(request, "compression", compression, failure, 16)) {
    return false;
  }

  if (compression != "none" && (compression != "lz4" || !supported || !media_compression_enabled())) {
    failure = RequestFailure(422, "unsupported", "Media transport compression is not supported");

    return false;
  }

  lz4 = compression == "lz4";

  return true;
}

// NOLINTNEXTLINE(readability-function-size)
bool ApplicationImpl::request_view(websocketpp::connection_hdl handle, const std::string& id, const std::string& type,
                                   const nlohmann::json& request, RequestFailure& failure) {
  nlohmann::json identity;

  if (!application_.view_identity(request, identity, failure)) {
    return false;
  }

  identity["request_id"] = id;
  identity["api_version"] = 1;
  identity["type"] = "view_result";
  const bool preview = identity["data_origin"] == "recording_preview";

  if (preview && type != "view_request") {
    failure = RequestFailure(422, "unsupported", "Recording preview supports small-message snapshots");

    return false;
  }

  auto& client = clients_.at(handle);
  std::string subscription = id;

  if (request.contains("subscription_id") &&
      !Application::string_field(request, "subscription_id", subscription, failure, 128)) {
    return false;
  }

  identity["subscription_id"] = subscription;

  if (type == "unsubscribe") {
    const auto found = client.subscriptions.find(subscription);

    if (found != client.subscriptions.end()) {
      if (!found->second.token.empty()) {
        retired_tokens_.push_back(found->second.token);
      }

      client.subscriptions.erase(found);
    }

    identity["body"] = {{"subscribed", false}};
    send(handle, identity);

    return true;
  }

  if (operation_busy_) {
    failure = RequestFailure(429, "busy", "Playback control is being processed");

    return false;
  }

  if (client.view_pending >= 8) {
    failure = RequestFailure(429, "busy", "A display request is already pending");

    return false;
  }

  if (type == "subscribe" || type == "update_view") {
    return subscribe_video(handle, request, identity, subscription, failure);
  }

  std::string view;

  if (!Application::string_field(request, "view", view, failure, 64)) {
    return false;
  }

  if (view != "topics" && view != "frames" && view != "pointcloud" && view != "view_snapshot" && view != "monitor") {
    failure = RequestFailure(422, "unsupported", "This received view is not implemented");

    return false;
  }

  const auto params = request.value("params", nlohmann::json::object());

  if (!params.is_object()) {
    failure = RequestFailure(400, "invalid_request", "Expected view parameters");

    return false;
  }

  if (params.contains("media_priority") && !params["media_priority"].is_boolean()) {
    failure = RequestFailure(400, "invalid_request", "Expected a boolean media priority");

    return false;
  }

  const bool media_priority = params.value("media_priority", false);

  int64_t generation = 0;
  int64_t revision = -1;
  std::string revision_text;

  if (!Application::identity_number(request, "generation", generation, failure) ||
      !Application::string_field(request, "revision", revision_text, failure, 128) ||
      (revision_text != "latest" && !Application::identity_number(request, "revision", revision, failure))) {
    return false;
  }

  std::vector<std::string> preview_urls;
  int64_t preview_cursor = 0;

  if (params.contains("metadata_only") && !params["metadata_only"].is_boolean()) {
    failure = RequestFailure(400, "invalid_request", "Expected a boolean metadata selection");

    return false;
  }

  const bool metadata_only = params.value("metadata_only", false);

  if (metadata_only && (!preview || view != "view_snapshot" || revision_text != "latest")) {
    failure = RequestFailure(400, "invalid_request", "Metadata requires a latest recording preview snapshot");

    return false;
  }

  if (preview && !application_.preview_selection(view, params, preview_urls, preview_cursor, failure)) {
    return false;
  }

  if (metadata_only) {
    if (preview_cursor != 0) {
      failure = RequestFailure(400, "invalid_request", "Metadata requires the initial sequence cursor");

      return false;
    }

    CacheSnapshot empty;
    nlohmann::json body;

    if (!application_.raw_view_snapshot(empty, params, body, failure)) {
      return false;
    }

    auto response = identity;
    response["revision"] = "0";
    response["source_sequence"] = "0";
    response["view_update_id"] = "0";

    for (const auto* key :
         {"instance_id", "session_id", "generation", "data_origin", "view_epoch", "revision", "source_sequence"}) {
      body[key] = response[key];
    }

    response["body"] = std::move(body);
    ++client.view_pending;
    post_view_result(handle, std::move(response), media_priority);

    return true;
  }

  if (view == "pointcloud" && client.pending_media.size() >= 4) {
    failure = RequestFailure(429, "busy", "Display request queue is full");

    return false;
  }

  const auto active = client.view_active;

  const auto queued_at = std::chrono::steady_clock::now();
  const auto order = client.media_order.accept();

  if (!enqueue([this, handle, identity = std::move(identity), params = std::move(params), view = std::move(view),
                generation, revision, preview, preview_urls = std::move(preview_urls), preview_cursor, active,
                queued_at, media_priority, order] {
        const auto started_at = std::chrono::steady_clock::now();
        const auto timing = [&] {
          return nlohmann::json{
              {"worker_queue_ms", std::chrono::duration<double, std::milli>(started_at - queued_at).count()},
              {
                  "prepare_ms",
                  std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - started_at).count(),
              },
          };
        };

        if (!active->load()) {
          post_view_error(handle, identity, "stale_generation", "Display binding changed");

          return;
        }

        try {
          if (view == "monitor") {
            auto response = identity;
            auto body = status_json(runtime_->status(true));

            if (identity["generation"] != body.value("generation", "0")) {
              post_view_error(handle, identity, "stale_generation", "Display binding changed");

              return;
            }

            response["revision"] = revision < 0 ? "latest" : std::to_string(revision);

            for (const auto* key :
                 {"instance_id", "session_id", "generation", "data_origin", "view_epoch", "revision"}) {
              body[key] = response[key];
            }

            body["transport_timing"] = timing();
            response["body"] = std::move(body);
            post_view_result(handle, std::move(response), media_priority);

            return;
          }

          bool preview_more = false;
          const auto received = preview
                                    ? runtime_->recording_preview(preview_urls, static_cast<uint64_t>(preview_cursor),
                                                                  revision, preview_more)
                                    : runtime_->receive_snapshot(revision, generation);

          if (!received) {
            post_view_error(handle, identity, preview ? "preview_failed" : "snapshot_expired",
                            preview ? runtime_->error() : "Received snapshot is no longer available");
            return;
          }

          auto response = identity;
          response["revision"] = std::to_string(received->revision);
          response["source_sequence"] = std::to_string(received->sequence);
          response["view_update_id"] = response["revision"].get<std::string>();
          nlohmann::json body;
          RequestFailure view_failure;

          if (preview && received->preview_pending) {
            body = {
                {"preview_pending", true},
                {"has_more", true},
                {"through_sequence", std::to_string(preview_cursor)},
                {"origin_ns", "0"},
                {"rows", nlohmann::json::array()},
                {"schemas", nlohmann::json::array()},
                {"schema_refs", nlohmann::json::array()},
                {"topics", nlohmann::json::array()},
                {"preview_filtered_messages", received->preview_filtered_messages},
                {"preview_filtered_bytes", received->preview_filtered_bytes},
            };
          } else if (view == "topics") {
            auto topics = application_.catalog()->topics;

            for (auto& topic : topics) {
              const auto& index = received->index(topic["url"]);
              topic["count"] = index.size();
            }

            body = {
                {"topics", std::move(topics)},
                {"origin_ns", "0"},
                {"markers", nlohmann::json::array()},
                {"receive_revision", response["revision"]},
            };
          } else if (view == "frames" || view == "pointcloud") {
            std::string url;

            if (!Application::string_field(params, "url", url, view_failure)) {
              post_view_error(handle, response, view_failure.code, view_failure.detail);

              return;
            }

            const auto& index = received->index(url);
            const auto catalog = application_.catalog();
            const auto topic = std::find_if(catalog->topics.begin(), catalog->topics.end(),
                                            [&url](const nlohmann::json& row) { return row["url"] == url; });

            if (topic == catalog->topics.end()) {
              post_view_error(handle, identity, "topic_missing", "Received topic is unknown");

              return;
            }

            if (view == "frames") {
              nlohmann::json times = nlohmann::json::array();
              nlohmann::json sequences = nlohmann::json::array();
              nlohmann::json measurements = nlohmann::json::array();

              for (const auto& frame : index) {
                times.push_back(frame->at / 1e9);
                sequences.push_back(std::to_string(frame->sequence));
                uint64_t measurement = 0;

                if (frame->payload && !frame->payload->empty()) {
                  if ((*topic)["kind"] == "image") {
                    const auto bytes = vlink::Bytes::shallow_copy(
                        reinterpret_cast<const uint8_t*>(frame->payload->data()), frame->payload->size());
                    vlink::zerocopy::CameraFrame camera;

                    if (camera << bytes) {
                      measurement = camera.header.time_meas;
                    }
                  } else if ((*topic)["kind"] == "pointcloud") {
                    measurement = pointcloud_measurement_ns(*frame);
                  }
                }

                measurements.push_back(measurement ? nlohmann::json(measurement / 1e6) : nlohmann::json(nullptr));
              }

              body = {
                  {"url", url},
                  {"count", index.size()},
                  {"times", std::move(times)},
                  {"sequences", std::move(sequences)},
                  {"measurement_ms", std::move(measurements)},
                  {"receive_revision", response["revision"]},
                  {"origin_ns", "0"},
                  {"kind", (*topic)["kind"]},
              };

              if ((*topic)["kind"] == "image" && !index.empty() && index.front()->payload &&
                  index.front()->payload->size() >= 64) {
                const auto& payload = *index.front()->payload;
                vlink::zerocopy::CameraFrame camera;
                const auto bytes =
                    vlink::Bytes::shallow_copy(reinterpret_cast<const uint8_t*>(payload.data()), payload.size());

                if (!(camera << bytes)) {
                  post_view_error(handle, identity, "invalid_camera", "Cannot parse the received camera frame");

                  return;
                }

                body["width"] = camera.width();
                body["height"] = camera.height();
                body["freq"] = camera.freq();

                if (camera.format() == vlink::zerocopy::CameraFrame::kFormatJpeg ||
                    camera.format() == vlink::zerocopy::CameraFrame::kFormatMjpeg) {
                  body["codec"] = "mjpeg";
                } else if (camera.format() == vlink::zerocopy::CameraFrame::kFormatH264) {
                  body["codec"] = "h264";
                } else if (camera.format() == vlink::zerocopy::CameraFrame::kFormatH265) {
                  body["codec"] = "hevc";
                } else {
                  body["codec"] = std::to_string(static_cast<uint32_t>(camera.format()));
                }
              }
            } else {
              int64_t position = 0;
              int64_t point_limit = 0;

              if (!Application::parameter_integer(params, "index", 0, 0, 20000, position, view_failure) ||
                  !Application::parameter_integer(params, "points", 120000, 1, 400000, point_limit, view_failure)) {
                post_view_error(handle, response, view_failure.code, view_failure.detail);

                return;
              }

              if (static_cast<size_t>(position) >= index.size()) {
                post_view_error(handle, identity, "frame_missing", "Received pointcloud frame is unavailable");

                return;
              }

              const auto& frame = index[static_cast<size_t>(position)];
              const auto points = static_cast<size_t>(point_limit);
              bool lz4 = false;
              std::string layout{pointcloud_layout_name(PointCloudLayout::kBytePlanes)};

              if VUNLIKELY (!requested_compression(params, true, lz4, view_failure) ||
                            (params.contains("pointcloud_layout") &&
                             !Application::string_field(params, "pointcloud_layout", layout, view_failure, 32))) {
                post_view_error(handle, identity, view_failure.code, view_failure.detail);

                return;
              }

              if VUNLIKELY (layout != pointcloud_layout_name(PointCloudLayout::kBytePlanes) &&
                            (layout != pointcloud_layout_name(PointCloudLayout::kDeltaBitplanes) || !lz4)) {
                post_view_error(handle, identity, "unsupported", "Point cloud layout is not supported");

                return;
              }

              response["url"] = url;
              response["transport_timing"] = timing();
              pointcloud_view(handle, *frame, points, identity, response, active,
                              lz4 ? std::optional<PointCloudLayout>(
                                        layout == pointcloud_layout_name(PointCloudLayout::kDeltaBitplanes)
                                            ? PointCloudLayout::kDeltaBitplanes
                                            : PointCloudLayout::kBytePlanes)
                                  : std::nullopt,
                              order);

              return;
            }
          } else {
            if (!application_.raw_view_snapshot(*received, params, body, view_failure)) {
              post_view_error(handle, response, view_failure.code, view_failure.detail);

              return;
            }

            if (preview) {
              body["has_more"] = preview_more || body["has_more"].get<bool>();
              body["coverage_gap"] = false;
              body["preview_filtered_messages"] = received->preview_filtered_messages;
              body["preview_filtered_bytes"] = received->preview_filtered_bytes;
            } else {
              const auto clock = runtime_->display_clock();
              body["published_watermark_ms"] = clock.published_watermark_ms;
              body["display_position_ms"] = clock.display_position_ms;
            }
          }

          for (const auto* key : {
                   "instance_id",
                   "session_id",
                   "generation",
                   "data_origin",
                   "view_epoch",
                   "revision",
                   "source_sequence",
               }) {
            body[key] = response[key];
          }

          body["transport_timing"] = timing();
          response["body"] = std::move(body);
          post_view_result(handle, std::move(response), media_priority);
        } catch (const std::exception& failure) {
          VLINK_LOG_E("Received view failed: ", failure.what());
          post_view_error(handle, identity, "view_failed", "Cannot prepare this received view");
        }
      })) {
    failure = RequestFailure(429, "busy", "Local work queue is full");

    return false;
  }

  ++client.view_pending;

  return true;
}

void ApplicationImpl::pointcloud_view(websocketpp::connection_hdl handle, const ReceivedFrame& frame, size_t points,
                                      const nlohmann::json& identity, nlohmann::json& response,
                                      const std::shared_ptr<std::atomic<bool>>& active,
                                      std::optional<PointCloudLayout> compression, uint64_t order) {
  if (!active->load()) {
    post_view_error(handle, identity, "stale_generation", "Display binding changed");

    return;
  }

  response["kind"] = "pointcloud";
  response["payload_format"] = "VLPC";
  response["payload_version"] = 1;
  response["source_sequence"] = std::to_string(frame.sequence);
  response["headers"] = {{"X-Pose-Time", std::to_string(frame.at / 1e9)}};
  const auto started = std::chrono::steady_clock::now();

  if (!pointclouds_.request(
          frame, points, active,
          [this, handle, identity, response, active, started, compression, order](
              std::shared_ptr<const std::string> packet, const std::string& error,
              const PointCloudMetadata& metadata) mutable {
            if (!active->load()) {
              post_view_error(handle, identity, "stale_generation", "Display binding changed");

              return;
            }

            if (!packet) {
              post_view_error(handle, identity, error, "Cannot prepare the received point cloud");

              return;
            }

            if (compression && packet->size() >= 24) {
              size_t points = 0;

              for (unsigned i = 0; i < 4; ++i) {
                points |= static_cast<size_t>(static_cast<unsigned char>((*packet)[4 + i])) << (i * 8);
              }

              if (packet->size() < 24 + (points * 7)) {
                response["compression"] = "lz4";
                response["pointcloud_layout"] = pointcloud_layout_name(*compression);
                response["uncompressed_bytes"] = 24 + (points * 7);

                if (*compression != PointCloudLayout::kBytePlanes) {
                  response["layout_bytes"] = pointcloud_layout_bytes(points, *compression);
                }
              }
            }

            response["frame_id"] = metadata.frame_id;

            if (metadata.downsample.lidar != 0) {
              response["headers"]["X-Lidar-Downsample"] = std::to_string(metadata.downsample.lidar);
            }

            if (metadata.downsample.voxel != 0) {
              response["headers"]["X-Voxel-Level"] = std::to_string(metadata.downsample.voxel);
            }

            if (metadata.downsample.producer != 0) {
              response["headers"]["X-Producer-Downsample"] = std::to_string(metadata.downsample.producer);
            }

            const auto payload = own_payload(std::move(packet));

            if (!payload) {
              post_view_error(handle, identity, "busy", "Display transport memory is full");

              return;
            }

            response["transport_timing"]["prepare_ms"] =
                response["transport_timing"].value("prepare_ms", 0.) +
                std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - started).count();
            post_media(handle, std::move(response), payload, order);
          },
          compression)) {
    post_view_error(handle, identity, "busy", "Point cloud processing queue is full");
  }
}

void ApplicationImpl::send_view_error(websocketpp::connection_hdl handle, const nlohmann::json& identity,
                                      const std::string& code, const std::string& detail) {
  auto response = identity;
  response["type"] = "error";
  response["error_code"] = code;
  response["detail"] = detail;
  send(handle, response);
}

namespace {

bool is_safe_base64_ascii(const std::string& text) {
  return std::ranges::all_of(text,
                             [](unsigned char ch) { return ch >= 0x20U && ch < 0x7fU && ch != '"' && ch != '\\'; });
}

void append_json_escaped(const nlohmann::json& value, std::string& out) {
  out.append(value.dump(-1, ' ', false, nlohmann::json::error_handler_t::replace));
}

void append_json_object_fast_b64(const nlohmann::json& obj, std::string& out) {
  out.push_back('{');
  bool first = true;
  for (auto it = obj.begin(); it != obj.end(); ++it) {
    if (!first) {
      out.push_back(',');
    }
    first = false;
    append_json_escaped(nlohmann::json(it.key()), out);
    out.push_back(':');
    const auto& val = it.value();
    const auto& key = it.key();
    const bool is_b64_key = key.ends_with("_base64");
    if (is_b64_key && val.is_string()) {
      const auto& s = val.get_ref<const std::string&>();
      if (is_safe_base64_ascii(s)) {
        out.push_back('"');
        out.append(s);
        out.push_back('"');
        continue;
      }
    }
    append_json_escaped(val, out);
  }
  out.push_back('}');
}

std::string fast_dump_view_response(const nlohmann::json& response, size_t max_reserve) {
  const auto body_it = response.find("body");
  if (body_it == response.end() || !body_it->is_object()) {
    return response.dump(-1, ' ', false, nlohmann::json::error_handler_t::replace);
  }
  const auto& body = *body_it;
  const bool has_rows = body.contains("rows") && body["rows"].is_array() && !body["rows"].empty();
  const bool has_schemas = body.contains("schemas") && body["schemas"].is_array() && !body["schemas"].empty();
  const bool has_raw_rows = body.contains("raw_rows") && body["raw_rows"].is_array() && !body["raw_rows"].empty();
  if (!has_rows && !has_schemas && !has_raw_rows) {
    return response.dump(-1, ' ', false, nlohmann::json::error_handler_t::replace);
  }

  // Estimate exact output capacity in one quick pass to avoid repeated multi-MB string reallocations
  size_t est = 2048;
  auto add_b64_sizes = [&](const char* field) {
    const auto it = body.find(field);
    if (it != body.end() && it->is_array()) {
      for (const auto& item : *it) {
        est += 256;
        if (item.is_object()) {
          for (auto kit = item.begin(); kit != item.end(); ++kit) {
            if (kit.value().is_string()) {
              est += kit.value().get_ref<const std::string&>().size() + 32;
            }
          }
        }
      }
    }
  };
  add_b64_sizes("rows");
  add_b64_sizes("schemas");
  add_b64_sizes("raw_rows");

  std::string out;
  out.reserve(std::min<size_t>(est, max_reserve));
  out.push_back('{');
  bool first_top = true;
  for (auto it = response.begin(); it != response.end(); ++it) {
    if (!first_top) {
      out.push_back(',');
    }
    first_top = false;
    append_json_escaped(nlohmann::json(it.key()), out);
    out.push_back(':');
    if (it.key() != "body") {
      append_json_escaped(it.value(), out);
      continue;
    }
    out.push_back('{');
    bool first_body = true;
    for (auto bit = body.begin(); bit != body.end(); ++bit) {
      if (!first_body) {
        out.push_back(',');
      }
      first_body = false;
      append_json_escaped(nlohmann::json(bit.key()), out);
      out.push_back(':');
      if ((bit.key() == "rows" || bit.key() == "schemas" || bit.key() == "raw_rows") && bit.value().is_array()) {
        out.push_back('[');
        bool first_row = true;
        for (const auto& item : bit.value()) {
          if (!first_row) {
            out.push_back(',');
          }
          first_row = false;
          if (item.is_object()) {
            append_json_object_fast_b64(item, out);
          } else {
            append_json_escaped(item, out);
          }
        }
        out.push_back(']');
      } else {
        append_json_escaped(bit.value(), out);
      }
    }
    out.push_back('}');
  }
  out.push_back('}');
  return out;
}

}  // namespace

void ApplicationImpl::post_view_result(websocketpp::connection_hdl handle, nlohmann::json response,
                                       bool media_priority) {
  auto serialized = fast_dump_view_response(response, Application::kMaxOutput);

  if VUNLIKELY (serialized.size() > Application::kMaxOutput - 4096) {
    response.erase("body");
    post_view_error(handle, std::move(response), "response_limit", "Snapshot response exceeds the configured limit");

    return;
  }

  const auto& body = response.at("body");
  const auto topics = body.find("topics");
  const auto kind = body.find("kind");
  // A camera consumer may lower mixed OD/image snapshots; older clients use the topic metadata.
  media_priority =
      media_priority ||
      (topics != body.end() && !topics->empty()
           ? std::all_of(topics->begin(), topics->end(),
                         [](const nlohmann::json& topic) {
                           const auto topic_kind = topic.find("kind");
                           return topic_kind != topic.end() && (*topic_kind == "image" || *topic_kind == "pointcloud");
                         })
           : kind != body.end() && (*kind == "image" || *kind == "pointcloud"));

  response.erase("body");

  asio::post(io_, [this, handle, response = std::move(response), serialized = std::move(serialized),
                   media_priority]() mutable {
    const auto found = clients_.find(handle);

    if (found != clients_.end()) {
      if (found->second.view_pending != 0) {
        --found->second.view_pending;
      }

      if (found->second.closing) {
        return;
      }

      if (application_.current_view(response)) {
        send(handle, response, std::move(serialized), media_priority);
      } else {
        send_view_error(handle, response, "stale_generation", "Display binding changed");
      }
    }
  });
}

void ApplicationImpl::post_view_error(websocketpp::connection_hdl handle, nlohmann::json identity, std::string code,
                                      std::string detail) {
  asio::post(io_, [this, handle, identity = std::move(identity), code = std::move(code), detail = std::move(detail)] {
    const auto found = clients_.find(handle);

    if (found != clients_.end()) {
      if (found->second.view_pending != 0) {
        --found->second.view_pending;
      }

      if (found->second.closing) {
        return;
      }

      if (application_.current_view(identity)) {
        send_view_error(handle, identity, code, detail);
      } else {
        send_view_error(handle, identity, "stale_generation", "Display binding changed");
      }
    }
  });
}

void ApplicationImpl::post_media(websocketpp::connection_hdl handle, nlohmann::json identity,
                                 std::shared_ptr<const std::string> payload, uint64_t order) {
  asio::post(io_, [this, handle, identity = std::move(identity), payload = std::move(payload), order] {
    const auto found = clients_.find(handle);

    if (found == clients_.end()) {
      return;
    }

    if (found->second.view_pending != 0) {
      --found->second.view_pending;
    }

    if (found->second.closing) {
      return;
    }

    if (!application_.current_view(identity)) {
      send_view_error(handle, identity, "stale_generation", "Display binding changed");

      return;
    }

    auto& pending = found->second.pending_media;
    const auto url = identity.value("url", "");

    if VUNLIKELY (!found->second.media_order.admit(identity.value("kind", ""), url, order)) {
      send_view_error(handle, identity, "superseded", "A newer point cloud request replaced this frame");

      return;
    }

    for (auto it = pending.begin(); it != pending.end();) {
      if VUNLIKELY (it->identity.value("kind", "") == identity.value("kind", "") &&
                    it->identity.value("url", "") == url) {
        send_view_error(handle, it->identity, "superseded", "A newer point cloud request replaced this frame");
        it = pending.erase(it);
      } else {
        ++it;
      }
    }

    if (pending.size() >= 4) {
      send_view_error(handle, identity, "busy", "Display request queue is full");

      return;
    }

    pending.push_back(
        PendingMedia{.identity = identity, .payload = payload, .queued = std::chrono::steady_clock::now()});
    poll_media();
  });
}

void ApplicationImpl::send_pending_media(websocketpp::connection_hdl handle, Client& client) {
  if (client.pending_media.empty()) {
    return;
  }

  const auto& pending = client.pending_media.front();

  if VUNLIKELY (!application_.current_view(pending.identity)) {
    send_view_error(handle, pending.identity, "stale_generation", "Display binding changed");
    client.pending_media.pop_front();

    return;
  }

  if VUNLIKELY (std::chrono::steady_clock::now() - pending.queued >= std::chrono::seconds(5)) {
    send_view_error(handle, pending.identity, "busy", "Display request timed out in the delivery queue");
    client.pending_media.pop_front();

    return;
  }

  RequestFailure failure;

  if (send_media(handle, pending.identity, *pending.payload, failure, kPointcloudChannel)) {
    client.video_turn = true;
    client.pending_media.pop_front();
  } else if (failure.code != "busy") {
    send_view_error(handle, pending.identity, failure.code, failure.detail);
    client.pending_media.pop_front();
  }
}

void ApplicationImpl::poll_media() {
  for (auto it = retired_media_.begin(); it != retired_media_.end();) {
    if (it->message.use_count() == 1) {
      network_bytes_->fetch_sub(it->bytes);
      it = retired_media_.erase(it);
    } else {
      ++it;
    }
  }

  if (!retired_tokens_.empty() && enqueue([this, tokens = retired_tokens_] {
        for (const auto& token : tokens) {
          runtime_->video_unsubscribe(token);
        }
      })) {
    retired_tokens_.clear();
  }

  for (auto& entry : clients_) {
    auto& client = entry.second;

    if (!client.authenticated || client.closing || !client.channel.empty()) {
      continue;
    }

    release_media(client);

    const auto now = std::chrono::steady_clock::now();
    bool expired = false;

    for (auto& media : client.media) {
      if VLIKELY (!media || now - media->admitted <= std::chrono::seconds(5)) {
        continue;
      }

      const auto split =
          media->channel == kControlChannel || media->target.expired() ? clients_.end() : clients_.find(media->target);

      if VUNLIKELY (split == clients_.end() || split->second.channel.empty()) {
        expired = true;

        break;
      }

      close(split->first, "Media acknowledgement timed out");
      release_channel(split->first, split->second);
    }

    if VUNLIKELY (expired || client.closing) {
      close(entry.first, "Media acknowledgement timed out");
      continue;
    }

    websocketpp::connection_hdl ignored;
    const bool split_clouds = media_channel(client, kPointcloudChannel, ignored) != kControlChannel;
    const bool split_video = media_channel(client, kVideoChannel, ignored) != kControlChannel;

    if (split_clouds) {
      send_pending_media(entry.first, client);
    }

    if (split_video) {
      static_cast<void>(poll_video(entry.first, client));
    }

    if (split_clouds && split_video) {
      continue;
    }

    if (!client.pending_views.empty() && client.view_burst < kViewBurst) {
      continue;
    }

    if (!split_clouds && !client.pending_media.empty() &&
        (split_video || !client.video_turn || client.subscriptions.empty() || !application_.ready_)) {
      send_pending_media(entry.first, client);

      continue;
    }

    if (split_video) {
      continue;
    }

    const auto polled = poll_video(entry.first, client);

    if (polled == VideoPoll::kIdle || (polled == VideoPoll::kBlocked && media_full(client, kVideoChannel))) {
      client.video_turn = false;

      if (!split_clouds) {
        send_pending_media(entry.first, client);
      }
    }
  }
}

ApplicationImpl::VideoPoll ApplicationImpl::poll_video(websocketpp::connection_hdl handle, Client& client) {
  if (operation_busy_ || !application_.ready_ || client.video_pending || client.subscriptions.empty()) {
    return VideoPoll::kBlocked;
  }

  websocketpp::connection_hdl target;
  const auto channel = media_channel(client, kVideoChannel, target);

  if (channel == kControlChannel) {
    target = handle;
  }

  websocketpp::server<websocketpp::config::asio>::connection_ptr connection;
  RequestFailure failure;

  if (!media_ready(target, client, channel, connection, failure, kVideoChannel)) {
    return VideoPoll::kBlocked;
  }

  auto next = client.subscriptions.upper_bound(client.last_video);

  if (next == client.subscriptions.end()) {
    next = client.subscriptions.begin();
  }

  Subscription* selected = nullptr;

  for (auto remaining = client.subscriptions.size(); remaining != 0; --remaining) {
    auto& subscription = next->second;
    const bool in_flight = std::ranges::any_of(client.media, [&](const std::optional<Media>& media) {
      return media && media->identity.value("subscription_id", "") == subscription.id;
    });

    if (!subscription.busy && !subscription.token.empty() && !in_flight &&
        subscription.poll_epoch != video_poll_epoch_) {
      selected = &subscription;
      break;
    }

    client.last_video = next->first;
    ++next;

    if (next == client.subscriptions.end()) {
      next = client.subscriptions.begin();
    }
  }

  if (!selected) {
    return VideoPoll::kIdle;
  }

  {
    auto& subscription = *selected;

    nlohmann::json identity{
        {"api_version", 1},
        {"kind", "video_frame"},
        {"payload_format", subscription.format == "encoded" ? "VLVE" : "VLVF"},
        {"payload_version", 1},
        {"instance_id", application_.instance_},
        {"session_id", application_.session_id_},
        {"generation", application_.latest_status_.value("generation", "0")},
        {"data_origin", "proxy_received"},
        {"view_epoch", std::to_string(application_.view_epoch_)},
        {"subscription_id", subscription.id},
        {"url", subscription.url},
    };
    const auto token = subscription.token;
    const auto after = subscription.sequence;
    const auto through = application_.latest_status_.value("display_position_ms", int64_t{0});
    const auto active = client.view_active;

    if (enqueue([this, handle, identity, token, after, through, active] {
          if VUNLIKELY (!active->load()) {
            return;
          }

          const auto video = runtime_->video_frame(token, after, through);

          asio::post(io_, [this, handle, identity, token, video, active] {
            if VUNLIKELY (!active->load()) {
              return;
            }

            const auto found = clients_.find(handle);

            if VUNLIKELY (found == clients_.end() || !application_.current_view(identity)) {
              return;
            }

            found->second.video_pending = false;

            const auto id = identity["subscription_id"].get<std::string>();
            const auto subscription = found->second.subscriptions.find(id);

            if VUNLIKELY (subscription == found->second.subscriptions.end() || subscription->second.token != token) {
              return;
            }

            subscription->second.busy = false;

            if VUNLIKELY (!video.error.empty() && identity.value("payload_format", "") == "VLVE") {
              send_view_error(handle, identity, "video_encoded_unavailable", video.error);
            }

            if (!video.frame || !video.frame->packet || !video.revision ||
                identity["generation"] != std::to_string(video.frame->generation)) {
              found->second.last_video = id;
              found->second.video_turn = false;
              found->second.view_burst = 0;
              poll_views();
              poll_media();

              return;
            }

            auto metadata = identity;
            metadata["revision"] = std::to_string(video.revision);
            metadata["source_sequence"] = std::to_string(video.frame->source_sequence);
            metadata["view_update_id"] = std::to_string(video.revision);
            metadata["position_ms"] = video.frame->position_ms;

            RequestFailure failure;

            const auto& packet = subscription->second.lz4 && video.frame->compressed_packet
                                     ? video.frame->compressed_packet
                                     : video.frame->packet;

            if (send_media(handle, metadata, *packet, failure, kVideoChannel)) {
              subscription->second.sequence = static_cast<int64_t>(video.frame->sequence);
              found->second.last_video = id;
              found->second.video_turn = false;
            } else if (failure.code != "busy") {
              found->second.last_video = id;
              found->second.video_turn = false;
              send_view_error(handle, metadata, failure.code, failure.detail);
            }

            poll_views();
            poll_media();
          });
        })) {
      subscription.busy = true;
      subscription.poll_epoch = video_poll_epoch_;
      client.video_pending = true;

      return VideoPoll::kStarted;
    }

    return VideoPoll::kIdle;
  }
}

bool ApplicationImpl::start_operation(websocketpp::connection_hdl handle, const std::string& origin,
                                      const std::string& id, const std::string& type, const nlohmann::json& request,
                                      RequestFailure& failure) {
  prune_results();
  const auto key = origin + "\n" + id;
  const auto fingerprint = request.dump();
  const auto duplicate = operations_.find(key);

  if (duplicate != operations_.end()) {
    if (duplicate->second.fingerprint != fingerprint) {
      failure = RequestFailure(409, "request_id_conflict", "request_id has different parameters");

      return false;
    }

    send(handle, duplicate->second.result);

    return true;
  }

  if (!application_.ready_) {
    failure = RequestFailure(503, "not_ready", "SDK is not ready");

    return false;
  }

  std::string instance;
  std::string expected_control;
  std::string next_path = application_.logical_path_;

  if (!Application::string_field(request, "instance_id", instance, failure, 128) ||
      !Application::string_field(request, "expected_control_version", expected_control, failure, 128)) {
    return false;
  }

  if (instance != application_.instance_) {
    failure = RequestFailure(409, "source_changed", "Local process changed");

    return false;
  }

  if (expected_control != std::to_string(application_.control_version_)) {
    failure = RequestFailure(409, "stale_control_version", "Playback control changed in another client");

    return false;
  }

  if (operation_busy_) {
    failure = RequestFailure(409, "busy", "Another playback operation is pending");

    return false;
  }

  if (!(type == "create" ? application_.validate_create(request, next_path, failure)
                         : application_.validate_control(request, failure))) {
    return false;
  }

  const auto result_budget = (2 * fingerprint.size()) + origin.size() + id.size() + kOperationResultBytes;

  while (operations_.size() >= kMaxOperations || result_budget > kOperationBudget - operation_bytes_) {
    auto oldest = operations_.end();

    for (auto it = operations_.begin(); it != operations_.end(); ++it) {
      if (it->second.completed != std::chrono::steady_clock::time_point() &&
          (oldest == operations_.end() || it->second.completed < oldest->second.completed)) {
        oldest = it;
      }
    }

    if VUNLIKELY (oldest == operations_.end()) {
      failure = RequestFailure(429, "busy", "Operation result capacity is full");

      return false;
    }

    operation_bytes_ -= oldest->second.budget_bytes;
    operations_.erase(oldest);
  }

  const auto next_version = application_.control_version_ + 1;
  nlohmann::json pending{
      {"api_version", 1},
      {"type", "operation"},
      {"request_id", id},
      {"operation_id", id},
      {"state", "pending"},
      {"instance_id", application_.instance_},
      {"control_version", std::to_string(next_version)},
  };
  const auto new_session = type == "create" ? random_hex(16) : application_.session_id_;
  const double previous_rate = application_.latest_status_.value("rate", 1.0);
  const bool previous_loop = application_.latest_status_.value("loop", true);
  const bool publish_reset = type == "create" || request.at("action") == "stop" || request.at("action") == "clear";
  const bool ordered = publish_reset && (publish_channels_.size() != 0 || publish_tasks_ != 0);

  if (!enqueue(
          [this, handle, key, request, type, next_version, new_session, next_path, previous_rate, previous_loop,
           publish_reset] {
            auto outcome = application_.execute_operation(request, type, next_path, previous_rate, previous_loop);

            asio::post(io_, [this, handle, key, outcome = std::move(outcome), type, next_version, new_session,
                             next_path, publish_reset]() mutable {
              auto& operation = operations_.at(key);
              operation_busy_ = false;

              if (publish_reset) {
                publish_closing_ = false;
              }

              if (publish_reset && (outcome.success || outcome.load_attempted)) {
                reset_publishing();
              }

              const bool binding_changed =
                  (type == "create" && (outcome.success || outcome.load_attempted)) || outcome.source_invalidated;

              if (binding_changed) {
                application_.session_id_ = outcome.success ? new_session : "";
                application_.logical_path_ = outcome.success ? next_path : "";
              }

              if (outcome.stop_failed) {
                application_.publication_uncertain_ = true;
                application_.initialization_error_ =
                    "Playback stop was not confirmed; shut down the local service before retrying";
              }

              if (outcome.actual.is_object()) {
                update_status(std::move(outcome.actual), binding_changed);
              } else {
                application_.ready_ = false;

                if (!outcome.stop_failed) {
                  application_.initialization_error_ = "Playback status unavailable after an operation";
                }

                application_.latest_status_["status"] = "failed";

                if (binding_changed) {
                  reset_subscriptions();
                  ++application_.view_epoch_;
                  ++application_.revision_;
                  broadcast({
                      {"api_version", 1},
                      {"type", "reset"},
                      {"instance_id", application_.instance_},
                      {"session", nullptr},
                      {"view_epoch", std::to_string(application_.view_epoch_)},
                  });
                }
              }

              operation.result["state"] = outcome.success ? "completed" : "failed";

              if (!outcome.success) {
                operation.result["error_code"] = outcome.result["error_code"];
                operation.result["detail"] = outcome.result["detail"];
              }

              operation.result["session"] = application_.operation_session();
              operation.result["control_version"] = std::to_string(next_version);
              operation.completed = std::chrono::steady_clock::now();

              send(handle, operation.result);
              broadcast(application_.snapshot("status", application_.latest_status_));
            });
          },
          true, ordered)) {
    failure = RequestFailure(429, "busy", "Local work queue is full");

    return false;
  }

  publish_closing_ = publish_closing_ || publish_reset;

  operations_.emplace(
      key, Operation{.fingerprint = fingerprint, .result = pending, .completed = {}, .budget_bytes = result_budget});
  operation_bytes_ += result_budget;
  application_.control_version_ = next_version;
  operation_busy_ = true;
  send(handle, pending);

  return true;
}

void ApplicationImpl::request_publish(websocketpp::connection_hdl handle, const std::string& type,
                                      const nlohmann::json& request, const std::string_view* frame_payload,
                                      std::shared_ptr<const void> frame_owner) {
  std::string id;
  PublishCommand command;
  RequestFailure failure;

  static_cast<void>(publish_request_id(request, id));

  if VUNLIKELY (!Application::publish_allowed(application_.config_)) {
    send(handle, publish_failure(id, "publish_unavailable", "Publishing is not enabled on this proxy"));

    return;
  }

  if VUNLIKELY (!parse_publish_command(type, request, command, failure, frame_payload)) {
    send(handle, publish_failure(id, failure.code, failure.detail));

    return;
  }

  command.payload_owner = std::move(frame_owner);

  if VUNLIKELY (type != "stop_all" && publish_closing_) {
    send(handle, publish_failure(id, "publish_unavailable", "Publishing is closing for a session operation"));

    return;
  }

  if VUNLIKELY (type != "stop_all" && (application_.latest_status_.value("source_mode", "recording") != "vehicle" ||
                                       !application_.latest_status_.value("observing", false))) {
    send(handle, publish_failure(id, "publish_unavailable", "Publishing requires an active vehicle preview"));

    return;
  }

  if (type == "advertise") {
    advertise_channel(handle, command);
  } else if (type == "unadvertise") {
    unadvertise_channel(handle, command);
  } else if (type == "publish") {
    publish_channel(handle, std::move(command));
  } else if (type == "call" || type == "field_get") {
    request_service(handle, std::move(command));
  } else {
    const auto stopped = publish_channels_.size();

    if (!publish_closing_) {
      publish_runtime_.discard_releases(publish_epoch_ + 1);
    }

    reset_publishing();
    send(handle, publish_success(command.request_id, {{"stopped", stopped}}));
  }
}

void ApplicationImpl::advertise_channel(websocketpp::connection_hdl handle, const PublishCommand& command) {
  uint64_t revision = 0;
  const auto admission =
      publish_channels_.advertise(command.channel, command.url, command.ser_type, command.kind, revision);

  if VUNLIKELY (admission == PublishRegistry::Admission::kConflict) {
    send(handle,
         publish_failure(command.request_id, "channel_conflict", "Channel is advertised with different parameters"));

    return;
  }

  if VUNLIKELY (admission == PublishRegistry::Admission::kFull) {
    send(handle, publish_failure(command.request_id, "too_many_channels", "Channel limit reached"));

    return;
  }

  const bool create = admission == PublishRegistry::Admission::kAdded;
  const auto epoch = publish_epoch_;

  const bool queued = enqueue([this, handle, command, epoch, create, revision] {
    auto outcome = publish_runtime_.advertise(epoch, command, create);
    sync_publications();

    asio::post(io_, [this, handle, command, epoch, create, revision, outcome = std::move(outcome)]() mutable {
      if VUNLIKELY (epoch != publish_epoch_) {
        outcome.code = "unknown_channel";
        outcome.message = "Publishing was reset";
      } else if (!outcome.code.empty() && create) {
        publish_channels_.remove(command.channel, revision);
      }

      VLINK_LOG_D("Advertise ", publish_kind_name(command.kind), " channel ", command.channel, " ", command.url, " (",
                  command.ser_type, "): ", outcome.code.empty() ? "ok" : outcome.code);
      send(handle, publish_result(command, outcome));
    });
  });

  if VUNLIKELY (!queued) {
    if (create) {
      publish_channels_.remove(command.channel, revision);
    }

    send(handle, publish_failure(command.request_id, "publish_failed", "Local work queue is full"));
  }
}

void ApplicationImpl::unadvertise_channel(websocketpp::connection_hdl handle, const PublishCommand& command) {
  const auto* channel = publish_channels_.find(command.channel);

  if VUNLIKELY (!channel) {
    send(handle, publish_failure(command.request_id, "unknown_channel", "Channel is not advertised"));

    return;
  }

  const auto url = channel->url;
  const auto epoch = publish_epoch_;

  const bool queued = enqueue([this, handle, command, epoch] {
    publish_runtime_.unadvertise(epoch, command.channel);
    sync_publications();

    asio::post(io_, [this, handle, command] { send(handle, publish_result(command, {})); });
  });

  if VUNLIKELY (!queued) {
    send(handle, publish_failure(command.request_id, "publish_failed", "Local work queue is full"));

    return;
  }

  publish_channels_.remove(command.channel);
  VLINK_LOG_D("Unadvertise channel ", command.channel, " ", url);
}

void ApplicationImpl::publish_channel(websocketpp::connection_hdl handle, PublishCommand command) {
  const auto* channel = publish_channels_.find(command.channel);

  if VUNLIKELY (!channel) {
    send(handle, publish_failure(command.request_id, "unknown_channel", "Channel is not advertised"));

    return;
  }

  const auto url = channel->url;
  uint64_t sequence = 0;

  if VUNLIKELY (!publish_channels_.admit(command.channel, std::chrono::steady_clock::now(), sequence)) {
    send(handle, publish_failure(command.request_id, "rate_limited", "Channel publish rate exceeds max_rate_hz"));

    return;
  }

  PublishCommand header;
  header.type = command.type;
  header.request_id = command.request_id;
  header.channel = command.channel;
  const auto epoch = publish_epoch_;

  const bool queued = enqueue([this, handle, header, url, sequence, epoch, command = std::move(command)] {
    auto outcome = publish_runtime_.publish(epoch, command);
    sync_publications();

    asio::post(io_, [this, handle, header, url, sequence, outcome = std::move(outcome)] {
      --publish_tasks_;

      if VLIKELY (outcome.code.empty()) {
        VLINK_LOG_D_EVERY_MS(5000, "Published ", sequence, " messages on ", url, ", last ", outcome.bytes, " bytes");
      }

      send(handle, publish_result(header, outcome, sequence));
    });
  });

  if VUNLIKELY (!queued) {
    send(handle, publish_failure(header.request_id, "rate_limited", "Local work queue is full"));

    return;
  }

  ++publish_tasks_;
}

void ApplicationImpl::request_service(websocketpp::connection_hdl handle, PublishCommand command) {
  const char* failure_code = command.type == "call" ? "call_failed" : "field_failed";

  if VUNLIKELY (publish_calls_ >= kPublishMaxCalls) {
    send(handle, publish_failure(command.request_id, failure_code, "Too many pending requests"));

    return;
  }

  PublishCommand header;
  header.type = command.type;
  header.request_id = command.request_id;
  const auto url = command.url;
  const auto ser_type = command.ser_type;

  ++publish_calls_;
  const bool queued = publish_runtime_.request(
      publish_epoch_, std::move(command), [this, handle, header, url, ser_type](PublishOutcome outcome) {
        asio::post(io_, [this, handle, header, url, ser_type, outcome = std::move(outcome)] {
          --publish_calls_;

          VLINK_LOG_D("Request ", header.type, " ", url, " (", ser_type,
                      "): ", outcome.code.empty() ? "ok" : outcome.code, ", ", outcome.bytes, " bytes");
          send(handle, publish_result(header, outcome));
        });
      });

  if VUNLIKELY (!queued) {
    --publish_calls_;
    send(handle, publish_failure(header.request_id, failure_code, "Publish request loop is unavailable"));
  }
}

void ApplicationImpl::reset_publishing() {
  if (!Application::publish_allowed(application_.config_)) {
    return;
  }

  const auto removed = publish_channels_.clear();
  const auto epoch = ++publish_epoch_;

  if (removed != 0) {
    VLINK_LOG_D("Unadvertised ", removed, " publish channels");
  }

  static_cast<void>(publish_runtime_.reset_requests(epoch));
  schedule_publish_reset();
}

void ApplicationImpl::schedule_publish_reset() {
  if (publish_reset_queued_.exchange(true)) {
    publish_reset_pending_ = false;

    return;
  }

  publish_reset_pending_ = !enqueue([this] {
    publish_reset_queued_ = false;
    publish_runtime_.reset();
    sync_publications();
  });

  if VUNLIKELY (publish_reset_pending_) {
    publish_reset_queued_ = false;
  }
}

void ApplicationImpl::sync_publications() {
  const auto revision = publish_runtime_.channels_revision();

  if (!runtime_ || stopping_ || revision == publish_synced_revision_) {
    return;
  }

  publish_synced_revision_ = revision;
  runtime_->set_published_urls(publish_runtime_.urls());
}

void ApplicationImpl::stop_worker() {
  if VUNLIKELY (!publish_runtime_.stop()) {
    cleanup_failed_ = true;
  }

  if (worker_stop_.exchange(true) || !worker_.is_running()) {
    return;
  }

  if ((worker_tasks_.load() == 0 && !worker_.post_task([this] {
        if (!worker_.quit(force_shutdown_.load())) {
          VLINK_LOG_E("Cannot stop the idle SDK message loop");
        }
      }) &&
       !worker_.is_ready_to_quit()) &&
      (!worker_.quit(force_shutdown_.load()))) {
    cleanup_failed_ = true;
    VLINK_LOG_E("Cannot wake the SDK message loop for shutdown");
  }

  if (!worker_.wait_for_quit()) {
    cleanup_failed_ = true;
    VLINK_LOG_E("SDK message loop shutdown was not confirmed");
  }
}

void ApplicationImpl::shutdown(bool force) {
  if (stopping_.exchange(true)) {
    return;
  }

  output_active_->store(false);

  force_shutdown_ = force;
  cancel_preparations("");

  if (server_.is_listening()) {
    websocketpp::lib::error_code error;
    server_.stop_listening(error);

    if (error) {
      VLINK_LOG_E("Listener shutdown failed: ", error.message());
    }
  }

  timer_.stop();

  if (timer_loop_.is_running() && (!timer_loop_.quit(true) || !timer_loop_.wait_for_quit())) {
    cleanup_failed_ = true;
    VLINK_LOG_E("Network timer shutdown was not confirmed");
  }

  asio::error_code terminal_error;

  if (terminal_.close(terminal_error)) {
    VLINK_LOG_E("Terminal shutdown failed: ", terminal_error.message());
  }

  for (const auto& entry : connections_) {
    websocketpp::lib::error_code lookup_error;
    const auto connection = server_.get_con_from_hdl(entry.first, lookup_error);

    if (lookup_error) {
      continue;
    }

    asio::error_code socket_error;

    if (connection->get_socket().close(socket_error)) {
      VLINK_LOG_E("Socket shutdown failed: ", socket_error.message());
    }
  }

  io_.stop();
}

void ApplicationImpl::update_status(nlohmann::json status, bool binding_changed) {
  const bool previous_ready = application_.ready_;
  const bool state_changed = application_.latest_status_ != status || binding_changed;
  const bool generation_changed =
      !application_.session_id_.empty() &&
      application_.latest_status_.value("generation", "0") != status.value("generation", "0");
  bool partial = !application_.session_id_.empty() && !binding_changed && !generation_changed;
  nlohmann::json changes = nlohmann::json::object();

  for (auto it = application_.latest_status_.begin(); it != application_.latest_status_.end() && partial; ++it) {
    partial = status.contains(it.key());
  }

  if (state_changed && partial) {
    for (auto it = status.begin(); it != status.end(); ++it) {
      const auto previous = application_.latest_status_.find(it.key());

      if (previous != application_.latest_status_.end() && *previous == it.value()) {
        continue;
      }

      if (it.key() != "topics" || previous == application_.latest_status_.end() || previous->size() != it->size()) {
        changes[it.key()] = it.value();
        continue;
      }

      bool metadata_changed = false;
      nlohmann::json updates = nlohmann::json::array();

      for (size_t i = 0; i < it->size() && !metadata_changed; ++i) {
        const auto& topic = (*it)[i];
        const auto& old_topic = (*previous)[i];
        metadata_changed = topic.size() != old_topic.size();

        for (auto field = topic.begin(); field != topic.end() && !metadata_changed; ++field) {
          if (std::ranges::find(kDynamicTopicFields, field.key()) == kDynamicTopicFields.end()) {
            const auto old_field = old_topic.find(field.key());
            metadata_changed = old_field == old_topic.end() || *old_field != field.value();
          }
        }

        if (!metadata_changed) {
          nlohmann::json update{{"url", topic["url"]}};

          for (const auto* key : kDynamicTopicFields) {
            const auto field = topic.find(key);
            const auto old_field = old_topic.find(key);

            if (field != topic.end() && (old_field == old_topic.end() || *field != *old_field)) {
              update[key] = *field;
            }
          }

          if (update.size() > 1) {
            updates.push_back(std::move(update));
          }
        }
      }

      if (metadata_changed) {
        changes["topics"] = it.value();
      } else if (!updates.empty()) {
        changes["topic_updates"] = std::move(updates);
      }
    }
  }

  application_.latest_status_ = std::move(status);
  ++video_poll_epoch_;
  application_.ready_ = application_.initialized_ && !application_.publication_uncertain_ &&
                        application_.latest_status_.value("connected", false) &&
                        application_.latest_status_.value("server_running", false) &&
                        application_.latest_status_.value("proxy_error", 0) == 0;
  const bool readiness_changed =
      previous_ready != application_.ready_ || (application_.ready_ && !application_.initialization_error_.empty());

  if (application_.ready_) {
    application_.initialization_error_.clear();
  }

  if (application_.ready_ && !pair_announced_) {
    pair_announced_ = true;

    if VUNLIKELY (application_.config_.no_pair_code) {
      VLINK_LOG_W("Pairing code disabled by --no_pair_code; ",
                  application_.config_.allowed_origin.empty()
                      ? "any website Origin can pair, use --origin to restrict it"
                      : "only the --origin website can pair");
    }

    regenerate_pair();
  }

  if (binding_changed || generation_changed) {
    reset_subscriptions();
    ++application_.view_epoch_;
  }

  if (state_changed || readiness_changed) {
    ++application_.revision_;
  }

  if (binding_changed || generation_changed) {
    auto reset = application_.snapshot("reset", application_.latest_status_);
    reset["view_epoch"] = std::to_string(application_.view_epoch_);
    broadcast(reset);
  } else if (state_changed || readiness_changed) {
    broadcast(application_.snapshot("status", partial ? changes : application_.latest_status_, partial));
  }

  flush_output();
}

void ApplicationImpl::regenerate_pair() {
  if (stopping_) {
    return;
  }

  if VUNLIKELY (application_.config_.no_pair_code) {
    return;
  }

  if (!application_.ready_) {
    VLINK_LOG_W("SDK is not ready for pairing");

    return;
  }

  pair_code_ = random_hex(8);
  pair_expiry_ = std::chrono::steady_clock::now() + std::chrono::minutes(10);

  VLINK_LOG_I("Pair code (expires in 10 minutes): ", pair_code_);
}

void ApplicationImpl::start_terminal() {
  const int descriptor = ::dup(STDIN_FILENO);

  if (descriptor < 0) {
    VLINK_LOG_W("Terminal input unavailable; pairing requires an interactive terminal");

    return;
  }

  asio::error_code error;

  if (terminal_.assign(descriptor, error)) {
    if (::close(descriptor) != 0) {
      VLINK_LOG_W("Cannot release unattached terminal descriptor");
    }

    VLINK_LOG_W("Cannot attach local terminal: ", error.message());

    return;
  }

  read_terminal();
}

void ApplicationImpl::read_terminal() {
  asio::async_read_until(terminal_, terminal_input_, '\n', [this](const std::error_code& error, size_t) {
    if (error || stopping_) {
      return;
    }

    std::istream input(&terminal_input_);
    std::string command;
    std::getline(input, command);

    if (command == "pair") {
      if VUNLIKELY (application_.config_.no_pair_code) {
        VLINK_LOG_I("Pairing code disabled by --no_pair_code; websites pair without a code");
      }

      regenerate_pair();
    } else if (command == "revoke") {
      cancel_preparations("");
      grants_.clear();
      pair_results_.clear();

      for (auto& entry : clients_) {
        if (entry.second.authenticated) {
          entry.second.stop_on_release = false;
          close(entry.first, "Authorization revoked");
        }
      }

      VLINK_LOG_D("Website grants revoked; playback publishing is unchanged");
    } else if (!command.empty()) {
      VLINK_LOG_D("Local commands: pair, revoke");
    }

    read_terminal();
  });
}

void ApplicationImpl::prune_results() {
  const auto now = std::chrono::steady_clock::now();

  if (!stopping_ && application_.ready_ &&
      ((!pair_code_.empty() && now >= pair_expiry_) ||
       (pair_code_.empty() && pair_expiry_ == std::chrono::steady_clock::time_point()))) {
    regenerate_pair();
  }

  for (auto it = pair_results_.begin(); it != pair_results_.end();) {
    if (it->second.expiry <= now) {
      it = pair_results_.erase(it);
    } else {
      ++it;
    }
  }

  for (auto it = operations_.begin(); it != operations_.end();) {
    if (it->second.completed != std::chrono::steady_clock::time_point() &&
        now - it->second.completed > kResultLifetime) {
      operation_bytes_ -= it->second.budget_bytes;
      it = operations_.erase(it);
    } else {
      ++it;
    }
  }
}

void ApplicationImpl::tick() {
  if (stopping_) {
    return;
  }

  prune_results();

  const auto now = std::chrono::steady_clock::now();

  for (const auto& entry : clients_) {
    if (entry.second.closing) {
      continue;
    }

    websocketpp::lib::error_code lookup_error;
    const auto connection = server_.get_con_from_hdl(entry.first, lookup_error);

    if (lookup_error) {
      continue;
    }

    auto& client = clients_.at(entry.first);
    const auto queued = connection->get_buffered_amount();

    if (queued != 0) {
      if (client.write_started == std::chrono::steady_clock::time_point()) {
        client.write_started = now;
      }

      if (now - client.write_started >= std::chrono::seconds(5)) {
        close(entry.first, "Output queue timed out");
        continue;
      }
    } else {
      client.write_started = {};
    }

    if (!entry.second.authenticated) {
      if (now - entry.second.opened >= std::chrono::seconds(5)) {
        close(entry.first, "hello timed out");
      }
    } else if (!entry.second.channel.empty()) {
      const auto primary = entry.second.primary.expired() ? clients_.end() : clients_.find(entry.second.primary);

      if VUNLIKELY (primary == clients_.end() || primary->second.closing) {
        close(entry.first, "Control connection closed");
      }
    } else if (now - entry.second.last_message > std::chrono::seconds(15)) {
      close(entry.first, "Client heartbeat timed out");
    } else if (now - last_ping_ >= std::chrono::seconds(5)) {
      send(entry.first, {{"api_version", 1}, {"type", "ping"}});
    }
  }

  if (now - last_ping_ >= std::chrono::seconds(5)) {
    last_ping_ = now;
  }

  flush_output();
  publish_runtime_.interrupt_stale();

  if (publish_reset_pending_) {
    schedule_publish_reset();
  }

  if (application_.initialized_ && !poll_pending_ && !operation_busy_) {
    const auto polled_at = std::chrono::steady_clock::now();

    if (!has_authenticated_client() && polled_at - last_status_poll_ < std::chrono::milliseconds(500)) {
      return;
    }

    last_status_poll_ = polled_at;
    poll_pending_ = enqueue([this] {
      const auto fail_status = [this](const char* detail) {
        VLINK_LOG_E("SDK status failed: ", detail);

        asio::post(io_, [this] {
          poll_pending_ = false;
          application_.ready_ = false;
          application_.initialization_error_ = "SDK status unavailable";
          broadcast(application_.snapshot("status", application_.latest_status_));
        });
      };

      auto status = status_json(runtime_->status());
      static_cast<void>(runtime_->drain(application_.config_.playback.queue_items));

      if (status.value("source_mode", "recording") == "vehicle") {
        RequestFailure failure;

        if (!application_.configure_vehicle_display(status, failure)) {
          fail_status(failure.detail.c_str());

          return;
        }
      }

      if (application_.recording_ || status.value("observing", false)) {
        int64_t generation = 0;
        RequestFailure failure;

        if VUNLIKELY (!Application::identity_number(status, "generation", generation, failure)) {
          fail_status("SDK status generation is invalid");

          return;
        }

        const auto received = runtime_->receive_snapshot(-1, static_cast<uint64_t>(generation));

        if (!received) {
          asio::post(io_, [this] { poll_pending_ = false; });

          return;
        }

        status["receive_revision"] = std::to_string(received->revision);
        status["source_sequence"] = std::to_string(received->sequence);
      }

      asio::post(io_, [this, status = std::move(status)]() mutable {
        poll_pending_ = false;
        update_status(std::move(status));
      });
    });
  }
}

}  // namespace vlink::viz
