/*
 * Copyright (C) 2026 VLink Viz. All rights reserved.
 *
 * VLink Viz Proxy
 *
 */

#pragma once

#include <vlink/base/logger.h>
#include <vlink/base/message_loop.h>
#include <vlink/base/timer.h>

#include <array>
#include <asio.hpp>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <exception>
#include <map>
#include <memory>
#include <nlohmann/json.hpp>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>
#include <websocketpp/config/asio_no_tls.hpp>
#include <websocketpp/server.hpp>

#include "application.h"
#include "http_utils.h"
#include "media_wire.h"
#include "pointcloud_processor.h"
#include "publish_protocol.h"
#include "publish_runtime.h"

namespace vlink::viz {

class ApplicationImpl final {
 public:
  explicit ApplicationImpl(Application& application);
  ~ApplicationImpl();

  ApplicationImpl(const ApplicationImpl&) = delete;
  ApplicationImpl& operator=(const ApplicationImpl&) = delete;

  void start();
  void run();
  PlaybackRuntime& runtime();
  RecordingStorageCache& recording_cache();
  int finish();
  void quit(bool force);

 private:
  static constexpr size_t kMaxQueue{128};
  static constexpr size_t kMaxConnections{64};
  static constexpr size_t kMaxPrimaryClients{8};
  static constexpr size_t kMaxGrants{16};
  static constexpr size_t kMediaWindow{6};
  static constexpr size_t kVideoWindow{4};
  static constexpr size_t kPointcloudWindow{2};
  static constexpr size_t kControlChannel{0};
  static constexpr size_t kVideoChannel{1};
  static constexpr size_t kPointcloudChannel{2};
  static constexpr int kNotSentLowWater{128 * 1024};
  static constexpr unsigned kViewBurst{4};
  static constexpr size_t kMaxOperations{512};
  static constexpr size_t kMaxJson{64 * 1024};
  static constexpr size_t kPendingViewBudget{4 * Application::kMaxOutput};
  static constexpr size_t kOperationResultBytes{8 * 1024};
  static constexpr size_t kOperationBudget{8 * 1024 * 1024};
  static constexpr size_t kNetworkBudget{128 * 1024 * 1024};
  static constexpr auto kResultLifetime{std::chrono::minutes(10)};
  static constexpr std::array<const char*, 11> kDynamicTopicFields{
      "unobserved_published_count",
      "receive_loss_complete",
      "receive_loss_generation",
      "receive_gap_count",
      "receive_gap_bytes",
      "receive_identity_rejected_count",
      "receive_pending_retired_count",
      "receive_failed_publish_count",
      "receive_unknown_count",
      "filtered_messages",
      "filtered_bytes",
  };

  struct Subscription final {
    std::string id;
    std::string url;
    std::string token;
    int64_t sequence{-1};
    bool busy{false};
    uint64_t version{0};
    std::string format{"nv12"};
    uint64_t poll_epoch{0};
    bool lz4{false};
  };

  struct Media final {
    websocketpp::server<websocketpp::config::asio>::message_ptr message;
    nlohmann::json identity;
    std::chrono::steady_clock::time_point admitted{std::chrono::steady_clock::now()};
    size_t bytes{0};
    bool acknowledged{false};
    size_t channel{kControlChannel};
    websocketpp::connection_hdl target;
  };

  struct PendingMedia final {
    nlohmann::json identity;
    std::shared_ptr<const std::string> payload;
    std::chrono::steady_clock::time_point queued{std::chrono::steady_clock::now()};
  };

  struct ViewDelivery final {
    websocketpp::server<websocketpp::config::asio>::message_ptr message;
    std::chrono::steady_clock::time_point admitted{std::chrono::steady_clock::now()};
    size_t bytes{0};
  };

  struct PendingView final {
    nlohmann::json identity;
    std::string body;
    std::shared_ptr<std::atomic<size_t>> network_counter;
    size_t reserved_bytes{0};
    std::chrono::steady_clock::time_point queued{std::chrono::steady_clock::now()};
    bool media_priority{false};

    PendingView() = default;
    PendingView(nlohmann::json id, std::string text, std::shared_ptr<std::atomic<size_t>> counter, size_t reserved,
                std::chrono::steady_clock::time_point at, bool priority)
        : identity(std::move(id)),
          body(std::move(text)),
          network_counter(std::move(counter)),
          reserved_bytes(reserved),
          queued(at),
          media_priority(priority) {}
    PendingView(PendingView&& other) noexcept
        : identity(std::move(other.identity)),
          body(std::move(other.body)),
          network_counter(std::move(other.network_counter)),
          reserved_bytes(std::exchange(other.reserved_bytes, 0)),
          queued(other.queued),
          media_priority(other.media_priority) {}
    PendingView& operator=(PendingView&& other) noexcept {
      if (this != &other) {
        release_reservation();
        identity = std::move(other.identity);
        body = std::move(other.body);
        network_counter = std::move(other.network_counter);
        reserved_bytes = std::exchange(other.reserved_bytes, 0);
        queued = other.queued;
        media_priority = other.media_priority;
      }
      return *this;
    }
    PendingView(const PendingView&) = delete;
    PendingView& operator=(const PendingView&) = delete;
    ~PendingView() { release_reservation(); }

    size_t take_reservation() noexcept { return std::exchange(reserved_bytes, 0); }

    void release_reservation() noexcept {
      if (network_counter && reserved_bytes != 0) {
        network_counter->fetch_sub(reserved_bytes);
        reserved_bytes = 0;
      }
    }
  };

  class WorkerLoop final : public vlink::MessageLoop {
   public:
    WorkerLoop() : MessageLoop(kPriorityType) {}

    size_t get_max_task_count() const override { return kMaxQueue; }
  };

  struct Client final {
    std::string origin;
    std::string token;
    bool authenticated{false};
    bool closing{false};
    bool stop_on_release{true};
    bool release_pending{false};
    std::shared_ptr<std::atomic<bool>> view_active{std::make_shared<std::atomic<bool>>(true)};
    std::chrono::steady_clock::time_point opened{std::chrono::steady_clock::now()};
    std::chrono::steady_clock::time_point last_message{std::chrono::steady_clock::now()};
    std::chrono::steady_clock::time_point request_window{std::chrono::steady_clock::now()};
    std::chrono::steady_clock::time_point write_started;
    unsigned requests{0};
    unsigned acknowledgements{0};
    unsigned view_requests{0};
    unsigned publish_requests{0};
    nlohmann::json pending_status;
    std::deque<PendingView> pending_views;
    size_t pending_view_bytes{0};
    std::optional<ViewDelivery> view_delivery;
    std::map<std::string, Subscription> subscriptions;
    std::array<std::optional<Media>, kMediaWindow> media{};
    std::deque<PendingMedia> pending_media;
    MediaOrder media_order;
    uint64_t next_media_id{0};
    uint64_t next_subscription_version{0};
    unsigned view_pending{0};
    bool video_pending{false};
    bool video_turn{true};
    unsigned view_burst{0};
    unsigned signal_burst{0};
    std::string last_video;
    std::string channel;
    websocketpp::connection_hdl primary;
    std::string channel_key;
    std::array<websocketpp::connection_hdl, 2> channels{};
  };

  enum class VideoPoll : uint8_t {
    kStarted,
    kIdle,
    kBlocked,
  };

  struct Grant final {
    std::string origin;
    std::chrono::steady_clock::time_point created{std::chrono::steady_clock::now()};
  };

  struct PairResult final {
    std::string code;
    std::string fingerprint;
    nlohmann::json response;
    std::chrono::steady_clock::time_point expiry;
  };

  struct Operation final {
    std::string fingerprint;
    nlohmann::json result;
    std::chrono::steady_clock::time_point completed;
    size_t budget_bytes{0};
  };

  struct Preparation final {
    std::string path;
    std::string job;
    RecordingStorageCache::Status status;
    std::shared_ptr<std::atomic<bool>> cancelled{std::make_shared<std::atomic<bool>>(false)};
    std::chrono::steady_clock::time_point touched{std::chrono::steady_clock::now()};
  };

  bool bootstrap_allowed(const std::string& origin) const;

  bool paired(const std::string& origin) const;

  bool has_authenticated_client() const;

  size_t authenticated_client_count() const;

  bool is_controller(websocketpp::connection_hdl handle) const;

  void ensure_controller();

  void notify_client_roles();

  void handle_take_control(websocketpp::connection_hdl handle, const std::string& id);

  bool authorize(const std::string& origin, const std::string& token, RequestFailure& failure) const;

  nlohmann::json health() const;

  static void cors(const websocketpp::server<websocketpp::config::asio>::connection_ptr& connection,
                   const std::string& origin);

  static void respond(const websocketpp::server<websocketpp::config::asio>::connection_ptr& connection, int status,
                      const nlohmann::json& value, bool deferred = false);

  static std::string bearer(const websocketpp::server<websocketpp::config::asio>::connection_ptr& connection);

  nlohmann::json preparation_status(const std::string& id, Preparation& preparation);

  void cancel_unowned_preparations();

  void cancel_preparations(const std::string& token);

  void prune_preparations();

  void prepare_recording(const websocketpp::server<websocketpp::config::asio>::connection_ptr& connection,
                         const HttpTarget& target, const std::string& token);

  void on_http(websocketpp::connection_hdl handle);

  bool pair(const std::string& origin, const nlohmann::json& request, nlohmann::json& response,
            RequestFailure& failure);

  bool validate_upgrade(websocketpp::connection_hdl handle);

  void send(websocketpp::connection_hdl handle, const nlohmann::json& value, std::string body = {},
            bool media_priority = false);

  void send_delivery(websocketpp::connection_hdl handle,
                     const websocketpp::server<websocketpp::config::asio>::message_ptr& message,
                     websocketpp::lib::error_code& error);

  void flush_output();

  void handle_send_error(websocketpp::connection_hdl handle, const websocketpp::lib::error_code& error,
                         const std::string& reason);

  void queue_view(websocketpp::connection_hdl handle, const nlohmann::json& response, std::string body,
                  bool media_priority);

  void poll_views();

  void close(websocketpp::connection_hdl handle, const std::string& reason);

  void broadcast(const nlohmann::json& value);

  void send_request_error(websocketpp::connection_hdl handle, const std::string& id, const RequestFailure& failure);

  void on_message(websocketpp::connection_hdl handle,
                  const websocketpp::server<websocketpp::config::asio>::message_ptr& message);

  void finish_release_client(websocketpp::connection_hdl handle);

  void release_client(websocketpp::connection_hdl handle);

  void reset_subscriptions();

  bool reserve_network(size_t bytes);

  std::shared_ptr<const std::string> own_payload(std::string payload);

  std::shared_ptr<const std::string> own_payload(std::shared_ptr<const std::string> payload);

  static bool media_writing(const Client& client, size_t channel);

  static bool media_full(const Client& client, size_t channel);

  void release_media(Client& client);

  size_t media_channel(const Client& client, size_t requested, websocketpp::connection_hdl& target);

  bool media_ready(websocketpp::connection_hdl target, const Client& client, size_t channel,
                   websocketpp::server<websocketpp::config::asio>::connection_ptr& connection, RequestFailure& failure,
                   size_t kind_channel);

  bool send_media(websocketpp::connection_hdl handle, nlohmann::json metadata, const std::string& payload,
                  RequestFailure& failure, size_t requested_channel);

  bool attach_channel(websocketpp::connection_hdl handle, const nlohmann::json& request, const std::string& channel,
                      RequestFailure& failure);

  void release_channel(websocketpp::connection_hdl handle, Client& channel);

  VideoPoll poll_video(websocketpp::connection_hdl handle, Client& client);

  bool acknowledge(websocketpp::connection_hdl handle, const nlohmann::json& request, RequestFailure& failure);

  bool subscribe_video(websocketpp::connection_hdl handle, const nlohmann::json& request,
                       const nlohmann::json& identity, const std::string& subscription, RequestFailure& failure);

  static bool requested_compression(const nlohmann::json& request, bool supported, bool& lz4, RequestFailure& failure);

  bool request_view(websocketpp::connection_hdl handle, const std::string& id, const std::string& type,
                    const nlohmann::json& request, RequestFailure& failure);

  void pointcloud_view(websocketpp::connection_hdl handle, const ReceivedFrame& frame, size_t points,
                       const nlohmann::json& identity, nlohmann::json& response,
                       const std::shared_ptr<std::atomic<bool>>& active, std::optional<PointCloudLayout> compression,
                       uint64_t order);

  void send_view_error(websocketpp::connection_hdl handle, const nlohmann::json& identity, const std::string& code,
                       const std::string& detail);

  void post_view_result(websocketpp::connection_hdl handle, nlohmann::json response, bool media_priority = false);

  void post_view_error(websocketpp::connection_hdl handle, nlohmann::json identity, std::string code,
                       std::string detail);

  void post_media(websocketpp::connection_hdl handle, nlohmann::json identity,
                  std::shared_ptr<const std::string> payload, uint64_t order);

  void send_pending_media(websocketpp::connection_hdl handle, Client& client);

  void poll_media();

  bool start_operation(websocketpp::connection_hdl handle, const std::string& origin, const std::string& id,
                       const std::string& type, const nlohmann::json& request, RequestFailure& failure);

  void request_publish(websocketpp::connection_hdl handle, const std::string& type, const nlohmann::json& request,
                       const std::string_view* frame_payload, std::shared_ptr<const void> frame_owner);

  void advertise_channel(websocketpp::connection_hdl handle, const PublishCommand& command);

  void unadvertise_channel(websocketpp::connection_hdl handle, const PublishCommand& command);

  void publish_channel(websocketpp::connection_hdl handle, PublishCommand command);

  void request_service(websocketpp::connection_hdl handle, PublishCommand command);

  void reset_publishing();

  void schedule_publish_reset();

  void sync_publications();

  template <class Callback>
  bool enqueue(Callback&& work, bool reserved = false, bool ordered = false) {
    if (worker_stop_) {
      return false;
    }

    size_t pending = worker_tasks_.load();

    do {
      if (pending >= kMaxQueue - (reserved ? 0 : 1)) {
        return false;
      }
    } while (!worker_tasks_.compare_exchange_weak(pending, pending + 1));

    auto callback = [this, work = std::forward<Callback>(work)]() mutable {
      worker_tasks_.fetch_sub(1);

      if (!worker_stop_) {
        work();
      }

      if (worker_stop_ && !worker_.quit(force_shutdown_.load())) {
        VLINK_LOG_E("Cannot stop the SDK message loop");
      }
    };
    const bool accepted = worker_.post_task_with_priority(
        std::move(callback),
        reserved && !ordered ? vlink::MessageLoop::kHighestPriority : vlink::MessageLoop::kNormalPriority);

    if (!accepted) {
      worker_tasks_.fetch_sub(1);
    }

    return accepted;
  }

  void stop_worker();

  void shutdown(bool force = true);

  void update_status(nlohmann::json status, bool binding_changed = false);

  void regenerate_pair();

  void start_terminal();

  void read_terminal();

  void prune_results();

  void tick();

  std::string pair_code_;

  Application& application_;

  asio::io_context io_;
  websocketpp::server<websocketpp::config::asio> server_;
  vlink::MessageLoop timer_loop_;
  vlink::Timer timer_;
  std::atomic<bool> tick_pending_{false};
  std::atomic<bool> publish_reset_queued_{false};
  asio::posix::stream_descriptor terminal_;
  asio::streambuf terminal_input_{4096};

  std::map<websocketpp::connection_hdl, Client, std::owner_less<websocketpp::connection_hdl>> clients_;
  websocketpp::connection_hdl controller_;
  std::map<websocketpp::connection_hdl, std::chrono::steady_clock::time_point,
           std::owner_less<websocketpp::connection_hdl>>
      connections_;

  std::map<std::string, Grant> grants_;
  std::map<std::string, PairResult> pair_results_;
  std::map<std::string, Operation> operations_;
  std::map<std::string, Preparation> preparations_;

  bool pair_announced_{false};
  bool operation_busy_{false};
  bool poll_pending_{false};
  bool publish_reset_pending_{false};
  bool publish_closing_{false};
  size_t publish_tasks_{0};
  uint64_t video_poll_epoch_{1};
  std::shared_ptr<std::atomic<bool>> output_active_{std::make_shared<std::atomic<bool>>(true)};

  size_t operation_bytes_{0};

  unsigned pair_attempts_{0};
  std::chrono::steady_clock::time_point pair_expiry_;
  std::chrono::steady_clock::time_point pair_attempt_window_{std::chrono::steady_clock::now()};
  std::chrono::steady_clock::time_point last_ping_{std::chrono::steady_clock::now()};
  std::chrono::steady_clock::time_point last_status_poll_;

  std::atomic<bool> stopping_{false};
  std::atomic<bool> force_shutdown_{true};
  bool cleanup_failed_{false};

  std::atomic<size_t> worker_tasks_{0};
  std::atomic<bool> worker_stop_{false};
  WorkerLoop worker_;
  PointCloudProcessor pointclouds_;

  RecordingStorageCache recording_cache_;
  std::unique_ptr<PlaybackRuntime> runtime_;

  PublishRuntime publish_runtime_;
  PublishRegistry publish_channels_;
  uint64_t publish_epoch_{0};
  uint64_t publish_synced_revision_{0};
  size_t publish_calls_{0};

  std::shared_ptr<std::atomic<size_t>> network_bytes_{std::make_shared<std::atomic<size_t>>(0)};
  std::vector<std::string> retired_tokens_;
  std::vector<Media> retired_media_;
  std::vector<ViewDelivery> retired_views_;
};

}  // namespace vlink::viz
