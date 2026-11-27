/*
 * Copyright (C) 2026 VLink Viz. All rights reserved.
 *
 * VLink Viz Proxy
 *
 */

#include "recording_storage_cache.h"

#include <fcntl.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <sys/sysmacros.h>
#include <unistd.h>
#include <vlink/base/condition_variable.h>
#include <vlink/base/helpers.h>
#include <vlink/base/logger.h>
#include <vlink/base/macros.h>
#include <vlink/base/utils.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <deque>
#include <fstream>
#include <iomanip>
#include <limits>
#include <map>
#include <mutex>
#include <ranges>
#include <set>
#include <sstream>
#include <stdexcept>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

namespace vlink::viz {

struct StorageFd final {
  int value{-1};

  explicit StorageFd(int fd = -1) : value(fd) {}

  ~StorageFd() {
    if (value >= 0) {
      ::close(value);
    }
  }

  StorageFd(const StorageFd&) = delete;
  StorageFd& operator=(const StorageFd&) = delete;
};

struct StorageRoot final {
  StorageFd directory;
  StorageFd lock;
  std::filesystem::path path;

  StorageRoot(int dir, int file, std::filesystem::path name) : directory(dir), lock(file), path(std::move(name)) {}
};

struct StorageIdentity final {
  uint64_t size{0};
  uint64_t device{0};
  uint64_t inode{0};
  int64_t modified{0};
  int64_t modified_ns{0};
  int64_t changed{0};
  int64_t changed_ns{0};

  nlohmann::json json() const {
    return {
        {"size", size},
        {"device", device},
        {"inode", inode},
        {"modified", modified},
        {"modified_ns", modified_ns},
        {"changed", changed},
        {"changed_ns", changed_ns},
    };
  }

  bool operator==(const StorageIdentity& other) const {
    return size == other.size && device == other.device && inode == other.inode && modified == other.modified &&
           modified_ns == other.modified_ns && changed == other.changed && changed_ns == other.changed_ns;
  }

  bool operator!=(const StorageIdentity& other) const { return !(*this == other); }

  RecordingFiles::Identity basic() const {
    return {
        .size = size,
        .modified_seconds = modified,
        .modified_nanoseconds = modified_ns,
        .device = device,
        .inode = inode,
    };
  }
};

static StorageIdentity storage_identity(const struct stat& value) {
  if (!S_ISREG(value.st_mode) || value.st_size < 0) {
    throw std::runtime_error("Recording cache requires regular files");
  }

  return {
      .size = static_cast<uint64_t>(value.st_size),
      .device = static_cast<uint64_t>(value.st_dev),
      .inode = static_cast<uint64_t>(value.st_ino),
      .modified = value.st_mtim.tv_sec,
      .modified_ns = value.st_mtim.tv_nsec,
      .changed = value.st_ctim.tv_sec,
      .changed_ns = value.st_ctim.tv_nsec,
  };
}

static StorageIdentity storage_identity(const std::filesystem::path& path) {
  struct stat value{};

  if (::lstat(path.c_str(), &value) != 0) {
    throw std::runtime_error("Recording file is unavailable");
  }

  return storage_identity(value);
}

static StorageIdentity storage_identity(int fd) {
  struct stat value{};

  if (::fstat(fd, &value) != 0) {
    throw std::runtime_error("Cannot inspect recording file descriptor");
  }

  return storage_identity(value);
}

static StorageIdentity storage_identity(const nlohmann::json& value) {
  return {
      .size = value.at("size").get<uint64_t>(),
      .device = value.at("device").get<uint64_t>(),
      .inode = value.at("inode").get<uint64_t>(),
      .modified = value.at("modified").get<int64_t>(),
      .modified_ns = value.at("modified_ns").get<int64_t>(),
      .changed = value.at("changed").get<int64_t>(),
      .changed_ns = value.at("changed_ns").get<int64_t>(),
  };
}

static bool storage_relative(const std::filesystem::path& value) {
  if (value.empty() || value.is_absolute()) {
    return false;
  }

  for (const auto& component : value) {
    if (component == "..") {
      return false;
    }
  }

  return value != ".";
}

static void storage_no_journal(const std::filesystem::path& file) {
  if (file.extension() != ".vdb") {
    return;
  }

  for (const auto* suffix : {"-wal", "-journal"}) {
    struct stat info{};
    const auto name = file.string() + suffix;

    if (::lstat(name.c_str(), &info) == 0 && (!S_ISREG(info.st_mode) || info.st_size != 0)) {
      throw std::runtime_error("Recording has an active database journal; close the recording before buffering");
    }
  }
}

static std::string storage_text(const std::filesystem::path& path, size_t maximum) {
  StorageFd fd(::open(path.c_str(), O_RDONLY | O_CLOEXEC | O_NOFOLLOW));

  if (fd.value < 0) {
    throw std::runtime_error("Cannot open recording cache metadata");
  }

  const auto identity = storage_identity(fd.value);

  if (identity.size > maximum) {
    throw std::runtime_error("Recording cache metadata exceeds its limit");
  }

  std::string result;
  result.resize(static_cast<size_t>(identity.size));
  size_t offset = 0;

  while (offset < result.size()) {
    const auto count = ::read(fd.value, result.data() + offset, result.size() - offset);

    if (count < 0 && errno == EINTR) {
      continue;
    }

    if (count <= 0) {
      throw std::runtime_error("Recording cache metadata is incomplete");
    }

    offset += static_cast<size_t>(count);
  }

  if (storage_identity(fd.value) != identity) {
    throw std::runtime_error("Recording metadata changed");
  }

  return result;
}

static std::string storage_key(const std::string& text) {
  uint64_t first = 14695981039346656037ULL;
  uint64_t second = 7809847782465536322ULL;

  for (const unsigned char byte : text) {
    first = (first ^ byte) * 1099511628211ULL;
    second = (second ^ byte) * 14029467366897019727ULL;
  }

  std::ostringstream result;
  result << std::hex << std::setfill('0') << std::setw(16) << first << std::setw(16) << second;

  return result.str();
}

static std::string storage_id() {
  static std::atomic<uint64_t> count{0};
  const auto time = std::chrono::steady_clock::now().time_since_epoch().count();

  return storage_key(vlink::Utils::get_pid_str() + ":" + std::to_string(time) + ":" + std::to_string(++count));
}

struct StorageSource final {
  std::filesystem::path primary;
  std::vector<std::filesystem::path> paths;
  std::vector<std::filesystem::path> relative;
  std::vector<StorageIdentity> identities;
  uint64_t total{0};
  nlohmann::json signature;
  std::string key;
};

static StorageSource storage_source(const RecordingFiles& files) {
  if (files.parts.empty() || files.parts.size() > 4097 || files.parts.size() != files.identities.size()) {
    throw std::runtime_error("Recording file identities are incomplete");
  }

  StorageSource result;
  result.primary = std::filesystem::absolute(files.path).lexically_normal();
  const auto base = result.primary.parent_path();
  bool primary_found = false;
  nlohmann::json entries = nlohmann::json::array();
  std::map<std::filesystem::path, bool> unique;

  for (size_t i = 0; i < files.parts.size(); ++i) {
    const auto file = std::filesystem::absolute(files.parts[i]).lexically_normal();
    const auto relative = file.lexically_relative(base);

    if (!storage_relative(relative) || !unique.emplace(file, true).second || std::filesystem::canonical(file) != file) {
      throw std::runtime_error("Recording layout cannot be buffered without changing its part references");
    }

    const auto identity = storage_identity(file);

    if (identity.basic() != files.identities[i]) {
      throw std::runtime_error("Recording source changed before buffering");
    }

    storage_no_journal(file);

    if (identity.size > std::numeric_limits<uint64_t>::max() - result.total) {
      throw std::runtime_error("Recording is too large");
    }

    result.total += identity.size;
    result.paths.push_back(file);
    result.relative.push_back(relative);
    result.identities.push_back(identity);
    entries.push_back(
        {{"path", file.string()}, {"relative", relative.generic_string()}, {"identity", identity.json()}});
    primary_found = primary_found || file == result.primary;
  }

  if (!primary_found) {
    throw std::runtime_error("Recording primary file is missing from its parts");
  }

  if (result.primary.extension() == ".vdbx" || result.primary.extension() == ".vcapx") {
    const auto manifest = nlohmann::json::parse(storage_text(result.primary, 8 * 1024 * 1024));

    if (!manifest.contains("VLinkFiles") || !manifest["VLinkFiles"].is_array()) {
      throw std::runtime_error("Invalid recording manifest");
    }

    for (const auto& name : manifest["VLinkFiles"]) {
      if (!name.is_string() || !storage_relative(std::filesystem::path(name.get<std::string>()))) {
        throw std::runtime_error("Recording manifest uses unsupported parent or absolute references");
      }
    }
  }

  result.signature = {{"primary", result.primary.string()}, {"parts", std::move(entries)}};
  const auto serialized = result.signature.dump();

  if (serialized.size() > 4 * 1024 * 1024) {
    throw std::runtime_error("Recording source metadata exceeds cache limits");
  }

  result.key = storage_key(serialized);

  return result;
}

static bool storage_source_matches(const StorageSource& source) {
  try {
    for (size_t i = 0; i < source.paths.size(); ++i) {
      if (storage_identity(source.paths[i]) != source.identities[i]) {
        return false;
      }

      storage_no_journal(source.paths[i]);
    }

    return true;
  } catch (...) {
    return false;
  }
}

static int storage_rotational(uint64_t device) {
  std::error_code error;
  auto current = std::filesystem::canonical(
      std::filesystem::path("/sys/dev/block") / (std::to_string(major(device)) + ":" + std::to_string(minor(device))),
      error);
  if (error) {
    return -1;
  }

  for (size_t depth = 0; depth < 12 && !current.empty(); ++depth) {
    std::ifstream input(current / "queue/rotational");
    int value = -1;

    if (input >> value) {
      return value == 0 || value == 1 ? value : -1;
    }

    const auto parent = current.parent_path();

    if (parent == current) {
      break;
    }

    current = parent;
  }

  return -1;
}

static std::filesystem::path storage_default_root() {
  const auto xdg = vlink::Utils::get_env("XDG_CACHE_HOME");

  if (std::filesystem::path(xdg).is_absolute()) {
    return std::filesystem::path(xdg) / "vlink-viz-proxy/recordings";
  }

  const auto home = vlink::Utils::get_env("HOME");

  if (std::filesystem::path(home).is_absolute()) {
    return std::filesystem::path(home) / ".cache/vlink-viz-proxy/recordings";
  }

  return {};
}

struct RecordingStorageCache::Lease::Guard final {
  RecordingFiles files;
  StorageSource source;
  std::vector<StorageIdentity> cached;
  std::filesystem::path folder;
  std::shared_ptr<StorageRoot> root;
  uint64_t touched{0};
  size_t metadata_bytes{0};

  bool matches() const { return storage_source_matches(source) && cached_matches(); }

  bool cached_matches() const {
    if (files.parts.size() != cached.size()) {
      return false;
    }

    try {
      for (size_t i = 0; i < files.parts.size(); ++i) {
        if (storage_identity(files.parts[i]) != cached[i]) {
          return false;
        }
      }

      return true;
    } catch (...) {
      return false;
    }
  }
};

struct StorageCopyGuard final {
  const std::filesystem::path& temporary;
  const std::filesystem::path& destination;
  bool owned{false};
  bool published{false};
  bool committed{false};

  ~StorageCopyGuard() {
    if (owned && !committed) {
      std::error_code ignored;
      std::filesystem::remove_all(published ? destination : temporary, ignored);
    }
  }
};

struct RecordingStorageCache::Impl final {
  struct Job final {
    RecordingStorageCache::Status status;
    StorageSource source;
    vlink::Function<void(const RecordingStorageCache::Status&)> callback;
    std::atomic<bool> cancelled{false};
    std::atomic<bool> callback_failed{false};
  };

  explicit Impl(Config value) : config(std::move(value)) {
    if (config.root.empty()) {
      config.root = storage_default_root();
    }

    if (!config.root.empty()) {
      config.root = std::filesystem::absolute(config.root).lexically_normal();
    }
  }

  ~Impl() {
    {
      std::scoped_lock lock(mutex);
      stopping = true;

      for (const auto& entry : jobs) {
        entry.second->cancelled = true;
      }
    }

    changed.notify_all();

    if (worker.joinable()) {
      worker.join();
    }
  }

  bool initialize() {
    std::scoped_lock init_lock(initialization);

    if (initialized) {
      return static_cast<bool>(owner);
    }

    initialized = true;

    const auto fail = [this](const std::string& detail) {
      initialization_error = detail;
      owner.reset();

      return false;
    };

    try {
      if (config.root.empty() || config.budget_bytes == 0) {
        return fail("Recording cache is disabled");
      }

      const bool created = std::filesystem::create_directories(config.root);
      const int directory = ::open(config.root.c_str(), O_RDONLY | O_CLOEXEC | O_DIRECTORY | O_NOFOLLOW);

      if (directory < 0) {
        return fail("Cannot open recording cache directory");
      }

      StorageFd directory_guard(directory);
      struct stat info{};

      if (::fstat(directory, &info) != 0 || info.st_uid != ::geteuid() ||
          (created ? ::fchmod(directory, 0700) != 0 : (info.st_mode & 0777U) != 0700U)) {
        return fail("Recording cache directory is not privately owned");
      }

      if (!created && !std::filesystem::is_empty(config.root)) {
        struct stat marker{};

        if (::fstatat(directory, ".lock", &marker, AT_SYMLINK_NOFOLLOW) != 0 || !S_ISREG(marker.st_mode) ||
            marker.st_uid != ::geteuid() || (marker.st_mode & 0777U) != 0600U) {
          return fail("Existing directory is not a dedicated recording cache");
        }
      }

      const int fd = ::openat(directory, ".lock", O_CREAT | O_RDWR | O_CLOEXEC | O_NOFOLLOW, 0600);

      if (fd < 0) {
        return fail("Cannot lock recording cache directory");
      }

      StorageFd lock_guard(fd);

      if (::flock(fd, LOCK_EX | LOCK_NB) != 0) {
        return fail("Recording cache is in use by another process");
      }

      owner = std::make_shared<StorageRoot>(directory, fd, config.root);
      directory_guard.value = -1;
      lock_guard.value = -1;
      load_entries();

      return true;
    } catch (const std::exception& failure) {
      return fail(failure.what());
    }
  }

  void load_entries() {
    size_t metadata_bytes = 0;
    uint64_t restored_bytes = 0;
    const auto load_entry = [&](const std::filesystem::directory_entry& item, const std::string& name) {
      if (entries.size() + retired.size() >= 256) {
        return false;
      }

      const auto text = storage_text(item.path() / "meta.json", 8 * 1024 * 1024);

      if (text.size() > (16 * 1024 * 1024) - metadata_bytes) {
        return false;
      }

      const auto meta = nlohmann::json::parse(text);

      if (meta.value("version", 0) != 1 || !meta.at("source").is_object()) {
        return false;
      }

      const auto key = storage_key(meta.at("source").dump());

      if (!name.starts_with(key + "-")) {
        return false;
      }

      auto entry = std::make_shared<RecordingStorageCache::Lease::Guard>();
      entry->folder = item.path();
      entry->root = owner;
      entry->source.signature = meta.at("source");
      entry->source.primary = meta.at("source").at("primary").get<std::string>();
      entry->source.key = key;
      entry->files.root = item.path() / "files";
      entry->files.path = entry->files.root / entry->source.primary.filename();
      const auto& parts = meta.at("source").at("parts");

      if (!parts.is_array() || parts.empty() || parts.size() > 4097 || meta.at("cached").size() != parts.size()) {
        return false;
      }

      for (size_t i = 0; i < parts.size(); ++i) {
        const std::filesystem::path relative(parts[i].at("relative").get<std::string>());

        if (!storage_relative(relative)) {
          return false;
        }

        const auto source_identity = storage_identity(parts[i].at("identity"));

        if (source_identity.size > std::numeric_limits<uint64_t>::max() - entry->source.total) {
          return false;
        }

        entry->source.total += source_identity.size;
        entry->source.paths.emplace_back(parts[i].at("path").get<std::string>());
        entry->source.relative.push_back(relative);
        entry->source.identities.push_back(source_identity);
        entry->files.parts.push_back(entry->files.root / relative);
        const auto cached_identity = storage_identity(meta.at("cached")[i]);

        if (cached_identity.size != source_identity.size) {
          return false;
        }

        entry->cached.push_back(cached_identity);
        entry->files.identities.push_back(cached_identity.basic());
      }

      if VUNLIKELY (!entry->cached_matches()) {
        return false;
      }

      if (entry->source.total > config.budget_bytes - restored_bytes) {
        return false;
      }

      restored_bytes += entry->source.total;
      metadata_bytes += text.size();
      entry->touched = ++clock;
      entry->metadata_bytes = text.size();

      if (entries.contains(key)) {
        retired.push_back(entries[key]);
      }

      entries[key] = std::move(entry);

      return true;
    };

    for (const auto& item : std::filesystem::directory_iterator(config.root)) {
      const auto name = item.path().filename().string();

      if (item.is_symlink() || !item.is_directory()) {
        continue;
      }

      const auto hex = [](unsigned char c) { return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f'); };

      if (name.size() == 41 && vlink::Helpers::has_startwith(name, ".partial-") &&
          std::all_of(name.begin() + 9, name.end(), hex)) {
        std::error_code ignored;
        std::filesystem::remove_all(item.path(), ignored);
        continue;
      }

      const auto managed = name.size() == 65 && name[32] == '-' && std::all_of(name.begin(), name.begin() + 32, hex) &&
                           std::all_of(name.begin() + 33, name.end(), hex);
      if (!managed) {
        continue;
      }

      bool loaded{false};

      try {
        loaded = load_entry(item, name);
      } catch (...) {
        loaded = false;
      }

      if (!loaded) {
        std::error_code ignored;
        std::filesystem::remove_all(item.path(), ignored);
      }
    }
  }

  bool should_cache(const RecordingFiles& files) const {
    if (config.budget_bytes == 0 || config.root.empty()) {
      return false;
    }

    auto target = config.root;
    struct stat cache{};

    while (::stat(target.c_str(), &cache) != 0) {
      const auto parent = target.parent_path();

      if (parent.empty() || parent == target) {
        return false;
      }

      target = parent;
    }

    if (storage_rotational(cache.st_dev) != 0) {
      return false;
    }

    for (const auto& path : files.parts) {
      struct stat source{};

      if (::stat(path.c_str(), &source) == 0 && source.st_dev != cache.st_dev &&
          storage_rotational(source.st_dev) == 1) {
        return true;
      }
    }

    return false;
  }

  std::shared_ptr<RecordingStorageCache::Lease::Guard> ready(const StorageSource& source) {
    if (!initialize()) {
      return {};
    }

    std::shared_ptr<RecordingStorageCache::Lease::Guard> entry;

    {
      std::scoped_lock lock(mutex);
      const auto found = entries.find(source.key);

      if (found == entries.end() || found->second->source.signature != source.signature) {
        return {};
      }

      entry = found->second;
    }

    const bool matches = entry->matches();
    std::scoped_lock lock(mutex);
    const auto found = entries.find(source.key);

    if (found == entries.end() || found->second != entry) {
      return {};
    }

    if (!matches) {
      retired.push_back(entry);
      entries.erase(found);

      return {};
    }

    entry->touched = ++clock;

    return entry;
  }

  static void notify(const std::shared_ptr<Job>& job, const RecordingStorageCache::Status& status) {
    if (!job->callback || job->callback_failed.load()) {
      return;
    }

    try {
      job->callback(status);
    } catch (const std::exception& error) {
      job->callback_failed.store(true);
      VLINK_LOG_W("Recording cache progress observer failed: ", error.what());
    } catch (...) {
      job->callback_failed.store(true);
      VLINK_LOG_W("Recording cache progress observer failed");
    }
  }

  void update(const std::shared_ptr<Job>& job, const std::string& state, const std::string& error = {}) {
    RecordingStorageCache::Status snapshot;
    {
      std::scoped_lock lock(mutex);
      job->status.status = state;
      job->status.error = error;
      snapshot = job->status;

      if (state == "failed" || state == "cancelled") {
        job->source = {};
      }
    }

    notify(job, snapshot);
  }

  RecordingStorageCache::Status remember_locked(const std::shared_ptr<Job>& job) {
    while (jobs.size() >= 128) {
      auto old = std::ranges::find_if(order, [&](const auto& id) {
        const auto& state = jobs.at(id)->status.status;

        return state != "queued" && state != "copying";
      });

      if (old == order.end()) {
        break;
      }

      jobs.erase(*old);
      order.erase(old);
    }

    if (job->status.status != "queued" && job->status.status != "copying") {
      job->source = {};
    }

    if (jobs.emplace(job->status.id, job).second) {
      order.push_back(job->status.id);
    }

    return job->status;
  }

  RecordingStorageCache::Status remember(const std::shared_ptr<Job>& job) {
    std::scoped_lock lock(mutex);

    return remember_locked(job);
  }

  RecordingStorageCache::Status begin(const RecordingFiles& files,
                                      vlink::Function<void(const RecordingStorageCache::Status&)> callback,
                                      bool force) {
    auto job = std::make_shared<Job>();
    job->status.id = storage_id();
    job->callback = std::move(callback);

    const auto fail = [this, &job](const std::string& detail) {
      std::scoped_lock lock(mutex);
      queue.erase(std::ranges::remove(queue, job).begin(), queue.end());
      job->status.status = "failed";
      job->status.error = detail;

      return remember_locked(job);
    };

    try {
      if (config.budget_bytes == 0 || (!force && !should_cache(files))) {
        for (const auto& identity : files.identities) {
          if (identity.size > std::numeric_limits<uint64_t>::max() - job->status.total) {
            return fail("Recording is too large");
          }

          job->status.total += identity.size;
        }

        job->status.status = "not_needed";

        return remember(job);
      }

      job->source = storage_source(files);
      job->status.total = job->source.total;

      if (!initialize()) {
        return fail(initialization_error);
      }

      if (storage_relative(job->source.primary.lexically_relative(config.root))) {
        return fail("Source is already inside the cache directory");
      }

      if (auto cached = ready(job->source)) {
        job->status.status = "ready";
        job->status.bytes = job->status.total;
        job->status.cache_hit = true;
        job->status.cached_path = cached->files.path;

        return remember(job);
      }

      if (job->source.total > config.budget_bytes) {
        return fail("Recording exceeds the cache byte budget");
      }

      RecordingStorageCache::Status result;
      {
        std::scoped_lock lock(mutex);

        for (const auto& existing : jobs) {
          if ((existing.second->status.status == "queued" || existing.second->status.status == "copying") &&
              !existing.second->cancelled && existing.second->source.signature == job->source.signature) {
            return existing.second->status;
          }
        }

        if (queue.size() >= 8) {
          job->status.status = "busy";
          job->status.error = "Recording cache queue is full";
        } else {
          job->status.status = "queued";
        }

        result = remember_locked(job);

        if (job->status.status == "queued") {
          queue.push_back(job);
        }

        if (!worker.joinable()) {
          worker = std::thread([this] { run(); });
        }
      }

      changed.notify_all();

      return result;
    } catch (const std::exception& failure) {
      return fail(failure.what());
    }
  }

  bool evict(uint64_t incoming, size_t incoming_metadata, const std::atomic<bool>& cancelled) {
    auto used = [&] {
      uint64_t total = 0;

      for (const auto& pair : entries) {
        total += pair.second->source.total;
      }

      for (const auto& entry : retired) {
        total += entry->source.total;
      }

      return total;
    };

    for (;;) {
      if (cancelled) {
        return false;
      }

      std::error_code error;
      const auto space = std::filesystem::space(config.root, error);
      std::filesystem::path remove;
      std::shared_ptr<RecordingStorageCache::Lease::Guard> victim;

      {
        std::scoped_lock lock(mutex);
        const auto total = used();
        size_t metadata = 0;

        for (const auto& pair : entries) {
          metadata += pair.second->metadata_bytes;
        }

        for (const auto& entry : retired) {
          metadata += entry->metadata_bytes;
        }

        const bool budget = total <= config.budget_bytes && incoming <= config.budget_bytes - total &&
                            entries.size() + retired.size() < 256 && metadata <= 16 * 1024 * 1024 &&
                            incoming_metadata <= (16 * 1024 * 1024) - metadata;
        const bool free =
            !error && incoming <= space.available && config.free_margin_bytes <= space.available - incoming;

        if (budget && free) {
          return true;
        }

        auto chosen = entries.end();

        for (auto item = entries.begin(); item != entries.end(); ++item) {
          if (item->second.use_count() == 1 &&
              (chosen == entries.end() || item->second->touched < chosen->second->touched)) {
            chosen = item;
          }
        }

        auto old = std::ranges::find_if(retired, [](const auto& entry) { return entry.use_count() == 1; });

        if (old != retired.end()) {
          victim = *old;
          remove = (*old)->folder;
          retired.erase(old);
        } else if (chosen != entries.end()) {
          victim = chosen->second;
          remove = chosen->second->folder;
          entries.erase(chosen);
        } else {
          return false;
        }
      }

      std::filesystem::remove_all(remove, error);

      if (error) {
        // Still charge files that could not be removed against the budget.
        std::scoped_lock lock(mutex);
        retired.push_back(std::move(victim));
        return false;
      }
    }
  }

  void check_space(uint64_t remaining) const {
    const auto available = std::filesystem::space(config.root).available;

    if (remaining > available || config.free_margin_bytes > available - remaining) {
      throw std::runtime_error("Insufficient free space for recording cache");
    }
  }

  bool copy(const std::shared_ptr<Job>& job) {
    if (job->cancelled) {
      return false;
    }

    const auto metadata_budget = job->source.signature.dump().size() + (job->source.paths.size() * 256) + 1024;

    if (metadata_budget > 8 * 1024 * 1024) {
      throw std::runtime_error("Recording metadata exceeds the cache metadata limit");
    }

    if (!evict(job->source.total, metadata_budget, job->cancelled)) {
      if (job->cancelled) {
        return false;
      }

      throw std::runtime_error("Cache budget or free space is unavailable; active recordings remain pinned");
    }

    const auto temporary = config.root / (".partial-" + job->status.id);
    const auto final = config.root / (job->source.key + "-" + job->status.id);
    StorageCopyGuard cleanup{.temporary = temporary, .destination = final};

    if (!std::filesystem::create_directory(temporary)) {
      throw std::runtime_error("Temporary recording cache already exists");
    }

    cleanup.owned = true;

    if (::chmod(temporary.c_str(), 0700) != 0) {
      throw std::runtime_error("Cannot protect temporary recording cache");
    }

    if (!storage_source_matches(job->source)) {
      throw std::runtime_error("Recording source changed before buffering");
    }

    const auto payload = temporary / "files";
    std::filesystem::create_directory(payload);
    ::chmod(payload.c_str(), 0700);
    auto entry = std::make_shared<RecordingStorageCache::Lease::Guard>();
    entry->source = job->source;
    entry->root = owner;
    entry->folder = final;
    entry->files.root = final / "files";
    entry->files.path = entry->files.root / job->source.primary.filename();
    std::vector<char> buffer(1024 * 1024);
    std::set<std::filesystem::path> directories{payload};
    auto last_progress = std::chrono::steady_clock::now();
    uint64_t copied = 0;

    for (size_t i = 0; i < job->source.paths.size(); ++i) {
      if (job->cancelled) {
        return false;
      }

      storage_no_journal(job->source.paths[i]);
      StorageFd input(::open(job->source.paths[i].c_str(), O_RDONLY | O_CLOEXEC | O_NOFOLLOW));

      if (input.value < 0 || storage_identity(input.value) != job->source.identities[i]) {
        throw std::runtime_error("Recording source changed before opening");
      }

      const auto target = payload / job->source.relative[i];
      std::filesystem::create_directories(target.parent_path());

      for (auto parent = target.parent_path(); parent != temporary; parent = parent.parent_path()) {
        directories.insert(parent);
      }

      StorageFd output(::open(target.c_str(), O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC | O_NOFOLLOW, 0600));

      if (output.value < 0) {
        throw std::runtime_error("Cannot create cached recording file");
      }

      uint64_t remaining = job->source.identities[i].size;
      bool use_copy_file_range = true;
      static constexpr uint64_t kCopyExtent = 16ULL * 1024ULL * 1024ULL;
      uint64_t checked_budget = 0;

      while (remaining) {
        if (job->cancelled) {
          return false;
        }

        if (checked_budget == 0) {
          check_space(job->source.total - copied);
          checked_budget = kCopyExtent;
        }

        uint64_t step_copied = 0;
        if (use_copy_file_range) {
          const auto chunk = static_cast<size_t>(std::min<uint64_t>(kCopyExtent, remaining));
          const ssize_t n = ::copy_file_range(input.value, nullptr, output.value, nullptr, chunk, 0);
          if (n < 0) {
            if (errno == EINTR) {
              continue;
            }
            if (errno == EXDEV || errno == ENOSYS || errno == EINVAL || errno == EOPNOTSUPP) {
              use_copy_file_range = false;
            } else {
              throw std::runtime_error("Cannot write recording cache; disk may be full");
            }
          } else if (n == 0) {
            throw std::runtime_error("Recording source was truncated while buffering");
          } else {
            step_copied = static_cast<uint64_t>(n);
          }
        }

        if (!use_copy_file_range) {
          const auto count =
              ::read(input.value, buffer.data(), static_cast<size_t>(std::min<uint64_t>(buffer.size(), remaining)));
          if (count < 0 && errno == EINTR) {
            continue;
          }

          if VUNLIKELY (count <= 0) {
            throw std::runtime_error("Recording source was truncated while buffering");
          }

          size_t offset = 0;

          while (std::cmp_less(offset, count)) {
            const auto written = ::write(output.value, buffer.data() + offset, static_cast<size_t>(count) - offset);

            if (written < 0 && errno == EINTR) {
              continue;
            }

            if VUNLIKELY (written <= 0) {
              throw std::runtime_error("Cannot write recording cache; disk may be full");
            }

            offset += static_cast<size_t>(written);
          }
          step_copied = static_cast<uint64_t>(count);
        }

        copied += step_copied;
        remaining -= step_copied;
        checked_budget = checked_budget > step_copied ? checked_budget - step_copied : 0;

        const auto now = std::chrono::steady_clock::now();
        if (now - last_progress >= std::chrono::milliseconds(100) || remaining == 0) {
          RecordingStorageCache::Status state;
          {
            std::scoped_lock lock(mutex);
            job->status.bytes = copied;
            state = job->status;
          }

          notify(job, state);
          last_progress = now;
        }
      }

      if (::fsync(output.value) != 0) {
        throw std::runtime_error("Cannot synchronize recording cache file");
      }

      if (storage_identity(input.value) != job->source.identities[i] ||
          storage_identity(job->source.paths[i]) != job->source.identities[i]) {
        throw std::runtime_error("Recording source changed during copying");
      }

      const auto cached = storage_identity(output.value);
      entry->cached.push_back(cached);
      entry->files.parts.push_back(entry->files.root / job->source.relative[i]);
      entry->files.identities.push_back(cached.basic());
    }

    if (job->cancelled) {
      return false;
    }

    if (!storage_source_matches(job->source)) {
      throw std::runtime_error("Recording source changed before cache publication");
    }

    for (const auto& directory_path : std::views::reverse(directories)) {
      StorageFd directory(::open(directory_path.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW));

      if (directory.value < 0 || ::fsync(directory.value) != 0) {
        throw std::runtime_error("Cannot synchronize recording payload directory");
      }
    }

    nlohmann::json identities = nlohmann::json::array();

    for (const auto& identity : entry->cached) {
      identities.push_back(identity.json());
    }

    const auto text = nlohmann::json{{"version", 1}, {"source", job->source.signature}, {"cached", identities}}.dump();

    if VUNLIKELY (text.size() > 8 * 1024 * 1024) {
      throw std::runtime_error("Recording cache metadata exceeds its limit");
    }

    entry->metadata_bytes = text.size();
    StorageFd meta(
        ::open((temporary / "meta.json").c_str(), O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC | O_NOFOLLOW, 0600));
    if (meta.value < 0) {
      throw std::runtime_error("Cannot create recording cache metadata");
    }

    size_t offset = 0;

    while (offset < text.size()) {
      const auto count = ::write(meta.value, text.data() + offset, text.size() - offset);

      if (count < 0 && errno == EINTR) {
        continue;
      }

      if (count <= 0) {
        throw std::runtime_error("Cannot write recording cache metadata");
      }

      offset += static_cast<size_t>(count);
    }

    if (::fsync(meta.value) != 0) {
      throw std::runtime_error("Cannot synchronize recording cache metadata");
    }

    StorageFd directory(::open(temporary.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW));

    if (directory.value < 0 || ::fsync(directory.value) != 0) {
      throw std::runtime_error("Cannot synchronize cache directory");
    }

    std::filesystem::rename(temporary, final);
    cleanup.published = true;

    if (::fsync(owner->directory.value) != 0) {
      throw std::runtime_error("Cannot synchronize published recording cache");
    }

    if (job->cancelled) {
      return false;
    }

    if (!entry->matches()) {
      throw std::runtime_error("Recording changed before cache was ready");
    }

    RecordingStorageCache::Status result;
    {
      std::scoped_lock lock(mutex);

      if (job->cancelled) {
        return false;
      }

      if (entries.contains(job->source.key)) {
        retired.push_back(entries[job->source.key]);
      }

      result = job->status;
      result.cached_path = entry->files.path;
      result.status = "ready";
      auto stored = result;
      entry->touched = ++clock;
      entries[job->source.key] = entry;
      job->status = std::move(stored);
      job->source = {};
      cleanup.committed = true;
    }

    notify(job, result);

    return true;
  }

  void run() {
    vlink::Utils::set_thread_name("viz-cache");

    for (;;) {
      std::shared_ptr<Job> job;
      {
        std::unique_lock lock(mutex);
        changed.wait(lock, [&] { return stopping || !queue.empty(); });

        if (stopping && queue.empty()) {
          break;
        }

        job = queue.front();
        queue.pop_front();
      }

      if (job->cancelled) {
        update(job, "cancelled");
        continue;
      }

      update(job, "copying");
      try {
        if (!copy(job)) {
          update(job, "cancelled");
        }
      } catch (const std::exception& failure) {
        update(job, job->cancelled ? "cancelled" : "failed", job->cancelled ? "" : failure.what());
      }
    }
  }

  Config config;
  std::mutex initialization;
  bool initialized{false};
  std::string initialization_error;
  std::shared_ptr<StorageRoot> owner;
  mutable std::mutex mutex;
  vlink::ConditionVariable changed;
  bool stopping{false};
  std::thread worker;
  std::deque<std::shared_ptr<Job>> queue;
  std::map<std::string, std::shared_ptr<Job>> jobs;
  std::deque<std::string> order;
  std::map<std::string, std::shared_ptr<RecordingStorageCache::Lease::Guard>> entries;
  std::vector<std::shared_ptr<RecordingStorageCache::Lease::Guard>> retired;
  uint64_t clock{0};
};

bool RecordingStorageCache::Lease::unchanged() const { return guard_->matches(); }

RecordingStorageCache::Lease::Lease(RecordingFiles value, std::shared_ptr<RecordingStorageCache::Lease::Guard> guard)
    : kFiles(std::move(value)), guard_(std::move(guard)) {}

RecordingStorageCache::RecordingStorageCache() : RecordingStorageCache(Config{}) {}

RecordingStorageCache::RecordingStorageCache(Config config) : impl_(std::make_unique<Impl>(std::move(config))) {}

RecordingStorageCache::~RecordingStorageCache() = default;

bool RecordingStorageCache::should_cache(const RecordingFiles& files) const { return impl_->should_cache(files); }

RecordingStorageCache::Status RecordingStorageCache::begin(
    const RecordingFiles& files, vlink::Function<void(const RecordingStorageCache::Status&)> callback, bool force) {
  return impl_->begin(files, std::move(callback), force);
}

RecordingStorageCache::Status RecordingStorageCache::status(const std::string& id) const {
  std::scoped_lock lock(impl_->mutex);
  const auto found = impl_->jobs.find(id);

  if (found == impl_->jobs.end()) {
    return {
        .id = id,
        .status = "missing",
        .bytes = 0,
        .total = 0,
        .error = "Unknown recording cache job",
        .cache_hit = false,
        .cached_path = {},
    };
  }

  return found->second->status;
}

bool RecordingStorageCache::cancel(const std::string& id) {
  std::shared_ptr<Impl::Job> job;
  {
    std::scoped_lock lock(impl_->mutex);
    const auto found = impl_->jobs.find(id);

    if (found == impl_->jobs.end()) {
      return false;
    }

    job = found->second;

    if (job->status.status != "queued" && job->status.status != "copying") {
      return false;
    }

    job->cancelled = true;
    const auto queued = std::find(impl_->queue.begin(), impl_->queue.end(), job);

    if (queued != impl_->queue.end()) {
      impl_->queue.erase(queued);
      job->source = {};
    }

    job->status.status = "cancelled";
  }

  impl_->changed.notify_all();

  return true;
}

std::shared_ptr<const RecordingStorageCache::Lease> RecordingStorageCache::get_ready(const RecordingFiles& files) {
  if (impl_->config.budget_bytes == 0 || !std::filesystem::is_directory(impl_->config.root)) {
    return {};
  }

  try {
    auto entry = impl_->ready(storage_source(files));

    if (!entry) {
      return {};
    }

    auto cached = entry->files;

    return std::shared_ptr<const Lease>(new Lease(std::move(cached), std::move(entry)));
  } catch (...) {
    return {};
  }
}

std::filesystem::path RecordingStorageCache::root() const { return impl_->config.root; }

}  // namespace vlink::viz
