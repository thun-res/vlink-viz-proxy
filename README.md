# vlink-viz-proxy

**VLink 2.4.0 实时播放（Live Playback）与实时预览（Live Preview）本地/车端 C++ 桥接代理**

`vlink-viz-proxy` 是 **VLink Viz** 的高性能数据面微服务，直接链接 VLink 2.4.0 SDK（DDS / Iceoryx SHM）与 FFmpeg / LZ4，为浏览器端提供低延迟的录制包回放、车端实时话题观测、多路相机流转码/直通、激光点云降采样压缩、实时消息发布（Event / Method / Field）以及全链路性能监控。

---

## 核心特性

- **双源模式（`--mode`）**
  - `playback`：加载并回放本地 `.vdb` / `.vdbx` / `.vcap` / `.vcapx` / `.mcap` 录制包，支持毫秒级 Seek、单帧步进/回退、0.1×–8× 倍速、循环、原生模式、局部话题选择与高速本地磁盘缓存准备（`/files/prepare`）。
  - `preview`：直连车端或局域网 VLink 2.4.0 总线（DDS 组播 + Iceoryx 共享内存），零侵入观测全部活跃话题与节点拓扑。
  - `both`（默认）：同时支持实时预览与录制回放（互斥会话安全切换）。
- **三编码原生透传**：完整支持 **Protobuf**、**FlatBuffers** 与 **ZeroCopy**（如 `vlink::zerocopy::ObjectArray` / `PointCloud` / `Image`），按 `known_schemas` 与 `known_rows` 增量去重传输。
- **高性能视频流（最多 8 路并发）**：
  - `nv12`（FFmpeg 软/硬解码 + LZ4 压缩，封装 `VLVF` 帧头，前端 WebGL2 GPU 着色器零拷贝转 RGB）；
  - `h265` / `h264` / `mjpeg` 编码直通（封装 `VLVE` 帧头）；
  - 支持 `update_view` 运行期动态调节单路分辨率（`64`–`4096` px），无需断开订阅。
- **高性能激光点云（`VLPC`）**：
  - 集成 VLink `PointCloud::downsample` + `byte_planes` / `delta_bitplanes` + LZ4 无损压缩，单帧支持最高 `400,000` 点。
- **受控实时发布与安全机制（`--allow_publish`）**：
  - 支持 Event 发布、Field 读取/写入、Method RPC 调用（可配超时）、二进制 `VLWS` 帧上传、**断线安全释放载荷（`release` fail-safe）**与 **`stop_all` 一键急停**。
- **Origin 与配对码安全防护**：
  - 强制校验 HTTP/WS `Origin` 请求头，默认开启终端一次性配对码（`/pair` + Bearer Token），支持 `--origin` 严格锁定可信前端源。

---

## 环境依赖与编译

### 依赖项
- CMake `>= 3.20`、C++20 编译器（GCC 12+ / Clang 16+）
- VLink 2.4.0 SDK（`vlink`、`vlink-proxy_server` CMake Package，已安装于 `/usr/local`）
- FFmpeg 开发库（`libavcodec`、`libavfilter`、`libavutil`、`libswscale`，开启 `ENABLE_FFMPEG=ON` 时需要）
- 内置三方库（`thirdparty/`）：`asio`、`websocketpp`、`nlohmann/json`、`argparse`、`lz4`

### 编译命令

```bash
cd /work/vlink-viz/vlink-viz-proxy
cmake -S . -B build \
  -DCMAKE_BUILD_TYPE=Release \
  -DCMAKE_EXPORT_COMPILE_COMMANDS=ON \
  -DENABLE_LZ4=ON \
  -DENABLE_FFMPEG=ON
cmake --build build -j"$(nproc)"
```

编译产物位于：`build/output/bin/vlink-viz-proxy`。

---

## 快速启动与命令行参数

```bash
# 安全默认启动（回环监听 + 开启配对码 + 指定录制目录）
./build/output/bin/vlink-viz-proxy \
  --bind_ip 127.0.0.1 \
  --bind_port 8067 \
  --data_root /path/to/recordings \
  --origin http://127.0.0.1:8066

# 车端实时预览（编码直通 + 低降采样 + 允许实时发布）
./build/output/bin/vlink-viz-proxy \
  --mode preview \
  --video_transport h265 \
  --lidar_downsample 4 \
  --allow_publish

# 纯离线录制回放（禁用 SHM，适合容器/云服务器）
./build/output/bin/vlink-viz-proxy \
  --mode playback \
  --no_shm \
  --data_root /recordings
```

### 全部 CLI 参数说明

| 参数 | 默认值 | 说明 |
|---|---|---|
| `-b, --bind_ip` | `0.0.0.0` | HTTP / WebSocket 监听地址（支持 IPv4 / IPv6） |
| `-p, --bind_port` | `8067` | HTTP / WebSocket 监听端口（`1..65535`） |
| `-r, --data_root` | `.` | 本地录制包根目录（`GET /files` 浏览范围） |
| `--mode` | `both` | 允许的数据源模式：`preview` / `playback` / `both` |
| `--origin` | `""` | 严格限制可信的浏览器 `Origin`（如 `http://127.0.0.1:8066`）；留空表示接受任意合法 Origin |
| `--no_pair_code` | 关闭 | 开启后允许可信站点免终端配对码自动配对（仅建议本机可信开发使用） |
| `--allow_publish` | 关闭 | 开启浏览器端向 VLink 总线发布 Event / Field / 调用 Method 的权限 |
| `-n, --native` | 关闭 | 仅观测本机节点话题 |
| `--video_transport` | `nv12`（`preview` 默认 `h265`） | 相机传输格式：`nv12`（代理端 FFmpeg 解码）或 `h265`（编码直通） |
| `--video_decoder` | `hardware` | `nv12` 模式解码后端：`hardware`（失败自动回退软解）或 `software` |
| `--lidar_downsample` | `8` | VLink `PointCloud::downsample` 目标降采样级别（`0..255`，`0` 仅按点数预算裁剪） |
| `--recording_cache_dir` | 系统缓存目录 | 慢速介质录制包的本地高速缓存目录（**权限须为 `0700` 且归当前进程 UID 所有**） |
| `--recording_cache_gb` | `32` | 本地录制缓存配额（GiB，`0` 表示禁用） |
| `-l, --iox_strategy` | `3` | Iceoryx 共享内存池策略（`1: Mini`、`2: Low`、`3: Middle`、`4: High`） |
| `-m, --iox_monitoring` | `on` | Iceoryx 监控开关（`on` / `off`） |
| `-c, --iox_config` | `""` | 自定义 Iceoryx 配置文件路径 |
| `--no_shm` | 关闭 | 禁用共享内存（覆盖 IOX 参数） |
| `-x, --max_packet_size` | `0` | SDK 回调单包大小上限（MiB，`0` 表示不限制） |
| `--config` | `""` | 自定义代理 JSON 配置文件路径（默认模板见 `etc/proxy_config.json`） |

---

## 协议接口概览

### HTTP REST 接口
- `GET /health`：返回代理运行阶段、`sdk_ready`、`instance_id`、`capabilities`（须携带合法 `Origin` 请求头）。
- `POST /pair` / `POST /pair-code` / `POST /disconnect`：配对换取 Token、重新生成终端配对码、撤销配对。
- `GET /config`：查询当前代理运行配置（`data_root`、`mode`、`use_shm`、`video_transport`、`lidar_downsample` 等）。
- `GET /files` / `GET /files/info`：分页检索本地录制目录与读取录制元数据（话题列表、频率、丢包、索引标志、时区等）。
- `POST|GET|DELETE /files/prepare`：大文件/慢盘录制包本地高速缓存预热、进度轮询与取消。

### WebSocket 通道
- **控制通道**（`/ws`）：会话生命周期（`create` / `control` / `status` / `reset`）、视图查询（`view_request`: `view_snapshot` / `frames` / `pointcloud` / `monitor` / `topics`）、发布指令（`advertise` / `publish` / `unadvertise` / `call` / `field_get` / `stop_all`）、视频流订阅与动态调分辨率（`subscribe` / `update_view` / `unsubscribe`）。
- **独立媒体通道**（`/ws/video`、`/ws/pointcloud`）：零阻塞二进制流传输，采用 `VLWS` 封包头承载 `VLVF`（NV12+LZ4）、`VLVE`（H.265/H.264/MJPEG）与 `VLPC`（量化点云+LZ4）。

---

## 代码静态检查（clang-tidy & clang-format）

项目根目录下提供 `.clang-tidy` 与 `.clang-format` 规则文件，提交前请确保零告警通过：

```bash
cd /work/vlink-viz/vlink-viz-proxy
clang-tidy -p build \
  --header-filter='^/work/vlink-viz/vlink-viz-proxy/src/' \
  src/*.cc
```

---

## Docker 微服务部署

在仓库根目录 `/work/vlink-viz` 中，`vlink-proxy` 作为 3 微服务架构（`vlink-gateway` + `vlink-api` + `vlink-proxy`）的数据面容器运行：

```bash
cd /work/vlink-viz
./deploy/scripts/docker-deploy.sh stage   # 打包 vlink-viz-proxy 及动态库依赖
./deploy/scripts/docker-deploy.sh up      # 主机网络 + host IPC + /tmp Iceoryx 互通模式
./deploy/scripts/docker-deploy.sh verify  # 校验 /health 与 sdk_ready=true
```
