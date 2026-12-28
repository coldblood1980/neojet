# Neojet 设计方案：基于 Rust + GPUI Kit 复刻经典 FlashGet

> [!NOTE]
> 本文档专为 **AI 辅助编码（AI-Ready Spec）** 设计。所有模块边界、数据结构、核心算法、跨线程协议与数据库 Schema 均已明确定义，可直接将本文档作为上下文喂给 AI，按里程碑（M1 → M6）逐阶段生成与验证代码。

---

## 1. 项目定位与目标

- **项目代号**：`Neojet`（致敬经典 FlashGet 1.x 精神续作，避免商标与原始美术版权冲突）
- **核心理念**：原生极速、零广告、低内存（空闲 `< 30MB`）、秒级启动，还原经典三栏操作体验与灵魂悬浮窗，同时适配现代 HTTPS/防盗链/高分屏环境。
- **目标平台**：首期聚焦 **Windows 10/11 (x64 / ARM64)**，架构层通过 `platform` crate 隔离 Win32 API，保留后续扩展 macOS / Linux 的能力。
- **核心技术栈**：
  - **UI 框架**：`gpui-kit = "1"`（整合 `gpui`、`gpui-base`、`gpui-component`）
  - **异步与网络**：`tokio`（多线程运行时）、`reqwest`（启用 `stream`, `rustls-tls`, `gzip`, `brotli`）
  - **持久化**：`rusqlite`（启用 `bundled`，开启 WAL 模式）
  - **系统集成**：`tray-icon` + `muda`（托盘与菜单）、`windows`（Win32 悬浮窗置顶、剪贴板事件监听、OLE URL 拖拽）
  - **浏览器通信**：本地回环 RPC（`axum` 监听 `127.0.0.1` 随机/固定端口 + Token 鉴权）或 Chrome Native Messaging

---

## 2. 总体架构设计

### 2.1 双运行时解耦架构

GPUI 拥有独立的 UI 渲染主线程与事件循环，而网络 I/O 依赖 Tokio。系统采用 **UI 线程与 Core 引擎线程严格物理隔离** 的 Actor 模型，通过无锁通道通信：

```mermaid
flowchart LR
    subgraph Browser["浏览器端 (Manifest V3)"]
        Ext["Chrome / Edge 扩展"]
    end

    subgraph CoreRuntime["Tokio 多线程运行时 (neojet-core & ipc)"]
        IPC["本地 IPC Server"]
        Mgr["DownloadManager (任务调度器)"]
        Driver["ProtocolDriver (HTTP / 预留 BT)"]
        Limiter["TokenBucket (双层限速器)"]
        DB[("SQLite (WAL)")]
        FS[("磁盘随机写 (.fg!)")]
    end

    subgraph UIRuntime["GPUI 主线程 (neojet-app & platform)"]
        State["AppStore (UI 状态快照)"]
        MainWin["主窗口 (左树 + 上表 + 下详情)"]
        DropZone["置顶悬浮窗 (速度曲线 + 拖放)"]
        Tray["系统托盘 & 剪贴板监听"]
    end

    Ext -->|"URL + Cookie + Referer"| IPC
    IPC -->|"UiCommand"| Mgr
    MainWin -->|"UiCommand (mpsc)"| Mgr
    DropZone -->|"UiCommand (mpsc)"| Mgr
    Tray -->|"UiCommand (mpsc)"| Mgr

    Mgr --> Driver
    Driver --> Limiter
    Driver --> FS
    Mgr --> DB
    Mgr -->|"EngineEvent (100ms 节流快照)"| State
    State --> MainWin
    State --> DropZone
```

### 2.2 关键设计原则

1. **Core 零 UI 依赖**：`neojet-core` 不依赖任何 GPUI 或窗口库，可完全通过 `cargo test` 或独立 CLI 运行测试。
2. **100ms 进度聚合节流（UI 防卡死关键）**：下载线程每次收到几 KB 数据只做 `AtomicU64::fetch_add`；引擎内置一个 `100ms` 定时器汇总所有活跃任务的速度、分片位图快照，打包成单条 `EngineEvent::TickSnapshot` 推给 GPUI 触发 `cx.notify()`。
3. **协议驱动可插拔**：首期实现自研多线程 `HttpDriver`，预留 `ProtocolDriver` Trait，后期接入 BT/磁力（`librqbit`）或 FTP（`suppaftp`）时无需改动 UI 与调度层。

---

## 3. Cargo Workspace 目录结构

```text
neojet/
├── Cargo.toml                  # Workspace 根配置
├── docs/
│   └── neojet_design_spec.md   # 本设计方案文档
├── crates/
│   ├── core/                   # [neojet-core] 纯下载引擎、分片算法、限速、SQLite 持久化
│   │   └── src/
│   │       ├── lib.rs
│   │       ├── error.rs        # CoreError 统一错误类型
│   │       ├── model.rs        # Task, Segment, Category, Headers 数据结构
│   │       ├── protocol.rs     # UiCommand 与 EngineEvent 消息协议
│   │       ├── manager.rs      # 任务队列调度、并发控制、100ms 快照广播
│   │       ├── http_driver.rs  # HTTP 探测、多线程分段、动态切分 (Work-Stealing)
│   │       ├── ftp_driver.rs   # FTP / FTPS 多线程断点续传驱动 (suppaftp)
│   │       ├── bt_driver.rs    # BT / Magnet 磁力链接驱动 (librqbit)
│   │       ├── ed2k_driver.rs  # eD2k 电驴协议驱动、MD4 分块校验与 WebSeed 混合加速
│   │       ├── ytdlp_driver.rs # yt-dlp 网页音视频解析与下载托管驱动
│   │       ├── disk.rs         # 文件预分配、服务器时间戳同步与跨平台无锁随机写
│   │       ├── limiter.rs      # 全局 + 单任务双层令牌桶限速
│   │       └── storage.rs      # SQLite Schema 初始化与断点批量持久化
│   ├── platform/               # [neojet-platform] OS 原生能力封装 (M4)
│   ├── ipc/                    # [neojet-ipc] 浏览器扩展通信服务与单实例锁 (M5)
│   └── app/                    # [neojet-app] GPUI Kit 桌面客户端主程序 (M2-M4)
└── browser-extension/          # Chrome / Edge Manifest V3 浏览器接管扩展 (M5)
```

---

## 4. 核心状态机与数据结构规格

### 4.1 任务生命周期状态机

```mermaid
stateDiagram-v2
    [*] --> Queued: 创建任务
    Queued --> Probing: 调度器分配槽位
    Probing --> Downloading: 获取文件信息与分片规划
    Probing --> Failed: 链接失效 / 403 / 磁盘不足
    Downloading --> Paused: 用户暂停 / 程序退出保存
    Paused --> Probing: 恢复下载 (校验 ETag / Last-Modified)
    Downloading --> Verifying: 所有分片下载完成
    Verifying --> Completed: 重命名去掉 .fg! (可选 Hash 校验通过)
    Verifying --> Failed: Hash 校验失败或文件占用
    Failed --> Probing: 用户点击重试
    Completed --> [*]
```

### 4.2 核心模型与跨线程协议

详见 `crates/core/src/model.rs` 与 `crates/core/src/protocol.rs`。

---

## 5. 下载引擎核心算法细节

1. **URL 探测与文件名解析**：优先发送带 `Range: bytes=0-0` 的 `GET` 请求探测 `206 Partial Content` 与 `Content-Range`；文件名按 用户指定 → `Content-Disposition (filename* RFC5987)` → `filename (UTF-8 / GBK 嗅探)` → URL 路径 → 默认名 逐级回退，并自动清洗非法字符及重名递增 `name (1).ext`。
2. **动态分片与工作窃取（Work-Stealing）**：最小切分粒度 `MIN_SPLIT_SIZE = 512 KB`；当任意 Worker 提前完成分片时，在活跃分片中寻找剩余字节数最大且 `>= 1 MB` 的分片，原子收窄其 `end_byte` 至中点，并由空闲 Worker 接管后半段发起新的 `Range` 连接。
3. **无锁按偏移随机写**：创建 `<file_name>.fg!` 预分配空间，Windows 使用 `FileExt::seek_write`、Unix 使用 `FileExt::write_at` 并行随机写入，避免全局文件 `Seek` 互斥锁争用；每 1 秒或状态切换时使用 SQLite WAL 事务批量持久化分片进度。

---

## 6. AI 分阶段里程碑（M1 → M6）

- **M1：引擎内核与 CLI 验证**（`crates/core` + `examples/cli_download.rs` + 集成测试）
- **M2：GPUI Kit 主窗口骨架**（`crates/app` 双运行时桥接、三栏布局、新建任务弹窗、任务列表）
- **M3：分块区块图与线程日志**（自定义绘制 300 格分块进度图、实时单线程 HTTP 握手与窃取日志）
- **M4：悬浮窗、托盘与剪贴板**（`crates/platform` 托盘菜单、剪贴板监听、Win32 置顶悬浮窗与 OLE URL 拖拽）
- **M5：浏览器扩展接管**（`crates/ipc` 本地 RPC + Chrome/Edge Manifest V3 扩展携带 Cookie/Referer）
- **M6：经典进阶功能打磨**（通配符批量任务 `01..99`、单实例唤醒、复古/暗黑双主题、安装包打包）
