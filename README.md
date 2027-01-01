# Neojet

基于 **Rust + GPUI Kit的现代原生多线程下载器。

完整设计方案详见：[docs/neojet_design_spec.md](docs/neojet_design_spec.md)。

---

## 当前开发进度

- [x] **M1：下载引擎内核与 CLI 验证 (`crates/core`)**
  - HTTP/HTTPS URL 智能探测（`GET Range: bytes=0-0` + 回退机制，`RFC 5987` / `UTF-8` / `GBK` 文件名解析，自动扩展名归类）
  - 多线程并发下载 + **动态对半窃取算法 (Work-Stealing)**（解决最后 1% 慢连接拖尾）
  - 跨平台无锁按偏移随机写磁盘层（`.fg!` 临时文件预分配 + `seek_write` / `write_at` + MD5/SHA256 校验）
  - 虚拟时间预订式双层令牌桶限速器（全局 + 单任务限速）
  - SQLite WAL 模式断点持久化与 `100ms` 节流事件快照广播
  - 终端分块可视化 CLI 示例与本地 Mock Range Server 自动化集成测试
- [x] **M2 & M3 核心界面：GPUI Kit 经典三栏主窗口、分块区块图与线程日志 (`crates/app`)**
  - Tokio 多线程引擎与 GPUI 主线程双运行时物理隔离桥接（`100ms` 节流快照驱动）
  - 顶部经典操作栏（新建、开始、暂停、移除、全部开始/暂停、全局多档限速切换、亮色/暗黑主题一键切换）
  - 三栏可拖拽布局（`h_resizable` + `v_resizable`）：左侧状态/扩展名分类树 + 右上实时进度任务表 + 右下三页签详情面板
  - 底部 **240 格经典分块区块图**（实时映射已完成区块与活跃线程写入头）、实时单线程 HTTP 握手与动态窃取日志、任务属性页
  - 新建任务弹窗（自动嗅探填充系统剪贴板 HTTP/HTTPS 链接，支持自定义文件名、保存目录、并发线程数 `1..=32` 及防盗链 `Referer` / `Cookie`）
- [x] **M4：Win32 置顶悬浮窗 (Drop Zone)、系统托盘与后台剪贴板监听 (`crates/platform`)**
  - 原生 Win32 系统托盘与自绘 ARGB 托盘图标、实时下载速度悬停提示、右键快捷控制菜单与关闭主窗口常驻后台复活
  - 基于 `AddClipboardFormatListener` 的零轮询剪贴板监听（复制常见下载链接自动弹出新建任务窗口，支持一键开关与内部复制防误触）
  - 经典深海雷达风全局置顶无任务栏悬浮窗（实时绘制 28 段动态速度波形图、支持左键任意拖拽移动、双击唤醒主窗口、右键快捷新建、以及直接从 Chrome/Edge/Firefox 拖拽超链接到悬浮球触发下载）
- [x] **M5：Chrome / Edge Manifest V3 浏览器接管扩展与单实例唤醒 (`crates/ipc` + `browser-extension`)**
  - 本地 `127.0.0.1:19888` 异步 HTTP RPC 服务（内置网页 Origin 拦截与自定义请求头防 CSRF 保护，支持 Chrome Private Network Access）
  - 多开单实例检测与自动唤醒（重复启动程序或命令行传入 URL 自动移交已有后台实例）
  - Manifest V3 浏览器扩展：自动拦截下载、右键“使用 Neojet 多线程下载”、自动提取登录态 `Cookie` 与防盗链 `Referer`、Popup 实时速度监控与一键唤醒主窗口
- [x] **M6：经典进阶功能打磨与 Release 便携生产包发布**
  - 经典通配符批量下载生成器（支持 FlashGet `(*)` 补零序列与 `[01..99]` / `[a..z]` 区间语法及实时首尾预览）
  - 全局设置面板与 SQLite `app_settings` 持久化（并发任务数、默认线程数、默认目录、完成后自动打开目录 / 退出 / 锁屏挂机动作、一键修复浏览器宿主注册表）
  - 多分辨率高清 EXE 图标嵌入、无黑框 Release 优化构建与 `dist/Neojet-v0.5.0-win64` 独立便携发布包
- [x] **M7：BT / 磁力链接驱动 (`librqbit`)、FTP / FTPS (`suppaftp`) 与 MHT 多镜像源加速**
  - **BitTorrent / Magnet 磁力链接驱动 (`librqbit`)**：支持 `magnet:?xt=urn:btih:...`（含 BEP-0009 元数据解析与 `x.pe=` 直连节点）、本地与远程 `.torrent` 种子文件、DHT / Tracker / uTP / TCP 节点发现，并将 BT Piece 位图实时映射至底部 240 格经典区块图
  - **FTP / FTPS 多线程断点续传驱动 (`suppaftp`)**：支持 `ftp://` 与显式 TLS `ftps://`（支持账号密码认证与匿名登录）、`SIZE` 探测与 RFC 3659 `REST <offset>` 多连接并发分片下载
  - **MHT 多镜像源超线程加速 (`MirrorSourcePool`)**：单个任务支持混合挂载多个 HTTP/HTTPS 与 FTP/FTPS 镜像源并发条带化传输，遇到 404/503 或断流坏源自动隔离并零损漂移至健康镜像
  - **全链路接入**：SQLite 历史库无损自动迁移、新建弹窗 `.torrent` 文件选择器与镜像编辑器、桌面悬浮窗支持直接拖入 `.torrent` 文件 / 磁力链接 / FTP 链接、浏览器插件支持右键与手动投递多协议链接
- [x] **M8：v0.2.0 体验增强、`yt-dlp` 流媒体解析与 eD2k 电驴协议支持**
  - **eD2k 电驴协议驱动 (`crates/core/src/ed2k_driver.rs`)**：纯 Rust RFC 1320 MD4 与 `9,728,000` 字节分块哈希校验，支持 eD2k 服务器查源、多 Peer 原始/zlib 压缩分片传输、SOCKS5 代理穿透及 HTTP/FTP WebSeed 混合加速
  - **yt-dlp 网页视频解析与下载 (`crates/core/src/ytdlp_driver.rs`)**：集成画质解析选择、可选 FFmpeg 音视频自动合并、Cookie 透传与全局设置页一键安装官方组件
  - **统一全局设置页面 (`settings_page.rs`)**：集中管理常规与外观、下载与限速、网络代理（不使用代理 / 系统代理 / 自定义 HTTP·HTTPS·SOCKS5）、流媒体组件与浏览器接管策略
  - **服务器时间戳与速度显示**：支持创建文件时同步服务器时间（`HTTP Last-Modified` / `FTP MDTM` / `yt-dlp`），下载列表「速度」列在下载中显示实时速度、完成后显示平均速度
  - **下载列表右键菜单与删除语义加固**：已完成任务支持打开文件夹、重新下载、检查更新、重命名、删除（仅删记录保留磁盘文件）、彻底删除（含磁盘文件）、复制下载链接；未完成任务支持开始/暂停、打开文件夹、删除、彻底删除、复制下载链接
  - **主窗体关闭行为**：点击主窗口关闭按钮弹出最小化到系统托盘 / 退出程序确认框，并支持在弹窗与全局设置页勾选“记住我的选择，不再询问”
  - **浏览器扩展 v0.1.7**：移除弹窗内「打开客户端全局设置」按钮，新增 `ed2k://` 右键与手动投递支持；`neojet-nmh` 默认不向程序目录写入日志文件（仅设置 `NEOJET_NMH_LOG=1` 时写入用户数据目录）
- [x] **M9：v0.3.0 BT / eD2k 全局配置增强、浏览器监听黑名单与 FFmpeg 版本指引**
  - **本机 `.torrent` 种子文件一键关联**：在「BT 下载设置」提供关联开关，仅写入当前用户注册表（`HKCU`）并自动备份/恢复原有关联 ProgID，命令行支持相对路径规范化与单实例移交
  - **BT Tracker 订阅与自定义加速**：支持添加/删除/单条及全部更新远程 Tracker 订阅源（启动后与每 6 小时自动静默同步，遵循全局代理）及多行文本框自定义 Tracker（同时注入 `.torrent` 与 `magnet:`）
  - **eD2k 全局配置与 Kad2 查源**：新增「eD2k 电驴设置」，通过多行文本框配置服务器地址、`server.met` 二进制列表源与 `nodes.dat` Kad 引导源（默认预填内置数据，支持一键恢复与 Kademlia2 UDP 节点查源）
  - **浏览器扩展 v0.1.8 监听黑名单**：在「浏览器接管」新增每行一条黑名单配置（支持域名、子域名、`*.` 通配、IP 通配、`host:port` 与 `host/path`），实时同步至扩展并跳过命中站点的自动接管
  - **FFmpeg 版本探测与构建选型建议**：流媒体组件页自动检测本地 `ffmpeg -version`，对过旧版本给出升级警告，并提供 `yt-dlp/FFmpeg-Builds` 与 `gyan.dev` 静态版选型建议及官方下载页快捷跳转
- [x] **M10：v0.4.0 BT 文件选择与临时后缀保护、下载稳定性引擎优化与可调内存写缓存**
  - **BT / 磁力任务选文件与 `.fg!` 临时扩展名保护**：新增「选择 BT 下载文件」对话框（支持本地/远程 `.torrent` 与磁力 BEP-0009 预解析、文件类型筛选、专属 `<父目录>\<任务名>\` 子文件夹落盘）；通过 `SelectiveBtStorageFactory` 确保未勾选文件零落盘隔离且全部 BT 任务下载/暂停期间统一使用 `.fg!` 临时扩展名，完成后刷盘释放句柄并原子重命名回正常文件名；修复 BT 任务彻底删除残留磁盘目录与兼容旧版散落文件清理
  - **可调内存写缓存与磁盘 I/O 优化**：全局设置「下载与限速」新增 `磁盘写缓存（内存缓冲区）`（`4 ~ 512 MB`，默认 `32 MB`，支持快捷预设与热更新）；Windows NTFS 创建预分配文件时标记 `FSCTL_SET_SPARSE` 消除高位首写同步补零卡顿；HTTP/FTP/eD2k 引入 `SegmentWriteBuffer` 异步双缓冲顺序合并落盘与 `SharedSegmentTable` 双水位崩溃安全断点；BT 新增 `256 KB` 内存写回与 SHA1 零读盘命中缓存（LBA 升序批量刷盘）
  - **HTTP/2 多连接池与速度平滑优化**：显式开启 HTTP/2 自适应流控与 `4 MB / 16 MB` 初始窗口及 4 实例条带化 `HttpClientPool`；调优 BT Peer 请求管线窗口至 `256` 并采用网卡实时接收字节流 `fetched_bytes` 统计；引入 3 秒滑动时间窗平滑测速与 `32 KB / 80ms` 细粒度限速令牌切片
- [x] **M11：v0.5.0 全协议 P2SP 同 Hash 跨协议自动加速、动态自适应线程调度与关于页面**
  - **全协议 P2SP 同 Hash 与多源自动加速 (`crates/core/src/p2sp.rs`)**：下载连续未跑满目标带宽 50% 时自动探测 Metalink (`.meta4` / `.metalink`)、RFC 6249 `Link` / `Digest`、`.sha256` 与开源镜像映射；支持 HTTP → 伴随 `.torrent` 混合 BT P2P 下载（`HttpHybridBtStorage`）、HTTP → eD2k `OP_SEARCHREQUEST` 跨协议混合寻源，以及 BT → BEP-0019 `url-list` 回环 WebSeed 桥接；全部外部加速源均须通过精确文件大小 + `4 KB` 重叠字节或 SHA-1 三道防污染校验后才会热注入
  - **文件大小分档 + AIMD 动态自适应线程调度**：HTTP / FTP 按 5 档文件大小自动选择初始线程与扩容上限（`<2 MB (1,1)`、`2~16 MB (2,4)`、`16~128 MB (4,12)`、`128 MB~1 GB (6,24)`、`>=1 GB (8,32)`，含单 FTP 宿主 `<=8` 保护），`HttpClientPool` 扩至 `8` 条独立条带化连接池；运行时按带宽余量 `+2/+4` 动态扩容并触发 Work-Stealing 切分，边际收益 `<5%` 自动锁定平台期（新镜像注入后解锁），遇 HTTP `429/503/509` 或 FTP `421` 无损退回分片并乘性收缩；eD2k 并发 Peer 槽位扩至 `4~20`，BT 回环 WebSeed 支持 `2~8` 自适应并发；新建/批量弹窗留空自动调度，详情面板实时展示活跃/目标/上限线程数
  - **全局设置「关于」页面**：新增独立「关于」菜单栏，展示软件版本号 `v0.5.0`（支持一键复制）、MIT 开源协议、支持协议清单及 GitHub 主页快捷访问/复制链接
  - **浏览器扩展 v0.2.0**：同步更新客户端默认回退版本号至 `0.5.0`，保留固定扩展 ID `jjpahpnikbcahmehpijabfeihnojakoe` 无缝升级

---

## Windows 环境准备（首次运行前）

1. **安装 Rust 工具链**（PowerShell 执行）：
   ```powershell
   winget install Rustlang.Rustup
   ```
2. **确保已安装 MSVC C++ 编译工具**（编译原生 Windows 应用与 GPUI 必需）：
   - 安装 *Visual Studio Build Tools* 并勾选 **“使用 C++ 的桌面开发 (Desktop development with C++)”**。

---

## 启动桌面客户端与运行测试

在项目根目录打开终端：

```powershell
# 1. 启动 GPUI Kit 桌面主程序
cargo run -p neojet-app

# 2. 运行下载引擎自动化集成测试
cargo test -p neojet-core

# 3. 使用终端 CLI 实测下载任意大文件
cargo run -p neojet-core --example cli_download -- https://releases.ubuntu.com/24.04/ubuntu-24.04.1-desktop-amd64.iso ./downloads 8
```

---

## 安装 Chrome / Edge 浏览器接管扩展

1. 打开 Chrome 访问 `chrome://extensions/`（或 Edge 访问 `edge://extensions/`）。
2. 打开右上角/左侧的 **“开发者模式 (Developer mode)”** 开关。
3. 任选一种方式安装：
   - **独立扩展包 (`Neojet-Browser-Extension-v0.2.0.zip`)**：直接将 `.zip` 文件拖入扩展管理页（或解压后点击 **“加载已解压的扩展程序”** 选择解压目录）。
   - **便携版内置目录**：点击 **“加载已解压的扩展程序 (Load unpacked)”**，选择本项目或便携包下的 `browser-extension` 文件夹即可。
