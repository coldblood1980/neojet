use crate::error::{CoreError, CoreResult};
use crate::http_driver::tokio_util_cancel::CancelToken;
use crate::model::{
    BtTorrentFileEntry, BtTorrentPreview, DownloadTask, RequestHeaders, Segment, SegmentStatus,
    TaskId, MAX_DISK_CACHE_MB, MAX_EXTRA_BT_TRACKERS, MIN_DISK_CACHE_MB, TEMP_FILE_EXT,
    parse_subscription_trackers_body, validate_single_tracker_url,
    validate_tracker_subscription_url,
};
use crate::protocol::{EngineEvent, LogLevel};
use chrono::Utc;
use futures_util::StreamExt;
use librqbit::api::TorrentIdOrHash;
use librqbit::dht::DhtPersistenceConfig;
use librqbit::storage::filesystem::OurFileExt;
use librqbit::storage::{BoxStorageFactory, StorageFactory, StorageFactoryExt, TorrentStorage};
use librqbit::{
    AddTorrent, AddTorrentOptions, AddTorrentResponse, Api, CloneToOwned, ConnectionOptions,
    DhtSessionConfig, ListenerMode, ListenerOptions, Magnet, ManagedTorrent, ManagedTorrentShared,
    PeerConnectionOptions, Session, SessionOptions, TorrentMetadata, TorrentStatsState,
    ValidatedTorrentMetaV1Info, torrent_from_bytes,
};
use percent_encoding::percent_decode_str;
use std::collections::{HashMap, HashSet};
use std::fs::{File, OpenOptions};
use std::io::{IoSlice, Read, Write};
use std::net::SocketAddr;
use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::mpsc::UnboundedSender;
use tokio::sync::OnceCell;

const MAX_BT_DISPLAY_BUCKETS: usize = 240;
const MAX_TRACKER_SUB_BYTES: usize = 2 * 1024 * 1024;
const MAX_REMOTE_TORRENT_BYTES: usize = 32 * 1024 * 1024;
const BOUNDARY_PAGE_SIZE: usize = 16 * 1024;
const BT_CACHE_BLOCK_SIZE: usize = 256 * 1024;

fn tuned_bt_peer_options() -> PeerConnectionOptions {
    PeerConnectionOptions {
        connect_timeout: Some(Duration::from_secs(12)),
        read_write_timeout: Some(Duration::from_secs(35)),
        keep_alive_interval: Some(Duration::from_secs(45)),
        max_request_window: Some(256),
    }
}

struct CachedBtBlock {
    data: Box<[u8]>,
    dirty_ranges: Vec<(u32, u32)>,
    last_access: u64,
}

fn merge_dirty_range(ranges: &mut Vec<(u32, u32)>, start: u32, end: u32) {
    if start >= end {
        return;
    }
    ranges.push((start, end));
    ranges.sort_unstable_by_key(|&(s, _)| s);
    let mut merged: Vec<(u32, u32)> = Vec::with_capacity(ranges.len());
    for (s, e) in ranges.drain(..) {
        if let Some(last) = merged.last_mut() {
            if s <= last.1 {
                if e > last.1 {
                    last.1 = e;
                }
                continue;
            }
        }
        merged.push((s, e));
    }
    *ranges = merged;
}

fn dirty_covers_range(ranges: &[(u32, u32)], start: u32, end: u32) -> bool {
    ranges.iter().any(|&(s, e)| s <= start && e >= end)
}

fn dirty_overlaps_range(ranges: &[(u32, u32)], start: u32, end: u32) -> bool {
    ranges.iter().any(|&(s, e)| s < end && e > start)
}

struct BtWriteCacheInner {
    blocks: HashMap<(usize, u64), CachedBtBlock>,
    access_seq: u64,
}

impl BtWriteCacheInner {
    fn drain_oldest_sorted(&mut self, count: usize) -> Vec<((usize, u64), CachedBtBlock)> {
        if count == 0 || self.blocks.is_empty() {
            return Vec::new();
        }
        let mut order: Vec<((usize, u64), u64)> = self
            .blocks
            .iter()
            .map(|(&k, v)| (k, v.last_access))
            .collect();
        order.sort_unstable_by_key(|&(_, seq)| seq);
        let take_n = count.min(order.len());
        let mut evicted = Vec::with_capacity(take_n);
        for (k, _) in order.into_iter().take(take_n) {
            if let Some(blk) = self.blocks.remove(&k) {
                evicted.push((k, blk));
            }
        }
        // 按 (file_id, block_idx) 升序（LBA 电梯顺序）批量刷盘，大幅降低随机寻道与 NTFS 元数据抖动
        evicted.sort_unstable_by_key(|&(k, _)| k);
        evicted
    }

    fn drain_all_sorted(&mut self) -> Vec<((usize, u64), CachedBtBlock)> {
        let mut all: Vec<((usize, u64), CachedBtBlock)> = self.blocks.drain().collect();
        all.sort_unstable_by_key(|&(k, _)| k);
        all
    }
}

/// 为 BT 种子内目标文件路径追加临时未完成后缀 `.fg!`（如 `dir/video.mp4` -> `dir/video.mp4.fg!`）
pub fn bt_temp_file_path(final_path: &Path) -> PathBuf {
    let mut os = final_path.as_os_str().to_os_string();
    os.push(".");
    os.push(TEMP_FILE_EXT);
    PathBuf::from(os)
}

#[derive(Default)]
struct BtStorageController {
    active_cache: Mutex<Option<Arc<Mutex<BtWriteCacheInner>>>>,
    selected_slots: Mutex<Vec<(usize, Arc<Mutex<SelectedFileSlot>>)>>,
}

impl BtStorageController {
    fn register_cache(&self, cache: &Arc<Mutex<BtWriteCacheInner>>) {
        if let Ok(mut g) = self.active_cache.lock() {
            *g = Some(Arc::clone(cache));
        }
    }

    fn register_slots(&self, slots: Vec<(usize, Arc<Mutex<SelectedFileSlot>>)>) {
        if let Ok(mut g) = self.selected_slots.lock() {
            *g = slots;
        }
    }

    fn flush_and_close_blocking(&self) -> CoreResult<Vec<(PathBuf, PathBuf)>> {
        // 先释放 active_cache 与 BtWriteCacheInner 锁，再获取 SelectedFileSlot 锁，杜绝锁序反转死锁
        let cache_opt = self
            .active_cache
            .lock()
            .ok()
            .and_then(|g| g.clone());
        let drained = match cache_opt {
            Some(cache_arc) => cache_arc
                .lock()
                .ok()
                .map(|mut g| g.drain_all_sorted())
                .unwrap_or_default(),
            None => Vec::new(),
        };

        let slots_snapshot = self
            .selected_slots
            .lock()
            .map(|g| g.clone())
            .unwrap_or_default();

        let mut first_err: Option<CoreError> = None;

        if !drained.is_empty() {
            for ((file_id, block_idx), blk) in drained {
                let Some((_, slot_arc)) = slots_snapshot.iter().find(|(id, _)| *id == file_id)
                else {
                    continue;
                };
                let Ok(mut guard) = slot_arc.lock() else {
                    continue;
                };
                let marked = guard.marked_sparse;
                let Some(f) = guard.file.as_ref() else {
                    continue;
                };
                if !marked {
                    try_mark_file_sparse(f);
                    guard.marked_sparse = true;
                }
                let f = guard.file.as_ref().unwrap();
                let base_off = block_idx.saturating_mul(BT_CACHE_BLOCK_SIZE as u64);
                for (s, e) in blk.dirty_ranges {
                    let off = base_off.saturating_add(u64::from(s));
                    let slice = &blk.data[s as usize..e as usize];
                    if let Err(err) = f.pwrite_all(off, slice) {
                        if first_err.is_none() {
                            first_err = Some(CoreError::BitTorrent(format!(
                                "刷新 BT 临时文件写入失败 ({}): {err:#}",
                                guard.temp_path.display()
                            )));
                        }
                    }
                }
            }
        }

        let mut pairs = Vec::with_capacity(slots_snapshot.len());
        for (_, slot_arc) in slots_snapshot {
            if let Ok(mut guard) = slot_arc.lock() {
                if let Some(f) = guard.file.take() {
                    let _ = f.sync_data();
                    drop(f);
                }
                pairs.push((guard.temp_path.clone(), guard.final_path.clone()));
            }
        }

        if let Some(err) = first_err {
            return Err(err);
        }
        Ok(pairs)
    }

    async fn flush_and_close_only(self: &Arc<Self>) {
        let ctl = Arc::clone(self);
        let res = tokio::task::spawn_blocking(move || ctl.flush_and_close_blocking()).await;
        match res {
            Ok(Ok(_)) => {}
            Ok(Err(err)) => {
                tracing::warn!("BT 暂停/中止时刷盘关闭临时句柄异常: {err}");
            }
            Err(join_err) => {
                tracing::warn!("BT 刷盘关闭线程异常: {join_err}");
            }
        }
    }

    async fn flush_close_and_rename_all(self: &Arc<Self>) -> CoreResult<()> {
        let ctl = Arc::clone(self);
        tokio::task::spawn_blocking(move || -> CoreResult<()> {
            let pairs = ctl.flush_and_close_blocking()?;
            let backoffs_ms = [0u64, 25, 50, 100, 150, 250, 400, 600];

            for (temp_path, final_path) in pairs {
                if !temp_path.exists() && final_path.is_file() {
                    continue;
                }
                let mut last_err: Option<std::io::Error> = None;
                let mut renamed = false;

                for &delay in &backoffs_ms {
                    if delay > 0 {
                        std::thread::sleep(Duration::from_millis(delay));
                    }
                    if !temp_path.exists() && final_path.is_file() {
                        renamed = true;
                        break;
                    }
                    if temp_path.exists() && final_path.is_file() {
                        let _ = std::fs::remove_file(&final_path);
                    }
                    match std::fs::rename(&temp_path, &final_path) {
                        Ok(()) => {
                            renamed = true;
                            break;
                        }
                        Err(err) => {
                            if !temp_path.exists() && final_path.is_file() {
                                renamed = true;
                                break;
                            }
                            last_err = Some(err);
                        }
                    }
                }

                if !renamed {
                    let err_msg = last_err
                        .map(|e| e.to_string())
                        .unwrap_or_else(|| "临时文件不存在".to_string());
                    return Err(CoreError::BitTorrent(format!(
                        "重命名已完成 BT 文件失败 ({} -> {}): {err_msg}",
                        temp_path.display(),
                        final_path.display()
                    )));
                }
            }
            Ok(())
        })
        .await
        .map_err(|e| CoreError::BitTorrent(format!("BT 完成后重命名线程异常: {e}")))?
    }
}

/// 可配置内存大小的 BT 写回聚合与校验读缓存层：
/// - 聚合 16 KB Peer 碎片为 256 KB 块并按 `(file_id, block_idx)` LBA 升序刷盘；
/// - `check_piece` SHA1 校验刚收完的 Piece 时直接命中内存脏块（零读盘）。
#[derive(Clone)]
struct BtWriteCacheStorageFactory<U> {
    max_blocks: usize,
    controller: Arc<BtStorageController>,
    underlying: U,
}

impl<U> BtWriteCacheStorageFactory<U> {
    fn new(disk_cache_mb: u32, underlying: U, controller: Arc<BtStorageController>) -> Self {
        let budget_bytes =
            (disk_cache_mb.clamp(MIN_DISK_CACHE_MB, MAX_DISK_CACHE_MB) as usize) * 1024 * 1024;
        let max_blocks = (budget_bytes / BT_CACHE_BLOCK_SIZE).max(16);
        Self {
            max_blocks,
            controller,
            underlying,
        }
    }
}

impl<U: StorageFactory + Clone> StorageFactory for BtWriteCacheStorageFactory<U> {
    type Storage = BtWriteCacheStorage<U::Storage>;

    fn create(
        &self,
        shared: &ManagedTorrentShared,
        metadata: &TorrentMetadata,
    ) -> anyhow::Result<Self::Storage> {
        let cache = Arc::new(Mutex::new(BtWriteCacheInner {
            blocks: HashMap::new(),
            access_seq: 0,
        }));
        self.controller.register_cache(&cache);
        Ok(BtWriteCacheStorage {
            cache,
            max_blocks: self.max_blocks,
            controller: Arc::clone(&self.controller),
            underlying: self.underlying.create(shared, metadata)?,
        })
    }

    fn is_type_id(&self, type_id: std::any::TypeId) -> bool {
        self.underlying.is_type_id(type_id)
    }

    fn clone_box(&self) -> BoxStorageFactory {
        self.clone().boxed()
    }
}

struct BtWriteCacheStorage<U: TorrentStorage> {
    cache: Arc<Mutex<BtWriteCacheInner>>,
    max_blocks: usize,
    controller: Arc<BtStorageController>,
    underlying: U,
}

impl<U: TorrentStorage> BtWriteCacheStorage<U> {
    fn flush_blocks_to_underlying(
        &self,
        blocks: Vec<((usize, u64), CachedBtBlock)>,
    ) -> anyhow::Result<()> {
        let mut first_err: Option<anyhow::Error> = None;
        for ((file_id, block_idx), blk) in blocks {
            let base_off = block_idx.saturating_mul(BT_CACHE_BLOCK_SIZE as u64);
            for (s, e) in blk.dirty_ranges {
                let off = base_off.saturating_add(u64::from(s));
                let slice = &blk.data[s as usize..e as usize];
                if let Err(err) = self.underlying.pwrite_all(file_id, off, slice) {
                    if first_err.is_none() {
                        first_err = Some(err);
                    }
                }
            }
        }
        match first_err {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    fn flush_all(&self) -> anyhow::Result<()> {
        let drained = {
            let Ok(mut g) = self.cache.lock() else {
                return Ok(());
            };
            g.drain_all_sorted()
        };
        if drained.is_empty() {
            return Ok(());
        }
        self.flush_blocks_to_underlying(drained)
    }
}

impl<U: TorrentStorage> Drop for BtWriteCacheStorage<U> {
    fn drop(&mut self) {
        if let Err(err) = self.flush_all() {
            tracing::warn!("BT 写缓存释放刷盘异常: {err:#}");
        }
    }
}

impl<U: TorrentStorage> TorrentStorage for BtWriteCacheStorage<U> {
    fn init(
        &mut self,
        shared: &ManagedTorrentShared,
        metadata: &TorrentMetadata,
    ) -> anyhow::Result<()> {
        self.underlying.init(shared, metadata)
    }

    fn pread_exact(&self, file_id: usize, offset: u64, buf: &mut [u8]) -> anyhow::Result<()> {
        let blk_sz = BT_CACHE_BLOCK_SIZE as u64;
        let mut cur_off = offset;
        let mut dst_pos = 0usize;

        while dst_pos < buf.len() {
            let block_idx = cur_off / blk_sz;
            let in_block = (cur_off % blk_sz) as usize;
            let take = (BT_CACHE_BLOCK_SIZE - in_block).min(buf.len() - dst_pos);
            let req_s = in_block as u32;
            let req_e = (in_block + take) as u32;

            enum ReadDecision {
                Hit,
                FlushThenRead(Vec<((usize, u64), CachedBtBlock)>),
                Miss,
            }

            let decision = {
                let mut g = self
                    .cache
                    .lock()
                    .map_err(|_| anyhow::anyhow!("bt write cache poisoned"))?;
                g.access_seq = g.access_seq.wrapping_add(1);
                let seq = g.access_seq;
                if let Some(blk) = g.blocks.get_mut(&(file_id, block_idx)) {
                    blk.last_access = seq;
                    if dirty_covers_range(&blk.dirty_ranges, req_s, req_e) {
                        buf[dst_pos..dst_pos + take].copy_from_slice(&blk.data[in_block..in_block + take]);
                        ReadDecision::Hit
                    } else if dirty_overlaps_range(&blk.dirty_ranges, req_s, req_e) {
                        let evicted = g.blocks.remove(&(file_id, block_idx)).into_iter().map(|b| ((file_id, block_idx), b)).collect();
                        ReadDecision::FlushThenRead(evicted)
                    } else {
                        ReadDecision::Miss
                    }
                } else {
                    ReadDecision::Miss
                }
            };

            match decision {
                ReadDecision::Hit => {}
                ReadDecision::FlushThenRead(to_flush) => {
                    self.flush_blocks_to_underlying(to_flush)?;
                    self.underlying
                        .pread_exact(file_id, cur_off, &mut buf[dst_pos..dst_pos + take])?;
                }
                ReadDecision::Miss => {
                    self.underlying
                        .pread_exact(file_id, cur_off, &mut buf[dst_pos..dst_pos + take])?;
                }
            }

            cur_off += take as u64;
            dst_pos += take;
        }
        Ok(())
    }

    fn pwrite_all(&self, file_id: usize, offset: u64, buf: &[u8]) -> anyhow::Result<()> {
        let blk_sz = BT_CACHE_BLOCK_SIZE as u64;
        let mut cur_off = offset;
        let mut src_pos = 0usize;
        let mut to_flush = Vec::new();

        {
            let mut g = self
                .cache
                .lock()
                .map_err(|_| anyhow::anyhow!("bt write cache poisoned"))?;
            while src_pos < buf.len() {
                let block_idx = cur_off / blk_sz;
                let in_block = (cur_off % blk_sz) as usize;
                let take = (BT_CACHE_BLOCK_SIZE - in_block).min(buf.len() - src_pos);
                g.access_seq = g.access_seq.wrapping_add(1);
                let seq = g.access_seq;

                let blk = g
                    .blocks
                    .entry((file_id, block_idx))
                    .or_insert_with(|| CachedBtBlock {
                        data: vec![0u8; BT_CACHE_BLOCK_SIZE].into_boxed_slice(),
                        dirty_ranges: Vec::new(),
                        last_access: seq,
                    });
                blk.last_access = seq;
                blk.data[in_block..in_block + take].copy_from_slice(&buf[src_pos..src_pos + take]);
                merge_dirty_range(&mut blk.dirty_ranges, in_block as u32, (in_block + take) as u32);

                cur_off += take as u64;
                src_pos += take;
            }

            if g.blocks.len() > self.max_blocks {
                let evict_count = (self.max_blocks / 4).max(1);
                to_flush = g.drain_oldest_sorted(evict_count);
            }
        }

        if !to_flush.is_empty() {
            self.flush_blocks_to_underlying(to_flush)?;
        }
        Ok(())
    }

    fn remove_file(&self, file_id: usize, filename: &Path) -> anyhow::Result<()> {
        let _ = self.flush_all();
        self.underlying.remove_file(file_id, filename)
    }

    fn remove_directory_if_empty(&self, path: &Path) -> anyhow::Result<()> {
        self.underlying.remove_directory_if_empty(path)
    }

    fn ensure_file_length(&self, file_id: usize, length: u64) -> anyhow::Result<()> {
        let _ = self.flush_all();
        self.underlying.ensure_file_length(file_id, length)
    }

    fn take(&self) -> anyhow::Result<Box<dyn TorrentStorage>> {
        self.flush_all()?;
        let next_cache = Arc::new(Mutex::new(BtWriteCacheInner {
            blocks: HashMap::new(),
            access_seq: 0,
        }));
        self.controller.register_cache(&next_cache);
        Ok(Box::new(BtWriteCacheStorage {
            cache: next_cache,
            max_blocks: self.max_blocks,
            controller: Arc::clone(&self.controller),
            underlying: self.underlying.take()?,
        }))
    }
}

#[cfg(windows)]
fn try_mark_file_sparse(file: &File) {
    use std::ffi::c_void;
    use std::os::windows::io::AsRawHandle;

    const FSCTL_SET_SPARSE: u32 = 0x0009_00C4;

    unsafe extern "system" {
        fn DeviceIoControl(
            h_device: *mut c_void,
            dw_io_control_code: u32,
            lp_in_buffer: *const c_void,
            n_in_buffer_size: u32,
            lp_out_buffer: *mut c_void,
            n_out_buffer_size: u32,
            lp_bytes_returned: *mut u32,
            lp_overlapped: *mut c_void,
        ) -> i32;
    }

    let handle = file.as_raw_handle();
    let mut bytes_returned: u32 = 0;
    unsafe {
        let _ = DeviceIoControl(
            handle,
            FSCTL_SET_SPARSE,
            std::ptr::null(),
            0,
            std::ptr::null_mut(),
            0,
            &mut bytes_returned,
            std::ptr::null_mut(),
        );
    }
}

#[cfg(not(windows))]
fn try_mark_file_sparse(_file: &File) {}

struct SelectedFileSlot {
    file: Option<File>,
    temp_path: PathBuf,
    final_path: PathBuf,
    marked_sparse: bool,
}

struct BoundaryPageStore {
    file_len: u64,
    cache_path: PathBuf,
    pages: HashMap<u64, Box<[u8; BOUNDARY_PAGE_SIZE]>>,
}

impl BoundaryPageStore {
    fn new(file_len: u64, cache_path: PathBuf) -> Self {
        let mut store = Self {
            file_len,
            cache_path,
            pages: HashMap::new(),
        };
        store.load_from_disk();
        store
    }

    fn load_from_disk(&mut self) {
        let Ok(mut f) = File::open(&self.cache_path) else {
            return;
        };
        let mut idx_buf = [0u8; 8];
        loop {
            if f.read_exact(&mut idx_buf).is_err() {
                break;
            }
            let page_idx = u64::from_le_bytes(idx_buf);
            let mut data = Box::new([0u8; BOUNDARY_PAGE_SIZE]);
            if f.read_exact(data.as_mut_slice()).is_err() {
                break;
            }
            self.pages.insert(page_idx, data);
        }
    }

    fn persist_page(&self, page_idx: u64, page: &[u8; BOUNDARY_PAGE_SIZE]) {
        if let Some(parent) = self.cache_path.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        if let Ok(mut f) = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.cache_path)
        {
            let _ = f.write_all(&page_idx.to_le_bytes());
            let _ = f.write_all(page);
        }
    }

    fn pread_exact(&self, mut offset: u64, mut buf: &mut [u8]) -> anyhow::Result<()> {
        if offset.saturating_add(buf.len() as u64) > self.file_len {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "boundary page eof",
            )
            .into());
        }
        let page_size = BOUNDARY_PAGE_SIZE as u64;
        while !buf.is_empty() {
            let page_idx = offset / page_size;
            let in_page = (offset % page_size) as usize;
            let take = (BOUNDARY_PAGE_SIZE - in_page).min(buf.len());
            let Some(page) = self.pages.get(&page_idx) else {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "unselected boundary page missing",
                )
                .into());
            };
            buf[..take].copy_from_slice(&page[in_page..in_page + take]);
            offset += take as u64;
            buf = &mut buf[take..];
        }
        Ok(())
    }

    fn pwrite_all(&mut self, mut offset: u64, mut buf: &[u8]) -> anyhow::Result<()> {
        let page_size = BOUNDARY_PAGE_SIZE as u64;
        while !buf.is_empty() {
            let page_idx = offset / page_size;
            let in_page = (offset % page_size) as usize;
            let take = (BOUNDARY_PAGE_SIZE - in_page).min(buf.len());
            let page = self
                .pages
                .entry(page_idx)
                .or_insert_with(|| Box::new([0u8; BOUNDARY_PAGE_SIZE]));
            page[in_page..in_page + take].copy_from_slice(&buf[..take]);
            let snapshot = **page;
            self.persist_page(page_idx, &snapshot);
            offset += take as u64;
            buf = &buf[take..];
        }
        Ok(())
    }
}

enum SelectiveSlot {
    Padding,
    Selected(Arc<Mutex<SelectedFileSlot>>),
    UnselectedBoundary(Mutex<BoundaryPageStore>),
}

/// 按需存储引擎（统一服务所有 BT / 磁力任务）：
/// - 下载期间所有选中文件均以 `.fg!` 临时扩展名落盘，完成后统一刷盘关句柄并原子重命名回正常文件名；
/// - 仅在用户下载目录中创建勾选文件及其父子目录；
/// - 对未勾选文件的跨边界 Piece 字节以 16 KB 稀疏页表存放在引擎私有缓存目录中，
///   确保下载全过程（初始化、传输中、暂停、完成）绝不在用户下载目录创建任何未选文件或空目录。
#[derive(Clone)]
struct SelectiveBtStorageFactory {
    output_folder: PathBuf,
    allow_overwrite: bool,
    selected_indices: Option<Arc<HashSet<usize>>>,
    boundary_dir: PathBuf,
    controller: Arc<BtStorageController>,
}

impl SelectiveBtStorageFactory {
    fn new(
        output_folder: PathBuf,
        allow_overwrite: bool,
        selected_indices: Option<HashSet<usize>>,
        boundary_dir: PathBuf,
        controller: Arc<BtStorageController>,
    ) -> Self {
        Self {
            output_folder,
            allow_overwrite,
            selected_indices: selected_indices.map(Arc::new),
            boundary_dir,
            controller,
        }
    }
}

impl StorageFactory for SelectiveBtStorageFactory {
    type Storage = SelectiveBtStorage;

    fn create(
        &self,
        _shared: &ManagedTorrentShared,
        _metadata: &TorrentMetadata,
    ) -> anyhow::Result<SelectiveBtStorage> {
        Ok(SelectiveBtStorage {
            output_folder: self.output_folder.clone(),
            allow_overwrite: self.allow_overwrite,
            selected_indices: self.selected_indices.clone(),
            boundary_dir: self.boundary_dir.clone(),
            controller: Arc::clone(&self.controller),
            slots: Vec::new(),
        })
    }

    fn clone_box(&self) -> BoxStorageFactory {
        self.clone().boxed()
    }
}

struct SelectiveBtStorage {
    output_folder: PathBuf,
    allow_overwrite: bool,
    selected_indices: Option<Arc<HashSet<usize>>>,
    boundary_dir: PathBuf,
    controller: Arc<BtStorageController>,
    slots: Vec<SelectiveSlot>,
}

impl TorrentStorage for SelectiveBtStorage {
    fn init(
        &mut self,
        _shared: &ManagedTorrentShared,
        metadata: &TorrentMetadata,
    ) -> anyhow::Result<()> {
        let mut slots = Vec::with_capacity(metadata.file_infos.len());
        let mut registered = Vec::new();
        for (idx, file_details) in metadata.file_infos.iter().enumerate() {
            if file_details.attrs.padding {
                slots.push(SelectiveSlot::Padding);
                continue;
            }
            if self
                .selected_indices
                .as_ref()
                .is_some_and(|set| !set.contains(&idx))
            {
                let cache_path = self.boundary_dir.join(format!("{idx}.pages"));
                slots.push(SelectiveSlot::UnselectedBoundary(Mutex::new(
                    BoundaryPageStore::new(file_details.len, cache_path),
                )));
                continue;
            }

            let final_path = self.output_folder.join(&file_details.relative_filename);
            let temp_path = bt_temp_file_path(&final_path);
            if let Some(parent) = temp_path.parent() {
                std::fs::create_dir_all(parent)?;
            }
            // 若重新加入任务时磁盘上已存在同名正式文件而尚无 .fg! 临时文件，
            // 先改名为 .fg! 就地复用校验，避免重复下载；校验完成后会自动改回正常文件名。
            if !temp_path.exists() && final_path.is_file() {
                std::fs::rename(&final_path, &temp_path)?;
            }
            let f = if self.allow_overwrite {
                OpenOptions::new()
                    .create(true)
                    .truncate(false)
                    .read(true)
                    .write(true)
                    .open(&temp_path)?
            } else {
                OpenOptions::new()
                    .create_new(true)
                    .write(true)
                    .open(&temp_path)?;
                OpenOptions::new()
                    .read(true)
                    .write(true)
                    .open(&temp_path)?
            };
            let slot_arc = Arc::new(Mutex::new(SelectedFileSlot {
                file: Some(f),
                temp_path,
                final_path,
                marked_sparse: false,
            }));
            registered.push((idx, Arc::clone(&slot_arc)));
            slots.push(SelectiveSlot::Selected(slot_arc));
        }
        self.controller.register_slots(registered);
        self.slots = slots;
        Ok(())
    }

    fn pread_exact(&self, file_id: usize, offset: u64, buf: &mut [u8]) -> anyhow::Result<()> {
        let slot = self
            .slots
            .get(file_id)
            .ok_or_else(|| anyhow::anyhow!("no such file slot {file_id}"))?;
        match slot {
            SelectiveSlot::Padding => {
                buf.fill(0);
                Ok(())
            }
            SelectiveSlot::UnselectedBoundary(store) => {
                let guard = store
                    .lock()
                    .map_err(|_| anyhow::anyhow!("boundary store poisoned"))?;
                guard.pread_exact(offset, buf)
            }
            SelectiveSlot::Selected(cell) => {
                let guard = cell
                    .lock()
                    .map_err(|_| anyhow::anyhow!("selected file slot poisoned"))?;
                let Some(f) = guard.file.as_ref() else {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::BrokenPipe,
                        "file handle closed",
                    )
                    .into());
                };
                f.pread_exact(offset, buf)
            }
        }
    }

    fn pwrite_all(&self, file_id: usize, offset: u64, buf: &[u8]) -> anyhow::Result<()> {
        let slot = self
            .slots
            .get(file_id)
            .ok_or_else(|| anyhow::anyhow!("no such file slot {file_id}"))?;
        match slot {
            SelectiveSlot::Padding => Ok(()),
            SelectiveSlot::UnselectedBoundary(store) => {
                let mut guard = store
                    .lock()
                    .map_err(|_| anyhow::anyhow!("boundary store poisoned"))?;
                guard.pwrite_all(offset, buf)
            }
            SelectiveSlot::Selected(cell) => {
                let mut guard = cell
                    .lock()
                    .map_err(|_| anyhow::anyhow!("selected file slot poisoned"))?;
                let marked = guard.marked_sparse;
                let Some(f) = guard.file.as_ref() else {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::BrokenPipe,
                        "file handle closed",
                    )
                    .into());
                };
                if !marked {
                    try_mark_file_sparse(f);
                    guard.marked_sparse = true;
                }
                let f = guard.file.as_ref().unwrap();
                f.pwrite_all(offset, buf)
            }
        }
    }

    fn pwrite_all_vectored(
        &self,
        file_id: usize,
        offset: u64,
        bufs: [IoSlice<'_>; 2],
    ) -> anyhow::Result<usize> {
        let mut cur = offset;
        let mut written = 0usize;
        for slice in bufs {
            if !slice.is_empty() {
                self.pwrite_all(file_id, cur, &slice)?;
                cur += slice.len() as u64;
                written += slice.len();
            }
        }
        Ok(written)
    }

    fn remove_file(&self, file_id: usize, filename: &Path) -> anyhow::Result<()> {
        if let Some(SelectiveSlot::Selected(cell)) = self.slots.get(file_id) {
            let (temp_path, final_path) = {
                let mut guard = cell
                    .lock()
                    .map_err(|_| anyhow::anyhow!("selected file slot poisoned"))?;
                guard.file = None;
                (guard.temp_path.clone(), guard.final_path.clone())
            };
            if temp_path.exists() {
                std::fs::remove_file(temp_path)?;
            }
            if final_path.exists() {
                std::fs::remove_file(final_path)?;
            }
        } else {
            let full = self.output_folder.join(filename);
            let temp = bt_temp_file_path(&full);
            if temp.exists() {
                std::fs::remove_file(temp)?;
            }
            if full.exists() {
                std::fs::remove_file(full)?;
            }
        }
        Ok(())
    }

    fn remove_directory_if_empty(&self, path: &Path) -> anyhow::Result<()> {
        let full = self.output_folder.join(path);
        if !full.is_dir() {
            return Ok(());
        }
        if std::fs::read_dir(&full)?.count() == 0 {
            std::fs::remove_dir(&full)?;
        }
        Ok(())
    }

    fn ensure_file_length(&self, file_id: usize, length: u64) -> anyhow::Result<()> {
        let Some(SelectiveSlot::Selected(cell)) = self.slots.get(file_id) else {
            return Ok(());
        };
        let mut guard = cell
            .lock()
            .map_err(|_| anyhow::anyhow!("selected file slot poisoned"))?;
        let marked = guard.marked_sparse;
        let Some(f) = guard.file.as_ref() else {
            return Ok(());
        };
        if !marked {
            try_mark_file_sparse(f);
            guard.marked_sparse = true;
        }
        guard.file.as_ref().unwrap().set_len(length)?;
        Ok(())
    }

    fn take(&self) -> anyhow::Result<Box<dyn TorrentStorage>> {
        let mut taken_slots = Vec::with_capacity(self.slots.len());
        let mut registered = Vec::new();
        for (idx, slot) in self.slots.iter().enumerate() {
            match slot {
                SelectiveSlot::Padding => taken_slots.push(SelectiveSlot::Padding),
                SelectiveSlot::UnselectedBoundary(store) => {
                    let mut guard = store
                        .lock()
                        .map_err(|_| anyhow::anyhow!("boundary store poisoned"))?;
                    let moved = BoundaryPageStore {
                        file_len: guard.file_len,
                        cache_path: guard.cache_path.clone(),
                        pages: std::mem::take(&mut guard.pages),
                    };
                    taken_slots.push(SelectiveSlot::UnselectedBoundary(Mutex::new(moved)));
                }
                SelectiveSlot::Selected(cell) => {
                    let mut guard = cell
                        .lock()
                        .map_err(|_| anyhow::anyhow!("selected file slot poisoned"))?;
                    let moved = Arc::new(Mutex::new(SelectedFileSlot {
                        file: guard.file.take(),
                        temp_path: guard.temp_path.clone(),
                        final_path: guard.final_path.clone(),
                        marked_sparse: guard.marked_sparse,
                    }));
                    registered.push((idx, Arc::clone(&moved)));
                    taken_slots.push(SelectiveSlot::Selected(moved));
                }
            }
        }
        self.controller.register_slots(registered);
        Ok(Box::new(SelectiveBtStorage {
            output_folder: self.output_folder.clone(),
            allow_overwrite: self.allow_overwrite,
            selected_indices: self.selected_indices.clone(),
            boundary_dir: self.boundary_dir.clone(),
            controller: Arc::clone(&self.controller),
            slots: taken_slots,
        }))
    }
}

#[derive(Debug, Clone, Default)]
pub struct BtLiveSnapshot {
    pub downloaded_bytes: u64,
    pub wire_fetched_bytes: u64,
    pub total_bytes: Option<u64>,
    pub uploaded_bytes: u64,
    pub download_speed_bps: u64,
    pub upload_speed_bps: u64,
    pub connected_peers: u32,
    pub seen_peers: u32,
    pub segments: Vec<Segment>,
}

/// 供 `DownloadManager` 100ms Tick 无锁/低开销采样的 BT 任务实时状态表
#[derive(Default)]
pub struct SharedBtProgress {
    inner: Mutex<BtLiveSnapshot>,
}

impl SharedBtProgress {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub fn update(&self, snap: BtLiveSnapshot) {
        if let Ok(mut g) = self.inner.lock() {
            *g = snap;
        }
    }

    pub fn snapshot(&self) -> BtLiveSnapshot {
        self.inner
            .lock()
            .map(|g| g.clone())
            .unwrap_or_default()
    }
}

#[derive(Debug, Clone)]
pub struct BtResolvedMeta {
    pub display_name: String,
    pub info_hash: String,
    pub total_bytes: Option<u64>,
}

#[derive(Debug, Clone)]
pub struct BtDownloadOutcome {
    pub final_size: u64,
    pub final_folder_name: String,
    pub single_selected_file: Option<PathBuf>,
}

/// 清洗 BT 任务文件夹名，确保 Windows 磁盘目录名安全且不会因尾随点/空格导致路径漂移
pub fn sanitize_bt_folder_name(raw: &str) -> String {
    let mut cleaned: String = raw
        .chars()
        .map(|c| {
            if matches!(c, '<' | '>' | ':' | '"' | '/' | '\\' | '|' | '?' | '*') || c.is_control() {
                '_'
            } else {
                c
            }
        })
        .collect();

    cleaned = cleaned.trim_start().to_string();
    while cleaned.ends_with(' ') || cleaned.ends_with('.') {
        cleaned.pop();
    }

    if cleaned.is_empty() || cleaned == "." || cleaned == ".." {
        return "bt_task".to_string();
    }

    let stem_upper = cleaned
        .split('.')
        .next()
        .unwrap_or(&cleaned)
        .to_ascii_uppercase();
    let is_reserved = matches!(
        stem_upper.as_str(),
        "CON"
            | "PRN"
            | "AUX"
            | "NUL"
            | "COM1"
            | "COM2"
            | "COM3"
            | "COM4"
            | "COM5"
            | "COM6"
            | "COM7"
            | "COM8"
            | "COM9"
            | "LPT1"
            | "LPT2"
            | "LPT3"
            | "LPT4"
            | "LPT5"
            | "LPT6"
            | "LPT7"
            | "LPT8"
            | "LPT9"
    );
    if is_reserved {
        format!("_{cleaned}")
    } else {
        cleaned
    }
}

/// 根据种子名称推导默认任务文件夹名：
/// - 多文件种子保留完整名称（如 `Season.01.1080p`）；
/// - 单文件种子优先去掉文件扩展名（如 `Ubuntu-24.04.iso` -> `Ubuntu-24.04`）。
pub fn derive_bt_task_folder_name(raw_name: &str, is_multi_file: bool) -> String {
    let trimmed = raw_name.trim();
    if !is_multi_file {
        if let Some(stem) = Path::new(trimmed).file_stem().and_then(|s| s.to_str()) {
            let s = stem.trim();
            if !s.is_empty() {
                return sanitize_bt_folder_name(s);
            }
        }
    }
    sanitize_bt_folder_name(trimmed)
}

/// 判断是否为无 `dn=` 名称的裸磁力初始占位名（`magnet_<hex>`）
pub fn is_bare_magnet_placeholder_name(name: &str) -> bool {
    name.strip_prefix("magnet_")
        .is_some_and(|rest| !rest.is_empty() && rest.bytes().all(|b| b.is_ascii_hexdigit()))
}

/// 校验种子相对路径仅包含普通路径段，杜绝路径穿越 (`..` / 绝对路径 / 盘符前缀)
pub fn is_safe_torrent_relative_path(path: &Path) -> bool {
    let mut has_normal = false;
    for comp in path.components() {
        match comp {
            Component::Normal(_) => has_normal = true,
            _ => return false,
        }
    }
    has_normal
}

fn normalize_display_rel_path(path: &Path) -> String {
    path.components()
        .filter_map(|c| match c {
            Component::Normal(os) => Some(os.to_string_lossy().into_owned()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("/")
}

fn build_bt_preview_from_validated<B: AsRef<[u8]>>(
    info_hash: String,
    info: &ValidatedTorrentMetaV1Info<B>,
    fallback_name: Option<&str>,
    cached_torrent_path: Option<PathBuf>,
    seen_peers: Vec<String>,
) -> CoreResult<BtTorrentPreview> {
    let mut files = Vec::new();
    let mut total_size: u64 = 0;

    for (idx, fd) in info.iter_file_details_ext().enumerate() {
        if fd.details.attrs().padding {
            continue;
        }
        let rel_path = fd.details.filename.to_pathbuf();
        let display_rel = normalize_display_rel_path(&rel_path);
        let size = fd.details.len;
        total_size = total_size.saturating_add(size);
        files.push(BtTorrentFileEntry {
            index: idx,
            relative_path: if display_rel.is_empty() {
                rel_path.to_string_lossy().into_owned()
            } else {
                display_rel
            },
            size,
        });
    }

    if files.is_empty() {
        return Err(CoreError::BitTorrent("种子中未包含有效文件".into()));
    }

    let is_multi_file = files.len() > 1;
    let raw_name = info
        .name()
        .map(|n| n.into_owned())
        .filter(|n| !n.trim().is_empty())
        .or_else(|| {
            fallback_name
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToOwned::to_owned)
        })
        .or_else(|| {
            files
                .first()
                .map(|f| f.relative_path.clone())
                .filter(|s| !s.trim().is_empty())
        })
        .unwrap_or_else(|| format!("torrent_{}", info_hash.chars().take(12).collect::<String>()));

    let suggested_name = derive_bt_task_folder_name(&raw_name, is_multi_file);

    Ok(BtTorrentPreview {
        suggested_name,
        info_hash,
        total_size,
        files,
        cached_torrent_path,
        seen_peers,
    })
}

/// 离线解析 `.torrent` 字节为文件列表预览（不启动 DHT/Session，毫秒级返回）
pub fn parse_bt_preview_from_bytes(
    bytes: &[u8],
    fallback_name: Option<&str>,
) -> CoreResult<BtTorrentPreview> {
    let parsed = torrent_from_bytes(bytes)
        .map_err(|e| CoreError::BitTorrent(format!("解析 .torrent 种子文件失败: {e:#}")))?
        .clone_to_owned(None);
    let info_hash = parsed.info_hash.as_string();
    let validated = parsed
        .info
        .data
        .validate()
        .map_err(|e| CoreError::BitTorrent(format!("校验种子元数据失败: {e:#}")))?;

    build_bt_preview_from_validated(info_hash, &validated, fallback_name, None, Vec::new())
}

/// 解析本地 `.torrent` 中的非 padding 相对路径列表（供历史散落文件清理复用）
pub fn read_torrent_relative_paths(torrent_path: &Path) -> Option<Vec<PathBuf>> {
    let bytes = std::fs::read(torrent_path).ok()?;
    let parsed = torrent_from_bytes(&bytes).ok()?.clone_to_owned(None);
    let validated = parsed.info.data.validate().ok()?;
    let paths: Vec<PathBuf> = validated
        .iter_file_details_ext()
        .filter(|fd| !fd.details.attrs().padding)
        .map(|fd| fd.details.filename.to_pathbuf())
        .filter(|p| is_safe_torrent_relative_path(p))
        .collect();
    (!paths.is_empty()).then_some(paths)
}

/// 若目标为本地存在的 `.torrent` 文件，快速提取建议任务文件夹名
pub fn peek_local_torrent_suggested_name(raw_target: &str) -> Option<String> {
    let trimmed = raw_target.trim();
    let lower = trimmed.to_ascii_lowercase();
    if lower.starts_with("magnet:")
        || lower.starts_with("http://")
        || lower.starts_with("https://")
        || (trimmed.len() == 40 && trimmed.bytes().all(|b| b.is_ascii_hexdigit()))
    {
        return None;
    }
    let path_str = strip_file_uri_prefix(trimmed);
    let bytes = std::fs::read(&path_str).ok()?;
    let fallback = Path::new(&path_str)
        .file_stem()
        .and_then(|s| s.to_str())
        .map(|s| percent_decode_str(s).decode_utf8_lossy().into_owned());
    parse_bt_preview_from_bytes(&bytes, fallback.as_deref())
        .ok()
        .map(|p| p.suggested_name)
}

fn cache_torrent_bytes(cache_dir: &Path, info_hash: &str, bytes: &[u8]) -> Option<PathBuf> {
    let clean_hash: String = info_hash
        .chars()
        .filter(|c| c.is_ascii_hexdigit())
        .collect::<String>()
        .to_ascii_lowercase();
    if clean_hash.len() != 40 || bytes.is_empty() {
        return None;
    }
    let _ = std::fs::create_dir_all(cache_dir);
    let dest = cache_dir.join(format!("{clean_hash}.torrent"));
    if std::fs::write(&dest, bytes).is_ok() {
        Some(dest)
    } else {
        None
    }
}

fn cached_torrent_path_if_exists(cache_dir: &Path, info_hash: &str) -> Option<PathBuf> {
    let clean_hash: String = info_hash
        .chars()
        .filter(|c| c.is_ascii_hexdigit())
        .collect::<String>()
        .to_ascii_lowercase();
    if clean_hash.len() != 40 {
        return None;
    }
    let p = cache_dir.join(format!("{clean_hash}.torrent"));
    p.is_file().then_some(p)
}

fn parse_magnet_info_hash_and_trackers(raw_target: &str) -> Option<(String, Vec<String>, Option<String>)> {
    let trimmed = raw_target.trim();
    let magnet_str = if trimmed.len() == 40 && trimmed.bytes().all(|b| b.is_ascii_hexdigit()) {
        format!("magnet:?xt=urn:btih:{trimmed}")
    } else if trimmed.to_ascii_lowercase().starts_with("magnet:") {
        trimmed.to_string()
    } else {
        return None;
    };
    let magnet = Magnet::parse(&magnet_str).ok()?;
    let id20 = magnet.as_id20()?;
    Some((id20.as_string().to_ascii_lowercase(), magnet.trackers, magnet.name))
}

async fn fetch_remote_torrent_bytes(
    client: &reqwest::Client,
    url: &str,
    headers: &RequestHeaders,
    cancel_token: &CancelToken,
) -> CoreResult<Vec<u8>> {
    let mut req = client.get(url).timeout(Duration::from_secs(30));
    if let Some(ua) = headers.user_agent.as_deref().filter(|s| !s.trim().is_empty()) {
        req = req.header(reqwest::header::USER_AGENT, ua.trim());
    }
    if let Some(referer) = headers.referer.as_deref().filter(|s| !s.trim().is_empty()) {
        req = req.header(reqwest::header::REFERER, referer.trim());
    }
    if let Some(cookie) = headers.cookie.as_deref().filter(|s| !s.trim().is_empty()) {
        req = req.header(reqwest::header::COOKIE, cookie.trim());
    }
    if let Some(auth) = headers.authorization.as_deref().filter(|s| !s.trim().is_empty()) {
        req = req.header(reqwest::header::AUTHORIZATION, auth.trim());
    }
    for (k, v) in &headers.extra {
        if !k.trim().is_empty() && !v.trim().is_empty() {
            req = req.header(k.trim(), v.trim());
        }
    }

    let resp = tokio::select! {
        _ = cancel_token.cancelled() => return Err(CoreError::Cancelled),
        r = req.send() => r.map_err(|e| CoreError::BitTorrent(format!("下载远程种子失败: {e}")))?,
    };
    if !resp.status().is_success() {
        return Err(CoreError::BitTorrent(format!(
            "远程种子服务器返回 HTTP {}",
            resp.status()
        )));
    }

    let mut bytes = Vec::new();
    let mut stream = resp.bytes_stream();
    loop {
        let maybe_chunk = tokio::select! {
            _ = cancel_token.cancelled() => return Err(CoreError::Cancelled),
            c = stream.next() => c,
        };
        let Some(chunk_res) = maybe_chunk else {
            break;
        };
        let chunk = chunk_res
            .map_err(|e| CoreError::BitTorrent(format!("读取远程种子内容失败: {e}")))?;
        if bytes.len().saturating_add(chunk.len()) > MAX_REMOTE_TORRENT_BYTES {
            return Err(CoreError::BitTorrent(
                "远程种子文件超过 32 MB 上限，请确认链接是否为有效的 .torrent 文件".into(),
            ));
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

/// 预解析 BT 目标（本地 `.torrent`、远程 `http(s)://.../.torrent`、`magnet:` 或 40 位 InfoHash），
/// 返回种子文件列表并缓存 `.torrent` 元数据以便后续点击“开始下载”时秒级启动。
pub async fn inspect_bt_target(
    bt_mgr: BtSessionManager,
    client: reqwest::Client,
    target: String,
    headers: RequestHeaders,
    extra_mirrors: Vec<String>,
    torrents_cache_dir: PathBuf,
    cancel_token: CancelToken,
) -> CoreResult<BtTorrentPreview> {
    let trimmed = target.trim().to_string();
    if trimmed.is_empty() {
        return Err(CoreError::BitTorrent("种子路径或磁力链接不能为空".into()));
    }
    let lower = trimmed.to_ascii_lowercase();

    // 1. 远程 HTTP(S) .torrent 链接：复用代理客户端与请求头下载并缓存
    if lower.starts_with("http://") || lower.starts_with("https://") {
        let bytes = fetch_remote_torrent_bytes(&client, &trimmed, &headers, &cancel_token).await?;
        let fallback_name = url::Url::parse(&trimmed)
            .ok()
            .and_then(|u| {
                u.path_segments()
                    .and_then(|mut s| s.rfind(|seg| !seg.is_empty()))
                    .map(|s| percent_decode_str(s).decode_utf8_lossy().into_owned())
            })
            .map(|n| {
                n.strip_suffix(".torrent")
                    .or_else(|| n.strip_suffix(".TORRENT"))
                    .unwrap_or(&n)
                    .to_string()
            });
        let mut preview = parse_bt_preview_from_bytes(&bytes, fallback_name.as_deref())?;
        preview.cached_torrent_path =
            cache_torrent_bytes(&torrents_cache_dir, &preview.info_hash, &bytes);
        return Ok(preview);
    }

    // 2. Magnet 磁力链接或 40 位 InfoHash：优先命中本地缓存，否则通过 librqbit list_only 解析 BEP-0009 元数据
    if let Some((info_hash_hex, _magnet_trackers, magnet_dn)) =
        parse_magnet_info_hash_and_trackers(&trimmed)
    {
        if let Some(cached_path) = cached_torrent_path_if_exists(&torrents_cache_dir, &info_hash_hex)
        {
            if let Ok(bytes) = std::fs::read(&cached_path) {
                let fallback = magnet_dn
                    .as_deref()
                    .filter(|s| !s.trim().is_empty())
                    .map(ToOwned::to_owned);
                if let Ok(mut preview) =
                    parse_bt_preview_from_bytes(&bytes, fallback.as_deref())
                {
                    preview.cached_torrent_path = Some(cached_path);
                    return Ok(preview);
                }
            }
        }

        let session = tokio::select! {
            _ = cancel_token.cancelled() => return Err(CoreError::Cancelled),
            r = bt_mgr.get_or_init() => r?,
        };
        let global_trackers = bt_mgr.extra_trackers();
        let merged_trackers = merge_task_and_global_trackers(&extra_mirrors, &global_trackers);
        let initial_peers = extract_initial_peers(&trimmed, &extra_mirrors);
        let add_src = build_add_torrent_source(&trimmed, &merged_trackers)?;

        let add_opts = AddTorrentOptions {
            list_only: true,
            initial_peers: (!initial_peers.is_empty()).then_some(initial_peers),
            trackers: (!merged_trackers.is_empty()).then_some(merged_trackers),
            ..Default::default()
        };

        let add_resp = tokio::select! {
            _ = cancel_token.cancelled() => return Err(CoreError::Cancelled),
            r = session.add_torrent(add_src, Some(add_opts)) => {
                r.map_err(|e| CoreError::BitTorrent(format!("解析磁力链接元数据失败: {e:#}")))?
            }
        };

        let AddTorrentResponse::ListOnly(list_resp) = add_resp else {
            return Err(CoreError::BitTorrent("BT 引擎未返回文件列表预览".into()));
        };

        let info_hash_str = list_resp.info_hash.as_string();
        let cached_path =
            cache_torrent_bytes(&torrents_cache_dir, &info_hash_str, &list_resp.torrent_bytes);
        let seen_peers = list_resp
            .seen_peers
            .into_iter()
            .map(|a| a.to_string())
            .collect();
        let fallback_name = magnet_dn.or_else(|| Some(extract_provisional_bt_name(&trimmed)));
        return build_bt_preview_from_validated(
            info_hash_str,
            &list_resp.info,
            fallback_name.as_deref(),
            cached_path,
            seen_peers,
        );
    }

    // 3. 本地 .torrent 文件：离线毫秒级解析
    let path_str = strip_file_uri_prefix(&trimmed);
    let path_for_io = path_str.clone();
    let res = tokio::task::spawn_blocking(move || {
        let bytes = std::fs::read(&path_for_io).map_err(|e| {
            CoreError::BitTorrent(format!("读取本地种子文件 '{path_for_io}' 失败: {e}"))
        })?;
        let fallback = Path::new(&path_for_io)
            .file_stem()
            .and_then(|s| s.to_str())
            .map(|s| percent_decode_str(s).decode_utf8_lossy().into_owned());
        let mut preview = parse_bt_preview_from_bytes(&bytes, fallback.as_deref())?;
        preview.cached_torrent_path = Some(PathBuf::from(&path_for_io));
        Ok::<BtTorrentPreview, CoreError>(preview)
    })
    .await
    .map_err(|e| CoreError::BitTorrent(format!("种子解析线程异常: {e}")))?;

    res
}

/// 懒加载的全局共享 `librqbit::Session` 宿主（仅当用户首次执行 BT / 磁力任务时按需初始化 DHT 与监听端口）
#[derive(Clone)]
pub struct BtSessionManager {
    cell: Arc<OnceCell<Arc<Session>>>,
    session_dir: PathBuf,
    disable_dht: bool,
    socks_proxy_url: Arc<Mutex<Option<String>>>,
    extra_trackers: Arc<Mutex<Vec<String>>>,
}

impl BtSessionManager {
    pub fn new(session_dir: PathBuf, disable_dht: bool, socks_proxy_url: Option<String>) -> Self {
        Self {
            cell: Arc::new(OnceCell::new()),
            session_dir,
            disable_dht,
            socks_proxy_url: Arc::new(Mutex::new(socks_proxy_url)),
            extra_trackers: Arc::new(Mutex::new(Vec::new())),
        }
    }

    pub fn update_socks_proxy(&self, socks_proxy_url: Option<String>) {
        if let Ok(mut guard) = self.socks_proxy_url.lock() {
            *guard = socks_proxy_url;
        }
    }

    pub fn set_extra_trackers(&self, trackers: Vec<String>) {
        if let Ok(mut guard) = self.extra_trackers.lock() {
            *guard = trackers;
        }
    }

    pub fn extra_trackers(&self) -> Vec<String> {
        self.extra_trackers
            .lock()
            .map(|g| g.clone())
            .unwrap_or_default()
    }

    pub async fn get_or_init(&self) -> CoreResult<Arc<Session>> {
        let dir = self.session_dir.clone();
        let disable_dht = self.disable_dht;
        let socks_url = self
            .socks_proxy_url
            .lock()
            .ok()
            .and_then(|g| g.clone());

        self.cell
            .get_or_try_init(|| async move {
                let _ = std::fs::create_dir_all(&dir);

                let dht_cfg = if disable_dht {
                    None
                } else {
                    Some(DhtSessionConfig {
                        bootstrap_addrs: None,
                        port: None,
                        persistence: Some(DhtPersistenceConfig {
                            dump_interval: Some(Duration::from_secs(60)),
                            config_filename: Some(dir.join("dht_routing.json")),
                        }),
                    })
                };

                let opts = SessionOptions {
                    dht: dht_cfg,
                    persistence: None,
                    fastresume: false,
                    listen: Some(ListenerOptions {
                        mode: if disable_dht {
                            ListenerMode::TcpOnly
                        } else {
                            ListenerMode::TcpAndUtp
                        },
                        listen_addr: ([0, 0, 0, 0], 0).into(),
                        enable_upnp_port_forwarding: false,
                        ipv4_only: disable_dht,
                        ..Default::default()
                    }),
                    connect: Some(ConnectionOptions {
                        proxy_url: socks_url.clone(),
                        enable_tcp: true,
                        peer_opts: Some(tuned_bt_peer_options()),
                    }),
                    disable_local_service_discovery: disable_dht,
                    ipv4_only: disable_dht,
                    client_name_and_version: Some(concat!("Neojet ", env!("CARGO_PKG_VERSION")).into()),
                    ..Default::default()
                };

                match Session::new_with_opts(dir.clone(), opts).await {
                    Ok(s) => Ok(s),
                    Err(first_err) if !disable_dht => {
                        tracing::warn!(
                            "初始化持久化双栈 BT Session 失败 ({first_err:#})，回退无状态 IPv4 模式"
                        );
                        let fallback_opts = SessionOptions {
                            dht: Some(DhtSessionConfig {
                                bootstrap_addrs: None,
                                port: None,
                                persistence: None,
                            }),
                            persistence: None,
                            listen: Some(ListenerOptions {
                                mode: ListenerMode::TcpOnly,
                                listen_addr: ([0, 0, 0, 0], 0).into(),
                                enable_upnp_port_forwarding: false,
                                ipv4_only: true,
                                ..Default::default()
                            }),
                            connect: Some(ConnectionOptions {
                                proxy_url: socks_url,
                                enable_tcp: true,
                                peer_opts: Some(tuned_bt_peer_options()),
                            }),
                            ipv4_only: true,
                            client_name_and_version: Some(concat!("Neojet ", env!("CARGO_PKG_VERSION")).into()),
                            ..Default::default()
                        };
                        Session::new_with_opts(dir, fallback_opts)
                            .await
                            .map_err(|e| CoreError::BitTorrent(format!("BT 引擎初始化失败: {e:#}")))
                    }
                    Err(e) => Err(CoreError::BitTorrent(format!("BT 引擎初始化失败: {e:#}"))),
                }
            })
            .await
            .cloned()
    }

    pub async fn shutdown(&self) {
        if let Some(session) = self.cell.get() {
            session.stop().await;
        }
    }
}

/// 从磁力链接提取预览名称 (`dn=`) 或 `btih` 短哈希作为初始占位文件名
pub fn extract_provisional_bt_name(raw_target: &str) -> String {
    let trimmed = raw_target.trim();
    let lower = trimmed.to_ascii_lowercase();

    if lower.starts_with("magnet:") {
        if let Some((_, query)) = trimmed.split_once('?') {
            let mut btih_short: Option<String> = None;
            for pair in query.split('&') {
                if let Some((k, v)) = pair.split_once('=') {
                    if k.eq_ignore_ascii_case("dn") && !v.is_empty() {
                        let plus_fixed = v.replace('+', " ");
                        let decoded = percent_decode_str(&plus_fixed)
                            .decode_utf8_lossy()
                            .trim()
                            .to_string();
                        if !decoded.is_empty() {
                            return decoded;
                        }
                    } else if k.eq_ignore_ascii_case("xt") {
                        if let Some(hash) = v.rsplit(':').next() {
                            let clean: String = hash.chars().take(12).collect();
                            if !clean.is_empty() {
                                btih_short = Some(clean);
                            }
                        }
                    }
                }
            }
            if let Some(h) = btih_short {
                return format!("magnet_{h}");
            }
        }
        return format!("magnet_{}", Utc::now().timestamp());
    }

    let local_path = strip_file_uri_prefix(trimmed);
    Path::new(&local_path)
        .file_stem()
        .and_then(|s| s.to_str())
        .map(|s| percent_decode_str(s).decode_utf8_lossy().into_owned())
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| format!("torrent_{}", Utc::now().timestamp()))
}

/// 从磁力链接 `x.pe=` 参数或 `mirror_urls` 中的 `ip:port` 提取直连初始 Peer 列表（支持 BEP-0009）
pub fn extract_initial_peers(raw_target: &str, extra_mirrors: &[String]) -> Vec<SocketAddr> {
    let mut peers = Vec::new();
    let trimmed = raw_target.trim();

    if trimmed.to_ascii_lowercase().starts_with("magnet:") {
        if let Some((_, query)) = trimmed.split_once('?') {
            for pair in query.split('&') {
                if let Some((k, v)) = pair.split_once('=') {
                    if k.eq_ignore_ascii_case("x.pe") || k.eq_ignore_ascii_case("pe") {
                        let decoded = percent_decode_str(v).decode_utf8_lossy();
                        if let Ok(addr) = decoded.trim().parse::<SocketAddr>() {
                            if !peers.contains(&addr) {
                                peers.push(addr);
                            }
                        }
                    }
                }
            }
        }
    }

    for item in extra_mirrors {
        let candidate = item
            .trim()
            .trim_start_matches("peer://")
            .trim_start_matches("bt://");
        if let Ok(addr) = candidate.parse::<SocketAddr>() {
            if !peers.contains(&addr) {
                peers.push(addr);
            }
        }
    }

    peers
}

fn strip_file_uri_prefix(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.to_ascii_lowercase().starts_with("file://") {
        if let Ok(u) = url::Url::parse(trimmed) {
            if let Ok(p) = u.to_file_path() {
                return p.to_string_lossy().into_owned();
            }
        }
    }
    trimmed.trim_matches('"').to_string()
}

/// 合并单任务附加 Tracker（`mirror_urls`）与全局订阅/自定义 Tracker，校验并去重
pub fn merge_task_and_global_trackers(
    task_mirrors: &[String],
    global_trackers: &[String],
) -> Vec<String> {
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    for raw in task_mirrors.iter().chain(global_trackers.iter()) {
        if let Ok(valid) = validate_single_tracker_url(raw) {
            if seen.insert(valid.clone()) {
                out.push(valid);
                if out.len() >= MAX_EXTRA_BT_TRACKERS {
                    break;
                }
            }
        }
    }
    out
}

/// 将额外 Tracker 作为 `&tr=` 参数注入磁力链接（弥补 `librqbit` 9.x 在 Magnet 分支忽略 `AddTorrentOptions::trackers` 的限制）
pub fn augment_magnet_with_trackers(magnet_uri: &str, extra_trackers: &[String]) -> String {
    if extra_trackers.is_empty() {
        return magnet_uri.to_string();
    }
    let mut existing = HashSet::new();
    if let Ok(parsed) = url::Url::parse(magnet_uri) {
        for (k, v) in parsed.query_pairs() {
            if k.eq_ignore_ascii_case("tr") {
                existing.insert(v.trim().to_string());
            }
        }
    }

    let mut out = magnet_uri.to_string();
    let mut has_query = out.contains('?');
    for raw in extra_trackers {
        let tr = raw.trim();
        if tr.is_empty() || !existing.insert(tr.to_string()) {
            continue;
        }
        let encoded: String = url::form_urlencoded::byte_serialize(tr.as_bytes()).collect();
        out.push(if has_query { '&' } else { '?' });
        has_query = true;
        out.push_str("tr=");
        out.push_str(&encoded);
    }
    out
}

/// 拉取并解析远程 Tracker 订阅列表（遵循全局 HTTP 客户端与代理设置，限制最大响应 2 MB）
pub async fn fetch_tracker_subscription_list(
    client: &reqwest::Client,
    sub_url: &str,
) -> CoreResult<Vec<String>> {
    let clean_url = validate_tracker_subscription_url(sub_url).map_err(CoreError::BitTorrent)?;
    let resp = client
        .get(&clean_url)
        .timeout(Duration::from_secs(20))
        .send()
        .await
        .map_err(|e| CoreError::BitTorrent(format!("拉取订阅失败: {e}")))?;

    if !resp.status().is_success() {
        return Err(CoreError::BitTorrent(format!(
            "订阅服务器返回 HTTP {}",
            resp.status()
        )));
    }

    let mut bytes = Vec::new();
    let mut stream = resp.bytes_stream();
    while let Some(chunk_res) = stream.next().await {
        let chunk = chunk_res
            .map_err(|e| CoreError::BitTorrent(format!("读取订阅响应内容失败: {e}")))?;
        if bytes.len().saturating_add(chunk.len()) > MAX_TRACKER_SUB_BYTES {
            return Err(CoreError::BitTorrent(
                "订阅响应体积超过 2 MB 上限，请检查是否为纯文本 Tracker 列表".into(),
            ));
        }
        bytes.extend_from_slice(&chunk);
    }

    let body_text = String::from_utf8_lossy(&bytes);
    let trackers = parse_subscription_trackers_body(&body_text);
    if trackers.is_empty() {
        let lower = body_text.to_ascii_lowercase();
        if lower.contains("<html") || lower.contains("<!doctype html") {
            return Err(CoreError::BitTorrent(
                "订阅地址返回了 HTML 网页而非纯文本列表，请使用 raw 纯文本直链".into(),
            ));
        }
        return Err(CoreError::BitTorrent(
            "未从该订阅地址解析到任何有效的 http(s)/udp Tracker".into(),
        ));
    }

    Ok(trackers)
}

fn build_add_torrent_source(
    raw_target: &str,
    extra_trackers: &[String],
) -> CoreResult<AddTorrent<'static>> {
    let trimmed = raw_target.trim();
    let lower = trimmed.to_ascii_lowercase();

    if lower.starts_with("magnet:") {
        let augmented = augment_magnet_with_trackers(trimmed, extra_trackers);
        return Ok(AddTorrent::from_url(augmented));
    }

    if lower.starts_with("http://") || lower.starts_with("https://") {
        return Ok(AddTorrent::from_url(trimmed.to_string()));
    }

    if trimmed.len() == 40 && trimmed.bytes().all(|b| b.is_ascii_hexdigit()) {
        let base = format!("magnet:?xt=urn:btih:{trimmed}");
        let augmented = augment_magnet_with_trackers(&base, extra_trackers);
        return Ok(AddTorrent::from_url(augmented));
    }

    let path_str = strip_file_uri_prefix(trimmed);
    let bytes = std::fs::read(&path_str).map_err(|e| {
        CoreError::BitTorrent(format!("读取本地种子文件 '{path_str}' 失败: {e}"))
    })?;
    Ok(AddTorrent::from_bytes(bytes))
}

/// 将 `librqbit` 的 Piece 完成位图映射为最多 240 个虚拟 `Segment`，驱动 FlashGet 经典 240 格区块图实时点亮
/// 当 `handle.only_files()` 仅选中了部分文件时，仅统计所选文件的分片区间，使进度图能够均匀点亮至 100%。
pub fn map_bt_pieces_to_segments(
    api: &Api,
    handle: &Arc<ManagedTorrent>,
    total_bytes: u64,
    is_live_transferring: bool,
) -> Vec<Segment> {
    if total_bytes == 0 {
        return Vec::new();
    }

    let Ok((bf, total_pieces)) = api.api_dump_haves(TorrentIdOrHash::Id(handle.id())) else {
        return Vec::new();
    };
    if total_pieces == 0 {
        return Vec::new();
    }

    let piece_indices: Vec<usize> = if let Some(selected) = handle.only_files() {
        let sel_set: HashSet<usize> = selected.into_iter().collect();
        let mut collected = handle
            .with_metadata(|meta| {
                let mut v = Vec::new();
                for (idx, fi) in meta.file_infos.iter().enumerate() {
                    if sel_set.contains(&idx) && !fi.attrs.padding {
                        for p in fi.piece_range_usize() {
                            if p < total_pieces as usize {
                                v.push(p);
                            }
                        }
                    }
                }
                v
            })
            .unwrap_or_default();
        collected.sort_unstable();
        collected.dedup();
        if collected.is_empty() {
            (0..total_pieces as usize).collect()
        } else {
            collected
        }
    } else {
        (0..total_pieces as usize).collect()
    };

    let active_piece_count = piece_indices.len();
    let buckets = active_piece_count.clamp(1, MAX_BT_DISPLAY_BUCKETS);
    let mut segments = Vec::with_capacity(buckets);
    let mut marked_active_head = false;

    for b in 0..buckets {
        let p_start = (b * active_piece_count) / buckets;
        let p_end = (((b + 1) * active_piece_count) / buckets)
            .max(p_start + 1)
            .min(active_piece_count);
        let piece_span = (p_end - p_start).max(1);

        let mut have_cnt = 0usize;
        for &p in &piece_indices[p_start..p_end] {
            if bf.get(p).as_deref() == Some(&true) {
                have_cnt += 1;
            }
        }

        let start_byte = (b as u64 * total_bytes) / (buckets as u64);
        let end_byte = if b + 1 == buckets {
            total_bytes - 1
        } else {
            (((b + 1) as u64 * total_bytes) / (buckets as u64))
                .saturating_sub(1)
                .max(start_byte)
        };
        let byte_span = end_byte - start_byte + 1;

        let (current_byte, status) = if have_cnt >= piece_span {
            (end_byte + 1, SegmentStatus::Completed)
        } else if have_cnt > 0 {
            let partial = ((byte_span as u128 * have_cnt as u128) / piece_span as u128) as u64;
            let cur = (start_byte + partial).min(end_byte);
            let st = if is_live_transferring {
                marked_active_head = true;
                SegmentStatus::Active
            } else {
                SegmentStatus::Pending
            };
            (cur, st)
        } else if is_live_transferring && !marked_active_head {
            marked_active_head = true;
            (start_byte, SegmentStatus::Active)
        } else {
            (start_byte, SegmentStatus::Pending)
        };

        segments.push(Segment {
            index: b as u16,
            start_byte,
            current_byte,
            end_byte,
            status,
        });
    }

    segments
}

/// 清理 `librqbit` 初始化时为未勾选文件创建的 0 字节占位文件及由此产生的空子目录（保留 `target_folder` 本身）
fn prune_unselected_bt_files(target_folder: &Path, unselected_rel_paths: &[PathBuf]) {
    if unselected_rel_paths.is_empty() {
        return;
    }

    let mut parent_dirs: HashSet<PathBuf> = HashSet::new();

    for rel in unselected_rel_paths {
        if !is_safe_torrent_relative_path(rel) {
            continue;
        }
        let full = target_folder.join(rel);
        let temp_full = bt_temp_file_path(&full);
        for candidate in [&temp_full, &full] {
            if candidate.is_file() {
                for attempt in 0..5 {
                    match std::fs::remove_file(candidate) {
                        Ok(()) => break,
                        Err(e) if e.kind() == std::io::ErrorKind::NotFound => break,
                        Err(e) => {
                            if attempt == 4 {
                                tracing::warn!(
                                    "清理未勾选 BT 占位文件失败 ({}): {e}",
                                    candidate.display()
                                );
                            } else {
                                std::thread::sleep(Duration::from_millis(30));
                            }
                        }
                    }
                }
            }
        }
        let mut cur = rel.parent();
        while let Some(p) = cur {
            if p.as_os_str().is_empty() {
                break;
            }
            parent_dirs.insert(p.to_path_buf());
            cur = p.parent();
        }
    }

    let mut sorted_dirs: Vec<PathBuf> = parent_dirs.into_iter().collect();
    sorted_dirs.sort_by_key(|p| std::cmp::Reverse(p.components().count()));
    for dir_rel in sorted_dirs {
        let dir_full = target_folder.join(dir_rel);
        if dir_full.is_dir() {
            if let Ok(mut entries) = std::fs::read_dir(&dir_full) {
                if entries.next().is_none() {
                    let _ = std::fs::remove_dir(&dir_full);
                }
            }
        }
    }
}

/// 在下载完成且释放句柄后，从 metadata 提取：
/// (未选文件相对路径列表, 唯一选中文件相对路径, 种子默认文件夹名)
fn collect_completion_metadata(
    handle: &Arc<ManagedTorrent>,
    selected_filter: Option<&[usize]>,
) -> (Vec<PathBuf>, Option<PathBuf>, Option<String>) {
    let sel_set: Option<HashSet<usize>> =
        selected_filter.map(|v| v.iter().copied().collect());

    let (unselected, selected_files, torrent_name) = handle
        .with_metadata(|meta| {
            let mut unselected = Vec::new();
            let mut selected_files = Vec::new();
            for (idx, fi) in meta.file_infos.iter().enumerate() {
                if fi.attrs.padding {
                    continue;
                }
                let is_selected = sel_set
                    .as_ref()
                    .is_none_or(|s| s.contains(&idx));
                if is_selected {
                    selected_files.push(fi.relative_filename.clone());
                } else {
                    unselected.push(fi.relative_filename.clone());
                }
            }
            let t_name = meta
                .info
                .name()
                .map(|n| n.into_owned())
                .filter(|n| !n.trim().is_empty());
            (unselected, selected_files, t_name)
        })
        .unwrap_or_default();

    let single_selected = if selected_files.len() == 1 {
        selected_files.into_iter().next()
    } else {
        None
    };
    let suggested_folder = torrent_name
        .or_else(|| handle.name().filter(|n| !n.trim().is_empty()))
        .map(|raw| derive_bt_task_folder_name(&raw, single_selected.is_none()));

    (unselected, single_selected, suggested_folder)
}

async fn resolve_add_torrent_source_with_cache(
    client: &reqwest::Client,
    task: &DownloadTask,
    merged_trackers: &[String],
    torrents_cache_dir: &Path,
    cancel_token: &CancelToken,
) -> CoreResult<AddTorrent<'static>> {
    let trimmed = task.url.trim();
    let lower = trimmed.to_ascii_lowercase();

    // 1. Magnet / 40 位 InfoHash：优先命中缓存的 .torrent，避免二次 BEP-0009 握手
    if let Some((info_hash_hex, magnet_trackers, _)) = parse_magnet_info_hash_and_trackers(trimmed) {
        if let Some(cached) = cached_torrent_path_if_exists(torrents_cache_dir, &info_hash_hex) {
            if let Ok(bytes) = std::fs::read(&cached) {
                let _ = magnet_trackers;
                return Ok(AddTorrent::from_bytes(bytes));
            }
        }
        return build_add_torrent_source(trimmed, merged_trackers);
    }

    // 2. 远程 HTTP(S) .torrent：优先复用缓存，否则用代理客户端下载并缓存
    if lower.starts_with("http://") || lower.starts_with("https://") {
        if let Some(hash) = task.bt_info_hash.as_deref() {
            if let Some(cached) = cached_torrent_path_if_exists(torrents_cache_dir, hash) {
                if let Ok(bytes) = std::fs::read(&cached) {
                    return Ok(AddTorrent::from_bytes(bytes));
                }
            }
        }
        let bytes = fetch_remote_torrent_bytes(client, trimmed, &task.headers, cancel_token).await?;
        if let Ok(preview) = parse_bt_preview_from_bytes(&bytes, None) {
            let _ = cache_torrent_bytes(torrents_cache_dir, &preview.info_hash, &bytes);
        }
        return Ok(AddTorrent::from_bytes(bytes));
    }

    // 3. 本地 .torrent 文件：原路径缺失时回退缓存
    let path_str = strip_file_uri_prefix(trimmed);
    match std::fs::read(&path_str) {
        Ok(bytes) => Ok(AddTorrent::from_bytes(bytes)),
        Err(orig_err) => {
            if let Some(hash) = task.bt_info_hash.as_deref() {
                if let Some(cached) = cached_torrent_path_if_exists(torrents_cache_dir, hash) {
                    if let Ok(bytes) = std::fs::read(&cached) {
                        return Ok(AddTorrent::from_bytes(bytes));
                    }
                }
            }
            Err(CoreError::BitTorrent(format!(
                "读取本地种子文件 '{path_str}' 失败: {orig_err}"
            )))
        }
    }
}

/// BT 低速自动 WebSeed 桥接配置
#[derive(Clone)]
pub struct BtP2spAssistConfig {
    pub trigger: CancelToken,
    pub client_pool: crate::http_driver::HttpClientPool,
    pub limiter: crate::limiter::HierarchicalLimiter,
}

/// 执行完整的 BT / 磁力链接下载生命周期：元数据解析 -> 任务同名文件夹落盘 -> 分片校验 -> P2P 传输监控 -> 低速 WebSeed 桥接 -> 清理未选占位文件 -> 完成通知
#[allow(clippy::too_many_arguments)]
pub async fn execute_bt_download<F>(
    bt_mgr: BtSessionManager,
    client: reqwest::Client,
    torrents_cache_dir: PathBuf,
    disk_cache_mb: u32,
    task: DownloadTask,
    bt_progress: Arc<SharedBtProgress>,
    p2sp_ctx: Option<BtP2spAssistConfig>,
    event_tx: UnboundedSender<EngineEvent>,
    cancel_token: CancelToken,
    on_resolved: F,
) -> CoreResult<BtDownloadOutcome>
where
    F: FnOnce(BtResolvedMeta) + Send + 'static,
{
    if task.bt_only_files.as_ref().is_some_and(|v| v.is_empty()) {
        return Err(CoreError::BitTorrent("未选择任何要下载的文件".into()));
    }

    let target_folder = task.target_path();
    std::fs::create_dir_all(&target_folder)?;
    let session = bt_mgr.get_or_init().await?;
    let api = Api::new(Arc::clone(&session), None);

    let global_trackers = bt_mgr.extra_trackers();
    let magnet_trackers = parse_magnet_info_hash_and_trackers(&task.url)
        .map(|(_, trs, _)| trs)
        .unwrap_or_default();
    let mut task_plus_magnet = task.mirror_urls.clone();
    for tr in magnet_trackers {
        if !task_plus_magnet.contains(&tr) {
            task_plus_magnet.push(tr);
        }
    }
    let merged_trackers = merge_task_and_global_trackers(&task_plus_magnet, &global_trackers);

    let add_src = resolve_add_torrent_source_with_cache(
        &client,
        &task,
        &merged_trackers,
        &torrents_cache_dir,
        &cancel_token,
    )
    .await?;
    let initial_peers = extract_initial_peers(&task.url, &task.mirror_urls);

    emit_worker_log(
        &event_tx,
        task.id,
        0,
        LogLevel::Info,
        if task.url.trim().to_ascii_lowercase().starts_with("magnet:") {
            format!(
                "正在解析磁力链接元数据 (BEP-0009)，目标文件夹: {}...",
                target_folder.display()
            )
        } else {
            format!(
                "正在解析 .torrent 种子元数据并校验本地分片完整性，目标文件夹: {}...",
                target_folder.display()
            )
        },
    );

    if let Some(ref sel) = task.bt_only_files {
        emit_worker_log(
            &event_tx,
            task.id,
            0,
            LogLevel::Info,
            format!("已启用按需选文件下载模式，仅拉取选中的 {} 个文件", sel.len()),
        );
    }

    if !merged_trackers.is_empty() {
        emit_worker_log(
            &event_tx,
            task.id,
            0,
            LogLevel::Info,
            format!(
                "已启用 {} 条加速 Tracker（订阅与自定义源），正在并发连接寻址...",
                merged_trackers.len()
            ),
        );
    }

    let boundary_dir = torrents_cache_dir
        .join("boundary")
        .join(task.id.to_string());
    let storage_ctl = Arc::new(BtStorageController::default());
    let storage_factory = Some(
        BtWriteCacheStorageFactory::new(
            disk_cache_mb,
            SelectiveBtStorageFactory::new(
                target_folder.clone(),
                true,
                task.bt_only_files
                    .as_ref()
                    .map(|sel| sel.iter().copied().collect()),
                boundary_dir.clone(),
                Arc::clone(&storage_ctl),
            ),
            Arc::clone(&storage_ctl),
        )
        .boxed(),
    );

    let add_opts = AddTorrentOptions {
        paused: false,
        overwrite: true,
        output_folder: Some(target_folder.to_string_lossy().into_owned()),
        only_files: task.bt_only_files.clone(),
        storage_factory,
        peer_opts: Some(tuned_bt_peer_options()),
        initial_peers: if initial_peers.is_empty() {
            None
        } else {
            Some(initial_peers)
        },
        trackers: (!merged_trackers.is_empty()).then_some(merged_trackers),
        ..Default::default()
    };

    let add_resp = tokio::select! {
        _ = cancel_token.cancelled() => return Err(CoreError::Cancelled),
        r = session.add_torrent(add_src, Some(add_opts)) => {
            r.map_err(|e| CoreError::BitTorrent(format!("添加种子/磁力任务失败: {e:#}")))?
        }
    };

    let handle = add_resp
        .into_handle()
        .ok_or_else(|| CoreError::BitTorrent("未能获取有效的 BT 任务句柄".into()))?;

    let info_hash = handle.info_hash().as_string();
    if cached_torrent_path_if_exists(&torrents_cache_dir, &info_hash).is_none() {
        if let Ok(raw_bytes) = handle.with_metadata(|meta| meta.torrent_bytes.clone()) {
            let _ = cache_torrent_bytes(&torrents_cache_dir, &info_hash, &raw_bytes);
        }
    }

    // 始终保持 task.file_name == 任务文件夹名，与 target_folder 严格 1:1 对应
    let locked_folder_name = task.file_name.clone();

    // 等待本地已有文件块的 SHA1 完整性校验结束
    let init_res = tokio::select! {
        _ = cancel_token.cancelled() => {
            let _ = session.pause(&handle).await;
            let tid = handle.id();
            drop(handle);
            let _ = session.delete(TorrentIdOrHash::Id(tid), false).await;
            storage_ctl.flush_and_close_only().await;
            return Err(CoreError::Cancelled);
        }
        r = handle.wait_until_initialized() => r,
    };

    if let Err(err) = init_res {
        let _ = session.pause(&handle).await;
        let tid = handle.id();
        drop(handle);
        let _ = session.delete(TorrentIdOrHash::Id(tid), false).await;
        storage_ctl.flush_and_close_only().await;
        return Err(CoreError::BitTorrent(format!("BT 任务初始化失败: {err:#}")));
    }

    let initial_stats = handle.stats();
    let total_bytes = (initial_stats.total_bytes > 0).then_some(initial_stats.total_bytes);

    emit_worker_log(
        &event_tx,
        task.id,
        0,
        LogLevel::Info,
        format!(
            "种子就绪: {} | InfoHash: {} | 需下载大小: {} 字节 | 目录: {}",
            locked_folder_name,
            info_hash,
            initial_stats.total_bytes,
            target_folder.display()
        ),
    );

    let init_segs = map_bt_pieces_to_segments(
        &api,
        &handle,
        initial_stats.total_bytes,
        !initial_stats.finished,
    );
    bt_progress.update(BtLiveSnapshot {
        downloaded_bytes: initial_stats.progress_bytes,
        wire_fetched_bytes: initial_stats.progress_bytes,
        total_bytes,
        uploaded_bytes: initial_stats.uploaded_bytes,
        download_speed_bps: 0,
        upload_speed_bps: 0,
        connected_peers: 0,
        seen_peers: 0,
        segments: init_segs,
    });

    on_resolved(BtResolvedMeta {
        display_name: locked_folder_name.clone(),
        info_hash,
        total_bytes,
    });

    let finish_and_cleanup = |handle: Arc<ManagedTorrent>, final_size: u64| {
        let (unselected_rels, single_selected, suggested_folder) =
            collect_completion_metadata(&handle, task.bt_only_files.as_deref());
        let tid = handle.id();
        (tid, unselected_rels, single_selected, suggested_folder, final_size)
    };

    if initial_stats.finished {
        emit_worker_log(
            &event_tx,
            task.id,
            0,
            LogLevel::Info,
            "本地分片 SHA1 校验已 100% 完整，无需重复下载".into(),
        );
        let _ = session.pause(&handle).await;
        let (tid, unselected_rels, single_selected, suggested_folder, final_size) =
            finish_and_cleanup(handle, initial_stats.total_bytes);
        let _ = session.delete(TorrentIdOrHash::Id(tid), false).await;
        storage_ctl.flush_close_and_rename_all().await?;
        let _ = std::fs::remove_dir_all(&boundary_dir);
        prune_unselected_bt_files(&target_folder, &unselected_rels);
        let final_folder_name = maybe_rename_bare_magnet_folder(
            &task.save_dir,
            &locked_folder_name,
            suggested_folder.as_deref(),
        );
        return Ok(BtDownloadOutcome {
            final_size,
            final_folder_name,
            single_selected_file: single_selected,
        });
    }

    let mut poll_ticker = tokio::time::interval(Duration::from_millis(100));
    poll_ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut last_logged_peers: u32 = 0;
    let p2sp_trigger = p2sp_ctx.as_ref().map(|c| c.trigger.clone());
    let mut p2sp_started = false;
    let webseed_stop = CancelToken::new();

    loop {
        tokio::select! {
            _ = async {
                if let Some(ref trig) = p2sp_trigger {
                    trig.cancelled().await;
                } else {
                    std::future::pending::<()>().await;
                }
            }, if !p2sp_started && p2sp_trigger.is_some() => {
                p2sp_started = true;
                if let (Some(ref cfg), Some(listen_addr)) = (&p2sp_ctx, session.listen_addr()) {
                    let spec_opt = handle.with_metadata(|meta| {
                        let mut webseed_urls = crate::p2sp::extract_torrent_webseeds(&meta.torrent_bytes);
                        for m in &task.mirror_urls {
                            let t = m.trim();
                            if matches!(crate::model::ProtocolKind::detect(t), crate::model::ProtocolKind::Http | crate::model::ProtocolKind::Ftp)
                                && !webseed_urls.iter().any(|u| u == t)
                            {
                                webseed_urls.push(t.to_string());
                            }
                        }
                        if webseed_urls.is_empty() {
                            return None;
                        }
                        let mut offset = 0u64;
                        let mut files = Vec::new();
                        for fi in &meta.file_infos {
                            let len = fi.len;
                            if !fi.attrs.padding {
                                let rel_path = normalize_display_rel_path(&fi.relative_filename);
                                files.push(crate::p2sp::BtWebSeedFileSpan {
                                    torrent_offset: offset,
                                    len,
                                    rel_path,
                                });
                            }
                            offset = offset.saturating_add(len);
                        }
                        let is_multi_file = files.len() > 1;
                        if !is_multi_file {
                            let extras: Vec<String> = webseed_urls
                                .iter()
                                .flat_map(|u| crate::p2sp::map_known_opensource_mirrors(u))
                                .collect();
                            for e in extras {
                                if !webseed_urls.contains(&e) {
                                    webseed_urls.push(e);
                                }
                            }
                        }
                        let total_pieces = meta.lengths().total_pieces();
                        let piece_length = u64::from(meta.info.info().piece_length);
                        let max_workers = if task.auto_threads {
                            const MB: u64 = 1024 * 1024;
                            const GB: u64 = 1024 * MB;
                            let tier = if offset < 16 * MB {
                                2usize
                            } else if offset < 256 * MB {
                                4
                            } else if offset < GB {
                                6
                            } else {
                                8
                            };
                            let source_cap = webseed_urls.len().saturating_mul(4).clamp(1, 8);
                            tier.min(source_cap).min(usize::from(task.max_threads.max(1))).max(1)
                        } else {
                            webseed_urls.len().clamp(1, 3)
                        };
                        Some(crate::p2sp::BtWebSeedSpec {
                            listen_addr,
                            info_hash: handle.info_hash().0,
                            total_pieces,
                            piece_length,
                            total_bytes: offset,
                            is_multi_file,
                            files,
                            webseed_urls,
                            max_workers,
                        })
                    }).ok().flatten();

                    if let Some(spec) = spec_opt {
                        emit_worker_log(
                            &event_tx,
                            task.id,
                            90,
                            LogLevel::Info,
                            format!(
                                "BT 速度未跑满带宽，已激活 {} 个 BEP-0019 WebSeed 回环加速源（原生 SHA-1 校验保护）",
                                spec.webseed_urls.len()
                            ),
                        );
                        crate::p2sp::spawn_bt_webseed_peer_bridge(
                            cfg.client_pool.clone(),
                            spec,
                            cfg.limiter.clone(),
                            webseed_stop.clone(),
                        );
                    }
                }
            }
            _ = cancel_token.cancelled() => {
                webseed_stop.cancel();
                let _ = session.pause(&handle).await;
                let tid = handle.id();
                drop(handle);
                let _ = session.delete(TorrentIdOrHash::Id(tid), false).await;
                storage_ctl.flush_and_close_only().await;
                return Err(CoreError::Cancelled);
            }
            _ = poll_ticker.tick() => {
                let st = handle.stats();
                if matches!(st.state, TorrentStatsState::Error) {
                    webseed_stop.cancel();
                    let msg = st.error.unwrap_or_else(|| "未知 BT 传输错误".into());
                    let _ = session.pause(&handle).await;
                    let tid = handle.id();
                    drop(handle);
                    let _ = session.delete(TorrentIdOrHash::Id(tid), false).await;
                    storage_ctl.flush_and_close_only().await;
                    return Err(CoreError::BitTorrent(msg));
                }

                let (dl_bps, ul_bps, live_peers, seen_peers, wire_fetched_bytes) = match &st.live {
                    Some(live) => (
                        live.download_speed.as_bytes(),
                        live.upload_speed.as_bytes(),
                        live.snapshot.peer_stats.live,
                        live.snapshot.peer_stats.seen,
                        live.snapshot.fetched_bytes,
                    ),
                    None => (0, 0, 0, 0, st.progress_bytes),
                };

                if live_peers != last_logged_peers && (live_peers > 0 || last_logged_peers > 0) {
                    last_logged_peers = live_peers;
                    emit_worker_log(
                        &event_tx,
                        task.id,
                        1,
                        LogLevel::Info,
                        format!(
                            "P2P 节点连接更新: 已连接 {live_peers} 个活跃 Peer (累计发现 {seen_peers} 个节点)"
                        ),
                    );
                }

                let segs = map_bt_pieces_to_segments(
                    &api,
                    &handle,
                    st.total_bytes,
                    live_peers > 0 && !st.finished,
                );

                bt_progress.update(BtLiveSnapshot {
                    downloaded_bytes: st.progress_bytes,
                    wire_fetched_bytes,
                    total_bytes: (st.total_bytes > 0).then_some(st.total_bytes),
                    uploaded_bytes: st.uploaded_bytes,
                    download_speed_bps: dl_bps,
                    upload_speed_bps: ul_bps,
                    connected_peers: live_peers,
                    seen_peers,
                    segments: segs,
                });

                if st.finished {
                    webseed_stop.cancel();
                    emit_worker_log(
                        &event_tx,
                        task.id,
                        0,
                        LogLevel::Info,
                        format!("BT 任务全部分片 SHA1 校验通过，下载完成 ({} 字节)", st.total_bytes),
                    );
                    let _ = session.pause(&handle).await;
                    let (tid, unselected_rels, single_selected, suggested_folder, final_size) =
                        finish_and_cleanup(handle, st.total_bytes);
                    let _ = session.delete(TorrentIdOrHash::Id(tid), false).await;
                    storage_ctl.flush_close_and_rename_all().await?;
                    let _ = std::fs::remove_dir_all(&boundary_dir);
                    prune_unselected_bt_files(&target_folder, &unselected_rels);
                    let final_folder_name = maybe_rename_bare_magnet_folder(
                        &task.save_dir,
                        &locked_folder_name,
                        suggested_folder.as_deref(),
                    );
                    return Ok(BtDownloadOutcome {
                        final_size,
                        final_folder_name,
                        single_selected_file: single_selected,
                    });
                }
            }
        }
    }
}

/// 仅当任务以无 `dn=` 的裸 `magnet_<hash>` 占位名静默入队时，在完成并释放句柄后安全重命名文件夹为种子真实名
fn maybe_rename_bare_magnet_folder(
    save_dir: &Path,
    current_folder_name: &str,
    suggested_folder: Option<&str>,
) -> String {
    if !is_bare_magnet_placeholder_name(current_folder_name) {
        return current_folder_name.to_string();
    }
    let Some(better_raw) = suggested_folder.map(str::trim).filter(|s| !s.is_empty()) else {
        return current_folder_name.to_string();
    };
    let better = sanitize_bt_folder_name(better_raw);
    if better == current_folder_name {
        return current_folder_name.to_string();
    }
    let old_path = save_dir.join(current_folder_name);
    let new_path = save_dir.join(&better);
    if new_path.exists() {
        return current_folder_name.to_string();
    }
    if old_path.is_dir() && std::fs::rename(&old_path, &new_path).is_ok() {
        better
    } else {
        current_folder_name.to_string()
    }
}

fn emit_worker_log(
    tx: &UnboundedSender<EngineEvent>,
    task_id: TaskId,
    worker_id: u8,
    level: LogLevel,
    message: String,
) {
    let _ = tx.send(EngineEvent::WorkerLog {
        task_id,
        worker_id,
        timestamp: Utc::now().timestamp_millis(),
        level,
        message,
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_extract_provisional_bt_name_and_peers() {
        let magnet = "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567&dn=Ubuntu+24.04+Desktop.iso&x.pe=127.0.0.1:51413";
        assert_eq!(
            extract_provisional_bt_name(magnet),
            "Ubuntu 24.04 Desktop.iso"
        );
        let peers = extract_initial_peers(magnet, &["127.0.0.1:51414".to_string()]);
        assert_eq!(peers.len(), 2);
        assert_eq!(peers[0], "127.0.0.1:51413".parse().unwrap());
        assert_eq!(peers[1], "127.0.0.1:51414".parse().unwrap());
    }

    #[test]
    fn test_augment_magnet_with_trackers_dedups_and_roundtrips() {
        let base = "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567&tr=udp%3A%2F%2Fexist.example.com%3A1337%2Fannounce";
        let extra = vec![
            "udp://exist.example.com:1337/announce".to_string(),
            "https://new.example.com:443/announce?k=1".to_string(),
            "http://127.0.0.1:8080/announce".to_string(),
        ];
        let augmented = augment_magnet_with_trackers(base, &extra);
        let parsed = url::Url::parse(&augmented).expect("valid augmented magnet");
        let trs: Vec<String> = parsed
            .query_pairs()
            .filter(|(k, _)| k == "tr")
            .map(|(_, v)| v.into_owned())
            .collect();
        assert_eq!(
            trs,
            vec![
                "udp://exist.example.com:1337/announce",
                "https://new.example.com:443/announce?k=1",
                "http://127.0.0.1:8080/announce",
            ]
        );
    }

    #[test]
    fn test_bt_write_cache_coalesces_hits_memory_and_flushes_sorted() {
        #[derive(Clone, Default)]
        struct MemStorage {
            writes: Arc<Mutex<Vec<(usize, u64, Vec<u8>)>>>,
            reads: Arc<Mutex<usize>>,
        }

        impl TorrentStorage for MemStorage {
            fn init(&mut self, _: &ManagedTorrentShared, _: &TorrentMetadata) -> anyhow::Result<()> {
                Ok(())
            }
            fn pread_exact(&self, _: usize, _: u64, _: &mut [u8]) -> anyhow::Result<()> {
                *self.reads.lock().unwrap() += 1;
                Err(anyhow::anyhow!("unexpected underlying read"))
            }
            fn pwrite_all(&self, file_id: usize, offset: u64, buf: &[u8]) -> anyhow::Result<()> {
                self.writes.lock().unwrap().push((file_id, offset, buf.to_vec()));
                Ok(())
            }
            fn remove_file(&self, _: usize, _: &Path) -> anyhow::Result<()> {
                Ok(())
            }
            fn remove_directory_if_empty(&self, _: &Path) -> anyhow::Result<()> {
                Ok(())
            }
            fn ensure_file_length(&self, _: usize, _: u64) -> anyhow::Result<()> {
                Ok(())
            }
            fn take(&self) -> anyhow::Result<Box<dyn TorrentStorage>> {
                Ok(Box::new(self.clone()))
            }
        }

        let mem = MemStorage::default();
        let cache = BtWriteCacheStorage {
            cache: Arc::new(Mutex::new(BtWriteCacheInner {
                blocks: HashMap::new(),
                access_seq: 0,
            })),
            max_blocks: 16,
            controller: Arc::default(),
            underlying: mem.clone(),
        };

        // 连续写入两个 16 KB 碎片到块 1 和块 0（故意逆序写入）
        let p1 = vec![0xAAu8; 16 * 1024];
        let p2 = vec![0xBBu8; 16 * 1024];
        let p3 = vec![0xCCu8; 16 * 1024];
        cache.pwrite_all(0, BT_CACHE_BLOCK_SIZE as u64, &p1).unwrap();
        cache.pwrite_all(0, 0, &p2).unwrap();
        cache.pwrite_all(0, 16 * 1024, &p3).unwrap();

        // 还未触发刷盘前，读取刚写的数据应直接命中内存（零底层读）
        let mut rbuf = vec![0u8; 32 * 1024];
        cache.pread_exact(0, 0, &mut rbuf).unwrap();
        assert_eq!(&rbuf[..16 * 1024], &p2[..]);
        assert_eq!(&rbuf[16 * 1024..], &p3[..]);
        assert_eq!(*mem.reads.lock().unwrap(), 0);
        assert!(mem.writes.lock().unwrap().is_empty());

        // take() 应按 (file_id, block_idx) 升序完整刷出合并后的脏区间
        let _ = cache.take().unwrap();
        let writes = mem.writes.lock().unwrap();
        assert_eq!(writes.len(), 2);
        assert_eq!(writes[0].1, 0);
        assert_eq!(writes[0].2.len(), 32 * 1024);
        assert_eq!(writes[1].1, BT_CACHE_BLOCK_SIZE as u64);
        assert_eq!(writes[1].2.len(), 16 * 1024);
    }

    #[tokio::test]
    async fn test_bt_storage_creates_temp_fg_ext_resumes_and_renames_on_finish() {
        let dir = tempfile::TempDir::new().expect("temp dir");
        let root = dir.path().join("MyPack");
        let video_final = root.join("video.mp4");
        let srt_final = root.join("sub").join("zh.srt");
        let unselected_final = root.join("junk").join("ad.txt");

        let video_temp = bt_temp_file_path(&video_final);
        let srt_temp = bt_temp_file_path(&srt_final);
        assert_eq!(
            video_temp.file_name().and_then(|s| s.to_str()),
            Some("video.mp4.fg!")
        );
        assert_eq!(
            bt_temp_file_path(Path::new("README"))
                .file_name()
                .and_then(|s| s.to_str()),
            Some("README.fg!")
        );
        assert_eq!(
            bt_temp_file_path(Path::new("a.tar.gz"))
                .file_name()
                .and_then(|s| s.to_str()),
            Some("a.tar.gz.fg!")
        );

        std::fs::create_dir_all(srt_temp.parent().unwrap()).expect("mkdir sub");
        let f_video = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .open(&video_temp)
            .expect("create video.mp4.fg!");
        let f_srt = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .open(&srt_temp)
            .expect("create sub/zh.srt.fg!");

        let slot_video = Arc::new(Mutex::new(SelectedFileSlot {
            file: Some(f_video),
            temp_path: video_temp.clone(),
            final_path: video_final.clone(),
            marked_sparse: false,
        }));
        let slot_srt = Arc::new(Mutex::new(SelectedFileSlot {
            file: Some(f_srt),
            temp_path: srt_temp.clone(),
            final_path: srt_final.clone(),
            marked_sparse: false,
        }));

        let ctl = Arc::new(BtStorageController::default());
        ctl.register_slots(vec![
            (0, Arc::clone(&slot_video)),
            (1, Arc::clone(&slot_srt)),
        ]);

        let selective = SelectiveBtStorage {
            output_folder: root.clone(),
            allow_overwrite: true,
            selected_indices: Some(Arc::new([0usize, 1usize].into_iter().collect())),
            boundary_dir: dir.path().join("boundary"),
            controller: Arc::clone(&ctl),
            slots: vec![
                SelectiveSlot::Selected(Arc::clone(&slot_video)),
                SelectiveSlot::Selected(Arc::clone(&slot_srt)),
            ],
        };

        let cache_inner = Arc::new(Mutex::new(BtWriteCacheInner {
            blocks: HashMap::new(),
            access_seq: 0,
        }));
        ctl.register_cache(&cache_inner);

        let cached_storage = BtWriteCacheStorage {
            cache: cache_inner,
            max_blocks: 16,
            controller: Arc::clone(&ctl),
            underlying: selective,
        };

        // 写入数据后暂留在内存写缓存中
        cached_storage
            .pwrite_all(0, 0, b"VIDEO_PAYLOAD_12345")
            .expect("write video");
        cached_storage
            .pwrite_all(1, 0, b"SRT_PAYLOAD")
            .expect("write srt");

        assert!(video_temp.is_file());
        assert!(srt_temp.is_file());
        assert!(!video_final.exists());
        assert!(!srt_final.exists());
        assert!(!unselected_final.exists());

        // 暂停/关闭：必须把脏块刷入 .fg! 文件并释放句柄，但不得提前改名为正式文件名
        ctl.flush_and_close_only().await;
        assert!(video_temp.is_file());
        assert!(srt_temp.is_file());
        assert!(!video_final.exists());
        assert!(!srt_final.exists());
        assert_eq!(
            std::fs::read(&video_temp).expect("read flushed video temp"),
            b"VIDEO_PAYLOAD_12345"
        );
        assert_eq!(
            std::fs::read(&srt_temp).expect("read flushed srt temp"),
            b"SRT_PAYLOAD"
        );

        // 恢复打开同一 .fg! 文件，再调用完成重命名
        let f_video2 = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&video_temp)
            .expect("reopen video temp");
        let f_srt2 = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&srt_temp)
            .expect("reopen srt temp");
        let ctl2 = Arc::new(BtStorageController::default());
        ctl2.register_slots(vec![
            (
                0,
                Arc::new(Mutex::new(SelectedFileSlot {
                    file: Some(f_video2),
                    temp_path: video_temp.clone(),
                    final_path: video_final.clone(),
                    marked_sparse: false,
                })),
            ),
            (
                1,
                Arc::new(Mutex::new(SelectedFileSlot {
                    file: Some(f_srt2),
                    temp_path: srt_temp.clone(),
                    final_path: srt_final.clone(),
                    marked_sparse: false,
                })),
            ),
        ]);

        ctl2.flush_close_and_rename_all()
            .await
            .expect("rename all temp files to final");
        assert!(video_final.is_file());
        assert!(srt_final.is_file());
        assert!(!video_temp.exists());
        assert!(!srt_temp.exists());
        assert_eq!(
            std::fs::read(&video_final).expect("read final video"),
            b"VIDEO_PAYLOAD_12345"
        );
        assert_eq!(
            std::fs::read(&srt_final).expect("read final srt"),
            b"SRT_PAYLOAD"
        );
    }
}
