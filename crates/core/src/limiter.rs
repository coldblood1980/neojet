use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// 基于虚拟时间票据预订 (Virtual Time Reservation) 的无循环精确令牌桶限速器
pub struct RateLimiter {
    /// 每秒允许字节数；0 表示不限速
    rate_bps: AtomicU64,
    next_free_ticket: Mutex<Instant>,
}

impl RateLimiter {
    pub fn new(limit_bps: Option<u64>) -> Self {
        Self {
            rate_bps: AtomicU64::new(limit_bps.unwrap_or(0)),
            next_free_ticket: Mutex::new(Instant::now()),
        }
    }

    pub fn set_limit(&self, limit_bps: Option<u64>) {
        self.rate_bps
            .store(limit_bps.unwrap_or(0), Ordering::Relaxed);
        if let Ok(mut guard) = self.next_free_ticket.lock() {
            *guard = Instant::now();
        }
    }

    pub fn limit(&self) -> Option<u64> {
        let r = self.rate_bps.load(Ordering::Relaxed);
        if r == 0 {
            None
        } else {
            Some(r)
        }
    }

    pub async fn acquire(&self, bytes: usize) {
        if bytes == 0 {
            return;
        }
        let rate = self.rate_bps.load(Ordering::Relaxed);
        if rate == 0 {
            return;
        }

        let wait_duration = {
            let mut next_free = self
                .next_free_ticket
                .lock()
                .expect("rate limiter mutex poisoned");
            let now = Instant::now();
            // 允许最多 200ms 的突发窗口，避免微小网络抖动造成吞吐下降
            let burst_floor = now
                .checked_sub(Duration::from_millis(200))
                .unwrap_or(now);
            let base = (*next_free).max(burst_floor);
            let cost = Duration::from_secs_f64(bytes as f64 / rate as f64);
            let scheduled = base + cost;
            *next_free = scheduled;
            scheduled.saturating_duration_since(now)
        };

        if !wait_duration.is_zero() {
            tokio::time::sleep(wait_duration).await;
        }
    }
}

/// 全局 + 单任务双层组合限速器
#[derive(Clone)]
pub struct HierarchicalLimiter {
    global: Arc<RateLimiter>,
    task: Arc<RateLimiter>,
}

impl HierarchicalLimiter {
    pub fn new(global: Arc<RateLimiter>, task_limit_bps: Option<u64>) -> Self {
        Self {
            global,
            task: Arc::new(RateLimiter::new(task_limit_bps)),
        }
    }

    pub fn set_task_limit(&self, limit_bps: Option<u64>) {
        self.task.set_limit(limit_bps);
    }

    pub async fn acquire(&self, bytes: usize) {
        self.task.acquire(bytes).await;
        self.global.acquire(bytes).await;
    }
}
