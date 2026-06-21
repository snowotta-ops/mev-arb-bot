/// Переключает Alchemy ключи по принципу failover:
/// используем ключ 1 → получили rate limit → переходим на ключ 2 → и т.д.
/// При 3 ключах по 300M CU = 900M CU суммарно.

use std::sync::atomic::{AtomicUsize, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use tracing::warn;

#[derive(Clone)]
pub struct RpcRotator {
    http: Arc<Vec<String>>,
    ws:   Arc<Vec<String>>,
    /// Индекс текущего активного ключа (0, 1, 2...)
    current: Arc<AtomicUsize>,
    /// Unix-timestamp последнего переключения (защита от rapid cycling)
    last_switch_unix: Arc<AtomicU64>,
}

impl RpcRotator {
    /// Принимает либо Alchemy ключи ("AbCdEf..."), либо полные URL ("wss://...", "https://...").
    /// Полные URL используются как есть; из WS URL автоматически выводится HTTP и наоборот.
    pub fn new(endpoints: Vec<String>) -> Self {
        assert!(!endpoints.is_empty(), "Нужен хотя бы один RPC endpoint или Alchemy ключ");

        let http = endpoints.iter().map(|e| {
            if e.starts_with("https://") || e.starts_with("http://") {
                e.clone()
            } else if e.starts_with("wss://") {
                e.replacen("wss://", "https://", 1)
            } else if e.starts_with("ws://") {
                e.replacen("ws://", "http://", 1)
            } else {
                format!("https://base-mainnet.g.alchemy.com/v2/{}", e)
            }
        }).collect();

        let ws = endpoints.iter().map(|e| {
            if e.starts_with("wss://") || e.starts_with("ws://") {
                e.clone()
            } else if e.starts_with("https://") {
                e.replacen("https://", "wss://", 1)
            } else if e.starts_with("http://") {
                e.replacen("http://", "ws://", 1)
            } else {
                format!("wss://base-mainnet.g.alchemy.com/v2/{}", e)
            }
        }).collect();

        Self {
            http:    Arc::new(http),
            ws:      Arc::new(ws),
            current: Arc::new(AtomicUsize::new(0)),
            last_switch_unix: Arc::new(AtomicU64::new(0)),
        }
    }

    /// Текущий HTTP URL (тот что сейчас активен).
    pub fn http(&self) -> String {
        let i = self.current.load(Ordering::Relaxed) % self.http.len();
        self.http[i].clone()
    }

    /// Текущий WS URL (тот что сейчас активен).
    pub fn ws(&self) -> String {
        let i = self.current.load(Ordering::Relaxed) % self.ws.len();
        self.ws[i].clone()
    }

    /// Вызывается только при ПОСТОЯННОМ исчерпании ключа (monthly limit exceeded).
    /// Имеет cooldown 60s — несколько стримов не смогут одновременно прокрутить ключи.
    pub fn on_rate_limit(&self) {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        let last = self.last_switch_unix.load(Ordering::Relaxed);
        // Не переключаемся чаще чем раз в 60 секунд — защита от thundering herd
        if now.saturating_sub(last) < 60 {
            return;
        }
        // CAS: только один поток переключит ключ за этот 60s-окно
        if self.last_switch_unix
            .compare_exchange(last, now, Ordering::AcqRel, Ordering::Relaxed)
            .is_err()
        {
            return; // другой поток уже переключил
        }
        let old  = self.current.fetch_add(1, Ordering::AcqRel);
        let from = old % self.http.len();
        let to   = (old + 1) % self.http.len();
        warn!("⚠️ Rate limit на ключе #{} — переключаемся на ключ #{}", from, to);
    }

    pub fn key_count(&self) -> usize {
        self.http.len()
    }
}
