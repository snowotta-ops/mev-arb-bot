use alloy::primitives::Address;
use alloy::providers::{Provider, ProviderBuilder};
use anyhow::Result;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tracing::{debug, info, warn};

#[derive(Clone)]
pub struct NonceManager {
    current_nonce: Arc<AtomicU64>,
}

impl NonceManager {
    pub fn new(initial_nonce: u64) -> Self {
        debug!("NonceManager инициализирован с nonce: {}", initial_nonce);
        Self {
            current_nonce: Arc::new(AtomicU64::new(initial_nonce)),
        }
    }

    pub async fn from_network(http_url: &str, address: Address) -> Result<NonceManager> {
        let provider = ProviderBuilder::new()
            .on_http(http_url.parse()?);

        let nonce = provider.get_transaction_count(address).await?;
        info!(address = %address, nonce = nonce, "Nonce получен из сети");

        Ok(NonceManager {
            current_nonce: Arc::new(AtomicU64::new(nonce)),
        })
    }

    pub fn get_and_increment(&self) -> u64 {
        let nonce = self.current_nonce.fetch_add(1, Ordering::SeqCst);
        debug!("Nonce выдан: {}", nonce);
        nonce
    }

    /// Инкрементит nonce ПОСЛЕ подтверждённого броадкаста (FIX nonce-gap).
    /// Связка peek()→send→increment() гарантирует, что неудачная (не ушедшая в сеть)
    /// отправка не «сжигает» nonce и не оставляет дыру, из-за которой висят все
    /// последующие транзакции. Безопасно при последовательном исполнении (один executor).
    pub fn increment(&self) {
        let prev = self.current_nonce.fetch_add(1, Ordering::SeqCst);
        debug!("Nonce подтверждён и инкрементирован: {} → {}", prev, prev + 1);
    }

    pub fn peek(&self) -> u64 {
        self.current_nonce.load(Ordering::SeqCst)
    }

    pub async fn sync_with_network(&self, http_url: &str, address: Address) -> Result<()> {
        let provider = ProviderBuilder::new()
            .on_http(http_url.parse()?);

        let nonce = provider.get_transaction_count(address).await?;
        let old = self.current_nonce.swap(nonce, Ordering::SeqCst);
        warn!(old_nonce = old, new_nonce = nonce, "Nonce синхронизирован");
        Ok(())
    }
}