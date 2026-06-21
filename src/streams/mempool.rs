// Мониторинг pending-транзакций в мемпуле.
// Когда видим своп в нашем пуле или через известный роутер —
// посылаем сигнал PriceStream, который немедленно обновляет цены.
// Это даёт ~2-10 секунд форы перед другими ботами, которые ждут блок.

use std::collections::HashSet;
use std::sync::Arc;
use futures::StreamExt;
use tokio::sync::{broadcast, RwLock};
use tokio::time::{sleep, Duration, Instant};
use tracing::{info, warn, error};
use alloy::consensus::Transaction as ConsensusTx;
use alloy::providers::{Provider, ProviderBuilder, WsConnect};
use alloy::primitives::Address;

use crate::rpc_rotator::RpcRotator;
use crate::streams::price::PoolConfig;

// Известные DEX-роутеры на Base — своп может идти через них, а не напрямую в пул
const ROUTERS: &[&str] = &[
    "0x2626664c2603336E57B271c5C0b26F421741e481", // Uniswap V3 SwapRouter02
    "0x3fC91A3afd70395Cd496C647d5a6CC9D4B2b7FAD", // Uniswap Universal Router
    "0xcF77a3Ba9A5CA399B7c97c74d54e5b1Beb874E43", // Aerodrome Router
    "0x198EF79F1F515F02dFE9e3115eD9fC07183f02fC", // BaseSwap Router
    "0x1b81D678ffb9C0263b24A97847620C99d213eB14", // PancakeSwap V3 SwapRouter
    "0x678Aa4bF4E210cf2166753e054d5b7c31cc7fa86", // PancakeSwap V3 SmartRouter
];

// Минимальный интервал между триггерами — не спамим Multicall3
const MIN_TRIGGER_INTERVAL_MS: u64 = 200;

pub struct MempoolStream;

impl MempoolStream {
    /// Запускает фоновый мониторинг мемпула.
    /// При обнаружении свопа отправляет () в trigger_tx.
    /// Если RPC не поддерживает pending txs — тихо завершается.
    pub async fn run(
        rotator:    Arc<RpcRotator>,
        pool_list:  Arc<RwLock<Vec<PoolConfig>>>,
        trigger_tx: broadcast::Sender<()>,
    ) {
        let router_addrs: HashSet<Address> = ROUTERS.iter()
            .filter_map(|s| s.parse().ok())
            .collect();

        let mut backoff = Duration::from_secs(1);

        loop {
            let ws = WsConnect::new(rotator.ws());
            let provider = match ProviderBuilder::new().on_ws(ws).await {
                Ok(p)  => p,
                Err(e) => {
                    error!("MempoolStream: WS connect: {}", e);
                    sleep(backoff).await;
                    backoff = (backoff * 2).min(Duration::from_secs(30));
                    continue;
                }
            };

            let sub = match provider.subscribe_pending_transactions().await {
                Ok(s) => s,
                Err(e) => {
                    // Некоторые RPC (не Alchemy) не поддерживают pending txs
                    warn!("MempoolStream: pending txs не поддерживаются: {} — отключаем", e);
                    return;
                }
            };

            info!("🔍 MempoolStream: подписан на pending транзакции");
            backoff = Duration::from_secs(1);
            let mut stream = sub.into_stream();
            let mut last_trigger = Instant::now()
                .checked_sub(Duration::from_millis(MIN_TRIGGER_INTERVAL_MS))
                .unwrap_or(Instant::now());

            while let Some(hash) = stream.next().await {
                // Rate-limit: не более 1 триггера каждые 200ms
                if last_trigger.elapsed() < Duration::from_millis(MIN_TRIGGER_INTERVAL_MS) {
                    continue;
                }

                // Получаем данные о транзакции
                let tx_data = match provider.get_transaction_by_hash(hash).await {
                    Ok(Some(t)) => t,
                    _ => continue,
                };

                // В Alloy 0.6 `to` в inner транзакции
                let to = match tx_data.inner.to() {
                    Some(a) => a,
                    None    => continue, // contract creation — не свап
                };

                // Проверяем: идёт в наш пул или через роутер?
                let in_our_pool = pool_list.read().await
                    .iter()
                    .any(|p| p.address == to);

                if in_our_pool || router_addrs.contains(&to) {
                    last_trigger = Instant::now();
                    info!(
                        tx = %hash,
                        to = %to,
                        "🔍 Мемпул: своп обнаружен — обновляем цены немедленно"
                    );
                    // Если получателей нет — канал закрыт, выходим
                    if trigger_tx.send(()).is_err() { return; }
                }
            }

            warn!("MempoolStream: переподключение через {:?}...", backoff);
            sleep(backoff).await;
            backoff = (backoff * 2).min(Duration::from_secs(30));
        }
    }
}
