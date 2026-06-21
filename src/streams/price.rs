use alloy::primitives::{address, Address, Bytes};
use alloy::providers::{Provider, ProviderBuilder, WsConnect, RootProvider};
use alloy::pubsub::PubSubFrontend;
use alloy::rpc::types::{Filter, TransactionRequest};
use alloy::sol;
use alloy::sol_types::SolCall;
use anyhow::Result;
use futures::future::join_all;
use futures::StreamExt;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::{broadcast, RwLock};
use tokio::sync::broadcast::error::RecvError;
use tokio::time::{sleep, Duration};
use tracing::{info, warn, error, debug};

use crate::rpc_rotator::RpcRotator;

sol! {
    #[allow(missing_docs)]
    function slot0() external view returns (
        uint160 sqrtPriceX96,
        int24 tick,
        uint16 observationIndex,
        uint16 observationCardinality,
        uint16 observationCardinalityNext,
        uint8 feeProtocol,
        bool unlocked
    );

    function liquidity() external view returns (uint128);

    // Aerodrome volatile/stable возвращает uint256, Uniswap V2 — uint112.
    function getReserves() external view returns (uint256 reserve0, uint256 reserve1, uint256 blockTimestampLast);

    // Algebra Protocol (SwapBased CL) — вместо slot0() используют globalState().
    // Первые два поля (price=sqrtPriceX96, tick) идентичны по позиции с Uniswap V3.
    // feeZto — динамическая комиссия в единицах 1/1_000_000 (как Uniswap V3 fee tier).
    function globalState() external view returns (
        uint160 price,
        int24 tick,
        uint16 feeZto,
        uint16 feeOtz,
        uint8 timepointIndex,
        uint16 communityFee,
        bool unlocked
    );

    interface IMulticall3 {
        struct Call3 {
            address target;
            bool allowFailure;
            bytes callData;
        }
        struct AggResult {
            bool success;
            bytes returnData;
        }
        function aggregate3(Call3[] calldata calls) external payable returns (AggResult[] memory returnData);
    }
}

const MULTICALL3: &str = "0xcA11bde05977b3631167028862bE2a173976CA11";

#[derive(Debug, Clone)]
pub struct PoolPrice {
    pub pool_address:    Address,
    pub token0:          Address,
    pub token1:          Address,
    pub price:           f64,
    pub label:           String,
    pub is_v3:           bool,
    pub fee_tier:        f64,
    pub decimals0:       i32,
    pub decimals1:       i32,
    pub liquidity:       u128,  // V3: активная ликвидность L
    pub sqrt_price_x96:  u128,  // V3: raw sqrtPriceX96
    pub tick:            i32,   // V3: текущий тик (из slot0)
    pub tick_spacing:    i32,   // V3: шаг тиков (из fee tier)
    pub reserve0:        u128,  // V2: резерв token0
    pub reserve1:        u128,  // V2: резерв token1
    /// Номер блока, в котором цена была последний раз обновлена (FIX BUG-1).
    /// Детектор сравнивает ТОЛЬКО пулы с одинаковым updated_at_block — иначе
    /// свежесвопнутый пул сравнивается с протухшим из кэша → фантомный спред.
    /// 0 = ещё не привязан к блоку (начальный фетч) → детектор такие игнорирует.
    pub updated_at_block: u64,
}

#[derive(Clone)]
pub struct PoolConfig {
    pub address:      Address,
    pub token0:       Address,
    pub token1:       Address,
    pub label:        String,
    pub decimals0:    i32,
    pub decimals1:    i32,
    pub fee_tier:     f64,
    // Explicit tick spacing per pool. 0 = derive from fee_tier via tick_spacing_for_fee().
    // Aerodrome Slipstream 0.05% pools use 100, not 10 (Uniswap V3 default).
    pub tick_spacing: i32,
}

/// keccak256("Swap(address,address,int256,int256,uint160,uint128,int24)") — Uniswap V3 / Aerodrome CL / PancakeSwap V3
const SWAP_V3_TOPIC: &str = "c42079f94a6350d7e6235f29174924f928cc2ac818eb64fed8004e115fbcca67";
/// keccak256("Sync(uint112,uint112)") — Uniswap V2 style
const SYNC_V2_TOPIC: &str = "1c411e9a96e071241c2f21f7726b17ae89e3cab4c78be50e062b03a9fffbbad1";

/// Сколько топ-пулов рефрешим по flashblock-триггеру (≈200мс). Меньше = меньше вес запроса.
/// Снижено 30→15 (2026-06-15): flash-refresh выжигал дневной лимит flashblocks-RPC (QuickNode 429),
/// после чего критичный путь recheck+sim оставался без RPC. Топ-15 покрывают основные арб-пары.
const FLASH_REFRESH_POOLS: usize = 15;
/// Минимальный интервал между flash-рефрешами. Поднято 300мс→1000мс (≈1/с вместо ~3.3/с):
/// ~3× меньше запросов/день → бесплатный flashblocks-эндпойнт переживает. Без ноды 200мс-свежесть
/// всё равно почти не реализуется (проигрываем гонку), так что экономия квоты важнее.
const FLASH_THROTTLE_MS: u64 = 1000;

pub struct PriceStream {
    rotator:   Arc<RpcRotator>,
    _chain_id: u64,
    pool_list: Arc<RwLock<Vec<PoolConfig>>>,
    /// HTTP-эндпойнт с поддержкой flashblocks (читаем `pending`). Обычно = config.rpc_http_url.
    http_url:  String,
}

impl PriceStream {
    pub fn new(
        rotator:   Arc<RpcRotator>,
        chain_id:  u64,
        pool_list: Arc<RwLock<Vec<PoolConfig>>>,
        http_url:  String,
    ) -> Self {
        Self { rotator, _chain_id: chain_id, pool_list, http_url }
    }

    pub async fn subscribe(
        &self,
        block_rx_init: broadcast::Receiver<u64>,
        mut flash_rx:  broadcast::Receiver<u64>,
    ) -> Result<broadcast::Receiver<Vec<PoolPrice>>> {
        let rotator   = self.rotator.clone();
        let pool_list = self.pool_list.clone();
        let http_url  = self.http_url.clone();
        // Отдельный HTTP-клиент для flashblock pending-рефреша (короткий таймаут — скорость важнее).
        let flash_client = reqwest::Client::builder()
            .timeout(Duration::from_secs(3))
            .build()
            .ok();
        let (tx, rx)  = broadcast::channel::<Vec<PoolPrice>>(256);

        tokio::spawn(async move {
            let mut block_rx = block_rx_init;

            loop {
                // ── Подключение WS — каждый реконнект берёт следующий ключ ──
                let ws       = WsConnect::new(rotator.ws());
                let provider = match ProviderBuilder::new().on_ws(ws).await {
                    Ok(p)  => Arc::new(p),
                    Err(e) => {
                        let s = e.to_string().to_lowercase();
                        // on_rate_limit() только при ПОСТОЯННОМ исчерпании (monthly limit).
                        // Временные 429 (per-second) — просто ждём, не крутим ключи.
                        if s.contains("monthly") || s.contains("capacity limit")
                            || s.contains("billing")
                        {
                            rotator.on_rate_limit();
                        }
                        let wait = if s.contains("429") { 15 } else { 5 };
                        error!("PriceStream: WS connect: {}", e);
                        sleep(Duration::from_secs(wait)).await;
                        continue;
                    }
                };

                let pools = pool_list.read().await.clone();
                let pool_map: HashMap<Address, PoolConfig> =
                    pools.iter().map(|p| (p.address, p.clone())).collect();

                // ── Начальный полный фетч → заполняем кэш ────────────
                let mut prices_cache: HashMap<Address, PoolPrice> = HashMap::new();
                let initial = fetch_all_prices(&provider, &pools, &rotator).await;
                for pp in &initial { prices_cache.insert(pp.pool_address, pp.clone()); }
                if !initial.is_empty() { let _ = tx.send(initial); }

                // ⚡ Подписка на Swap события топ-20 пулов.
                // Base не имеет мемпула — конкуренция идёт на скорость реакции ПОСЛЕ блока.
                // События приходят за ~50-100мс, Multicall3 — за ~300-500мс.
                // 20 пулов × ~50 свопов/час × 75 CU = ~27M CU/мес — в рамках бюджета.
                const TOP_POOL_EVENT_COUNT: usize = 20;
                let top_event_addrs: Vec<Address> = pools.iter()
                    .take(TOP_POOL_EVENT_COUNT)
                    .map(|p| p.address)
                    .collect();

                let pool_map_ev  = pool_map.clone();
                let provider_ev  = provider.clone();
                let (ev_tx, mut ev_rx) = tokio::sync::mpsc::channel::<PoolPrice>(512);
                let ev_tx_inner  = ev_tx.clone();
                let n_event_pools = top_event_addrs.len();

                let log_handle = tokio::spawn(async move {
                    let swap_v3 = match hex::decode(SWAP_V3_TOPIC) {
                        Ok(b) if b.len() == 32 => alloy::primitives::B256::from_slice(&b),
                        _ => { warn!("Неверный SWAP_V3_TOPIC hex"); return; }
                    };
                    let sync_v2 = match hex::decode(SYNC_V2_TOPIC) {
                        Ok(b) if b.len() == 32 => alloy::primitives::B256::from_slice(&b),
                        _ => { warn!("Неверный SYNC_V2_TOPIC hex"); return; }
                    };

                    let filter = Filter::new()
                        .address(top_event_addrs)
                        .event_signature(vec![swap_v3, sync_v2]);

                    let mut stream = match provider_ev.subscribe_logs(&filter).await {
                        Ok(s)  => s.into_stream(),
                        Err(e) => {
                            warn!("Swap event подписка не удалась: {} — работаем только по блокам", e);
                            return;
                        }
                    };

                    info!("⚡ Подписка на Swap события {} топ-пулов активна", n_event_pools);

                    while let Some(log) = stream.next().await {
                        let pool_addr = log.address();
                        if let Some(cfg) = pool_map_ev.get(&pool_addr) {
                            if let Some(pp) = parse_log_update(cfg, &log) {
                                // try_send: не блокируем если main loop занят симуляцией
                                let _ = ev_tx_inner.try_send(pp);
                            }
                        }
                    }
                    warn!("Swap event stream завершился — переподключение");
                });

                info!("PriceStream запущен (блоки + Swap события топ-{} пулов)", n_event_pools);

                // ── Основной цикл ─────────────────────────────────────
                let mut block_counter: u64 = 0;
                let mut last_flash = std::time::Instant::now() - Duration::from_secs(1);
                loop {
                    tokio::select! {
                        // ⚡ Быстрый путь: Swap событие пришло
                        // Обновляем один пул и сразу отправляем — без Multicall3.
                        // Это даёт реакцию за ~100мс вместо ~2000мс.
                        Some(pp) = ev_rx.recv() => {
                            prices_cache.insert(pp.pool_address, pp);
                            let prices: Vec<PoolPrice> = prices_cache.values().cloned().collect();
                            if !prices.is_empty() {
                                let _ = tx.send(prices);
                            }
                        }

                        // 🔄 Медленный путь: полный рефреш через Multicall3 каждый блок.
                        // Обновляет все пулы, включая те что не в топ-20 событий.
                        result = block_rx.recv() => {
                            let block_n = match result {
                                Ok(n)                    => n,
                                Err(RecvError::Lagged(n)) => {
                                    warn!("PriceStream: пропущено {} блоков", n);
                                    continue;
                                }
                                Err(_) => {
                                    log_handle.abort();
                                    return;
                                }
                            };
                            block_counter += 1;

                            let current_pools = pool_list.read().await.clone();
                            let mut prices = fetch_all_prices(&provider, &current_pools, &rotator).await;
                            if prices.is_empty() {
                                warn!("PriceStream: нет цен — переподключение...");
                                break;
                            }
                            // Multicall3 читает все пулы одним вызовом → консистентный снапшот.
                            // Помечаем единым block_n, чтобы детектор сравнивал их между собой (FIX BUG-1).
                            for pp in &mut prices { pp.updated_at_block = block_n; }

                            let weth = address!("4200000000000000000000000000000000000006");
                            let usdc = address!("833589fCD6eDb6E08f4c7C32D4f71b54bdA02913");
                            let eth_price = prices.iter()
                                .find(|p| (p.token0 == weth && p.token1 == usdc)
                                       || (p.token0 == usdc && p.token1 == weth))
                                .map(|p| if p.token0 == weth { p.price } else { 1.0 / p.price.max(1e-18) })
                                .unwrap_or(0.0);
                            info!(
                                block     = block_n,
                                pools     = prices.len(),
                                eth_price = format!("${:.0}", eth_price),
                                "📊 Цены обновлены"
                            );

                            for pp in &prices { prices_cache.insert(pp.pool_address, pp.clone()); }
                            let _ = tx.send(prices);
                        }

                        // ⚡ Flashblock-триггер (~200мс): pending-рефреш топ-пулов на свежих ценах.
                        // Читаем `pending` (flashblock-состояние) через base.org → детект идёт
                        // на ~200мс-свежих данных вместо 2с. Троттлинг бережёт публичный RPC.
                        result = flash_rx.recv() => {
                            let epoch = match result {
                                Ok(e)  => e,
                                Err(RecvError::Lagged(_)) => continue, // отстали — возьмём следующий
                                Err(_) => continue,
                            };
                            if last_flash.elapsed() < Duration::from_millis(FLASH_THROTTLE_MS) {
                                continue;
                            }
                            let client = match &flash_client { Some(c) => c, None => continue };
                            last_flash = std::time::Instant::now();

                            let current_pools = pool_list.read().await.clone();
                            let top_n  = current_pools.len().min(FLASH_REFRESH_POOLS);
                            let subset = &current_pools[..top_n];
                            let mut prices = fetch_prices_pending_http(client, &http_url, subset).await;
                            if prices.is_empty() { continue; }
                            // Стампим epoch (>1e9, не пересекается с номерами блоков): эти пулы
                            // детектор сравнивает только между собой — консистентный flash-снапшот.
                            for pp in &mut prices { pp.updated_at_block = epoch; }
                            for pp in &prices { prices_cache.insert(pp.pool_address, pp.clone()); }
                            let snapshot: Vec<PoolPrice> = prices_cache.values().cloned().collect();
                            let _ = tx.send(snapshot);
                        },
                    }
                }

                log_handle.abort();
                warn!("PriceStream: переподключение через 3с...");
                sleep(Duration::from_secs(3)).await;
            }
        });

        Ok(rx)
    }
}

// Пробуем Multicall3, при неудаче — поштучно
async fn fetch_all_prices(
    provider: &RootProvider<PubSubFrontend>,
    pools:    &[PoolConfig],
    rotator:  &RpcRotator,
) -> Vec<PoolPrice> {
    let result = fetch_prices_multicall(provider, pools, rotator).await;
    if !result.is_empty() { return result; }
    warn!("Multicall3 не сработал — одиночные запросы");
    fetch_prices_individual(provider, pools).await
}

async fn fetch_prices_multicall(
    provider: &RootProvider<PubSubFrontend>,
    pools:    &[PoolConfig],
    rotator:  &RpcRotator,
) -> Vec<PoolPrice> {
    let mc3: Address = match MULTICALL3.parse() {
        Ok(a) => a,
        Err(_) => return vec![],
    };

    let slot0_bytes       = Bytes::from(slot0Call {}.abi_encode());
    let liq_bytes         = Bytes::from(liquidityCall {}.abi_encode());
    let reserves_bytes    = Bytes::from(getReservesCall {}.abi_encode());
    let global_state_bytes = Bytes::from(globalStateCall {}.abi_encode());

    // 4 вызова на пул: [slot0, liquidity, getReserves, globalState]
    // slot0 + liquidity   → Uniswap V3 / Aerodrome Slipstream / SushiSwap V3 / BaseSwap BaseX
    // getReserves         → V2 пул (Aerodrome volatile / stable)
    // globalState         → Algebra Protocol (SwapBased CL) — fallback если slot0 не работает
    let calls: Vec<IMulticall3::Call3> = pools.iter().flat_map(|p| [
        IMulticall3::Call3 { target: p.address, allowFailure: true, callData: slot0_bytes.clone()        },
        IMulticall3::Call3 { target: p.address, allowFailure: true, callData: liq_bytes.clone()          },
        IMulticall3::Call3 { target: p.address, allowFailure: true, callData: reserves_bytes.clone()     },
        IMulticall3::Call3 { target: p.address, allowFailure: true, callData: global_state_bytes.clone() },
    ]).collect();

    let calldata = IMulticall3::aggregate3Call { calls }.abi_encode();

    let response = match provider.call(
        &TransactionRequest::default()
            .to(mc3)
            .input(Bytes::from(calldata).into()),
    ).await {
        Ok(r)  => r,
        Err(e) => {
            let s = e.to_string().to_lowercase();
            // Только постоянные лимиты переключают ключ — не временные 429
            if s.contains("monthly") || s.contains("capacity limit") || s.contains("billing") {
                rotator.on_rate_limit();
            }
            warn!("Multicall3 call: {}", e);
            return vec![];
        }
    };

    let results = match IMulticall3::aggregate3Call::abi_decode_returns(&response, false) {
        Ok(r)  => r.returnData,
        Err(e) => { warn!("Multicall3 decode: {}", e); return vec![]; }
    };

    results_to_prices(pools, &results)
}

/// Декодирует результаты Multicall3 (4 вызова на пул: slot0/liquidity/getReserves/globalState)
/// в Vec<PoolPrice>. `updated_at_block` оставляем 0 — стампит вызывающая сторона (block_n / epoch).
fn results_to_prices(pools: &[PoolConfig], results: &[IMulticall3::AggResult]) -> Vec<PoolPrice> {
    let mut prices = Vec::with_capacity(pools.len());

    for (pool, chunk) in pools.iter().zip(results.chunks(4)) {
        if chunk.len() < 4 { continue; }

        let slot0_r        = &chunk[0];
        let liq_r          = &chunk[1];
        let reserves_r     = &chunk[2];
        let global_state_r = &chunk[3];

        // ── Определяем тип пула ───────────────────────────────────────
        // Приоритет: slot0 (Uniswap V3) > globalState (Algebra) > getReserves (V2)
        let v3_data = if slot0_r.success && slot0_r.returnData.len() >= 32 {
            Some((&slot0_r.returnData, None::<u16>)) // (data, algebra_fee)
        } else if global_state_r.success && global_state_r.returnData.len() >= 96 {
            // Algebra globalState: первые два поля (sqrtPrice, tick) на тех же позициях
            // что и Uniswap V3 slot0. Fee из поля feeZto (bytes [64..96], последние 2 байта).
            let fee_raw = u16::from_be_bytes([
                global_state_r.returnData[94],
                global_state_r.returnData[95],
            ]);
            Some((&global_state_r.returnData, Some(fee_raw)))
        } else {
            None
        };

        if let Some((state_data, algebra_fee)) = v3_data {
            // ── V3 / Algebra пул ──────────────────────────────────────
            let sqrt_price = alloy::primitives::U256::from_be_slice(&state_data[0..32]);
            if sqrt_price.is_zero() { continue; }
            let sqrt_raw = match sqrt_price.try_into() {
                Ok(v) => v,
                // sqrtPriceX96 (uint160) не влезает в u128 — бывает у экзотики с очень дешёвым
                // токеном (напр. PRO/WETH из хвоста). Арбить такой пул мы всё равно не можем
                // (V3-математика на u128). debug, а не warn — иначе спамит каждый блок.
                Err(_) => { debug!("sqrtPriceX96 > u128::MAX в пуле {} — пропускаем", pool.label); continue; }
            };

            let price = sqrt_to_price(sqrt_raw, pool.decimals0, pool.decimals1);
            let liq: u128 = if liq_r.success && liq_r.returnData.len() >= 16 {
                liquidityCall::abi_decode_returns(&liq_r.returnData, false)
                    .map(|d| d._0)
                    .unwrap_or(0)
            } else { 0 };
            let tick = parse_tick_from_slot0(state_data);

            // Если это Algebra пул — обновляем fee_tier из реального значения globalState
            let mut pool_info = pool.clone();
            if let Some(fee_bps) = algebra_fee {
                if fee_bps > 0 {
                    pool_info.fee_tier = fee_bps as f64 / 1_000_000.0;
                }
            }

            prices.push(make_pool_price_v3(&pool_info, price, liq, sqrt_raw, tick));

        } else if reserves_r.success && reserves_r.returnData.len() >= 64 {
            // ── V2 пул (Aerodrome volatile / stable) ─────────────────
            if let Ok(d) = getReservesCall::abi_decode_returns(&reserves_r.returnData, false) {
                let r0 = d.reserve0.to::<u128>();
                let r1 = d.reserve1.to::<u128>();
                if r0 > 0 && r1 > 0 {
                    prices.push(make_pool_price_v2(pool, r0, r1));
                }
            }
        }
    }

    prices
}

/// Pending-рефреш цен через flashblocks-RPC (base.org): один Multicall3 eth_call с тегом "pending".
/// Возвращает пустой вектор при любой ошибке (вызывающий просто пропускает этот рефреш).
async fn fetch_prices_pending_http(
    client:   &reqwest::Client,
    http_url: &str,
    pools:    &[PoolConfig],
) -> Vec<PoolPrice> {
    let slot0_bytes        = Bytes::from(slot0Call {}.abi_encode());
    let liq_bytes          = Bytes::from(liquidityCall {}.abi_encode());
    let reserves_bytes     = Bytes::from(getReservesCall {}.abi_encode());
    let global_state_bytes = Bytes::from(globalStateCall {}.abi_encode());

    let calls: Vec<IMulticall3::Call3> = pools.iter().flat_map(|p| [
        IMulticall3::Call3 { target: p.address, allowFailure: true, callData: slot0_bytes.clone()        },
        IMulticall3::Call3 { target: p.address, allowFailure: true, callData: liq_bytes.clone()          },
        IMulticall3::Call3 { target: p.address, allowFailure: true, callData: reserves_bytes.clone()     },
        IMulticall3::Call3 { target: p.address, allowFailure: true, callData: global_state_bytes.clone() },
    ]).collect();

    let calldata = IMulticall3::aggregate3Call { calls }.abi_encode();
    let data_hex = format!("0x{}", hex::encode(&calldata));

    let body = serde_json::json!({
        "jsonrpc": "2.0", "id": 1, "method": "eth_call",
        "params": [{ "to": MULTICALL3, "data": data_hex }, "pending"]
    });

    let resp: serde_json::Value = match client.post(http_url).json(&body).send().await {
        Ok(r)  => match r.json().await { Ok(v) => v, Err(_) => return vec![] },
        Err(_) => return vec![],
    };
    let result = match resp["result"].as_str() { Some(s) => s, None => return vec![] };
    let raw = match hex::decode(result.trim_start_matches("0x")) { Ok(b) => b, Err(_) => return vec![] };
    let results = match IMulticall3::aggregate3Call::abi_decode_returns(&raw, false) {
        Ok(r)  => r.returnData,
        Err(_) => return vec![],
    };
    results_to_prices(pools, &results)
}

async fn fetch_prices_individual(
    provider: &RootProvider<PubSubFrontend>,
    pools:    &[PoolConfig],
) -> Vec<PoolPrice> {
    let mut prices = Vec::new();
    for chunk in pools.chunks(10) {
        let futs: Vec<_> = chunk.iter().map(|pool| {
            let provider = provider.clone();
            let pool     = pool.clone();
            async move { fetch_single(&provider, &pool).await }
        }).collect();
        prices.extend(join_all(futs).await.into_iter().flatten());
        sleep(Duration::from_millis(50)).await;
    }
    prices
}

async fn fetch_single(
    provider: &RootProvider<PubSubFrontend>,
    pool:     &PoolConfig,
) -> Option<PoolPrice> {
    // ── Шаг 1: Uniswap V3 / SushiSwap / BaseSwap BaseX (slot0) ──────
    let slot0_result = provider
        .call(
            &TransactionRequest::default()
                .to(pool.address)
                .input(slot0Call {}.abi_encode().into()),
        )
        .await
        .ok()
        .filter(|r| r.len() >= 32);

    if let Some(result) = slot0_result {
        let sqrt_price = alloy::primitives::U256::from_be_slice(&result[0..32]);
        if !sqrt_price.is_zero() {
            let sqrt_raw: u128 = match sqrt_price.try_into() {
                Ok(v) => v,
                Err(_) => return None,
            };
            let price = sqrt_to_price(sqrt_raw, pool.decimals0, pool.decimals1);
            let liq: u128 = provider
                .call(
                    &TransactionRequest::default()
                        .to(pool.address)
                        .input(liquidityCall {}.abi_encode().into()),
                )
                .await
                .ok()
                .filter(|r| r.len() >= 16)
                .and_then(|r| liquidityCall::abi_decode_returns(&r, false).ok())
                .map(|d| d._0)
                .unwrap_or(0);
            let tick = parse_tick_from_slot0(&result);
            return Some(make_pool_price_v3(pool, price, liq, sqrt_raw, tick));
        }
    }

    // ── Шаг 2: Algebra Protocol / SwapBased CL (globalState) ─────────
    // Вызывается когда slot0() не сработал (Algebra не реализует slot0).
    // Первые два поля (price=sqrtPriceX96, tick) идентичны по позиции с Uniswap V3.
    let global_result = provider
        .call(
            &TransactionRequest::default()
                .to(pool.address)
                .input(globalStateCall {}.abi_encode().into()),
        )
        .await
        .ok()
        .filter(|r| r.len() >= 96);

    if let Some(result) = global_result {
        let sqrt_price = alloy::primitives::U256::from_be_slice(&result[0..32]);
        if !sqrt_price.is_zero() {
            let sqrt_raw: u128 = match sqrt_price.try_into() {
                Ok(v) => v,
                Err(_) => return None,
            };
            let price = sqrt_to_price(sqrt_raw, pool.decimals0, pool.decimals1);
            let liq: u128 = provider
                .call(
                    &TransactionRequest::default()
                        .to(pool.address)
                        .input(liquidityCall {}.abi_encode().into()),
                )
                .await
                .ok()
                .filter(|r| r.len() >= 16)
                .and_then(|r| liquidityCall::abi_decode_returns(&r, false).ok())
                .map(|d| d._0)
                .unwrap_or(0);
            let tick = parse_tick_from_slot0(&result);
            // Реальный fee из feeZto (bytes [94..96] = uint16)
            let mut pool_info = pool.clone();
            let fee_raw = u16::from_be_bytes([result[94], result[95]]);
            if fee_raw > 0 {
                pool_info.fee_tier = fee_raw as f64 / 1_000_000.0;
            }
            return Some(make_pool_price_v3(&pool_info, price, liq, sqrt_raw, tick));
        }
    }

    // ── Шаг 3: V2 (getReserves) — Aerodrome volatile/stable ──────────
    let r = provider
        .call(
            &TransactionRequest::default()
                .to(pool.address)
                .input(getReservesCall {}.abi_encode().into()),
        )
        .await
        .ok()
        .filter(|r| r.len() >= 64)?;

    let d  = getReservesCall::abi_decode_returns(&r, false).ok()?;
    let r0 = d.reserve0.to::<u128>();
    let r1 = d.reserve1.to::<u128>();
    if r0 == 0 || r1 == 0 { return None; }

    Some(make_pool_price_v2(pool, r0, r1))
}

fn sqrt_to_price(sqrt_price_x96: u128, decimals0: i32, decimals1: i32) -> f64 {
    let sqrt_f: f64 = sqrt_price_x96 as f64;
    let q96:    f64 = 2f64.powi(96);
    (sqrt_f / q96).powi(2) * 10f64.powi(decimals0 - decimals1)
}

fn make_pool_price_v3(
    pool: &PoolConfig, price: f64, liquidity: u128, sqrt_price_x96: u128, tick: i32,
) -> PoolPrice {
    let tick_spacing = if pool.tick_spacing > 0 {
        pool.tick_spacing
    } else {
        crate::math::v3::tick_spacing_for_fee(pool.fee_tier)
    };
    PoolPrice {
        pool_address:   pool.address,
        token0: pool.token0, token1: pool.token1,
        price,
        label:          pool.label.clone(),
        is_v3:          true,
        fee_tier:       pool.fee_tier,
        decimals0: pool.decimals0, decimals1: pool.decimals1,
        liquidity,
        sqrt_price_x96,
        tick,
        tick_spacing,
        reserve0:       0,
        reserve1:       0,
        updated_at_block: 0,
    }
}

fn make_pool_price_v2(pool: &PoolConfig, reserve0: u128, reserve1: u128) -> PoolPrice {
    let price = if reserve0 == 0 { 0.0 } else {
        (reserve1 as f64) / (reserve0 as f64)
            * 10f64.powi(pool.decimals0 - pool.decimals1)
    };
    PoolPrice {
        pool_address:   pool.address,
        token0: pool.token0, token1: pool.token1,
        price,
        label:          pool.label.clone(),
        is_v3:          false,
        fee_tier:       pool.fee_tier,
        decimals0: pool.decimals0, decimals1: pool.decimals1,
        liquidity:      0,
        sqrt_price_x96: 0,
        tick:           0,
        tick_spacing:   1,
        reserve0,
        reserve1,
        updated_at_block: 0,
    }
}

/// Парсит лог Swap (V3) или Sync (V2) — обновляет PoolPrice без RPC-запроса.
///
/// V3 Swap data layout (non-indexed, 5 × 32 байта = 160 байт):
///   [0..32]   int256  amount0
///   [32..64]  int256  amount1
///   [64..96]  uint160 sqrtPriceX96   ← нам нужно
///   [96..128] uint128 liquidity       ← нам нужно
///   [128..160] int24  tick (sign-extended to int256) ← нам нужно, last 4 байта = i32
///
/// V2 Sync data layout (2 × 32 байта = 64 байта):
///   [0..32]  uint112 reserve0
///   [32..64] uint112 reserve1
fn parse_log_update(pool: &PoolConfig, log: &alloy::rpc::types::Log) -> Option<PoolPrice> {
    use alloy::primitives::U256;

    let topics   = log.inner.data.topics();
    if topics.is_empty() { return None; }

    let topic0   = hex::encode(topics[0].as_slice());
    let data     = log.inner.data.data.as_ref();

    if topic0 == SWAP_V3_TOPIC {
        if data.len() < 160 { return None; }

        let sqrt_u256 = U256::from_be_slice(&data[64..96]);
        if sqrt_u256.is_zero() { return None; }
        let sqrt_raw: u128 = sqrt_u256.try_into().ok()?;

        let liq: u128 = U256::from_be_slice(&data[96..128]).try_into().ok()?;

        // int24 хранится как int256 (sign-extended): последние 4 байта 32-байтного слота = i32
        let tick = i32::from_be_bytes(data[156..160].try_into().ok()?);

        let price = sqrt_to_price(sqrt_raw, pool.decimals0, pool.decimals1);
        let mut pp = make_pool_price_v3(pool, price, liq, sqrt_raw, tick);
        pp.updated_at_block = log.block_number.unwrap_or(0);
        Some(pp)

    } else if topic0 == SYNC_V2_TOPIC {
        if data.len() < 64 { return None; }
        let r0: u128 = U256::from_be_slice(&data[0..32]).try_into().ok()?;
        let r1: u128 = U256::from_be_slice(&data[32..64]).try_into().ok()?;
        if r0 == 0 || r1 == 0 { return None; }
        let mut pp = make_pool_price_v2(pool, r0, r1);
        pp.updated_at_block = log.block_number.unwrap_or(0);
        Some(pp)

    } else {
        None // Mint/Burn/Flash — не влияют на цену напрямую
    }
}

/// Парсит тик (int24) из ABI-закодированных данных slot0.
/// Тик находится в байтах 32-63 (второй 32-байтный слот), right-justified, sign-extended.
fn parse_tick_from_slot0(data: &[u8]) -> i32 {
    if data.len() < 64 { return 0; }
    let raw = ((data[61] as u32) << 16)
            | ((data[62] as u32) << 8)
            |  (data[63] as u32);
    // Sign-extend 24-bit → 32-bit
    if raw & 0x800000 != 0 { (raw | 0xFF000000) as i32 } else { raw as i32 }
}

pub fn static_pool_list() -> Vec<PoolConfig> {
    let weth   = address!("4200000000000000000000000000000000000006");
    let usdc   = address!("833589fCD6eDb6E08f4c7C32D4f71b54bdA02913");
    let cbbtc  = address!("cbB7C0000aB88B473b1f5aFd9ef808440eed33Bf");
    let aero   = address!("940181a94A35A4569E4529A3CDfB74e38FD98631");
    let wsteth = address!("c1CBa3fCea344f92D9239c08C0568f6F2F0ee452");

    vec![
        // ── Uniswap V3 ───────────────────────────────────────────────
        // tickSpacing: 0.05%→10, 0.10%→20, 0.30%→60 (Uniswap V3 standard)
        PoolConfig { address: address!("d0b53D9277642d899DF5C87A3966A349A798F224"), token0: weth,  token1: usdc,   label: "[UNI] WETH/USDC 0.05%".into(),   decimals0: 18, decimals1: 6,  fee_tier: 0.0005, tick_spacing: 10  },
        PoolConfig { address: address!("b4cb800910B228ED3D0834cF79D697127BBB00e5"), token0: weth,  token1: usdc,   label: "[UNI] WETH/USDC 0.10%".into(),   decimals0: 18, decimals1: 6,  fee_tier: 0.001,  tick_spacing: 20  },
        PoolConfig { address: address!("6c561B446416E1A00E8E93E221854d6EA4171372"), token0: weth,  token1: usdc,   label: "[UNI] WETH/USDC 0.30%".into(),   decimals0: 18, decimals1: 6,  fee_tier: 0.003,  tick_spacing: 60  },
        PoolConfig { address: address!("fbb6eed8e7aa03b138556eedaf5d271a5e1e43ef"), token0: usdc,  token1: cbbtc,  label: "[UNI] USDC/cbBTC 0.05%".into(),  decimals0: 6,  decimals1: 8,  fee_tier: 0.0005, tick_spacing: 10  },
        PoolConfig { address: address!("7aea2e8a3843516afa07293a10ac8e49906dabd1"), token0: weth,  token1: cbbtc,  label: "[UNI] WETH/cbBTC 0.05%".into(),  decimals0: 18, decimals1: 8,  fee_tier: 0.0005, tick_spacing: 10  },
        PoolConfig { address: address!("82321f3beb69f503380d6b233857d5c43562e2d0"), token0: weth,  token1: aero,   label: "[UNI] WETH/AERO 0.30%".into(),   decimals0: 18, decimals1: 18, fee_tier: 0.003,  tick_spacing: 60  },

        // ── Aerodrome Slipstream (CL) ─────────────────────────────────
        // WETH/USDC 0.05%: tickSpacing=100 (verified on-chain). NOT 10 like Uniswap V3!
        // Aerodrome 0.05% uses 10x larger tick ranges than Uniswap 0.05%.
        PoolConfig { address: address!("b2cc224c1c9feE385f8ad6a55b4d94E92359DC59"), token0: weth,  token1: usdc,   label: "[AERO] WETH/USDC 0.05%".into(),  decimals0: 18, decimals1: 6,  fee_tier: 0.0005, tick_spacing: 100 },
        // WETH/USDC 0.01%: tickSpacing=1
        PoolConfig { address: address!("dbc6998296caa1652a810dc8d3baf4a8294330f1"), token0: weth,  token1: usdc,   label: "[AERO] WETH/USDC 0.01%".into(),  decimals0: 18, decimals1: 6,  fee_tier: 0.0001, tick_spacing: 1   },
        // (удалены мёртвые AERO WETH/cbBTC 0x5C51B0… и cbETH/WETH 0x73d88F… — нет кода on-chain,
        //  валидация дропала их каждый рестарт. Живые версии подтянет discovery, если появятся.)
        // WETH/wstETH 0.01%: tickSpacing=1
        PoolConfig { address: address!("861A2922bE165a5Bd41b1E482B49216b465e1B5F"), token0: weth,  token1: wsteth, label: "[AERO] WETH/wstETH 0.01%".into(), decimals0: 18, decimals1: 18, fee_tier: 0.0001, tick_spacing: 1   },

        // ── SushiSwap V3 — Uniswap V3 fork, same tick spacings ──────
        PoolConfig { address: address!("482fe995c4a52bc79271ab29a53591363ee30a89"), token0: weth, token1: usdc, label: "[SUSHI] WETH/USDC 0.01%".into(), decimals0: 18, decimals1: 6, fee_tier: 0.0001, tick_spacing: 1 },

        // ── PancakeSwap V3 — same tick spacings as Uniswap V3 ────────
        PoolConfig { address: address!("72ab388e2e2f6facef59e3c3fa2c4e29011c2d38"), token0: weth,  token1: usdc,   label: "[CAKE] WETH/USDC 0.01%".into(),  decimals0: 18, decimals1: 6,  fee_tier: 0.0001, tick_spacing: 1  },
        PoolConfig { address: address!("b775272e537cc670c65dc852908ad47015244eaf"), token0: weth,  token1: usdc,   label: "[CAKE] WETH/USDC 0.05%".into(),  decimals0: 18, decimals1: 6,  fee_tier: 0.0005, tick_spacing: 10 },
        PoolConfig { address: address!("c211e1f853a898bd1302385ccde55f33a8c4b3f3"), token0: weth,  token1: cbbtc,  label: "[CAKE] WETH/cbBTC 0.01%".into(), decimals0: 18, decimals1: 8,  fee_tier: 0.0001, tick_spacing: 1  },
        PoolConfig { address: address!("b94b22332abf5f89877a14cc88f2abc48c34b3df"), token0: usdc,  token1: cbbtc,  label: "[CAKE] USDC/cbBTC 0.01%".into(), decimals0: 6,  decimals1: 8,  fee_tier: 0.0001, tick_spacing: 1  },

        // (удалены мёртвые AERO USDT/USDC 0x1c2b0e… и DAI/USDC 0xeb2cb3… — нет кода on-chain.
        //  Живые стейбл-пулы (напр. AERO USDC/USDT) подтягиваются через discovery.)

    ]
}

/// Aerodrome: tickSpacing → fee (fallback, если fee() вернул 0).
fn aero_ts_to_fee(ts: i32) -> f64 {
    match ts.abs() {
        1    => 0.0001,
        50   => 0.0005,
        100  => 0.0005,
        200  => 0.003,
        2000 => 0.01,
        _    => 0.003,
    }
}

/// On-chain валидация пулов при старте (FIX: мёртвые пулы + неверные fee/tickSpacing).
///
/// Через Multicall3 читает token0() / token1() / fee() / tickSpacing() каждого пула:
///   • token0/token1 не вернулись (no code) → ДРОП — это мёртвый адрес (был источник ревертов);
///   • on-chain token0/token1 ≠ конфиг       → ДРОП — мисконфиг создаёт фантомные пары;
///   • fee_tier и tick_spacing ПЕРЕЗАПИСЫВАЕМ реальными on-chain значениями
///     (чинит «0.05%»→0.04% на Aerodrome и любые расхождения, ломавшие расчёт прибыли).
///
/// Fail-safe: при сетевой ошибке Multicall чанк остаётся БЕЗ изменений (лучше работать
/// со старым значением, чем потерять пулы). Селекторы: token0=0x0dfe1681, token1=0xd21220a7,
/// fee=0xddca3f43, tickSpacing=0xd0c93a7c.
pub async fn validate_pools_onchain(http_rpc: &str, pools: Vec<PoolConfig>) -> Vec<PoolConfig> {
    if pools.is_empty() { return pools; }

    let sel_t0: Bytes = Bytes::from(vec![0x0d, 0xfe, 0x16, 0x81]); // token0()
    let sel_t1: Bytes = Bytes::from(vec![0xd2, 0x12, 0x20, 0xa7]); // token1()
    let sel_fe: Bytes = Bytes::from(vec![0xdd, 0xca, 0x3f, 0x43]); // fee()
    let sel_ts: Bytes = Bytes::from(vec![0xd0, 0xc9, 0x3a, 0x7c]); // tickSpacing()

    let client = match reqwest::Client::builder().timeout(Duration::from_secs(20)).build() {
        Ok(c)  => c,
        Err(_) => return pools,
    };

    let mut out: Vec<PoolConfig> = Vec::with_capacity(pools.len());
    let (mut dropped_dead, mut dropped_mismatch, mut fee_fixed) = (0usize, 0usize, 0usize);

    // 4 вызова/пул → CHUNK=50 = 200 sub-calls на один aggregate3 (надёжно для бесплатных RPC).
    const CHUNK: usize = 50;
    for chunk in pools.chunks(CHUNK) {
        let mut calls: Vec<IMulticall3::Call3> = Vec::with_capacity(chunk.len() * 4);
        for p in chunk {
            for sel in [&sel_t0, &sel_t1, &sel_fe, &sel_ts] {
                calls.push(IMulticall3::Call3 {
                    target: p.address, allowFailure: true, callData: sel.clone(),
                });
            }
        }

        let calldata = IMulticall3::aggregate3Call { calls }.abi_encode();
        let data_hex = format!("0x{}", hex::encode(&calldata));
        let body = serde_json::json!({
            "jsonrpc": "2.0", "id": 1, "method": "eth_call",
            "params": [{ "to": MULTICALL3, "data": data_hex }, "latest"]
        });

        // Любая сетевая/декод-ошибка → оставляем чанк как есть (fail-safe).
        let keep_chunk = |out: &mut Vec<PoolConfig>| out.extend_from_slice(chunk);

        let resp: serde_json::Value = match client.post(http_rpc).json(&body).send().await {
            Ok(r)  => match r.json().await { Ok(v) => v, Err(_) => { keep_chunk(&mut out); continue; } },
            Err(_) => { keep_chunk(&mut out); continue; }
        };
        if resp.get("error").is_some() { keep_chunk(&mut out); continue; }
        let result = match resp["result"].as_str() { Some(s) => s, None => { keep_chunk(&mut out); continue; } };
        let rbytes = match hex::decode(result.trim_start_matches("0x")) { Ok(b) => b, Err(_) => { keep_chunk(&mut out); continue; } };
        let results = match IMulticall3::aggregate3Call::abi_decode_returns(&rbytes, false) {
            Ok(r)  => r.returnData,
            Err(_) => { keep_chunk(&mut out); continue; }
        };

        let read_addr = |item: Option<&IMulticall3::AggResult>| -> Option<Address> {
            let it = item?;
            if !it.success || it.returnData.len() < 32 { return None; }
            Some(Address::from_slice(&it.returnData[12..32]))
        };
        let read_u24 = |item: Option<&IMulticall3::AggResult>| -> Option<i32> {
            let it = item?;
            if !it.success || it.returnData.len() < 32 { return None; }
            let rd = it.returnData.as_ref();
            Some(((rd[rd.len()-3] as i32) << 16) | ((rd[rd.len()-2] as i32) << 8) | (rd[rd.len()-1] as i32))
        };

        for (pi, p) in chunk.iter().enumerate() {
            let base = pi * 4;
            // token0/token1 обязаны успешно вернуться — иначе адрес без кода (мёртвый пул).
            let (oc_t0, oc_t1) = match (read_addr(results.get(base)), read_addr(results.get(base + 1))) {
                (Some(a), Some(b)) => (a, b),
                _ => {
                    dropped_dead += 1;
                    warn!(pool = %p.address, label = %p.label, "🗑️ Пул без кода on-chain — дропаем (источник ревертов)");
                    continue;
                }
            };
            if oc_t0 != p.token0 || oc_t1 != p.token1 {
                dropped_mismatch += 1;
                warn!(pool = %p.address, label = %p.label, "🗑️ token0/token1 ≠ on-chain — дропаем (фантомная пара)");
                continue;
            }

            let mut fixed = p.clone();
            let is_aero  = p.label.contains("[AERO]");
            let raw_fee  = read_u24(results.get(base + 2));
            let raw_ts   = read_u24(results.get(base + 3));

            // tick_spacing — берём прямо с цепочки, если доступен (драйвит V3-математику).
            if let Some(ts) = raw_ts { if ts > 0 { fixed.tick_spacing = ts; } }

            // fee_tier: fee() приоритетен (Aerodrome тоже его поддерживает, отдаёт реальные 400=0.04%);
            // если fee()==0/нет — fallback на маппинг tickSpacing (для CL-форков без fee()).
            let onchain_fee = match raw_fee {
                Some(f) if f > 0 => Some(f as f64 / 1_000_000.0),
                _ => raw_ts.filter(|&t| t > 0).map(|t| if is_aero { aero_ts_to_fee(t) } else {
                    match t { 1 => 0.0001, 10 => 0.0005, 60 => 0.003, 200 => 0.01, _ => p.fee_tier }
                }),
            };
            if let Some(f) = onchain_fee {
                if f > 0.0 && (f - p.fee_tier).abs() > 1e-9 {
                    fee_fixed += 1;
                    info!(label = %p.label, old = p.fee_tier, new = f, "🔧 fee исправлен on-chain");
                    fixed.fee_tier = f;
                }
            }
            out.push(fixed);
        }

        sleep(Duration::from_millis(150)).await;
    }

    info!(
        "✅ Валидация пулов: {} живых | мёртвых дропнуто {} | мисматч {} | fee исправлено {}",
        out.len(), dropped_dead, dropped_mismatch, fee_fixed
    );
    out
}
