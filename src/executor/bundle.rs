use crate::pricer::detector::{ArbOpportunity, ArbRoute};
use alloy_eips::eip2718::Encodable2718;
use alloy_eips::{BlockId, BlockNumberOrTag};
use alloy::consensus::TxEnvelope;
use alloy::network::{EthereumWallet, TransactionBuilder};
use alloy::primitives::{address, Address, Bytes, TxHash, U256};
use alloy::providers::{Provider, ProviderBuilder, ReqwestProvider, WsConnect};
use alloy::rpc::types::TransactionRequest;
use alloy::signers::local::PrivateKeySigner;
use alloy::sol;
use alloy::sol_types::{SolCall, SolEvent};
use anyhow::{anyhow, Result};
use futures::future::join_all;
use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};
use tokio::time::sleep;
use tracing::{info, warn, error};

/// Balancer V2 Vault — канонический адрес на всех сетях, включая Base. Источник флеш-займа с 0% fee.
const BALANCER_VAULT: Address = address!("BA12222222228d8Ba445958a75a0704d566BF2C8");
/// TTL кэша баланса Vault: баланс меняется медленно, 60с достаточно. Промах = один доп. eth_call ~30мс.
const VAULT_CACHE_TTL_SECS: u64 = 60;
/// TTL кэша баланса кошелька: меняется только при наших отправках, 20с ок. Убирает round-trip из hot-path.
const EOA_BALANCE_TTL_SECS: u64 = 20;
/// source-флаг для контракта.
const SRC_BALANCER: u8 = 0; // 0% fee
const SRC_AAVE:     u8 = 1; // 0.05% fee, fallback
/// Прямой ингресс секвенсера Base — сабмит без хопа стороннего RPC (быстрее на пару мс,
/// даём треугольнику чуть больше шансов заландиться). При сбое — фоллбэк на http_provider
/// (Ankr). Сабмит редкий (только реальные отправки) → base.org не зарейтлимитит.
const BASE_SEQUENCER_URL: &str = "https://mainnet.base.org";

sol! {
    function rescueERC20(address token, uint256 amount) external;
    function balanceOf(address owner) external view returns (uint256);
    // source: 0 = Balancer V2 (0% fee), 1 = Aave V3 (0.05%, fallback)
    function executeArbitrage(uint8 source, address token, uint256 amount, bytes params, uint256 minProfit) external;
    event ArbitrageExecuted(address indexed token, uint256 amount, uint256 profit, uint256 timestamp);
    // Used for pre-execution price freshness check
    function slot0() external view returns (
        uint160 sqrtPriceX96,
        int24   tick,
        uint16  observationIndex,
        uint16  observationCardinality,
        uint16  observationCardinalityNext,
        uint8   feeProtocol,
        bool    unlocked
    );
}

use super::nonce::NonceManager;

const MAX_RETRIES: u32 = 1; // MEV: ретрай бессмысленен если цена ушла

pub struct BundleExecutor {
    ws_url:           String,
    http_url:         String,
    http_provider:    ReqwestProvider,
    /// Flashblocks-aware провайдер (QuickNode/base.org) — ТОЛЬКО для freshness-recheck по `pending`.
    flash_provider:   ReqwestProvider,
    wallet:           EthereumWallet,  // кешируем — не парсим ключ на каждый execute
    contract_address: Address,
    nonce_manager:    NonceManager,
    chain_id:         u64,
    signer_address:   Address,
    flashbots_url:    Option<String>,
    mev_blocker_url:  Option<String>,
    merkle_rpc_url:   Option<String>,
    /// Кэш баланса Balancer Vault по токену (для роутинга Balancer↔Aave). TTL = VAULT_CACHE_TTL_SECS.
    vault_balance_cache: Mutex<HashMap<Address, (U256, Instant)>>,
    /// Кэш баланса кошелька бота (ETH на газ). Убирает round-trip get_balance из горячего пути:
    /// pre-flight-проверка баланса читалась на КАЖДОЙ попытке. TTL = EOA_BALANCE_TTL_SECS.
    eoa_balance_cache: Mutex<Option<(U256, Instant)>>,
}

impl BundleExecutor {
    pub async fn new(
        ws_url:           String,
        http_url:         String,
        private_key:      String,
        contract_address: String,
        chain_id:         u64,
        flashbots_url:    Option<String>,
        mev_blocker_url:  Option<String>,
        merkle_rpc_url:   Option<String>,
        flashblocks_url:  String,
    ) -> Result<Self> {
        let contract_addr: Address = contract_address.parse()?;

        let signer: PrivateKeySigner = private_key
            .trim_start_matches("0x")
            .parse()?;
        let signer_address = signer.address();
        let wallet = EthereumWallet::from(signer);

        let http_provider = ProviderBuilder::new()
            .on_http(http_url.parse().map_err(|e| anyhow!("Bad HTTP URL: {}", e))?);

        // Отдельный flashblocks-провайдер для recheck по `pending` (живой мини-блок).
        let flash_provider = ProviderBuilder::new()
            .on_http(flashblocks_url.parse().map_err(|e| anyhow!("Bad FLASHBLOCKS URL: {}", e))?);

        let nonce_manager = NonceManager::from_network(&http_url, signer_address).await?;

        info!(
            contract   = %contract_addr,
            address    = %signer_address,
            nonce      = nonce_manager.peek(),
            flashbots  = flashbots_url.is_some(),
            "BundleExecutor инициализирован"
        );

        Ok(Self {
            ws_url,
            http_url,
            http_provider,
            flash_provider,
            wallet,
            contract_address: contract_addr,
            nonce_manager,
            chain_id,
            signer_address,
            flashbots_url,
            mev_blocker_url,
            merkle_rpc_url,
            vault_balance_cache: Mutex::new(HashMap::new()),
            eoa_balance_cache:   Mutex::new(None),
        })
    }

    /// Баланс кошелька бота (ETH) с кэшем TTL. Убирает round-trip из горячего пути —
    /// pre-flight-проверка читала баланс на КАЖДОЙ попытке. На промахе — 1 запрос ~30мс.
    /// Баланс меняется только когда МЫ отправляем tx, так что 20с-кэш безопасен.
    async fn cached_eoa_balance(&self) -> Option<U256> {
        {
            let c = self.eoa_balance_cache.lock().unwrap();
            if let Some((bal, t)) = *c {
                if t.elapsed().as_secs() < EOA_BALANCE_TTL_SECS { return Some(bal); }
            }
        }
        match self.http_provider.get_balance(self.signer_address).await {
            Ok(bal) => {
                *self.eoa_balance_cache.lock().unwrap() = Some((bal, Instant::now()));
                Some(bal)
            }
            Err(e) => { warn!("Balance check failed (continuing): {}", e); None }
        }
    }

    /// Выбирает источник флеш-займа под конкретную сделку.
    /// Balancer (0% fee) — если в Vault хватает токена с запасом 20%; иначе Aave (0.05%).
    /// Баланс Vault кэшируется на VAULT_CACHE_TTL_SECS (вне горячего пути на промахе — 1 eth_call).
    async fn decide_flash_source(&self, asset: Address, loan_raw: U256) -> u8 {
        let cached = {
            let map = self.vault_balance_cache.lock().unwrap();
            map.get(&asset).copied()
        };
        let balance = match cached {
            Some((b, t)) if t.elapsed().as_secs() < VAULT_CACHE_TTL_SECS => b,
            _ => {
                let cd  = balanceOfCall { owner: BALANCER_VAULT }.abi_encode();
                let req = TransactionRequest::default()
                    .to(asset)
                    .input(Bytes::from(cd).into());
                match self.http_provider.call(&req).await {
                    Ok(resp) if resp.len() >= 32 => {
                        let b = U256::from_be_slice(&resp[..32]);
                        self.vault_balance_cache.lock().unwrap().insert(asset, (b, Instant::now()));
                        b
                    }
                    // Не смогли узнать баланс → консервативно идём на Aave (бездонный).
                    _ => return SRC_AAVE,
                }
            }
        };
        // Balancer только если заём ≤ 80% баланса Vault (запас на проскальзывание чужих сделок).
        let threshold = balance / U256::from(100) * U256::from(80);
        if loan_raw <= threshold { SRC_BALANCER } else { SRC_AAVE }
    }

    /// eth_call calldata контракта против `pending`: сначала flashblocks RPC (свежее),
    /// при ЛЮБОЙ ошибке транспорта — фоллбэк на обычный http (Ankr).
    /// Возвращает Ok(данные), если хоть один провайдер исполнил вызов без revert;
    /// Err(сообщение), только если ОБА вернули ошибку (это реальный revert либо полный отказ RPC).
    /// Зачем фоллбэк: если flashblocks-эндпойнт (QuickNode) мёртв/режет pending — раньше
    /// КАЖДЫЙ арб молча отбрасывался. Теперь падаем на Ankr (pending≈latest, чуть менее свежо).
    async fn sim_eth_call(&self, calldata: &[u8]) -> std::result::Result<Bytes, String> {
        let pending = BlockId::from(BlockNumberOrTag::Pending);
        let req = TransactionRequest::default()
            .from(self.signer_address)
            .to(self.contract_address)
            .input(Bytes::from(calldata.to_vec()).into());
        match self.flash_provider.call(&req).block(pending).await {
            Ok(r)        => Ok(r),
            Err(e_flash) => match self.http_provider.call(&req).block(pending).await {
                Ok(r)       => Ok(r),
                Err(e_http) => Err(format!("flash:[{}] http:[{}]", e_flash, e_http)),
            },
        }
    }

    pub async fn execute(&self, arb: &ArbOpportunity, base_fee_wei: u128, competitive_priority_wei: u128) -> Result<(String, f64)> {
        info!(
            buy    = %arb.pool_buy.label,
            sell   = %arb.pool_sell.label,
            profit = format!("${:.2}", arb.estimated_profit_usd),
            "🚀 Исполняем арбитраж"
        );

        let mut retry_count = 0u32;
        loop {
            match self.attempt_execute(arb, base_fee_wei, competitive_priority_wei).await {
                Ok((hash, real_profit_usd)) => {
                    // NB: sweep больше НЕ нужен — контракт ArbExecutor.executeOperation сам
                    // переводит прибыль на caller (EOA) в конце арба: transfer(caller, profit).
                    // Прибыль приходит на кошелёк сразу, баланс контракта = 0.
                    return Ok((hash, real_profit_usd));
                }
                Err(e) => {
                    let s = e.to_string();
                    let sl = s.to_lowercase();
                    // Prices moved between detection and submission — silent skip, no gas wasted
                    if s.starts_with("PRICES_MOVED") {
                        return Err(e);
                    }
                    // Insufficient funds — кошелёк пуст, ретрай бессмысленен
                    if sl.contains("insufficient funds") || sl.contains("-32003") {
                        error!(error = %e, "❌ Ошибка отправки транзакции");
                        return Err(anyhow!("INSUFFICIENT_FUNDS: {}", e));
                    }
                    retry_count += 1;
                    if sl.contains("nonce") {
                        warn!("Nonce — синхронизируем");
                        let _ = self.nonce_manager
                            .sync_with_network(&self.http_url, self.signer_address)
                            .await;
                    }
                    if retry_count >= MAX_RETRIES {
                        error!(error = %e, "❌ Ошибка отправки");
                        return Err(anyhow!("Send failed: {}", e));
                    }
                    let delay_ms = 200 * 2_u64.pow(retry_count - 1);
                    warn!(attempt = retry_count, delay_ms, "Повтор...");
                    sleep(Duration::from_millis(delay_ms)).await;
                }
            }
        }
    }

    /// Перепроверяет цены обоих пулов (свежий slot0) перед отправкой.
    /// Возвращает None, если свежий спред больше не покрывает безубыток
    /// (комиссии пулов + флеш-фи + буфер на газ/slippage).
    /// Возвращает Some(scale), если арб ещё жив; scale ∈ (0,1] — во сколько ужать заём:
    /// при сжатии спреда оптимальный размер меньше, иначе переразмер съест прибыль и ревертнёт.
    async fn prices_still_valid(&self, arb: &ArbOpportunity) -> Option<f64> {
        // ТРЕУГОЛЬНИК: pool_buy=p1 (A/B) и pool_sell=p3 (C/A) — это РАЗНЫЕ пары токенов.
        // Спред-проверка между их ценами здесь бессмысленна (сравнивали бы B-за-A с A-за-C).
        // Полагаемся целиком на eth_call-симуляцию реального 3-свопового calldata в
        // attempt_execute: она прогоняет весь цикл против pending и ловит любой revert.
        // Возвращаем полный размер (scale=1.0) — sim сам отбросит, если арб ушёл.
        if matches!(arb.route, ArbRoute::Triangle { .. }) {
            return Some(1.0);
        }

        let slot0_cd = Bytes::from(slot0Call {}.abi_encode());

        let buy_addr  = arb.pool_buy.pool_address;
        let sell_addr = arb.pool_sell.pool_address;

        let buy_req  = alloy::rpc::types::TransactionRequest::default()
            .to(buy_addr)
            .input(slot0_cd.clone().into());
        let sell_req = alloy::rpc::types::TransactionRequest::default()
            .to(sell_addr)
            .input(slot0_cd.into());

        // V2-пулы (Aerodrome volatile/stable) не имеют slot0 — для них price-recheck
        // невозможен. Полагаемся на eth_call-симуляцию реального calldata (см. attempt_execute),
        // которая ловит ЛЮБОЙ revert, включая V2. Здесь — no-op (полный размер).
        if !arb.pool_buy.is_v3 || !arb.pool_sell.is_v3 {
            return Some(1.0);
        }

        // Читаем slot0 против flashblock-предподтверждённого состояния (pending):
        // flashblocks RPC сначала (свежее), при сбое транспорта — фоллбэк на http (Ankr).
        // КРИТИЧНО (фикс молчаливого глушения): раньше при ошибке flashblocks-эндпойнта
        // (мёртвый/рейтлимит QuickNode) parse_sqrt давал None → fail-closed → КАЖДЫЙ арб
        // тихо отбрасывался без лога. Фоллбэк + defer-to-sim это лечат.
        let pending = BlockId::from(BlockNumberOrTag::Pending);
        let read_slot0 = |req: &TransactionRequest| {
            let req = req.clone();
            async move {
                match self.flash_provider.call(&req).block(pending).await {
                    Ok(b)  => Ok(b),
                    Err(_) => self.http_provider.call(&req).block(pending).await,
                }
            }
        };
        let (buy_res, sell_res) = tokio::join!(read_slot0(&buy_req), read_slot0(&sell_req));

        fn parse_sqrt(res: Result<alloy::primitives::Bytes, impl std::fmt::Debug>, dec0: i32, dec1: i32) -> Option<f64> {
            let data = res.ok()?;
            if data.len() < 32 { return None; }
            let sqrt = alloy::primitives::U256::from_be_slice(&data[0..32]);
            if sqrt.is_zero() { return None; }
            let sqrt_u128: u128 = sqrt.try_into().ok()?;
            let q96: f64 = 79_228_162_514_264_337_593_543_950_336.0_f64;
            let price = (sqrt_u128 as f64 / q96).powi(2) * 10f64.powi(dec0 - dec1);
            if price > 0.0 { Some(price) } else { None }
        }

        // DEFER-TO-SIM (фикс): если не смогли прочитать свежую цену (ОБА RPC легли / нечитаемо) —
        // НЕ глушим молча. Логируем (видно в ТГ) и отдаём арб на eth_call-симуляцию реального
        // calldata: она авторитетна и сама ревертнёт, если арб мёртв. Слепой отправки нет —
        // sim защищает. Раньше тут было `return None` без лога → 4/4 арба пропадали бесследно.
        let buy_price  = match parse_sqrt(buy_res,  arb.pool_buy.decimals0,  arb.pool_buy.decimals1) {
            Some(p) => p,
            None    => { warn!("⚠️ freshness recheck: slot0 buy-пула не прочитан (RPC?) — отдаём на eth_call sim"); return Some(1.0); }
        };
        let sell_price = match parse_sqrt(sell_res, arb.pool_sell.decimals0, arb.pool_sell.decimals1) {
            Some(p) => p,
            None    => { warn!("⚠️ freshness recheck: slot0 sell-пула не прочитан (RPC?) — отдаём на eth_call sim"); return Some(1.0); }
        };

        // ПЕРЕВОРОТ СПРЕДА (FIX): pool_buy на детекте был ДЕШЁВЫМ, pool_sell — ДОРОГИМ.
        // Если свежо buy_price >= sell_price, грань исчезла/инвертировалась. Исполнять
        // СТАРОЕ направление (зашитое в route) теперь = гарантированный on-chain revert
        // «Insufficient for repay». Старый код молча переориентировал цены и слал на ревёрт.
        if buy_price >= sell_price {
            warn!(
                buy  = format!("{:.6}", buy_price),
                sell = format!("{:.6}", sell_price),
                "⚡ Спред перевернулся (buy≥sell) — отменяем (старое направление ревертнёт)"
            );
            return None;
        }

        let fresh_cheap      = buy_price;
        let fresh_expensive  = sell_price;
        let fresh_spread_pct = (fresh_expensive - fresh_cheap) / fresh_cheap * 100.0;
        let detected_spread  = arb.price_diff;

        // Безубыток = комиссии обоих пулов + флеш-фи Aave (0.05%), в процентах.
        // Буфер ×1.2 — запас на газ и slippage от размера займа.
        // ВАЖНО: проверяем против РЕАЛЬНОГО безубытка, а не доли от detected (старый ×0.40):
        // так не выбрасываем прибыльный «хвост» на дешёвых парах и не лезем в убыток на дорогих.
        const FLASH_FEE: f64 = 0.0005;
        let break_even_pct = (arb.pool_buy.fee_tier + arb.pool_sell.fee_tier + FLASH_FEE) * 100.0;
        let min_spread_pct = break_even_pct * 1.2;

        if fresh_spread_pct < min_spread_pct {
            warn!(
                detected   = format!("{:.4}%", detected_spread),
                fresh      = format!("{:.4}%", fresh_spread_pct),
                break_even = format!("{:.4}%", break_even_pct),
                "⚡ Спред ниже безубытка — отменяем"
            );
            return None;
        }

        // Спред жив. Если он сжался относительно detected — ужимаем заём пропорционально
        // (оптимальный размер ~линеен по спреду). Никогда не увеличиваем (clamp ≤ 1.0).
        let scale = (fresh_spread_pct / detected_spread.max(1e-9)).clamp(0.05, 1.0);
        Some(scale)
    }

    async fn attempt_execute(&self, arb: &ArbOpportunity, base_fee_wei: u128, competitive_priority_wei: u128) -> Result<(String, f64)> {
        // Re-fetch pool prices before submitting — prevents reverts caused by stale cache.
        // Takes ~100-300ms but saves the full gas cost of an on-chain revert.
        // loan_scale ≤ 1.0 ужимает заём, если свежий спред меньше detected.
        let loan_scale = match self.prices_still_valid(arb).await {
            Some(s) => s,
            None    => return Err(anyhow!("PRICES_MOVED: spread gone before submission")),
        };

        let wallet = self.wallet.clone();

        let flash_asset = arb.flash_loan_asset;
        let asset_scale = 10f64.powi(arb.flash_loan_decimals);
        let base_fee: u128 = base_fee_wei;

        // ── Gas limit: статический, без estimate_gas RPC (экономия 200-300ms) ──
        // Direct ~300k gas × 1.2 = 360k, Triangle ~420k × 1.2 = 504k.
        let gas_limit: u64 = match &arb.route {
            ArbRoute::Direct { .. }   => 360_000,
            ArbRoute::Triangle { .. } => 504_000,
        };

        // ── Priority fee: ДИНАМИЧЕСКИЙ конкурентный бид (slot-1 аукцион flashblocks) ──────
        // На Base base_fee крошечный (~0.01-0.05 gwei) → priority fee это ГЛАВНЫЙ рычаг,
        // которым выигрывается включение в первом 200мс-флешблоке.
        //
        // Раньше бидовали ФИКСИРОВАННЫЕ 50% прибыли вслепую, не глядя на конкурентов.
        // Теперь бид строится от РЫНОЧНОЙ ставки: competitive_priority_wei = p90 priority fee
        // из недавних блоков (main.rs, eth_feeHistory) — там сидят агрессивные арб-боты.
        // Бьём рынок с наценкой +25% (запас на ошибку оценки), но зажимаем двумя предохранителями:
        //   • ПОЛ 30% прибыли  — не underbid'им, даже если рыночная оценка занижена/нулевая;
        //   • ПОТОЛОК 75% прибыли — никогда не уходим в минус, как бы рынок ни перегрелся.
        // eth_call-симуляция ниже защищает от реверта → высокий бид безопасен.
        //
        // Флор/потолок зависят от ТИПА арба (2026-07-05):
        //   Direct   30%/75% — контестные мажоры, там аукцион и надо бидовать агрессивно;
        //   Triangle 15%/60% — менее контестные, агрессивный бид = переплата, а главное —
        //   ДОРОГИЕ ФЕЙЛЫ: при флоре 30% неудачный триангл сжигал $7-12 (3-4 попытки на $30
        //   бюджета). При 15% фейл ~$2-3 → 8-12 попыток → втрое больше шансов на успех.
        const BID_MARKET_BUMP_PCT: u128 = 125;  // бьём p90 рынка на +25%
        const MAX_PRIORITY_FEE: u128 = 50_000_000_000; // 50 gwei — жёсткий потолок против абсурда
        const MIN_PRIORITY_FEE: u128 =      1_000_000; // 0.001 gwei

        let (bid_floor_fraction, bid_ceil_fraction): (f64, f64) = match &arb.route {
            ArbRoute::Direct { .. }   => (0.30, 0.75),
            ArbRoute::Triangle { .. } => (0.15, 0.60),
        };
        let actual_gas_est: u64 = match &arb.route {
            ArbRoute::Direct { .. }   => 200_000, // реальное потребление по данным FlashArb
            ArbRoute::Triangle { .. } => 280_000,
        };
        let scaled_profit_usd = arb.estimated_profit_usd * loan_scale;
        let eth_price         = arb.eth_price_usd.max(1.0);

        // Прибыль в wei-за-газ при заданной доле (USD → wei → на единицу газа).
        let frac_to_wei_per_gas = |frac: f64| -> u128 {
            ((scaled_profit_usd * frac / eth_price * 1e18) / actual_gas_est as f64) as u128
        };
        let floor_bid = frac_to_wei_per_gas(bid_floor_fraction); // не underbid
        let ceil_bid  = frac_to_wei_per_gas(bid_ceil_fraction);  // не в минус
        // Рыночный бид: p90 недавних блоков + наценка. 0 (нет данных) → упадём на floor.
        let market_bid = competitive_priority_wei.saturating_mul(BID_MARKET_BUMP_PCT) / 100;

        // Итог: следуем рынку, но не ниже пола и не выше потолка прибыльности.
        let priority_fee: u128 = market_bid
            .max(floor_bid)        // не underbid
            .min(ceil_bid)         // не в минус
            .max(MIN_PRIORITY_FEE) // жёсткий минимум
            .min(MAX_PRIORITY_FEE); // жёсткий максимум

        let max_fee: u128 = base_fee * 2 + priority_fee;

        // ── Profit-floor: не отправляем, если прибыль не покрывает РЕАЛЬНЫЙ газ + буфер ──
        // Считаем по actual_gas_est (фактическое потребление ~200k), а не по gas_limit (360k):
        // на Base EIP-1559 платим за ПОТРАЧЕННЫЙ газ, а не за лимит. Старый расчёт по лимиту
        // был завышен в 1.8× и резал прибыльные арбы. Возвращаем PRICES_MOVED → пара в кулдаун.
        const PROFIT_BUFFER_USD: f64 = 1.0;
        let gas_cost_usd = actual_gas_est as f64 * max_fee as f64 / 1e18 * eth_price;
        if scaled_profit_usd < gas_cost_usd + PROFIT_BUFFER_USD {
            warn!(
                profit = format!("${:.2}", scaled_profit_usd),
                gas    = format!("${:.2}", gas_cost_usd),
                "⚡ Прибыль ниже газа+буфер — отменяем (без отправки)"
            );
            return Err(anyhow!("PRICES_MOVED: profit ${:.2} below gas ${:.2}+buffer",
                scaled_profit_usd, gas_cost_usd));
        }

        // ── Pre-flight balance check (кэшированный) ───────────────────
        // Читаем баланс из КЭША (TTL 20с) — убираем round-trip из горячего пути.
        // Если денег нет — сразу понятная ошибка (без неё нода сама отвергнет, но пусто
        // тратит RPC). При недоступности баланса (None) — не блокируем, пусть попробует.
        if let Some(balance) = self.cached_eoa_balance().await {
            let gas_needed = U256::from(gas_limit) * U256::from(max_fee);
            if balance < gas_needed {
                return Err(anyhow!(
                    "insufficient funds for gas: have {} want {} ({}k gas × {:.3}gwei)",
                    balance,
                    gas_needed,
                    gas_limit / 1000,
                    max_fee as f64 / 1e9,
                ));
            }
        }

        // ── loan_raw и min_profit ─────────────────────────────────────
        // Заём ужимается на loan_scale (≤1.0), если свежий спред меньше detected.
        let loan_raw = U256::from((arb.optimal_loan_eth * loan_scale * asset_scale) as u128);

        // minProfit = стоимость газа в единицах flash_loan_asset.
        // Намного мягче старого порога 50% — исполняем арб даже при небольшом движении цены.
        // Контракт всё равно проверяет balanceAfter >= totalDebt → от убытков защита есть.
        let min_profit = {
            let gas_cost_eth = gas_limit as f64 * max_fee as f64 / 1e18;
            let gas_cost_asset = if arb.asset_price_usd > 0.0 && arb.eth_price_usd > 0.0 {
                (gas_cost_eth * arb.eth_price_usd / arb.asset_price_usd * asset_scale) as u128
            } else { 1u128 };
            U256::from(gas_cost_asset.max(1))
        };

        // ── Кодируем swap-шаги ──────────────────────────────────────
        let mut params = Vec::new();
        match &arb.route {
            ArbRoute::Direct { pool_buy, pool_sell } => {
                // pool_buy = CHEAP (низкая цена), pool_sell = EXPENSIVE (высокая цена).
                // FIX BUG-2: прибыльный цикл фиксирован ценой, а не flash-активом:
                //   token0→token1 на EXPENSIVE (pool_sell), token1→token0 на CHEAP (pool_buy).
                // Flash-актив задаёт лишь порядок шагов (с какого токена стартуем).
                // ДОЛЖНО совпадать с симуляцией прибыли в detector::find_direct_arb.
                let (s1_pool, s1_in, s1_out, s1_fee,
                     s2_pool, s2_in, s2_out, s2_fee) = if arb.flash_loan_is_token0 {
                    // заём token0: token0→token1 на EXPENSIVE, затем token1→token0 на CHEAP
                    (pool_sell.pool_address, pool_sell.token0, pool_sell.token1, pool_sell.fee_tier,
                     pool_buy.pool_address,  pool_buy.token1,  pool_buy.token0,  pool_buy.fee_tier)
                } else {
                    // заём token1: token1→token0 на CHEAP, затем token0→token1 на EXPENSIVE
                    (pool_buy.pool_address,  pool_buy.token1,  pool_buy.token0,  pool_buy.fee_tier,
                     pool_sell.pool_address, pool_sell.token0, pool_sell.token1, pool_sell.fee_tier)
                };
                params.extend_from_slice(&encode_swap_step(
                    s1_pool, s1_in, s1_out, (s1_fee * 1_000_000.0) as u32,
                ));
                params.extend_from_slice(&encode_swap_step(
                    s2_pool, s2_in, s2_out, (s2_fee * 1_000_000.0) as u32,
                ));
            }
            ArbRoute::Triangle { pool1, pool2, pool3, token_a, token_b, token_c } => {
                params.extend_from_slice(&encode_swap_step(
                    pool1.pool_address, *token_a, *token_b,
                    (pool1.fee_tier * 1_000_000.0) as u32,
                ));
                params.extend_from_slice(&encode_swap_step(
                    pool2.pool_address, *token_b, *token_c,
                    (pool2.fee_tier * 1_000_000.0) as u32,
                ));
                params.extend_from_slice(&encode_swap_step(
                    pool3.pool_address, *token_c, *token_a,
                    (pool3.fee_tier * 1_000_000.0) as u32,
                ));
            }
        }

        // ── Роутинг источника + ПОДБОР РАЗМЕРА через eth_call (ground truth) ──────────
        // Детектор систематически ПЕРЕОЦЕНИВАЕТ выход на концентрированных пулах (simulate_swap
        // с константной L) → полноразмерный триангл ревертит «Insufficient for repay». Но
        // МЕНЬШИЙ заём может быть реально прибыльным (меньше slippage). eth_call газа не стоит,
        // а контракт гейтит profit >= minProfit(=газ) → любой ПРОШЕДШИЙ размер гарантированно
        // прибылен сверх газа. Пробуем убывающие размеры и берём НАИБОЛЬШИЙ проходящий.
        // Превращает «фантом → пропуск» в «нашли исполнимый размер → отправка».
        let preferred = self.decide_flash_source(flash_asset, loan_raw).await;
        let base_loan_u128 = loan_raw.to::<u128>();

        // calldata строим под конкретный (source, размер займа). Свопы (params) неизменны —
        // контракт прогоняет любой amount через ту же цепочку пулов.
        let build_calldata = |source: u8, loan: U256| executeArbitrageCall {
            source,
            token:     flash_asset,
            amount:    loan,
            params:    Bytes::from(params.clone()),
            minProfit: min_profit,
        }.abi_encode();

        // От 100% размера детектора вниз. Наибольший проходящий eth_call — исполняем.
        const SIZE_SCALES: &[f64] = &[1.0, 0.5, 0.25, 0.12, 0.05];

        // Кандидаты (scale↓, loan, source, calldata). Balancer(0%) идёт ПЕРВЫМ на каждом
        // размере → при равном размере предпочитается бесплатный источник.
        let mut candidates: Vec<(f64, U256, u8, Vec<u8>)> = Vec::new();
        for &scale in SIZE_SCALES {
            let probe_loan = U256::from((base_loan_u128 as f64 * scale) as u128);
            if probe_loan.is_zero() { continue; }
            let srcs: &[u8] = if preferred == SRC_BALANCER { &[SRC_BALANCER, SRC_AAVE] } else { &[SRC_AAVE] };
            for &src in srcs {
                candidates.push((scale, probe_loan, src, build_calldata(src, probe_loan)));
            }
        }

        // ВСЕ eth_call ПАРАЛЛЕЛЬНО (1 RTT вместо N последовательных): латентность пробы НЕ
        // растёт с числом размеров — happy-path (полный размер проходит) стоит те же ~1 RTT,
        // что и раньше. join_all сохраняет порядок → sim_results[i] ↔ candidates[i].
        let sim_results = join_all(
            candidates.iter().map(|(_, _, _, cd)| self.sim_eth_call(cd))
        ).await;

        let mut chosen_source = preferred;
        let mut chosen_loan   = loan_raw;
        let mut calldata: Vec<u8> = Vec::new();
        let mut found = false;
        let mut last_err = String::from("no sim");

        // Кандидаты уже по убыванию размера → первый прошедший = наибольший исполнимый.
        for (i, res) in sim_results.into_iter().enumerate() {
            match res {
                Ok(_) => {
                    let (scale, loan, src, cd) = &candidates[i];
                    chosen_source = *src;
                    chosen_loan   = *loan;
                    calldata      = cd.clone();
                    found         = true;
                    if *scale < 1.0 {
                        info!(
                            size = format!("{:.0}%", scale * 100.0),
                            src  = if *src == SRC_BALANCER { "Balancer" } else { "Aave" },
                            "🔍 Триангл ИСПОЛНИМ на уменьшенном размере (детектор переоценил полный)"
                        );
                    }
                    break;
                }
                Err(e) => { last_err = e; }
            }
        }

        if !found {
            warn!(error = %last_err, "🧪 eth_call sim ревертнул на ВСЕХ размерах (100%→5%) — истинный фантом, пропускаем (газ НЕ потрачен)");
            return Err(anyhow!("PRICES_MOVED: eth_call sim revert at all sizes: {}", last_err));
        }
        let src_name = if chosen_source == SRC_BALANCER { "Balancer(0%)" } else { "Aave(0.05%)" };
        let chosen_loan_eth = chosen_loan.to::<u128>() as f64 / asset_scale;

        // Nonce читаем БЕЗ инкремента (peek). Инкрементим ТОЛЬКО после успешного броадкаста
        // (FIX nonce-gap): если отправка провалится до броадкаста, nonce не «сгорит» и
        // следующие tx не зависнут в очереди. Исполнение последовательно (один executor).
        let nonce = self.nonce_manager.peek();

        info!(
            nonce          = nonce,
            loan_eth       = format!("{:.4}", chosen_loan_eth),
            loan_detector  = format!("{:.4}", arb.optimal_loan_eth),
            profit_usd_est = format!("${:.2}", arb.estimated_profit_usd),
            gas_limit,
            max_fee_gwei   = format!("{:.6}", max_fee as f64 / 1e9),
            priority_gwei  = format!("{:.4}", priority_fee as f64 / 1e9),
            market_p90_gwei = format!("{:.4}", competitive_priority_wei as f64 / 1e9),
            flash_source   = src_name,
            "📝 Подписываем и отправляем"
        );

        // ── Подписываем транзакцию (один раз) ──────────────────────
        let tx_request = TransactionRequest::default()
            .with_chain_id(self.chain_id)
            .with_nonce(nonce)
            .with_to(self.contract_address)
            .with_input(Bytes::from(calldata))
            .with_gas_limit(gas_limit)
            .with_max_fee_per_gas(max_fee)
            .with_max_priority_fee_per_gas(priority_fee);

        let signed_tx: TxEnvelope = tx_request.build(&wallet).await?;
        let raw_bytes  = signed_tx.encoded_2718();
        let raw_hex    = format!("0x{}", hex::encode(&raw_bytes));
        let tx_hash    = *signed_tx.tx_hash();

        // ── Параллельная отправка через все private RPC ─────────────
        let private_rpcs: Vec<(&str, &str)> = [
            self.flashbots_url.as_deref().map(|u| ("Flashbots", u)),
            self.mev_blocker_url.as_deref().map(|u| ("MEV Blocker", u)),
            self.merkle_rpc_url.as_deref().map(|u| ("Merkle", u)),
        ].into_iter().flatten().collect();

        let use_private = !private_rpcs.is_empty();

        let mut any_accepted = false;

        if use_private {
            let results = {
                let futs = private_rpcs.iter().map(|&(name, url)| {
                    let url = url.to_string();
                    let hex = raw_hex.clone();
                    async move {
                        match send_raw_tx_http(&url, &hex).await {
                            Ok(h)  => { info!(tx_hash = %h, rpc = name, "🔒 Private RPC принял"); true  }
                            Err(e) => { warn!(error = %e, rpc = name, "Private RPC отклонил");   false }
                        }
                    }
                });
                join_all(futs).await
            };
            any_accepted = results.into_iter().any(|ok| ok);
        }

        // Если private RPC не настроены/отклонили — шлём НАПРЯМУЮ в ингресс секвенсера Base.
        // Минус сетевой хоп стороннего RPC (≈пара мс): ты → секвенсер, а не ты → Ankr → секвенсер.
        // На Base один секвенсер (Coinbase) включает по priority fee — MEV-protection не нужен.
        // НЕ инкрементим nonce, если broadcast не удался (FIX nonce-gap): tx не ушла → nonce цел.
        if !any_accepted {
            match send_raw_tx_http(BASE_SEQUENCER_URL, &raw_hex).await {
                Ok(h) => {
                    info!(tx_hash = %h, "📡 Отправлено НАПРЯМУЮ в секвенсер Base (1 хоп)");
                }
                Err(e_seq) => {
                    // base.org недоступен/режет — фоллбэк на http_provider (Ankr) ради надёжности.
                    warn!(error = %e_seq, "Прямой сабмит в секвенсер не прошёл — фоллбэк на http RPC");
                    self.http_provider.send_raw_transaction(&raw_bytes).await
                        .map_err(|e| anyhow!("Both sequencer and http send failed: seq=[{}] http=[{}]", e_seq, e))?;
                    info!("📡 Отправлено через http RPC (фоллбэк)");
                }
            }
        }

        // Броадкаст состоялся (private принял ИЛИ HTTP-send без ошибки) → nonce потрачен,
        // фиксируем инкремент. Даже если дальше будет revert/timeout — tx уже в сети с этим
        // nonce, и следующая обязана взять nonce+1.
        self.nonce_manager.increment();
        // Баланс изменился (потрачен газ) → инвалидируем кэш, чтобы следующая попытка
        // читала свежий баланс, а не устаревший «до отправки».
        *self.eoa_balance_cache.lock().unwrap() = None;

        // ── Ожидаем подтверждение через HTTP polling ─────────────────
        // Не используем WS send для ожидания — это утечка в публичный мемпул
        // когда private RPC уже отправил транзакцию приватно.
        info!(tx_hash = %tx_hash, "⏳ Ожидаем подтверждение...");
        let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
        loop {
            sleep(Duration::from_secs(2)).await;
            if tokio::time::Instant::now() > deadline {
                return Err(anyhow!("Timeout 60s waiting for receipt"));
            }
            match self.http_provider.get_transaction_receipt(tx_hash).await {
                Ok(Some(receipt)) => {
                    if !receipt.status() {
                        // Реальная стоимость реверта из receipt (FIX): gas_used × effective_gas_price,
                        // а не оценка gas_limit × (base+1). Прокидываем в текст ошибки → main.rs
                        // зачтёт ТОЧНУЮ потерю в дневной лимит, а не заниженную в ~2× оценку.
                        let eff_price = receipt.effective_gas_price;
                        let revert_cost_usd = receipt.gas_used as f64 * eff_price as f64
                            / 1e18 * arb.eth_price_usd.max(1.0);
                        return Err(anyhow!(
                            "Transaction reverted on-chain|revert_cost_usd={:.4}",
                            revert_cost_usd
                        ));
                    }
                    // Parse real profit from ArbitrageExecuted event
                    let real_profit_usd = {
                        let sig = ArbitrageExecuted::SIGNATURE_HASH;
                        let scale = 10f64.powi(arb.flash_loan_decimals);
                        receipt.inner.logs().iter()
                            .find(|log| log.inner.data.topics().first() == Some(&sig))
                            .and_then(|log| {
                                let data = log.inner.data.data.as_ref();
                                if data.len() >= 64 {
                                    let profit = U256::from_be_slice(&data[32..64]);
                                    Some(profit.to::<u128>() as f64 / scale * arb.asset_price_usd.max(1.0))
                                } else { None }
                            })
                            .unwrap_or(arb.estimated_profit_usd)
                    };
                    info!(
                        tx_hash    = %tx_hash,
                        gas_used   = receipt.gas_used,
                        profit_usd = format!("${:.4}", real_profit_usd),
                        "✅ Подтверждено!"
                    );
                    return Ok((tx_hash.to_string(), real_profit_usd));
                }
                Ok(None) => continue, // ещё не включена
                Err(e)   => { warn!(error = %e, "Receipt poll error"); }
            }
        }
    }
}

/// Отправляет подписанную raw tx через произвольный HTTP RPC (Flashbots, etc.)
async fn send_raw_tx_http(rpc_url: &str, raw_hex: &str) -> Result<TxHash> {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()?;

    let body = serde_json::json!({
        "jsonrpc": "2.0",
        "id":      1,
        "method":  "eth_sendRawTransaction",
        "params":  [raw_hex]
    });

    let resp: serde_json::Value = client
        .post(rpc_url)
        .json(&body)
        .send()
        .await?
        .json()
        .await?;

    if let Some(err) = resp.get("error") {
        return Err(anyhow!("RPC error: {}", err));
    }

    let hash_str = resp["result"]
        .as_str()
        .ok_or_else(|| anyhow!("No result in response: {}", resp))?;

    Ok(hash_str.parse()?)
}

fn encode_swap_step(
    pool: Address, token_in: Address, token_out: Address, fee: u32,
) -> Vec<u8> {
    let mut buf = Vec::with_capacity(63);
    buf.extend_from_slice(pool.as_slice());
    buf.extend_from_slice(token_in.as_slice());
    buf.extend_from_slice(token_out.as_slice());
    buf.extend_from_slice(&fee.to_be_bytes()[1..]);
    buf
}

