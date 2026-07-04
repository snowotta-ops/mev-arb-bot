//! Сайзинг рынка ликвидаций Morpho Blue на Base — РЕАЛЬНЫЕ ДЕНЬГИ в USD.
//!
//! Отвечает на «108 ликвидаций/день на Morpho — это деньги или мелочь?»:
//! по каждому событию Liquidate берёт market id → idToMarketParams (loan-токен) →
//! цена через AaveOracle → погашенный долг в USD. Считает объём, оценку бонуса,
//! распределение по размеру и концентрацию ПО ДЕНЬГАМ (кто из ботов забрал больше $).
//!
//! Read-only, газа/ключа не нужно.
//!
//! Запуск:  cargo run --release --bin morpho_size
//! Env:     RPC_HTTP_URL (обяз.); MORPHO_DAYS (30)

use std::collections::{HashMap, HashSet};
use std::env;
use std::time::Duration;

use alloy::primitives::{Address, B256, U256};
use alloy::sol;
use alloy::sol_types::{SolCall, SolEvent};
use mev_arb_bot::{aave, indexer};
use tracing::{info, warn};
use tracing_subscriber::filter::LevelFilter;
use tracing_subscriber::prelude::*;

const BLOCKS_PER_DAY: u64 = 43_200;
const MORPHO: &str = "0xBBBBBbbBBb9cC5e90e3b3Af64bdAF62C37EEFFCb";

sol! {
    event Liquidate(
        bytes32 indexed id, address indexed caller, address indexed borrower,
        uint256 repaidAssets, uint256 repaidShares, uint256 seizedAssets,
        uint256 badDebtAssets, uint256 badDebtShares
    );
    // Morpho: id → параметры рынка (нужен loanToken для оценки долга в USD).
    function idToMarketParams(bytes32 id) external view returns (
        address loanToken, address collateralToken, address oracle, address irm, uint256 lltv
    );
    function decimals() external view returns (uint8);
}

struct Ev { id: B256, repaid: U256, liq: Address }

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::registry()
        .with(tracing_subscriber::fmt::layer().with_target(false))
        .with(tracing_subscriber::EnvFilter::try_from_default_env()
            .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")))
        .with(LevelFilter::INFO)
        .init();

    dotenvy::dotenv().ok();
    let http = env::var("RPC_HTTP_URL").map_err(|_| anyhow::anyhow!("RPC_HTTP_URL не задан"))?;
    let days: u64 = env::var("MORPHO_DAYS").ok().and_then(|s| s.parse().ok()).unwrap_or(30);

    info!("💰 Сайзинг Morpho Blue (Base) — окно {} дней", days);

    // AaveOracle для цен loan-токенов (USDC/WETH/cbBTC/… — все они резервы Aave).
    let addrs = aave::resolve_addresses(&http).await?;
    let client = reqwest::Client::builder().timeout(Duration::from_secs(30)).build()?;
    let morpho: Address = MORPHO.parse()?;

    // ── 1. Скан событий Liquidate → (id, repaidAssets, liquidator) ──
    let head  = indexer::chain_head(&http).await?;
    let start = head.saturating_sub(days * BLOCKS_PER_DAY);
    let topic0 = format!("0x{}", hex::encode(Liquidate::SIGNATURE_HASH));

    let mut events: Vec<Ev> = Vec::new();
    let mut ids: HashSet<B256> = HashSet::new();
    let mut chunk: u64 = 5_000;
    let mut to = head;
    loop {
        if to < start { break; }
        let from = to.saturating_sub(chunk - 1).max(start);
        match indexer::fetch_logs_range(&http, Some(MORPHO), &topic0, from, to).await {
            Ok(logs) => {
                for log in &logs {
                    let topics = match log.get("topics").and_then(|t| t.as_array()) { Some(t) => t, None => continue };
                    let id  = topics.get(1).and_then(|v| v.as_str()).and_then(|s| s.parse::<B256>().ok());
                    let liq = topics.get(2).and_then(|v| v.as_str()).and_then(topic_addr);
                    let repaid = log.get("data").and_then(|d| d.as_str()).and_then(word0_u256);
                    if let (Some(id), Some(liq), Some(repaid)) = (id, liq, repaid) {
                        ids.insert(id);
                        events.push(Ev { id, repaid, liq });
                    }
                }
                info!(from, to, events = events.len(), "🔎 скан Liquidate");
                if from == start { break; }
                to = from - 1; chunk = 5_000;
            }
            Err(e) => {
                if chunk > 500 { chunk = (chunk / 2).max(500); continue; }
                warn!(from, to, "getLogs пропущен: {}", e);
                if from == start { break; }
                to = from - 1;
            }
        }
    }
    if events.is_empty() { info!("Событий не найдено"); return Ok(()); }

    // ── 2. id → loanToken (idToMarketParams, батчами) ──
    let id_vec: Vec<B256> = ids.into_iter().collect();
    let mut id_loan: HashMap<B256, Address> = HashMap::new();
    for ch in id_vec.chunks(120) {
        let calls: Vec<(Address, Vec<u8>)> = ch.iter()
            .map(|id| (morpho, idToMarketParamsCall { id: *id }.abi_encode())).collect();
        if let Ok(res) = aave::multicall(&client, &http, calls).await {
            for (i, r) in res.iter().enumerate() {
                if let Some(b) = r {
                    if let Ok(d) = idToMarketParamsCall::abi_decode_returns(b, false) {
                        id_loan.insert(ch[i], d.loanToken);
                    }
                }
            }
        }
    }

    // ── 3. decimals + цены loan-токенов ──
    let loans: Vec<Address> = id_loan.values().copied().collect::<HashSet<_>>().into_iter().collect();
    let mut dec: HashMap<Address, i32> = HashMap::new();
    for ch in loans.chunks(120) {
        let calls: Vec<(Address, Vec<u8>)> = ch.iter().map(|t| (*t, decimalsCall {}.abi_encode())).collect();
        if let Ok(res) = aave::multicall(&client, &http, calls).await {
            for (i, r) in res.iter().enumerate() {
                if let Some(b) = r {
                    if let Ok(d) = decimalsCall::abi_decode_returns(b, false) { dec.insert(ch[i], d._0 as i32); }
                }
            }
        }
    }
    let prices = aave::fetch_asset_prices(&http, addrs.oracle, &loans).await.unwrap_or_default();

    // ── 4. Оценка каждого события в USD ──
    let mut total_usd = 0.0;
    let mut priced = 0usize;
    let mut sizes: Vec<f64> = Vec::new();
    let mut by_liq: HashMap<Address, f64> = HashMap::new();
    for ev in &events {
        let loan = match id_loan.get(&ev.id) { Some(l) => *l, None => continue };
        let (d, p) = match (dec.get(&loan), prices.get(&loan)) {
            (Some(d), Some(p)) if !p.is_zero() => (*d, *p),
            _ => continue,
        };
        let usd = u256_f64(ev.repaid) / 10f64.powi(d) * u256_f64(p) / 1e8;
        total_usd += usd; priced += 1;
        sizes.push(usd);
        *by_liq.entry(ev.liq).or_default() += usd;
    }

    sizes.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let ge = |t: f64| sizes.iter().filter(|&&x| x >= t).count();
    let median = if sizes.is_empty() { 0.0 } else { sizes[sizes.len() / 2] };

    info!("═══════════════ ИТОГ: Morpho Blue ({} дней) ═══════════════", days);
    info!("Событий всего / оценено в USD : {} / {}", events.len(), priced);
    info!("Объём погашенного долга        : ${:.0}  (~${:.0}/день)", total_usd, total_usd / days as f64);
    info!("ОЦЕНКА БОНУСА (5–8% от долга)   : ${:.0}–${:.0}  (~${:.0}–${:.0}/день) ← адресный рынок",
          total_usd * 0.05, total_usd * 0.08, total_usd * 0.05 / days as f64, total_usd * 0.08 / days as f64);
    info!("Медиана долга                  : ${:.0}", median);
    info!("─────────── распределение по размеру долга ───────────");
    info!("  ≥ $100    : {}", ge(100.0));
    info!("  ≥ $1 000  : {}", ge(1_000.0));
    info!("  ≥ $10 000 : {}", ge(10_000.0));
    info!("─────────── топ-ликвидаторы ПО ДЕНЬГАМ ($ погашено) ───────────");
    let mut top: Vec<(Address, f64)> = by_liq.into_iter().collect();
    top.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal));
    let top3: f64 = top.iter().take(3).map(|(_, u)| *u).sum();
    for (addr, u) in top.iter().take(10) {
        info!("  {} — ${:.0} ({:.0}%)", addr, u, u / total_usd.max(1.0) * 100.0);
    }
    info!("Доля топ-3 по деньгам          : {:.0}%", top3 / total_usd.max(1.0) * 100.0);

    Ok(())
}

fn topic_addr(t: &str) -> Option<Address> {
    let h = t.trim_start_matches("0x");
    if h.len() != 64 { return None; }
    format!("0x{}", &h[24..]).parse().ok()
}
fn word0_u256(d: &str) -> Option<U256> {
    let b = hex::decode(d.trim_start_matches("0x")).ok()?;
    if b.len() < 32 { return None; }
    Some(U256::from_be_slice(&b[0..32]))
}
fn u256_f64(x: U256) -> f64 {
    let max = U256::from(u128::MAX);
    if x > max { f64::MAX } else { x.to::<u128>() as f64 }
}
