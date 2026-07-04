//! Morpho-ликвидатор, СТАДИЯ 1 (read-only): индекс позиций по рынкам + расчёт Health Factor.
//!
//! Morpho ≠ Aave: нет единого getUserAccountData. HF считаем сами по формуле протокола
//! (_isHealthy): для позиции (market id, user)
//!    collateralValue = collateral × oracle.price() / 1e36           (в единицах loan-токена)
//!    maxBorrow       = collateralValue × lltv / 1e18
//!    borrowed        = borrowShares → assets (по market totals + virtual shares)
//!    HF = maxBorrow / borrowed          (<1 ⇒ ликвидируемо)
//!
//! Индексируем (market id, borrower) из событий Borrow за окно; батчами тянем
//! position/market/idToMarketParams/oracle.price(); считаем HF; печатаем зону риска.
//! Read-only, газа/ключа не нужно. Цель — доказать, что здоровье Morpho считаем верно.
//!
//! Запуск: cargo run --release --bin morpho_scan
//! Env:    RPC_HTTP_URL (обяз.); MORPHO_SCAN_DAYS (7); MORPHO_RISK_BAND (1.15)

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
// Morpho SharesMathLib: виртуальные активы/доли для конвертации shares↔assets.
const VIRTUAL_SHARES: f64 = 1e6;
const VIRTUAL_ASSETS: f64 = 1.0;

sol! {
    function position(bytes32 id, address user) external view returns (uint256 supplyShares, uint128 borrowShares, uint128 collateral);
    function market(bytes32 id) external view returns (uint128 totalSupplyAssets, uint128 totalSupplyShares, uint128 totalBorrowAssets, uint128 totalBorrowShares, uint128 lastUpdate, uint128 fee);
    function idToMarketParams(bytes32 id) external view returns (address loanToken, address collateralToken, address oracle, address irm, uint256 lltv);
    function price() external view returns (uint256);
    function decimals() external view returns (uint8);
    // Borrow: id=topic1, onBehalf(=заёмщик)=topic2, receiver=topic3.
    event Borrow(bytes32 indexed id, address caller, address indexed onBehalf, address indexed receiver, uint256 assets, uint256 shares);
}

struct Mkt { loan: Address, oracle: Address, lltv: f64, tba: f64, tbs: f64, price: f64 }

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
    let days: u64 = env::var("MORPHO_SCAN_DAYS").ok().and_then(|s| s.parse().ok()).unwrap_or(7);
    let risk_band: f64 = env::var("MORPHO_RISK_BAND").ok().and_then(|s| s.parse().ok()).unwrap_or(1.15);

    info!("🏗️ Morpho Стадия 1 (read-only HF) — окно индекса {} дней", days);

    let addrs = aave::resolve_addresses(&http).await?; // AaveOracle для цен loan-токенов
    let client = reqwest::Client::builder().timeout(Duration::from_secs(30)).build()?;
    let morpho: Address = MORPHO.parse()?;

    // ── 1. Индекс (market id, borrower) из событий Borrow ──
    let head  = indexer::chain_head(&http).await?;
    let start = head.saturating_sub(days * BLOCKS_PER_DAY);
    let topic0 = format!("0x{}", hex::encode(Borrow::SIGNATURE_HASH));
    let mut pairs: HashSet<(B256, Address)> = HashSet::new();
    let mut chunk: u64 = 5_000; let mut to = head;
    loop {
        if to < start { break; }
        let from = to.saturating_sub(chunk - 1).max(start);
        match indexer::fetch_logs_range(&http, Some(MORPHO), &topic0, from, to).await {
            Ok(logs) => {
                for log in &logs {
                    let t = match log.get("topics").and_then(|t| t.as_array()) { Some(t) => t, None => continue };
                    let id  = t.get(1).and_then(|v| v.as_str()).and_then(|s| s.parse::<B256>().ok());
                    let usr = t.get(2).and_then(|v| v.as_str()).and_then(topic_addr);
                    if let (Some(id), Some(u)) = (id, usr) { pairs.insert((id, u)); }
                }
                info!(from, to, pairs = pairs.len(), "🔎 скан Borrow");
                if from == start { break; }
                to = from - 1; chunk = 5_000;
            }
            Err(e) => { if chunk > 500 { chunk = (chunk/2).max(500); continue; }
                        warn!(from, to, "getLogs: {}", e); if from == start { break; } to = from - 1; }
        }
    }
    if pairs.is_empty() { info!("Заёмщиков не найдено"); return Ok(()); }
    let pairs: Vec<(B256, Address)> = pairs.into_iter().collect();
    let market_ids: Vec<B256> = pairs.iter().map(|(id, _)| *id).collect::<HashSet<_>>().into_iter().collect();
    info!(pairs = pairs.len(), markets = market_ids.len(), "📚 индекс собран");

    // ── 2. Параметры рынков: idToMarketParams + market + oracle.price() ──
    let mut mkts: HashMap<B256, Mkt> = HashMap::new();
    for ch in market_ids.chunks(100) {
        let p_calls: Vec<(Address, Vec<u8>)> = ch.iter().map(|id| (morpho, idToMarketParamsCall { id: *id }.abi_encode())).collect();
        let m_calls: Vec<(Address, Vec<u8>)> = ch.iter().map(|id| (morpho, marketCall { id: *id }.abi_encode())).collect();
        let (pr, mr) = (aave::multicall(&client, &http, p_calls).await, aave::multicall(&client, &http, m_calls).await);
        if let (Ok(pr), Ok(mr)) = (pr, mr) {
            for (i, id) in ch.iter().enumerate() {
                let params = pr.get(i).and_then(|o| o.as_ref()).and_then(|b| idToMarketParamsCall::abi_decode_returns(b, false).ok());
                let mstate = mr.get(i).and_then(|o| o.as_ref()).and_then(|b| marketCall::abi_decode_returns(b, false).ok());
                if let (Some(p), Some(m)) = (params, mstate) {
                    mkts.insert(*id, Mkt {
                        loan: p.loanToken, oracle: p.oracle, lltv: u256_f64(p.lltv),
                        tba: m.totalBorrowAssets as f64, tbs: m.totalBorrowShares as f64, price: 0.0,
                    });
                }
            }
        }
    }
    // Цены оракулов рынков (price(), scale 1e36).
    let oracles: Vec<Address> = mkts.values().map(|m| m.oracle).collect::<HashSet<_>>().into_iter().collect();
    let mut oracle_px: HashMap<Address, f64> = HashMap::new();
    for ch in oracles.chunks(100) {
        let calls: Vec<(Address, Vec<u8>)> = ch.iter().map(|o| (*o, priceCall {}.abi_encode())).collect();
        if let Ok(res) = aave::multicall(&client, &http, calls).await {
            for (i, r) in res.iter().enumerate() {
                if let Some(b) = r { if let Ok(d) = priceCall::abi_decode_returns(b, false) { oracle_px.insert(ch[i], u256_f64(d._0)); } }
            }
        }
    }
    for m in mkts.values_mut() { m.price = *oracle_px.get(&m.oracle).unwrap_or(&0.0); }

    // ── 3. Цены+decimals loan-токенов (для USD) через AaveOracle ──
    let loans: Vec<Address> = mkts.values().map(|m| m.loan).collect::<HashSet<_>>().into_iter().collect();
    let mut ldec: HashMap<Address, i32> = HashMap::new();
    for ch in loans.chunks(120) {
        let calls: Vec<(Address, Vec<u8>)> = ch.iter().map(|t| (*t, decimalsCall {}.abi_encode())).collect();
        if let Ok(res) = aave::multicall(&client, &http, calls).await {
            for (i, r) in res.iter().enumerate() {
                if let Some(b) = r { if let Ok(d) = decimalsCall::abi_decode_returns(b, false) { ldec.insert(ch[i], d._0 as i32); } }
            }
        }
    }
    let lprice = aave::fetch_asset_prices(&http, addrs.oracle, &loans).await.unwrap_or_default();

    // ── 4. Позиции + расчёт HF ──
    struct Row { hf: f64, debt_usd: f64, coll_usd: f64, user: Address, loan: Address }
    let mut rows: Vec<Row> = Vec::new();
    for ch in pairs.chunks(100) {
        let calls: Vec<(Address, Vec<u8>)> = ch.iter().map(|(id, u)| (morpho, positionCall { id: *id, user: *u }.abi_encode())).collect();
        let res = match aave::multicall(&client, &http, calls).await { Ok(r) => r, Err(_) => continue };
        for (i, (id, user)) in ch.iter().enumerate() {
            let p = match res.get(i).and_then(|o| o.as_ref()).and_then(|b| positionCall::abi_decode_returns(b, false).ok()) { Some(p) => p, None => continue };
            let borrow_shares = p.borrowShares as f64;
            let collateral    = p.collateral as f64;
            if borrow_shares <= 0.0 { continue; } // нет долга
            let m = match mkts.get(id) { Some(m) => m, None => continue };
            if m.tbs <= 0.0 || m.price <= 0.0 { continue; }

            let borrowed = borrow_shares * (m.tba + VIRTUAL_ASSETS) / (m.tbs + VIRTUAL_SHARES); // loan raw units
            let coll_val = collateral * m.price / 1e36;                                          // loan raw units
            let max_borrow = coll_val * (m.lltv / 1e18);
            let hf = if borrowed > 0.0 { max_borrow / borrowed } else { f64::INFINITY };

            // USD через цену loan-токена (borrowed и coll_val оба в единицах loan-токена).
            let (usd_debt, usd_coll) = match (ldec.get(&m.loan), lprice.get(&m.loan)) {
                (Some(d), Some(px)) if !px.is_zero() => {
                    let sc = 10f64.powi(*d);
                    let up = u256_f64(*px) / 1e8;
                    (borrowed / sc * up, coll_val / sc * up)
                }
                _ => (0.0, 0.0),
            };
            rows.push(Row { hf, debt_usd: usd_debt, coll_usd: usd_coll, user: *user, loan: m.loan });
        }
    }

    rows.sort_by(|a, b| a.hf.partial_cmp(&b.hf).unwrap_or(std::cmp::Ordering::Equal));
    let with_debt = rows.len();
    let liq = rows.iter().filter(|r| r.hf < 1.0).count();

    info!("──────────── ЗОНА РИСКА Morpho (HF < {:.2}) ────────────", risk_band);
    info!("   HF     │  Долг($)  │ Залог($) │ loan │ Юзер");
    let mut shown = 0;
    for r in rows.iter().filter(|r| r.hf < risk_band) {
        shown += 1;
        let flag = if r.hf < 1.0 { "🔴 ЛИКВ" } else { "" };
        info!("  {:>7.4} │ {:>9.2} │ {:>8.2} │ {} │ {} {}",
              r.hf, r.debt_usd, r.coll_usd, aave::token_symbol(r.loan), r.user, flag);
    }
    info!("──────────────────────────────────────────────────────────");
    info!(pairs = pairs.len(), with_debt, in_risk_band = shown, liquidatable = liq,
          "✅ Стадия 1 (Morpho HF) — снимок");

    Ok(())
}

fn topic_addr(t: &str) -> Option<Address> {
    let h = t.trim_start_matches("0x");
    if h.len() != 64 { return None; }
    format!("0x{}", &h[24..]).parse().ok()
}
fn u256_f64(x: U256) -> f64 {
    let max = U256::from(u128::MAX);
    if x > max { f64::MAX } else { x.to::<u128>() as f64 }
}
