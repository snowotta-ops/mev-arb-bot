//! Morpho Blue (Base) — общие примитивы ликвидатора: сканы событий, чтение состояний
//! рынков/позиций, расчёт Health Factor по формуле протокола (_isHealthy).
//!
//! Morpho ≠ Aave: нет getUserAccountData. Позиция = (market id, user). HF считаем сами:
//!   collateralValue = collateral × oracle.price() / 1e36        (в единицах loan-токена)
//!   maxBorrow       = collateralValue × lltv / 1e18
//!   borrowed        = borrowShares × (totalBorrowAssets+1) / (totalBorrowShares+1e6)
//!   HF = maxBorrow / borrowed   (<1 ⇒ ликвидируемо)

use std::collections::{HashMap, HashSet};
use std::time::Duration;

use alloy::primitives::{Address, B256, U256};
use alloy::sol;
use alloy::sol_types::{SolCall, SolEvent};

use crate::aave;
use crate::indexer;

pub const MORPHO: &str = "0xBBBBBbbBBb9cC5e90e3b3Af64bdAF62C37EEFFCb";
const VIRTUAL_SHARES: f64 = 1e6;
const VIRTUAL_ASSETS: f64 = 1.0;

sol! {
    function position(bytes32 id, address user) external view returns (uint256 supplyShares, uint128 borrowShares, uint128 collateral);
    function market(bytes32 id) external view returns (uint128 totalSupplyAssets, uint128 totalSupplyShares, uint128 totalBorrowAssets, uint128 totalBorrowShares, uint128 lastUpdate, uint128 fee);
    function idToMarketParams(bytes32 id) external view returns (address loanToken, address collateralToken, address oracle, address irm, uint256 lltv);
    function price() external view returns (uint256);
    function decimals() external view returns (uint8);
    event Borrow(bytes32 indexed id, address caller, address indexed onBehalf, address indexed receiver, uint256 assets, uint256 shares);
    event Liquidate(bytes32 indexed id, address indexed caller, address indexed borrower, uint256 repaidAssets, uint256 repaidShares, uint256 seizedAssets, uint256 badDebtAssets, uint256 badDebtShares);
}

/// Статические параметры рынка (не меняются во времени).
#[derive(Clone)]
pub struct MarketParams { pub loan: Address, pub oracle: Address, pub lltv: f64, pub loan_dec: i32, pub loan_usd: f64 }
/// Динамика рынка (проценты + оракул) — обновляем.
#[derive(Clone, Default)]
pub struct MarketDyn { pub tba: f64, pub tbs: f64, pub price: f64 }

/// Ликвидация (событие Liquidate): рынок, заёмщик, погашено (loan-raw).
pub struct Liq { pub id: B256, pub borrower: Address, pub repaid: U256 }

/// HF позиции по формуле Morpho.
pub fn compute_hf(borrow_shares: f64, collateral: f64, p: &MarketParams, d: &MarketDyn) -> f64 {
    if borrow_shares <= 0.0 { return f64::INFINITY; }
    if d.tbs <= 0.0 || d.price <= 0.0 { return f64::INFINITY; }
    let borrowed = borrow_shares * (d.tba + VIRTUAL_ASSETS) / (d.tbs + VIRTUAL_SHARES);
    if borrowed <= 0.0 { return f64::INFINITY; }
    let coll_val = collateral * d.price / 1e36;
    let max_borrow = coll_val * (p.lltv / 1e18);
    max_borrow / borrowed
}

/// borrowed в единицах loan-токена (сырых).
pub fn borrowed_raw(borrow_shares: f64, d: &MarketDyn) -> f64 {
    if d.tbs <= 0.0 { return 0.0; }
    borrow_shares * (d.tba + VIRTUAL_ASSETS) / (d.tbs + VIRTUAL_SHARES)
}

fn client() -> reqwest::Client {
    reqwest::Client::builder().timeout(Duration::from_secs(30)).build().unwrap_or_default()
}

/// (market id, borrower) из событий Borrow за [from,to] (адаптивный чанк).
pub async fn scan_borrowers(http: &str, from: u64, to: u64) -> Vec<(B256, Address)> {
    let topic0 = format!("0x{}", hex::encode(Borrow::SIGNATURE_HASH));
    let mut out = Vec::new();
    let (mut chunk, mut cur) = (5_000u64, to);
    while cur >= from {
        let f = cur.saturating_sub(chunk - 1).max(from);
        match indexer::fetch_logs_range(http, Some(MORPHO), &topic0, f, cur).await {
            Ok(logs) => {
                for log in &logs {
                    if let Some(t) = log.get("topics").and_then(|t| t.as_array()) {
                        let id = t.get(1).and_then(|v| v.as_str()).and_then(|s| s.parse::<B256>().ok());
                        let u  = t.get(2).and_then(|v| v.as_str()).and_then(topic_addr);
                        if let (Some(id), Some(u)) = (id, u) { out.push((id, u)); }
                    }
                }
                if f == from { break; } cur = f - 1; chunk = 5_000;
            }
            Err(_) => { if chunk > 500 { chunk = (chunk / 2).max(500); continue; } if f == from { break; } cur = f - 1; }
        }
    }
    out
}

/// Ликвидации (Liquidate) за [from,to]: id=topic1, borrower=topic3, repaidAssets=data[0].
pub async fn scan_liquidations(http: &str, from: u64, to: u64) -> anyhow::Result<Vec<Liq>> {
    if from > to { return Ok(vec![]); }
    let topic0 = format!("0x{}", hex::encode(Liquidate::SIGNATURE_HASH));
    let logs = indexer::fetch_logs_range(http, Some(MORPHO), &topic0, from, to).await?;
    let mut out = Vec::new();
    for log in &logs {
        let t = match log.get("topics").and_then(|t| t.as_array()) { Some(t) => t, None => continue };
        let id  = t.get(1).and_then(|v| v.as_str()).and_then(|s| s.parse::<B256>().ok());
        let brw = t.get(3).and_then(|v| v.as_str()).and_then(topic_addr);
        let rep = log.get("data").and_then(|d| d.as_str()).and_then(word0_u256);
        if let (Some(id), Some(borrower), Some(repaid)) = (id, brw, rep) {
            out.push(Liq { id, borrower, repaid });
        }
    }
    Ok(out)
}

/// Статические параметры рынков (idToMarketParams) + decimals/USD-цена loan-токенов.
pub async fn fetch_market_params(
    http: &str, aave_oracle: Address, ids: &[B256],
) -> HashMap<B256, MarketParams> {
    let c = client();
    let morpho: Address = match MORPHO.parse() { Ok(a) => a, Err(_) => return HashMap::new() };
    // 1. idToMarketParams
    let mut raw: HashMap<B256, (Address, Address, f64)> = HashMap::new(); // loan, oracle, lltv
    for ch in ids.chunks(100) {
        let calls: Vec<(Address, Vec<u8>)> = ch.iter().map(|id| (morpho, idToMarketParamsCall { id: *id }.abi_encode())).collect();
        if let Ok(res) = aave::multicall(&c, http, calls).await {
            for (i, r) in res.iter().enumerate() {
                if let Some(b) = r {
                    if let Ok(d) = idToMarketParamsCall::abi_decode_returns(b, false) {
                        raw.insert(ch[i], (d.loanToken, d.oracle, u256_f64(d.lltv)));
                    }
                }
            }
        }
    }
    // 2. decimals + USD цены loan-токенов
    let loans: Vec<Address> = raw.values().map(|(l, _, _)| *l).collect::<HashSet<_>>().into_iter().collect();
    let mut dec: HashMap<Address, i32> = HashMap::new();
    for ch in loans.chunks(120) {
        let calls: Vec<(Address, Vec<u8>)> = ch.iter().map(|t| (*t, decimalsCall {}.abi_encode())).collect();
        if let Ok(res) = aave::multicall(&c, http, calls).await {
            for (i, r) in res.iter().enumerate() {
                if let Some(b) = r { if let Ok(d) = decimalsCall::abi_decode_returns(b, false) { dec.insert(ch[i], d._0 as i32); } }
            }
        }
    }
    let prices = aave::fetch_asset_prices(http, aave_oracle, &loans).await.unwrap_or_default();
    // 3. собрать
    let mut out = HashMap::new();
    for (id, (loan, oracle, lltv)) in raw {
        let loan_dec = *dec.get(&loan).unwrap_or(&18);
        let loan_usd = prices.get(&loan).map(|p| u256_f64(*p) / 1e8).unwrap_or(0.0);
        out.insert(id, MarketParams { loan, oracle, lltv, loan_dec, loan_usd });
    }
    out
}

/// Динамика рынков (market() + oracle.price()) для заданных id.
pub async fn fetch_market_dyn(
    http: &str, params: &HashMap<B256, MarketParams>, ids: &[B256],
) -> HashMap<B256, MarketDyn> {
    let c = client();
    let morpho: Address = match MORPHO.parse() { Ok(a) => a, Err(_) => return HashMap::new() };
    // market(id) → tba, tbs
    let mut mk: HashMap<B256, (f64, f64)> = HashMap::new();
    for ch in ids.chunks(120) {
        let calls: Vec<(Address, Vec<u8>)> = ch.iter().map(|id| (morpho, marketCall { id: *id }.abi_encode())).collect();
        if let Ok(res) = aave::multicall(&c, http, calls).await {
            for (i, r) in res.iter().enumerate() {
                if let Some(b) = r {
                    if let Ok(d) = marketCall::abi_decode_returns(b, false) {
                        mk.insert(ch[i], (d.totalBorrowAssets as f64, d.totalBorrowShares as f64));
                    }
                }
            }
        }
    }
    // price(oracle) для уникальных оракулов
    let oracles: Vec<Address> = ids.iter().filter_map(|id| params.get(id).map(|p| p.oracle)).collect::<HashSet<_>>().into_iter().collect();
    let mut px: HashMap<Address, f64> = HashMap::new();
    for ch in oracles.chunks(120) {
        let calls: Vec<(Address, Vec<u8>)> = ch.iter().map(|o| (*o, priceCall {}.abi_encode())).collect();
        if let Ok(res) = aave::multicall(&c, http, calls).await {
            for (i, r) in res.iter().enumerate() {
                if let Some(b) = r { if let Ok(d) = priceCall::abi_decode_returns(b, false) { px.insert(ch[i], u256_f64(d._0)); } }
            }
        }
    }
    let mut out = HashMap::new();
    for id in ids {
        if let (Some((tba, tbs)), Some(p)) = (mk.get(id), params.get(id)) {
            out.insert(*id, MarketDyn { tba: *tba, tbs: *tbs, price: *px.get(&p.oracle).unwrap_or(&0.0) });
        }
    }
    out
}

/// position(id,user) батчами → (id, user, borrow_shares, collateral) для пар с данными.
pub async fn fetch_positions(http: &str, pairs: &[(B256, Address)]) -> Vec<(B256, Address, f64, f64)> {
    let c = client();
    let morpho: Address = match MORPHO.parse() { Ok(a) => a, Err(_) => return vec![] };
    let mut out = Vec::new();
    for ch in pairs.chunks(100) {
        let calls: Vec<(Address, Vec<u8>)> = ch.iter().map(|(id, u)| (morpho, positionCall { id: *id, user: *u }.abi_encode())).collect();
        let res = match aave::multicall(&c, http, calls).await { Ok(r) => r, Err(_) => continue };
        for (i, r) in res.iter().enumerate() {
            if let Some(b) = r {
                if let Ok(d) = positionCall::abi_decode_returns(b, false) {
                    out.push((ch[i].0, ch[i].1, d.borrowShares as f64, d.collateral as f64));
                }
            }
        }
    }
    out
}

pub fn topic_addr(t: &str) -> Option<Address> {
    let h = t.trim_start_matches("0x");
    if h.len() != 64 { return None; }
    format!("0x{}", &h[24..]).parse().ok()
}
fn word0_u256(d: &str) -> Option<U256> {
    let b = hex::decode(d.trim_start_matches("0x")).ok()?;
    if b.len() < 32 { return None; }
    Some(U256::from_be_slice(&b[0..32]))
}
pub fn u256_f64(x: U256) -> f64 {
    let m = U256::from(u128::MAX);
    if x > m { f64::MAX } else { x.to::<u128>() as f64 }
}
