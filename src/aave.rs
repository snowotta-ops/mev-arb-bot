// Динамический список flash-loanable токенов Aave V3 на Base.
//
//   getReservesList()        → address[]   (selector 0xd1946dbc) — один eth_call
//   getConfiguration(asset)  → uint256 cfg (selector 0xc44b11f7) — ОДИН Multicall3.aggregate3
//
// Раньше getConfiguration слался обычным JSON-RPC батчем (массив вызовов) — на «дёрганом»
// RPC часть вызовов отдавала ошибку, токены молча выпадали, и список плавал (15/14/12).
// Multicall3 делает всё одним атомарным eth_call → детерминированно. Плюс результат всегда
// объединяется с ядром (default_flash_tokens), чтобы WETH/USDC и пр. не пропали даже при сбое.
//
// Битовая раскладка ReserveConfigurationMap (Aave V3, проверено на Base):
//   биты 48-55 decimals | бит 56 active | бит 60 paused | бит 63 flashLoanEnabled
// Флеш-лоан доступен если active && !paused && flashLoanEnabled (НЕ зависит от borrowing).

use alloy::primitives::{Address, Bytes, U256};
use alloy::sol;
use alloy::sol_types::SolCall;
use std::collections::HashMap;
use std::time::Duration;
use tracing::{info, warn};

/// Aave V3 Pool на Base mainnet.
pub const AAVE_POOL: &str = "0xA238Dd80C259a72e81d7e4664a9801593F98d1c5";
const MULTICALL3: &str = "0xcA11bde05977b3631167028862bE2a173976CA11";
const SEL_GET_RESERVES_LIST: &str = "0xd1946dbc";

sol! {
    #[allow(missing_docs)]
    interface IMulticall3 {
        struct Call3 { address target; bool allowFailure; bytes callData; }
        struct AggResult { bool success; bytes returnData; }
        function aggregate3(Call3[] calldata calls) external payable returns (AggResult[] memory returnData);
    }
}

/// Консервативное ядро — 6 базовых токенов (адрес, decimals).
/// Всегда присутствует в итоговом списке, даже при сбое RPC.
pub fn default_flash_tokens() -> Vec<(Address, i32)> {
    [
        ("0x4200000000000000000000000000000000000006", 18), // WETH
        ("0x833589fcd6edb6e08f4c7c32d4f71b54bda02913", 6),  // USDC
        ("0xcbB7C0000aB88B473b1f5aFd9ef808440eed33Bf", 8),  // cbBTC
        ("0x2Ae3F1Ec7F1F5012CFEaB0185bfC7aa3cf0DEC22", 18), // cbETH
        ("0xc1CBa3fCea344f92D9239c08C0568f6F2F0ee452", 18), // wstETH
        ("0xd9aaec86b65d86f6a7b5b1b0c42ffa531710b6ca", 6),  // USDbC
    ]
    .iter()
    .filter_map(|(s, d)| s.parse::<Address>().ok().map(|a| (a, *d)))
    .collect()
}

/// Тянет flash-loanable токены из Aave и объединяет с ядром (ядро не теряется никогда).
pub async fn fetch_flash_tokens(http_rpc: &str) -> Vec<(Address, i32)> {
    let dynamic = match fetch_inner(http_rpc).await {
        Ok(v)  => v,
        Err(e) => { warn!("Aave reserves RPC error: {} — только ядро (6 токенов)", e); Vec::new() }
    };
    let dyn_n = dynamic.len();

    // Объединяем: динамические значения (с авторитетными decimals) + ядро как страховка.
    let mut tokens = dynamic;
    for (addr, dec) in default_flash_tokens() {
        if !tokens.iter().any(|(a, _)| *a == addr) {
            tokens.push((addr, dec));
        }
    }

    info!("🏦 Aave flash-loanable токенов: {} (динамически {} + ядро)", tokens.len(), dyn_n);
    tokens
}

async fn fetch_inner(http_rpc: &str) -> anyhow::Result<Vec<(Address, i32)>> {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(20))
        .build()?;

    // ── 1. getReservesList() → address[] (один eth_call) ──────────────
    let body = serde_json::json!({
        "jsonrpc": "2.0", "id": 1, "method": "eth_call",
        "params": [{ "to": AAVE_POOL, "data": SEL_GET_RESERVES_LIST }, "latest"]
    });
    let resp: serde_json::Value = client.post(http_rpc).json(&body).send().await?.json().await?;
    let hex = resp["result"].as_str()
        .ok_or_else(|| anyhow::anyhow!("getReservesList: нет result"))?;
    let bytes = hex::decode(hex.trim_start_matches("0x"))?;

    // ABI address[]: [0..32] offset, [32..64] length, далее length × 32 байта (адрес в [12..32]).
    if bytes.len() < 64 { return Ok(vec![]); }
    let len = u64::from_be_bytes(bytes[56..64].try_into()?) as usize;
    let mut reserves: Vec<Address> = Vec::with_capacity(len);
    for i in 0..len {
        let start = 64 + i * 32;
        if start + 32 > bytes.len() { break; }
        reserves.push(Address::from_slice(&bytes[start + 12..start + 32]));
    }
    if reserves.is_empty() { return Ok(vec![]); }

    // ── 2. getConfiguration(asset) — ОДИН Multicall3.aggregate3 ───────
    // Все вызовы идут в Pool (target = AAVE_POOL), аргумент-актив в callData.
    let pool: Address = AAVE_POOL.parse()?;
    let calls: Vec<IMulticall3::Call3> = reserves.iter().map(|asset| {
        IMulticall3::Call3 {
            target: pool,
            allowFailure: true,
            callData: get_config_calldata(*asset),
        }
    }).collect();

    let calldata = IMulticall3::aggregate3Call { calls }.abi_encode();
    let data_hex = format!("0x{}", hex::encode(&calldata));
    let body = serde_json::json!({
        "jsonrpc": "2.0", "id": 1, "method": "eth_call",
        "params": [{ "to": MULTICALL3, "data": data_hex }, "latest"]
    });
    let resp: serde_json::Value = client.post(http_rpc).json(&body).send().await?.json().await?;
    if let Some(err) = resp.get("error") {
        return Err(anyhow::anyhow!("getConfiguration multicall error: {}", err));
    }
    let result = resp["result"].as_str()
        .ok_or_else(|| anyhow::anyhow!("getConfiguration multicall: нет result"))?;
    let rbytes  = hex::decode(result.trim_start_matches("0x"))?;
    let results = IMulticall3::aggregate3Call::abi_decode_returns(&rbytes, false)?.returnData;

    let mut out: Vec<(Address, i32)> = Vec::new();
    for (i, item) in results.iter().enumerate() {
        if i >= reserves.len() { break; }
        let rd = item.returnData.as_ref();
        if !item.success || rd.len() < 32 { continue; }
        // Все нужные биты (48-63) лежат в младших 8 байтах 32-байтного слова → [24..32].
        let v = u64::from_be_bytes(rd[24..32].try_into()?);

        let decimals = ((v >> 48) & 0xFF) as i32;
        let active   = (v >> 56) & 1;
        let paused   = (v >> 60) & 1;
        let flash    = (v >> 63) & 1;

        if active == 1 && paused == 0 && flash == 1 && decimals > 0 {
            out.push((reserves[i], decimals));
        }
    }

    Ok(out)
}

/// calldata для getConfiguration(address): selector + 32-байтный аргумент.
fn get_config_calldata(asset: Address) -> Bytes {
    let mut cd = vec![0xc4, 0x4b, 0x11, 0xf7]; // getConfiguration(address)
    cd.extend_from_slice(&[0u8; 12]);          // 12 байт left-pad
    cd.extend_from_slice(asset.as_slice());    // 20 байт адреса
    Bytes::from(cd)
}

// ─────────────────────────────────────────────────────────────────────────
//  ЛИКВИДАЦИОННЫЙ READ-PATH (Aave V3) — READ-ONLY. Health Factor + адреса.
//  Используется ликвидационным ботом (bin/liquidator). Арб-бот это не зовёт.
//  Фаза 1: считаем HF позиций через getUserAccountData (он сам берёт оракул
//  Aave/Chainlink и пороги протокола → авторитетный источник, не спот Uniswap).
// ─────────────────────────────────────────────────────────────────────────

sol! {
    // Pool.getUserAccountData — единственный авторитетный источник HF.
    function getUserAccountData(address user) external view returns (
        uint256 totalCollateralBase,
        uint256 totalDebtBase,
        uint256 availableBorrowsBase,
        uint256 currentLiquidationThreshold,
        uint256 ltv,
        uint256 healthFactor
    );
    // Резолвинг адресов без хардкода: Pool → AddressesProvider → Oracle/DataProvider.
    function ADDRESSES_PROVIDER() external view returns (address provider);
    function getPriceOracle() external view returns (address oracle);
    function getPoolDataProvider() external view returns (address dataProvider);
}

/// Вспомогательные адреса Aave, выведенные из Pool (не хардкодим — переживают апгрейды).
#[derive(Debug, Clone)]
pub struct AaveAddresses {
    pub pool:               Address,
    pub addresses_provider: Address,
    pub oracle:             Address, // AaveOracle (Chainlink-обёртка) — понадобится в Фазе 3
    pub data_provider:      Address, // AaveProtocolDataProvider — Фаза 3
}

/// Снимок счёта пользователя в Aave. *_base — в базовой валюте оракула (USD, 8 decimals).
#[derive(Debug, Clone)]
pub struct UserAccountData {
    pub user:                          Address,
    pub total_collateral_base:         U256,
    pub total_debt_base:               U256,
    pub current_liquidation_threshold: U256, // bps (1e4)
    pub ltv:                           U256, // bps (1e4)
    pub health_factor:                 U256, // wad (1e18); огромное число если долга нет
}

impl UserAccountData {
    /// HF как f64 (wad/1e18). Нет долга → f64::INFINITY. < 1.0 = ликвидируемо.
    pub fn hf(&self) -> f64 {
        if self.total_debt_base.is_zero() { return f64::INFINITY; }
        wad_to_f64(self.health_factor)
    }
    /// Залог в USD (base/1e8).
    pub fn collateral_usd(&self) -> f64 { base_to_usd(self.total_collateral_base) }
    /// Долг в USD (base/1e8).
    pub fn debt_usd(&self) -> f64 { base_to_usd(self.total_debt_base) }
    /// Ликвидируема ли позиция прямо сейчас (есть долг И HF < 1).
    pub fn is_liquidatable(&self) -> bool {
        !self.total_debt_base.is_zero() && self.hf() < 1.0
    }
}

/// U256 wad (1e18) → f64. Слишком большое (нет долга) → бесконечность.
fn wad_to_f64(x: U256) -> f64 {
    let max128 = U256::from(u128::MAX);
    if x > max128 { f64::INFINITY } else { x.to::<u128>() as f64 / 1e18 }
}

/// U256 base-amount (8 decimals оракула) → f64 USD.
fn base_to_usd(x: U256) -> f64 {
    let max128 = U256::from(u128::MAX);
    if x > max128 { f64::INFINITY } else { x.to::<u128>() as f64 / 1e8 }
}

/// Низкоуровневый eth_call → сырые байты результата (latest).
async fn eth_call_raw(
    client: &reqwest::Client, http_rpc: &str, to: Address, data: Vec<u8>,
) -> anyhow::Result<Vec<u8>> {
    let body = serde_json::json!({
        "jsonrpc": "2.0", "id": 1, "method": "eth_call",
        "params": [{ "to": to.to_string(), "data": format!("0x{}", hex::encode(&data)) }, "latest"]
    });
    let resp: serde_json::Value = client.post(http_rpc).json(&body).send().await?.json().await?;
    if let Some(err) = resp.get("error") {
        return Err(anyhow::anyhow!("eth_call error: {}", err));
    }
    let hex_str = resp["result"].as_str().ok_or_else(|| anyhow::anyhow!("eth_call: нет result"))?;
    Ok(hex::decode(hex_str.trim_start_matches("0x"))?)
}

/// Адрес из ABI-слова (последние 20 из 32 байт).
fn decode_address(bytes: &[u8]) -> anyhow::Result<Address> {
    if bytes.len() < 32 { return Err(anyhow::anyhow!("decode_address: короткий ответ")); }
    Ok(Address::from_slice(&bytes[12..32]))
}

/// Резолвит адреса Aave из самого Pool. Oracle/DataProvider best-effort (Address::ZERO при сбое —
/// они нужны только в Фазе 3, не блокируем чтение HF из-за них).
pub async fn resolve_addresses(http_rpc: &str) -> anyhow::Result<AaveAddresses> {
    let client = reqwest::Client::builder().timeout(Duration::from_secs(20)).build()?;
    let pool: Address = AAVE_POOL.parse()?;

    let addresses_provider = {
        let b = eth_call_raw(&client, http_rpc, pool, ADDRESSES_PROVIDERCall {}.abi_encode()).await?;
        decode_address(&b)?
    };
    let oracle = match eth_call_raw(&client, http_rpc, addresses_provider, getPriceOracleCall {}.abi_encode()).await {
        Ok(b)  => decode_address(&b).unwrap_or(Address::ZERO),
        Err(e) => { warn!("getPriceOracle не прочитан: {}", e); Address::ZERO }
    };
    let data_provider = match eth_call_raw(&client, http_rpc, addresses_provider, getPoolDataProviderCall {}.abi_encode()).await {
        Ok(b)  => decode_address(&b).unwrap_or(Address::ZERO),
        Err(e) => { warn!("getPoolDataProvider не прочитан: {}", e); Address::ZERO }
    };

    Ok(AaveAddresses { pool, addresses_provider, oracle, data_provider })
}

/// Батч-чтение getUserAccountData (HF + залог/долг) для многих юзеров одним
/// Multicall3.aggregate3 eth_call на чанк (по 150). Юзеры, у которых вызов не прошёл, пропускаются.
pub async fn batch_user_account_data(
    http_rpc: &str, users: &[Address],
) -> anyhow::Result<Vec<UserAccountData>> {
    if users.is_empty() { return Ok(vec![]); }

    let client = reqwest::Client::builder().timeout(Duration::from_secs(25)).build()?;
    let pool: Address = AAVE_POOL.parse()?;
    let mc:   Address = MULTICALL3.parse()?;

    let mut out = Vec::with_capacity(users.len());
    for chunk in users.chunks(150) {
        let calls: Vec<IMulticall3::Call3> = chunk.iter().map(|u| IMulticall3::Call3 {
            target: pool,
            allowFailure: true,
            callData: Bytes::from(getUserAccountDataCall { user: *u }.abi_encode()),
        }).collect();

        let calldata = IMulticall3::aggregate3Call { calls }.abi_encode();
        let rbytes   = eth_call_raw(&client, http_rpc, mc, calldata).await?;
        let results  = IMulticall3::aggregate3Call::abi_decode_returns(&rbytes, false)?.returnData;

        for (i, item) in results.iter().enumerate() {
            if i >= chunk.len() { break; }
            if !item.success { continue; }
            let d = match getUserAccountDataCall::abi_decode_returns(item.returnData.as_ref(), false) {
                Ok(d)  => d,
                Err(_) => continue,
            };
            out.push(UserAccountData {
                user:                          chunk[i],
                total_collateral_base:         d.totalCollateralBase,
                total_debt_base:               d.totalDebtBase,
                current_liquidation_threshold: d.currentLiquidationThreshold,
                ltv:                           d.ltv,
                health_factor:                 d.healthFactor,
            });
        }
    }
    Ok(out)
}

// ─────────────────────────────────────────────────────────────────────────
//  ФАЗА 3: per-reserve чтения для расчёта ликвидации (залог/долг/бонус/цены).
// ─────────────────────────────────────────────────────────────────────────

sol! {
    // AaveProtocolDataProvider.getUserReserveData(asset, user) — разбивка позиции по резерву.
    function getUserReserveData(address asset, address user) external view returns (
        uint256 currentATokenBalance,
        uint256 currentStableDebt,
        uint256 currentVariableDebt,
        uint256 principalStableDebt,
        uint256 scaledVariableDebt,
        uint256 stableBorrowRate,
        uint256 liquidityRate,
        uint40  stableRateLastUpdated,
        bool    usageAsCollateralEnabled
    );
    // AaveOracle.getAssetPrice(asset) — цена в базовой валюте (USD, 8 decimals).
    function getAssetPrice(address asset) external view returns (uint256 price);
}

/// Параметры резерва, важные для ликвидации (из ReserveConfigurationMap).
#[derive(Debug, Clone)]
pub struct ReserveInfo {
    pub asset:             Address,
    pub decimals:          i32,
    pub liq_threshold_bps: u32,  // bits 16-31, напр. 8500 = 85%
    pub liq_bonus_bps:     u32,  // bits 32-47, напр. 10500 = 105% → бонус 5%
    pub active:            bool,
    pub flash_enabled:     bool,
}

/// Позиция пользователя в одном резерве (только активные: есть залог ИЛИ долг).
#[derive(Debug, Clone)]
pub struct UserReserve {
    pub asset:               Address,
    pub collateral_raw:      U256, // currentATokenBalance (в единицах токена)
    pub debt_raw:            U256, // stable + variable
    pub usage_as_collateral: bool,
}

/// Список резервов Aave (getReservesList). Один eth_call.
pub async fn fetch_reserves(http_rpc: &str) -> anyhow::Result<Vec<Address>> {
    let client = reqwest::Client::builder().timeout(Duration::from_secs(20)).build()?;
    let body = serde_json::json!({
        "jsonrpc": "2.0", "id": 1, "method": "eth_call",
        "params": [{ "to": AAVE_POOL, "data": SEL_GET_RESERVES_LIST }, "latest"]
    });
    let resp: serde_json::Value = client.post(http_rpc).json(&body).send().await?.json().await?;
    let hex = resp["result"].as_str().ok_or_else(|| anyhow::anyhow!("getReservesList: нет result"))?;
    let bytes = hex::decode(hex.trim_start_matches("0x"))?;
    if bytes.len() < 64 { return Ok(vec![]); }
    let len = u64::from_be_bytes(bytes[56..64].try_into()?) as usize;
    let mut reserves = Vec::with_capacity(len);
    for i in 0..len {
        let start = 64 + i * 32;
        if start + 32 > bytes.len() { break; }
        reserves.push(Address::from_slice(&bytes[start + 12..start + 32]));
    }
    Ok(reserves)
}

/// Параметры всех резервов (decimals, liqThreshold, liqBonus) — один Multicall3.
pub async fn fetch_reserve_infos(http_rpc: &str) -> anyhow::Result<HashMap<Address, ReserveInfo>> {
    let reserves = fetch_reserves(http_rpc).await?;
    if reserves.is_empty() { return Ok(HashMap::new()); }

    let client = reqwest::Client::builder().timeout(Duration::from_secs(25)).build()?;
    let pool: Address = AAVE_POOL.parse()?;
    let calls: Vec<(Address, Vec<u8>)> = reserves.iter()
        .map(|a| (pool, get_config_calldata(*a).to_vec()))
        .collect();
    let results = multicall(&client, http_rpc, calls).await?;

    let mut m = HashMap::new();
    for (i, r) in results.iter().enumerate() {
        if i >= reserves.len() { break; }
        let bytes = match r { Some(b) if b.len() >= 32 => b, _ => continue };
        // Все нужные биты (0-63) в младших 8 байтах 32-байтного слова.
        let v = u64::from_be_bytes(bytes[24..32].try_into()?);
        let info = ReserveInfo {
            asset:             reserves[i],
            liq_threshold_bps: ((v >> 16) & 0xFFFF) as u32,
            liq_bonus_bps:     ((v >> 32) & 0xFFFF) as u32,
            decimals:          ((v >> 48) & 0xFF) as i32,
            active:            (v >> 56) & 1 == 1,
            flash_enabled:     (v >> 63) & 1 == 1,
        };
        m.insert(reserves[i], info);
    }
    Ok(m)
}

/// Цены активов из AaveOracle (USD, 8 decimals) — один Multicall3.
pub async fn fetch_asset_prices(
    http_rpc: &str, oracle: Address, assets: &[Address],
) -> anyhow::Result<HashMap<Address, U256>> {
    if assets.is_empty() { return Ok(HashMap::new()); }
    let client = reqwest::Client::builder().timeout(Duration::from_secs(25)).build()?;
    let calls: Vec<(Address, Vec<u8>)> = assets.iter()
        .map(|a| (oracle, getAssetPriceCall { asset: *a }.abi_encode()))
        .collect();
    let results = multicall(&client, http_rpc, calls).await?;

    let mut m = HashMap::new();
    for (i, r) in results.iter().enumerate() {
        if i >= assets.len() { break; }
        if let Some(bytes) = r {
            if let Ok(d) = getAssetPriceCall::abi_decode_returns(bytes.as_slice(), false) {
                m.insert(assets[i], d.price);
            }
        }
    }
    Ok(m)
}

/// Разбивка позиции пользователя по всем резервам — один Multicall3 getUserReserveData.
/// Возвращает только резервы, где есть залог ИЛИ долг.
pub async fn get_user_reserves(
    http_rpc: &str, data_provider: Address, user: Address, reserves: &[Address],
) -> anyhow::Result<Vec<UserReserve>> {
    if reserves.is_empty() { return Ok(vec![]); }
    let client = reqwest::Client::builder().timeout(Duration::from_secs(25)).build()?;
    let calls: Vec<(Address, Vec<u8>)> = reserves.iter()
        .map(|a| (data_provider, getUserReserveDataCall { asset: *a, user }.abi_encode()))
        .collect();
    let results = multicall(&client, http_rpc, calls).await?;

    let mut out = Vec::new();
    for (i, r) in results.iter().enumerate() {
        if i >= reserves.len() { break; }
        let bytes = match r { Some(b) => b, None => continue };
        let d = match getUserReserveDataCall::abi_decode_returns(bytes.as_slice(), false) {
            Ok(d)  => d,
            Err(_) => continue,
        };
        let debt = d.currentStableDebt + d.currentVariableDebt;
        if d.currentATokenBalance.is_zero() && debt.is_zero() { continue; }
        out.push(UserReserve {
            asset:               reserves[i],
            collateral_raw:      d.currentATokenBalance,
            debt_raw:            debt,
            usage_as_collateral: d.usageAsCollateralEnabled,
        });
    }
    Ok(out)
}

/// Общий Multicall3.aggregate3 (allowFailure=true) → по результату на вызов (None = revert).
pub async fn multicall(
    client: &reqwest::Client, http_rpc: &str, calls: Vec<(Address, Vec<u8>)>,
) -> anyhow::Result<Vec<Option<Vec<u8>>>> {
    let mc: Address = MULTICALL3.parse()?;
    let call3: Vec<IMulticall3::Call3> = calls.into_iter()
        .map(|(target, cd)| IMulticall3::Call3 { target, allowFailure: true, callData: Bytes::from(cd) })
        .collect();
    let calldata = IMulticall3::aggregate3Call { calls: call3 }.abi_encode();
    let rbytes   = eth_call_raw(client, http_rpc, mc, calldata).await?;
    let results  = IMulticall3::aggregate3Call::abi_decode_returns(&rbytes, false)?.returnData;
    Ok(results.into_iter()
        .map(|r| if r.success { Some(r.returnData.to_vec()) } else { None })
        .collect())
}

/// Символ известного Base-актива для читаемых логов, иначе укороченный адрес.
pub fn token_symbol(a: Address) -> String {
    match a.to_string().to_lowercase().as_str() {
        "0x4200000000000000000000000000000000000006" => "WETH".into(),
        "0x833589fcd6edb6e08f4c7c32d4f71b54bda02913" => "USDC".into(),
        "0xcbb7c0000ab88b473b1f5afd9ef808440eed33bf" => "cbBTC".into(),
        "0x2ae3f1ec7f1f5012cfeab0185bfc7aa3cf0dec22" => "cbETH".into(),
        "0xc1cba3fcea344f92d9239c08c0568f6f2f0ee452" => "wstETH".into(),
        "0xd9aaec86b65d86f6a7b5b1b0c42ffa531710b6ca" => "USDbC".into(),
        "0x50c5725949a6f0c72e6c4a641f24049a917db0cb" => "DAI".into(),
        "0xecac9c5f704e954931349da37f60e39f515c11c1" => "LBTC".into(),
        "0xab36452dbac151be02b16ca17d8919826072f64a" => "RSR".into(),
        _ => { let s = a.to_string(); format!("{}…{}", &s[..6], &s[s.len() - 4..]) }
    }
}
