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

use alloy::primitives::{Address, Bytes};
use alloy::sol;
use alloy::sol_types::SolCall;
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
