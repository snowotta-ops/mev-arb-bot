use alloy::primitives::Address;
use alloy::providers::{Provider, ProviderBuilder, WsConnect};
use alloy::rpc::types::{Filter, Log};
use alloy::sol;
use alloy::sol_types::SolEvent;
use anyhow::Result;
use std::sync::Arc;
use tokio::sync::RwLock;
use tokio::time::Duration;
use tracing::{info, warn, debug};
use futures::StreamExt;

use crate::rpc_rotator::RpcRotator;
use crate::streams::price::PoolConfig;

const UNISWAP_V3_FACTORY:    &str = "0x33128a8fC17869897dcE68Ed026d694621f6FDfD";
const PANCAKESWAP_V3_FACTORY: &str = "0x0BFbCF9fa4f9C56B0F40a671Ad40E0805A091865";
const AERODROME_CL_FACTORY:  &str = "0x5e7BB104d84c7CB9B682AaC2F3d509f5F406809A";
const SUSHISWAP_V3_FACTORY:  &str = "0xc35DADB65012eC5796536bD9864eD8773aBc74C4";
const BASEX_V3_FACTORY:      &str = "0x38015D05f4fEC8AFe15D7cc0386a126574e8077B";
const ALGEBRA_FACTORY:       &str = "0xc207628e5e2b59e9c690071e68c7c1c4193b0252";

const MIN_NEW_POOL_FEE_TIERS: [u32; 4] = [100, 500, 3000, 10000];

// Sync with pool_discovery.rs — at least ONE of these must be in any monitored pool.
const MAJOR_TOKENS: &[&str] = &[
    "0x4200000000000000000000000000000000000006", // WETH
    "0x833589fcd6edb6e08f4c7c32d4f71b54bda02913", // USDC
    "0xcbb7c0000ab88b473b1f5afd9ef808440eed33bf", // cbBTC
    "0x2ae3f1ec7f1f5012cfeab0185bfc7aa3cf0dec22", // cbETH
    "0xc1cba3fcea344f92d9239c08c0568f6f2f0ee452", // wstETH
    "0x04c0599ae5a44757c0af6f9ec3b93da8976c150a", // weETH
    "0x50c5725949a6f0c72e6c4a641f24049a917db0cb", // DAI
    "0xd9aaec86b65d86f6a7b5b1b0c42ffa531710b6ca", // USDbC
    "0x940181a94a35a4569e4529a3cdfb74e38fd98631", // AERO
    "0x60a3e35cc302bfa44cb288bc5a4f316fdb1adb42", // EURC
    "0xb6fe221fe9eef5aba221c348ba20a1bf5e73624c", // rETH
    "0x532f27101965dd16442e59d40670faf5ebb142e4", // BRETT
    "0x4ed4e862860bed51a9570b96d89af5e1b0efefed", // DEGEN
    // ── Доп. резервы Aave V3 Base (flash-loanable) ──
    "0x2416092f143378750bb29b79ed961ab195cceea5", // ezETH
    "0x6bb7a212910682dcfdbd5bcbb3e28fb4e8da10ee", // GHO
    "0xedfa23602d0ec14714057867a78d01e94176bea0", // wrsETH
    "0xecac9c5f704e954931349da37f60e39f515c11c1", // LBTC
    "0x63706e401c06ac8513145b7687a14804d17f814b", // AAVE
    "0x236aa50979d5f3de3bd1eeb40e81137f22ab794b", // tBTC
    "0x660975730059246a68521a3e2fbd4740173100f5", // Aave reserve (доп.)
];

sol!(
    #[allow(missing_docs)]
    event PoolCreated(
        address indexed token0,
        address indexed token1,
        uint24 indexed fee,
        int24 tickSpacing,
        address pool
    );

    event AeroPoolCreated(
        address indexed token0,
        address indexed token1,
        int24 indexed tickSpacing,
        address pool
    );

    event AlgebraPoolCreated(
        address indexed token0,
        address indexed token1,
        address pool
    );
);

pub struct FactoryWatcher {
    http_url: String,
}

impl FactoryWatcher {
    pub async fn run(
        rotator:   Arc<RpcRotator>,
        pool_list: Arc<RwLock<Vec<PoolConfig>>>,
    ) {
        loop {
            let watcher = Self { http_url: rotator.http() };
            match watcher.watch(&rotator, pool_list.clone()).await {
                Ok(_)  => info!("FactoryWatcher завершил работу"),
                Err(e) => warn!("FactoryWatcher ошибка: {} — перезапуск через 10 сек", e),
            }
            tokio::time::sleep(Duration::from_secs(10)).await;
        }
    }

    async fn watch(
        &self,
        rotator:   &RpcRotator,
        pool_list: Arc<RwLock<Vec<PoolConfig>>>,
    ) -> Result<()> {
        let ws       = WsConnect::new(rotator.ws());
        let provider = ProviderBuilder::new().on_ws(ws).await?;

        let uni_addr:     Address = UNISWAP_V3_FACTORY.parse()?;
        let cake_addr:    Address = PANCAKESWAP_V3_FACTORY.parse()?;
        let aero_addr:    Address = AERODROME_CL_FACTORY.parse()?;
        let sushi_addr:   Address = SUSHISWAP_V3_FACTORY.parse()?;
        let basex_addr:   Address = BASEX_V3_FACTORY.parse()?;
        let algebra_addr: Address = ALGEBRA_FACTORY.parse()?;

        let filter_uni = Filter::new()
            .address(vec![uni_addr, cake_addr, sushi_addr, basex_addr])
            .event_signature(PoolCreated::SIGNATURE_HASH);

        let filter_aero = Filter::new()
            .address(aero_addr)
            .event_signature(AeroPoolCreated::SIGNATURE_HASH);

        let filter_algebra = Filter::new()
            .address(algebra_addr)
            .event_signature(AlgebraPoolCreated::SIGNATURE_HASH);

        let mut stream_uni     = provider.subscribe_logs(&filter_uni).await?.into_stream();
        let mut stream_aero    = provider.subscribe_logs(&filter_aero).await?.into_stream();
        let mut stream_algebra = provider.subscribe_logs(&filter_algebra).await?.into_stream();

        info!("🏭 FactoryWatcher активен — слушает 6 фабрик на Base:");
        info!("   • Uniswap V3    {}", UNISWAP_V3_FACTORY);
        info!("   • PancakeSwap V3 {}", PANCAKESWAP_V3_FACTORY);
        info!("   • SushiSwap V3  {}", SUSHISWAP_V3_FACTORY);
        info!("   • BaseSwap BaseX {}", BASEX_V3_FACTORY);
        info!("   • Aerodrome CL  {}", AERODROME_CL_FACTORY);
        info!("   • SwapBased (Algebra) {}", ALGEBRA_FACTORY);
        info!("   Фильтр: хотя бы один токен из whitelist ({} токенов)", MAJOR_TOKENS.len());

        loop {
            tokio::select! {
                Some(log) = stream_uni.next() => {
                    if let Err(e) = self.handle_uni_log(log, pool_list.clone()).await {
                        warn!("FactoryWatcher Uni/Cake ошибка: {}", e);
                    }
                }
                Some(log) = stream_aero.next() => {
                    if let Err(e) = self.handle_aero_log(log, pool_list.clone()).await {
                        warn!("FactoryWatcher Aerodrome ошибка: {}", e);
                    }
                }
                Some(log) = stream_algebra.next() => {
                    if let Err(e) = self.handle_algebra_log(log, pool_list.clone()).await {
                        warn!("FactoryWatcher Algebra ошибка: {}", e);
                    }
                }
                else => break,
            }
        }

        Ok(())
    }

    async fn handle_uni_log(
        &self,
        log:       Log,
        pool_list: Arc<RwLock<Vec<PoolConfig>>>,
    ) -> Result<()> {
        let event = PoolCreated::decode_log(&log.inner, true)?;
        let fee_u32: u32 = event.fee.to::<u32>();

        if !MIN_NEW_POOL_FEE_TIERS.contains(&fee_u32) {
            debug!("Новый пул: нестандартный fee {} → пропускаем", fee_u32);
            return Ok(());
        }

        let fee_tier = fee_u32 as f64 / 1_000_000.0;
        let uni_factory:   Address = UNISWAP_V3_FACTORY.parse().unwrap_or_default();
        let cake_factory:  Address = PANCAKESWAP_V3_FACTORY.parse().unwrap_or_default();
        let sushi_factory: Address = SUSHISWAP_V3_FACTORY.parse().unwrap_or_default();
        let basex_factory: Address = BASEX_V3_FACTORY.parse().unwrap_or_default();
        let dex = if log.address() == uni_factory        { "UNI"   }
                  else if log.address() == cake_factory  { "CAKE"  }
                  else if log.address() == sushi_factory { "SUSHI" }
                  else if log.address() == basex_factory { "BASEX" }
                  else                                   { "V3"    };

        let tick_spacing: i32 = event.tickSpacing.as_i32();
        self.add_pool(
            event.pool, event.token0, event.token1, fee_tier, tick_spacing, dex, pool_list,
        ).await
    }

    async fn handle_aero_log(
        &self,
        log:       Log,
        pool_list: Arc<RwLock<Vec<PoolConfig>>>,
    ) -> Result<()> {
        let event = AeroPoolCreated::decode_log(&log.inner, true)?;
        let tick_spacing: i32 = event.tickSpacing.as_i32();

        let fee_tier = match tick_spacing.abs() {
            1    => 0.0001,
            50   => 0.0005,
            100  => 0.0005,
            200  => 0.003,
            _    => 0.003,
        };

        if fee_tier > 0.0031 { return Ok(()); }

        self.add_pool(
            event.pool, event.token0, event.token1, fee_tier, tick_spacing, "AERO", pool_list,
        ).await
    }

    async fn handle_algebra_log(
        &self,
        log:       Log,
        pool_list: Arc<RwLock<Vec<PoolConfig>>>,
    ) -> Result<()> {
        let event = AlgebraPoolCreated::decode_log(&log.inner, true)?;
        let fee_tier     = 0.0005;
        let tick_spacing = 60;
        self.add_pool(
            event.pool, event.token0, event.token1, fee_tier, tick_spacing, "SWAP", pool_list,
        ).await
    }

    async fn add_pool(
        &self,
        pool_addr:    Address,
        token0:       Address,
        token1:       Address,
        fee_tier:     f64,
        tick_spacing: i32,
        dex:          &str,
        pool_list:    Arc<RwLock<Vec<PoolConfig>>>,
    ) -> Result<()> {
        let t0 = format!("{:?}", token0).to_lowercase();
        let t1 = format!("{:?}", token1).to_lowercase();

        // Fix: require at least ONE major token (previously required BOTH — was too strict,
        // blocked valid pairs like BRETT/WETH, DEGEN/USDC).
        let t0_major = MAJOR_TOKENS.iter().any(|&m| m == t0);
        let t1_major = MAJOR_TOKENS.iter().any(|&m| m == t1);
        if !t0_major && !t1_major {
            debug!(
                "[{}] Новый пул {} — ни один токен не в whitelist ({}/{}), пропускаем",
                dex, pool_addr,
                known_symbol(&t0), known_symbol(&t1)
            );
            return Ok(());
        }

        let sym0 = known_symbol(&t0);
        let sym1 = known_symbol(&t1);

        // Flash loan availability: Aave V3 supports these tokens on Base.
        let aave_tokens: &[&str] = &[
            "0x4200000000000000000000000000000000000006", // WETH
            "0x833589fcd6edb6e08f4c7c32d4f71b54bda02913", // USDC
            "0xcbb7c0000ab88b473b1f5afd9ef808440eed33bf", // cbBTC
            "0x2ae3f1ec7f1f5012cfeab0185bfc7aa3cf0dec22", // cbETH
            "0xc1cba3fcea344f92d9239c08c0568f6f2f0ee452", // wstETH
            "0xd9aaec86b65d86f6a7b5b1b0c42ffa531710b6ca", // USDbC
        ];
        let t0_aave = aave_tokens.contains(&t0.as_str());
        let t1_aave = aave_tokens.contains(&t1.as_str());
        let flash_badge = match (t0_aave, t1_aave) {
            (true,  true)  => "Aave✓✓ (оба)",
            (true,  false) => "Aave✓  (token0)",
            (false, true)  => "Aave✓  (token1)",
            (false, false) => "Aave✗",
        };

        info!(
            "🆕 НОВЫЙ ПУЛ [{dex}] {sym0}/{sym1} fee={fee:.2}% tickSpacing={ts} | {flash}",
            dex   = dex,
            sym0  = sym0,
            sym1  = sym1,
            fee   = fee_tier * 100.0,
            ts    = tick_spacing,
            flash = flash_badge,
        );
        info!(
            "   pool={pool} token0={t0} token1={t1}",
            pool  = pool_addr,
            t0    = token0,
            t1    = token1,
        );
        info!("   ⏳ Временно добавляем в мониторинг — проверим ликвидность через 60 сек");

        let new_pool = PoolConfig {
            address:      pool_addr,
            token0,
            token1,
            label:        format!("NEW [{}] {}/{} {:.2}%", dex, sym0, sym1, fee_tier * 100.0),
            decimals0:    token_decimals(token0),
            decimals1:    token_decimals(token1),
            fee_tier,
            tick_spacing,
        };

        {
            let mut list = pool_list.write().await;
            if list.iter().any(|p| p.address == pool_addr) {
                debug!("Пул {} уже в списке — пропускаем", pool_addr);
                return Ok(());
            }
            list.push(new_pool);

            // Cap at 110: evict oldest NEW pool to make room
            if list.len() > 110 {
                if let Some(pos) = list.iter().position(|p| p.label.starts_with("NEW")) {
                    let removed = list.remove(pos);
                    debug!("📤 Вытесняем старый пул: {}", removed.label);
                }
            }

            info!(
                "   📋 Всего пулов в мониторинге: {}",
                list.len()
            );
        }

        // Spawn delayed on-chain liquidity check.
        // New pools take a few blocks to receive initial liquidity from LPs.
        // If after 60s liquidity is still 0, the pool is a ghost — remove it.
        let http_url  = self.http_url.clone();
        let sym0_s    = sym0.to_string();
        let sym1_s    = sym1.to_string();
        let dex_s     = dex.to_string();
        let pl_clone  = pool_list.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(60)).await;
            match check_v3_liquidity(&http_url, pool_addr).await {
                Ok(0) => {
                    warn!(
                        "🗑️ [{dex}] {sym0}/{sym1} pool={pool} — ликвидность = 0 через 60с → удалён",
                        dex  = dex_s,
                        sym0 = sym0_s,
                        sym1 = sym1_s,
                        pool = pool_addr,
                    );
                    let mut list = pl_clone.write().await;
                    let before = list.len();
                    list.retain(|p| p.address != pool_addr);
                    if list.len() < before {
                        info!("   📋 Пулов после удаления: {}", list.len());
                    }
                }
                Ok(liq) => {
                    info!(
                        "✅ [{dex}] {sym0}/{sym1} pool={pool} — ликвидность подтверждена L={liq}",
                        dex  = dex_s,
                        sym0 = sym0_s,
                        sym1 = sym1_s,
                        pool = pool_addr,
                        liq  = liq,
                    );
                }
                Err(e) => {
                    warn!(
                        "⚠️ [{dex}] {sym0}/{sym1} pool={pool} — не удалось проверить ликвидность: {err} → пул остаётся",
                        dex  = dex_s,
                        sym0 = sym0_s,
                        sym1 = sym1_s,
                        pool = pool_addr,
                        err  = e,
                    );
                }
            }
        });

        Ok(())
    }
}

// liquidity() function selector: keccak256("liquidity()") = 0x1a686502
// Works for Uniswap V3, Aerodrome CL (Slipstream), PancakeSwap V3, SushiSwap V3,
// BaseSwap BaseX, and Algebra — all expose this standard function.
async fn check_v3_liquidity(http_url: &str, pool_addr: Address) -> anyhow::Result<u128> {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()?;
    let req = serde_json::json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "eth_call",
        "params": [{ "to": format!("{}", pool_addr), "data": "0x1a686502" }, "latest"]
    });
    let resp: serde_json::Value = client
        .post(http_url)
        .json(&req)
        .send()
        .await?
        .json()
        .await?;

    let hex_str = resp["result"].as_str().unwrap_or("0x");
    let trimmed = hex_str.trim_start_matches("0x");
    if trimmed.is_empty() { return Ok(0); }
    // ABI-encodes uint128 as 32 bytes (64 hex chars), zero-padded on the left.
    // Take the last 32 hex chars which hold the actual uint128 value.
    let value_hex = if trimmed.len() > 32 { &trimmed[trimmed.len() - 32..] } else { trimmed };
    Ok(u128::from_str_radix(value_hex, 16).unwrap_or(0))
}

fn known_symbol(addr: &str) -> &'static str {
    match addr {
        "0x4200000000000000000000000000000000000006" => "WETH",
        "0x833589fcd6edb6e08f4c7c32d4f71b54bda02913" => "USDC",
        "0xd9aaec86b65d86f6a7b5b1b0c42ffa531710b6ca" => "USDbC",
        "0xcbb7c0000ab88b473b1f5afd9ef808440eed33bf" => "cbBTC",
        "0x2ae3f1ec7f1f5012cfeab0185bfc7aa3cf0dec22" => "cbETH",
        "0xc1cba3fcea344f92d9239c08c0568f6f2f0ee452" => "wstETH",
        "0x940181a94a35a4569e4529a3cdfb74e38fd98631" => "AERO",
        "0x50c5725949a6f0c72e6c4a641f24049a917db0cb" => "DAI",
        "0xb6fe221fe9eef5aba221c348ba20a1bf5e73624c" => "rETH",
        "0x04c0599ae5a44757c0af6f9ec3b93da8976c150a" => "weETH",
        "0x60a3e35cc302bfa44cb288bc5a4f316fdb1adb42" => "EURC",
        "0x532f27101965dd16442e59d40670faf5ebb142e4" => "BRETT",
        "0x4ed4e862860bed51a9570b96d89af5e1b0efefed" => "DEGEN",
        "0x2416092f143378750bb29b79ed961ab195cceea5" => "ezETH",
        "0x6bb7a212910682dcfdbd5bcbb3e28fb4e8da10ee" => "GHO",
        "0xedfa23602d0ec14714057867a78d01e94176bea0" => "wrsETH",
        "0xecac9c5f704e954931349da37f60e39f515c11c1" => "LBTC",
        "0x63706e401c06ac8513145b7687a14804d17f814b" => "AAVE",
        "0x236aa50979d5f3de3bd1eeb40e81137f22ab794b" => "tBTC",
        _ => "???",
    }
}

fn token_decimals(addr: Address) -> i32 {
    let s = format!("{:?}", addr).to_lowercase();
    match s.as_str() {
        "0x833589fcd6edb6e08f4c7c32d4f71b54bda02913" => 6,  // USDC
        "0xd9aaec86b65d86f6a7b5b1b0c42ffa531710b6ca" => 6,  // USDbC
        "0xcbb7c0000ab88b473b1f5afd9ef808440eed33bf" => 8,  // cbBTC
        "0x60a3e35cc302bfa44cb288bc5a4f316fdb1adb42" => 6,  // EURC
        "0xecac9c5f704e954931349da37f60e39f515c11c1" => 8,  // LBTC
        _ => 18,
    }
}
