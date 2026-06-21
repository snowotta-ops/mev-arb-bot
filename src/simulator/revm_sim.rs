// Симуляция арбитража через локальный REVM вместо eth_call.
//
// Преимущества:
//   - Локальное выполнение EVM (10-40ms vs 200-500ms)
//   - Не тратит RPC quota на тяжёлые симуляции
//   - CacheDB кэширует байткоды/storage — повторные вызовы быстрее
//   - Точная причина revert: Panic code, Error(string) и т.д.
//
// Совместимость: revm 14 + alloy 0.6 используют одни и те же типы
// из alloy-primitives. AlloyDB не используется (несовместим с alloy 0.6
// provider trait), вместо этого реализуем Database самостоятельно.

use alloy::primitives::{keccak256, Address, Bytes, B256, U256};
use alloy::signers::local::PrivateKeySigner;
use alloy::sol;
use alloy::sol_types::SolCall;
use anyhow::Result;
use revm::{
    db::CacheDB,
    primitives::{AccountInfo, Bytecode, ExecutionResult, TransactTo},
    DatabaseRef, Evm,
};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};
use tracing::{info, warn};

use crate::rpc_rotator::RpcRotator;

use crate::pricer::detector::{ArbOpportunity, ArbRoute};
use crate::simulator::static_call::SimulationResult;

sol!(
    #[allow(missing_docs)]
    function executeArbitrage(
        address asset,
        uint256 amount,
        bytes calldata params,
        uint256 minProfit
    ) external;
);

// ─────────────────────────────────────────────────────────────────
// Синхронная RPC-база данных для REVM
//
// Использует reqwest::blocking (чистый sync HTTP) вместо tokio async,
// чтобы избежать паники "Cannot start a runtime from within a runtime"
// которая возникает при Handle::block_on() внутри spawn_blocking.
// ─────────────────────────────────────────────────────────────────
struct RpcDatabase {
    rotator: Arc<RpcRotator>,
    client:  reqwest::blocking::Client,
}

impl RpcDatabase {
    fn rpc_call(
        &self,
        method: &str,
        params: serde_json::Value,
    ) -> anyhow::Result<serde_json::Value> {
        // Каждый RPC вызов использует следующий ключ — равномерно распределяем нагрузку
        let url = self.rotator.http();
        let body = serde_json::json!({
            "jsonrpc": "2.0",
            "id":      1,
            "method":  method,
            "params":  params,
        });
        let resp: serde_json::Value = self.client
            .post(&url)
            .json(&body)
            .send()?
            .json()?;
        if let Some(err) = resp.get("error") {
            return Err(anyhow::anyhow!("RPC error in {}: {}", method, err));
        }
        Ok(resp["result"].clone())
    }

    /// Парсит hex-строку вида "0x..." в U256
    fn parse_u256(hex: &str) -> U256 {
        let clean = hex.trim_start_matches("0x");
        let padded = format!("{:0>64}", clean);
        hex::decode(&padded)
            .ok()
            .map(|b| U256::from_be_slice(&b))
            .unwrap_or(U256::ZERO)
    }
}

impl DatabaseRef for RpcDatabase {
    type Error = anyhow::Error;

    fn basic_ref(&self, address: Address) -> Result<Option<AccountInfo>, Self::Error> {
        let addr = format!("0x{}", hex::encode(address.as_slice()));

        let code_hex = self.rpc_call("eth_getCode", serde_json::json!([&addr, "latest"]))?;
        let code_str = code_hex.as_str().unwrap_or("0x");
        let code_bytes = hex::decode(code_str.trim_start_matches("0x"))
            .unwrap_or_default();
        let code = Bytes::from(code_bytes);

        let nonce_hex = self.rpc_call("eth_getTransactionCount", serde_json::json!([&addr, "latest"]))?;
        let nonce_str = nonce_hex.as_str().unwrap_or("0x0");
        let nonce = u64::from_str_radix(nonce_str.trim_start_matches("0x"), 16).unwrap_or(0);

        let bal_hex  = self.rpc_call("eth_getBalance", serde_json::json!([&addr, "latest"]))?;
        let balance  = Self::parse_u256(bal_hex.as_str().unwrap_or("0x0"));

        let code_hash = if code.is_empty() { B256::ZERO } else { keccak256(&code) };
        let bytecode  = if code.is_empty() { Bytecode::new() } else { Bytecode::new_raw(code) };

        Ok(Some(AccountInfo { balance, nonce, code_hash, code: Some(bytecode) }))
    }

    fn code_by_hash_ref(&self, _code_hash: B256) -> Result<Bytecode, Self::Error> {
        Ok(Bytecode::new())
    }

    fn storage_ref(&self, address: Address, index: U256) -> Result<U256, Self::Error> {
        let addr = format!("0x{}", hex::encode(address.as_slice()));
        let slot = format!("0x{}", hex::encode(index.to_be_bytes::<32>()));
        let result = self.rpc_call("eth_getStorageAt", serde_json::json!([addr, slot, "latest"]))?;
        Ok(Self::parse_u256(result.as_str().unwrap_or("0x0")))
    }

    fn block_hash_ref(&self, _number: u64) -> Result<B256, Self::Error> {
        Ok(B256::ZERO)
    }
}

// ─────────────────────────────────────────────────────────────────
// RevmSimulator
// ─────────────────────────────────────────────────────────────────

pub struct RevmSimulator {
    // Общий CacheDB — байткоды и storage кэшируются между симуляциями.
    // После первой симуляции контракты уже в памяти → повторные вызовы быстрее.
    cache:          Arc<Mutex<CacheDB<RpcDatabase>>>,
    contract:       Address,
    caller:         Address,
    min_profit_usd: f64,
}

impl RevmSimulator {
    pub fn new(
        rotator:        Arc<RpcRotator>,
        contract:       String,
        private_key:    String,
        min_profit_usd: f64,
    ) -> Result<Self> {
        let contract: Address = contract.parse()?;
        let signer: PrivateKeySigner = private_key.parse()
            .map_err(|e| anyhow::anyhow!("Неверный PRIVATE_KEY: {}", e))?;
        let caller = signer.address();

        let client = reqwest::blocking::Client::builder()
            .timeout(std::time::Duration::from_secs(10))
            .build()?;
        let db    = RpcDatabase { rotator, client };
        let cache = Arc::new(Mutex::new(CacheDB::new(db)));

        Ok(Self { cache, contract, caller, min_profit_usd })
    }

    /// Вызывается из main loop на КАЖДОМ блоке с актуальными данными пулов.
    /// Заливает slot0 и liquidity в CacheDB ДО симуляции — REVM не делает
    /// лишних RPC вызовов для этих слотов (экономия ~20-30 вызовов = ~1.5 сек).
    pub fn update_pool_cache(&self, prices: &[crate::streams::price::PoolPrice]) {
        // try_lock() НЕ блокирует async runtime. Если симуляция держит mutex — пропускаем.
        // lock() блокировал tokio thread → цены казались "устаревшими" → ложные warnings.
        let Ok(mut cache) = self.cache.try_lock() else { return; };
        for pool in prices {
            if !pool.is_v3 || pool.sqrt_price_x96 == 0 { continue; }

            // Slot0: sqrtPriceX96 | tick | observationCardinality | unlocked
            //
            // Uniswap V3:           unlocked = bit 240 (есть feeProtocol uint8 на битах 232-239)
            // Aerodrome Slipstream: unlocked = bit 232 (нет feeProtocol в struct)
            //
            // Устанавливаем оба бита: для Uniswap V3 бит 232 → feeProtocol=1 (ничтожный эффект),
            // для Aerodrome бит 240 → неиспользуемый паддинг. Оба пула увидят unlocked=true.
            let tick_bits = U256::from((pool.tick as u32) & 0x00FF_FFFF) << 160;
            let obs_card  = U256::from(1u64) << 200;
            let obs_next  = U256::from(1u64) << 216;
            let unlocked  = (U256::from(1u64) << 240) | (U256::from(1u64) << 232);
            let slot0_val = U256::from(pool.sqrt_price_x96)
                | tick_bits | obs_card | obs_next | unlocked;

            cache.insert_account_storage(pool.pool_address, U256::ZERO, slot0_val).ok();
            cache.insert_account_storage(
                pool.pool_address,
                U256::from(4u64),
                U256::from(pool.liquidity),
            ).ok();
        }
    }

    /// Прогрев кеша при старте — загружаем байткоды постоянных контрактов.
    /// Aave, WETH, наш контракт — байткоды никогда не меняются.
    /// После warmup первая симуляция будет на ~1.5 сек быстрее.
    pub async fn warmup(&self) {
        let aave_pool = alloy::primitives::address!("A238Dd80C259a72e81d7e4664a9801593F98d1c5");
        let weth      = alloy::primitives::address!("4200000000000000000000000000000000000006");
        let usdc      = alloy::primitives::address!("833589fCD6eDb6E08f4c7C32D4f71b54bdA02913");
        let contract  = self.contract;

        let cache = self.cache.clone();
        tokio::task::spawn_blocking(move || {
            use revm::DatabaseRef;
            let Ok(mut guard) = cache.lock() else { return; };
            for addr in [aave_pool, weth, usdc, contract] {
                let _ = guard.basic_ref(addr); // загружает байткод в CacheDB
            }
        }).await.ok();

        tracing::info!("🔥 REVM cache прогрет (Aave, WETH, USDC, контракт)");
    }

    pub async fn simulate(
        &self,
        arb:       &ArbOpportunity,
        eth_price: f64,
    ) -> Result<SimulationResult> {
        let loan_eth = arb.optimal_loan_eth;

        let (pool_buy, pool_sell) = match &arb.route {
            ArbRoute::Direct { pool_buy, pool_sell } => (pool_buy, pool_sell),
            ArbRoute::Triangle { pool1, pool3, .. }  => (pool1, pool3),
        };

        // ── Оценка slippage ───────────────────────────────────────
        // Fix #5: используем правильный масштаб для flash_loan_decimals (не всегда 1e18)
        let asset_scale = 10f64.powi(arb.flash_loan_decimals);
        let loan_raw_f  = arb.optimal_loan_eth * asset_scale;

        let slippage_for = |pool: &crate::streams::price::PoolPrice| -> f64 {
            if pool.is_v3 {
                if pool.liquidity == 0 { return 0.05; }
                let price_raw = pool.price * 10f64.powi(pool.decimals1 - pool.decimals0);
                let sqrt_p    = price_raw.sqrt();
                if sqrt_p <= 0.0 { return 0.05; }
                (loan_raw_f / (2.0 * pool.liquidity as f64 / sqrt_p)).min(0.5)
            } else {
                if pool.reserve0 == 0 { return 0.05; }
                (loan_raw_f / (2.0 * pool.reserve0 as f64)).min(0.5)
            }
        };

        let slippage_buy   = slippage_for(pool_buy);
        let slippage_sell  = slippage_for(pool_sell);
        let total_slippage = slippage_buy + slippage_sell;

        // Fix #4: детектор уже вычел все комиссии из estimated_profit_usd.
        // Используем его напрямую — не пересчитываем из price_diff (там двойное вычитание).
        // Только проверяем slippage поверх уже известной прибыли.
        // loan_eth — в единицах flash_asset (не всегда ETH).
        // Для правильного USD: умножаем на цену flash_asset, а не ETH.
        // Пример: USDC займ 5000 × $1.0 = $5000, не 5000 × $2258 = $11M.
        let profit_usd = arb.estimated_profit_usd
            - total_slippage * loan_eth * arb.asset_price_usd;

        if profit_usd < self.min_profit_usd {
            return Ok(SimulationResult {
                success: false,
                reason:  format!(
                    "После slippage {:.4}% прибыль ${:.4} < минимума ${:.4}",
                    total_slippage * 100.0, profit_usd, self.min_profit_usd
                ),
                estimated_profit_usd: profit_usd,
                real_amount_out:      0.0,
                slippage_pct:         total_slippage * 100.0,
            });
        }

        // Собираем данные пулов для обновления кеша (без lock — просто читаем arb.route).
        // Сам cache.lock() перенесён внутрь spawn_blocking чтобы не блокировать tokio runtime.
        let pool_updates: Vec<(Address, U256, u128)> = {
            let all_pools_ref: Vec<&crate::streams::price::PoolPrice> = match &arb.route {
                ArbRoute::Direct { pool_buy, pool_sell } => vec![pool_buy, pool_sell],
                ArbRoute::Triangle { pool1, pool2, pool3, .. } => vec![pool1, pool2, pool3],
            };
            all_pools_ref.iter().filter_map(|pool| {
                if pool.is_v3 && pool.sqrt_price_x96 > 0 {
                    let tick_bits = U256::from((pool.tick as u32) & 0x00FF_FFFF) << 160;
                    let obs_card  = U256::from(1u64) << 200;
                    let obs_next  = U256::from(1u64) << 216;
                    // Bit 240: Uniswap V3 unlocked. Bit 232: Aerodrome Slipstream unlocked.
                    let unlocked  = (U256::from(1u64) << 240) | (U256::from(1u64) << 232);
                    let slot0_val = U256::from(pool.sqrt_price_x96)
                        | tick_bits | obs_card | obs_next | unlocked;
                    Some((pool.pool_address, slot0_val, pool.liquidity))
                } else {
                    None
                }
            }).collect()
        };

        // ── Сборка calldata ───────────────────────────────────────
        let flash_asset    = arb.flash_loan_asset;
        let loan_raw_u256  = U256::from(loan_raw_f as u128);

        // minProfit = 20% от slippage-скорректированной оценки прибыли.
        //
        // Раньше было 1 wei — REVM проверял только физическую выполнимость,
        // а реальный фильтр был в estimate_gas. Теперь estimate_gas убран,
        // поэтому REVM должен сам отсеивать слабые арбы.
        //
        // 20% — намеренно консервативный порог:
        //   • Детектор считает упрощённо, REVM точно → нормальная погрешность ~20%.
        //   • Если REVM показывает < 20% от оценки → что-то реально не так (стейл цена,
        //     неправильный маршрут) → отклоняем до отправки транзакции.
        //   • Если REVM показывает 80%+ от оценки → арб жизнеспособен → отправляем.
        let min_profit_raw = {
            let floor_usd   = profit_usd * 0.35;
            let floor_asset = (floor_usd / arb.asset_price_usd.max(0.001) * asset_scale) as u128;
            U256::from(floor_asset.max(1))
        };

        // Кодируем маршрут — Direct: 2 свопа, Triangle: 3 свопа.
        // ВАЖНО: для Triangle pool2 (средний хоп) кодировался неправильно —
        // контракт получал pool1→pool3 без pool2 → "Token chain mismatch".
        let params_bytes = match &arb.route {
            ArbRoute::Direct { pool_buy, pool_sell } => {
                let (s1_in, s1_out, s2_in, s2_out) = if arb.flash_loan_is_token0 {
                    (pool_buy.token0, pool_buy.token1, pool_sell.token1, pool_sell.token0)
                } else {
                    (pool_buy.token1, pool_buy.token0, pool_sell.token0, pool_sell.token1)
                };
                let mut b = Vec::new();
                b.extend_from_slice(&encode_swap_step(
                    pool_buy.pool_address,  s1_in, s1_out, (pool_buy.fee_tier  * 1_000_000.0) as u32,
                ));
                b.extend_from_slice(&encode_swap_step(
                    pool_sell.pool_address, s2_in, s2_out, (pool_sell.fee_tier * 1_000_000.0) as u32,
                ));
                b
            }
            ArbRoute::Triangle { pool1, pool2, pool3, token_a, token_b, token_c } => {
                let mut b = Vec::new();
                b.extend_from_slice(&encode_swap_step(
                    pool1.pool_address, *token_a, *token_b, (pool1.fee_tier * 1_000_000.0) as u32,
                ));
                b.extend_from_slice(&encode_swap_step(
                    pool2.pool_address, *token_b, *token_c, (pool2.fee_tier * 1_000_000.0) as u32,
                ));
                b.extend_from_slice(&encode_swap_step(
                    pool3.pool_address, *token_c, *token_a, (pool3.fee_tier * 1_000_000.0) as u32,
                ));
                b
            }
        };

        let calldata: Vec<u8> = executeArbitrageCall {
            asset:     flash_asset,
            amount:    loan_raw_u256,
            params:    Bytes::from(params_bytes),
            minProfit: min_profit_raw,
        }.abi_encode();

        // ── Локальная симуляция через REVM ────────────────────────
        let cache    = self.cache.clone();
        let contract = self.contract;
        let caller   = self.caller;

        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();

        let sim_future = tokio::task::spawn_blocking(move || -> anyhow::Result<ExecutionResult> {
            let mut cache_guard = cache.lock()
                .map_err(|_| anyhow::anyhow!("Cache mutex poisoned"))?;

            // Обновляем slot0 и liquidity пулов — теперь внутри spawn_blocking (OK, не блокирует tokio).
            for (pool_addr, slot0_val, liquidity) in &pool_updates {
                cache_guard.insert_account_storage(*pool_addr, U256::ZERO, *slot0_val).ok();
                cache_guard.insert_account_storage(*pool_addr, U256::from(4u64), U256::from(*liquidity)).ok();
            }

            let mut evm = Evm::builder()
                .with_db(&mut *cache_guard)
                .modify_env(|env| {
                    env.cfg.chain_id        = 8453;
                    env.block.timestamp     = U256::from(timestamp);
                    env.block.gas_limit     = U256::from(30_000_000u64);
                    env.block.basefee       = U256::from(100_000_000u64);
                    env.tx.caller           = caller;
                    env.tx.transact_to      = TransactTo::Call(contract);
                    env.tx.data             = calldata.into();
                    env.tx.gas_limit        = 5_000_000u64;
                    env.tx.value            = U256::ZERO;
                    env.tx.gas_price        = U256::from(100_000_000u64);
                })
                .build();

            let result = evm.transact()
                .map_err(|e| anyhow::anyhow!("EVM execution error: {:?}", e))?;
            Ok(result.result)
        });
        // 5-секундный таймаут: с прогретым кешем симуляция занимает 0.5-1.5 сек.
        // 5 сек — запас на случай медленного RPC.
        let exec_result = match tokio::time::timeout(
            std::time::Duration::from_secs(5),
            sim_future,
        ).await {
            Ok(result) => result??,
            Err(_) => return Err(anyhow::anyhow!("REVM simulation timeout (>5s)")),
        };

        // ── Разбор результата ─────────────────────────────────────
        match exec_result {
            ExecutionResult::Success { .. } => {
                info!(
                    loan_eth   = format!("{:.4}", loan_eth),
                    slippage   = format!("{:.4}%", total_slippage * 100.0),
                    profit_usd = format!("${:.4}", profit_usd),
                    "✅ REVM симуляция прошла — отправляем"
                );
                Ok(SimulationResult {
                    success:              true,
                    reason:               "OK".to_string(),
                    estimated_profit_usd: profit_usd,
                    real_amount_out:      loan_raw_f,
                    slippage_pct:         total_slippage * 100.0,
                })
            }
            ExecutionResult::Revert { output, .. } => {
                let reason = decode_revert(&output);
                tracing::debug!(reason = %reason, loan_eth = format!("{:.4}", loan_eth), "REVM REVERT");
                Ok(SimulationResult {
                    success:              false,
                    reason,
                    estimated_profit_usd: profit_usd,
                    real_amount_out:      0.0,
                    slippage_pct:         total_slippage * 100.0,
                })
            }
            ExecutionResult::Halt { reason, gas_used } => {
                warn!(reason = format!("{:?}", reason), gas_used, "⚠️ REVM HALT");
                Ok(SimulationResult {
                    success:              false,
                    reason:               format!("EVM halt: {:?}", reason),
                    estimated_profit_usd: profit_usd,
                    real_amount_out:      0.0,
                    slippage_pct:         total_slippage * 100.0,
                })
            }
        }
    }
}

// Декодирует причину revert: Solidity Panic или Error(string)
fn decode_revert(output: &Bytes) -> String {
    let b = output.as_ref();

    if b.len() >= 36 && b[..4] == [0x4e, 0x48, 0x7b, 0x71] {
        let code = u32::from_be_bytes([b[32], b[33], b[34], b[35]]);
        let desc = match code {
            0x01 => "assert failed",
            0x11 => "arithmetic overflow/underflow",
            0x12 => "division by zero",
            0x21 => "invalid enum",
            0x32 => "array out of bounds",
            0x41 => "out of memory",
            _    => "unknown panic",
        };
        return format!("Panic 0x{:02x}: {}", code, desc);
    }

    if b.len() > 68 && b[..4] == [0x08, 0xc3, 0x79, 0xa0] {
        let len = u32::from_be_bytes([b[64], b[65], b[66], b[67]]) as usize;
        if b.len() >= 68 + len {
            if let Ok(s) = std::str::from_utf8(&b[68..68 + len]) {
                return format!("revert: {}", s);
            }
        }
    }

    format!("revert 0x{}", hex::encode(b))
}

fn encode_swap_step(pool: Address, token_in: Address, token_out: Address, fee: u32) -> Vec<u8> {
    let mut buf = Vec::with_capacity(63);
    buf.extend_from_slice(pool.as_slice());
    buf.extend_from_slice(token_in.as_slice());
    buf.extend_from_slice(token_out.as_slice());
    buf.extend_from_slice(&fee.to_be_bytes()[1..]);
    buf
}
