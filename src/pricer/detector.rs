use alloy::primitives::{address, Address};
use std::collections::HashMap;
use crate::streams::price::PoolPrice;
use tracing::{info, debug};

// Константы адресов — compile-time, не парсятся в hot path на каждый блок.
const WETH: Address = address!("4200000000000000000000000000000000000006");
const USDC: Address = address!("833589fcd6edb6e08f4c7c32d4f71b54bda02913");

/// Консервативный fallback цены ETH в USD — используется когда нет WETH/USDC пула в списке.
/// Намеренно ниже рыночной (~$2100) чтобы не переоценивать прибыль арбов.
/// Синхронизирован с main.rs (одно значение → нет расхождений в расчётах).
pub const ETH_PRICE_FALLBACK: f64 = 1800.0;

// ─────────────────────────────────────────────────────────────────
// Типы
// ─────────────────────────────────────────────────────────────────

#[derive(Debug, Clone)]
pub enum ArbRoute {
    /// A→B в пуле1, B→A в пуле2
    Direct {
        pool_buy:  PoolPrice,
        pool_sell: PoolPrice,
    },
    /// A→B→C→A через три пула
    Triangle {
        pool1: PoolPrice,  // A→B
        pool2: PoolPrice,  // B→C
        pool3: PoolPrice,  // C→A
        token_a: Address,
        token_b: Address,
        token_c: Address,
    },
}

// Список flash-loanable токенов больше НЕ хардкодится здесь.
// Он тянется динамически из Aave V3 getReservesList() при старте
// (см. crate::aave::fetch_flash_tokens) и хранится в ArbDetector.flash_tokens.

#[derive(Debug, Clone)]
pub struct ArbOpportunity {
    pub route:                  ArbRoute,
    pub estimated_profit_usd:   f64,
    pub optimal_loan_eth:       f64,   // размер займа в единицах flash_loan_asset
    pub pool_buy:               PoolPrice,
    pub pool_sell:              PoolPrice,
    pub price_diff:             f64,
    // ── Флешлоан ─────────────────────────────────────────────────
    pub flash_loan_asset:       Address, // токен займа (WETH / USDC / cbBTC / ...)
    pub flash_loan_decimals:    i32,     // decimals этого токена
    pub flash_loan_is_token0:   bool,    // true = flash_loan_asset == pool.token0
    pub asset_price_usd:        f64,     // цена токена займа в USD
    pub eth_price_usd:          f64,     // цена ETH в USD (для газ/priority fee расчётов)
}

/// Реалистичные оценки газа для Base mainnet (в units, не wei).
/// 2-hop flash loan arb: ~300k gas. 3-hop triangle: ~420k gas.
const GAS_UNITS_DIRECT:   u64 = 300_000;
const GAS_UNITS_TRIANGLE: u64 = 420_000;

pub struct ArbDetector {
    pub min_diff_pct:      f64,
    pub flashloan_fee:     f64,
    pub triangle_enabled:  bool,
    /// Прямой арб (env DIRECT_ARB_ENABLED). Можно ВЫКЛЮЧИТЬ, чтобы не жечь газ на
    /// мажорах, которые гарантированно проигрываются по латентности, и зарезервировать
    /// газ под треугольники (менее контестные). Доказано логом 2026-06-25: прямой арб
    /// прошёл sim, ревертнул on-chain (−$7.35) и каннибализировал газ треугольника $26.
    pub direct_enabled:    bool,
    /// Flash-loanable токены Aave V3 (адрес, decimals) — динамически из getReservesList.
    pub flash_tokens:      Vec<(Address, i32)>,
}

impl ArbDetector {
    pub fn new(
        min_diff_pct: f64,
        flashloan_fee_bps: u32,
        flash_tokens: Vec<(Address, i32)>,
        triangle_enabled: bool,
        direct_enabled: bool,
    ) -> Self {
        // triangle_enabled / direct_enabled — флаги из конфига (env TRIANGLE_ENABLED /
        // DIRECT_ARB_ENABLED). Прямой можно отключить, чтобы не жечь газ на проигрышных
        // по латентности мажорах и зарезервировать газ под треугольники.
        Self {
            min_diff_pct,
            flashloan_fee: flashloan_fee_bps as f64 / 10_000.0,
            triangle_enabled,
            direct_enabled,
            flash_tokens,
        }
    }


    /// `gas_price_gwei` — текущая цена газа (base_fee + priority) в гвей.
    /// Обновляется из main.rs каждые ~10 секунд через get_fee_history.
    pub fn find_arb(&self, prices: &[PoolPrice], gas_price_gwei: f64) -> Option<ArbOpportunity> {
        if prices.len() < 2 { return None; }

        let mut best: Option<ArbOpportunity> = None;
        let mut best_profit = 0.0f64;

        if self.direct_enabled {
            if let Some(opp) = self.find_direct_arb(prices, gas_price_gwei) {
                if opp.estimated_profit_usd > best_profit {
                    best_profit = opp.estimated_profit_usd;
                    best = Some(opp);
                }
            }
        }

        if self.triangle_enabled {
            if let Some(opp) = self.find_triangle_arb(prices, gas_price_gwei) {
                if opp.estimated_profit_usd > best_profit {
                    best_profit = opp.estimated_profit_usd;
                    best = Some(opp);
                }
            }
        }

        best
    }

    // ─────────────────────────────────────────────────────────────
    // Прямой арбитраж: pool1(A/B) vs pool2(A/B)
    // ─────────────────────────────────────────────────────────────

    fn find_direct_arb(&self, prices: &[PoolPrice], gas_price_gwei: f64) -> Option<ArbOpportunity> {
        let mut best: Option<ArbOpportunity> = None;
        let mut best_profit = 0.0f64;

        let weth_addr = WETH;
        let eth_price = estimate_eth_price(prices);

        // O(n) группировка по паре токенов вместо O(n²) двойного цикла.
        // При 100 пулах и ~30 уникальных парах: 30 сравнений вместо 4950.
        // Включаем V2 пулы (Aerodrome volatile/stable): для них ликвидность в reserve0/reserve1.
        let mut by_pair: HashMap<(Address, Address), Vec<usize>> = HashMap::new();
        for (i, p) in prices.iter().enumerate() {
            let has_liquidity = if p.is_v3 { p.liquidity > 0 } else { p.reserve0 > 0 };
            if !has_liquidity { continue; }
            by_pair.entry((p.token0, p.token1)).or_default().push(i);
        }

        for (_, indices) in &by_pair {
            if indices.len() < 2 { continue; }

            for &i in indices {
                for &j in indices {
                    if i >= j { continue; }
                    let p1 = &prices[i];
                    let p2 = &prices[j];

                    // Явная проверка совпадения токенов — защита от кросс-пар ошибок
                    // когда subgraph возвращает пулы с неправильными token адресами.
                    // by_pair группирует по адресам из PoolConfig, но если subgraph
                    // вернул WETH/cbBTC с token1=AERO — такая пара попадёт в (WETH,AERO)
                    // группу и создаст фантомный арб с реальным WETH/AERO пулом.
                    if p1.token0 != p2.token0 || p1.token1 != p2.token1 { continue; }

                // FIX BUG-1: сравниваем только пулы, наблюдённые в ОДНОМ блоке.
                // Иначе свежесвопнутый пул (быстрый путь по событию) сравнивается с
                // протухшей ценой другого пула из кэша → фантомный спред, который
                // исчезает при свежей перепроверке (detected=0.33% / fresh=0.001%).
                // Это главная причина «99 найдено / 0 исполнено».
                if p1.updated_at_block == 0 || p1.updated_at_block != p2.updated_at_block {
                    continue;
                }

                let ratio = p1.price.max(p2.price) / p1.price.min(p2.price);
                // > 1.50 = стейлвый фид. Старый порог 1.15 отрезал реальные арбы
                // при crash/pump на 15-20% (частые события на мем-токенах).
                if ratio <= 1.0 || ratio > 1.50 {
                    continue;
                }

                let (cheap, expensive) = if p1.price < p2.price {
                    (p1, p2)
                } else {
                    (p2, p1)
                };

                let diff_pct = (expensive.price - cheap.price) / cheap.price * 100.0;

                // D4: порог зависит от fee пары. break-even = fee_buy + fee_sell + flashloan_fee.
                // Для ультранизких fee-пар (стейблы/LST: 0.01%+0.01%+0.05%=0.07%) порог
                // намного ниже flat-0.15%, для дорогих пар ограничен сверху min_diff_pct.
                // Это лишь быстрый пре-фильтр — точную экономику проверяют net_diff>0 и profit>=$3.
                let breakeven_pct = (cheap.fee_tier + expensive.fee_tier + self.flashloan_fee) * 100.0;
                let eff_min = (breakeven_pct * 1.3).clamp(0.04, self.min_diff_pct);
                if diff_pct < eff_min {
                    debug!(
                        pair = format!("{} vs {}", cheap.label, expensive.label),
                        diff = format!("{:.4}%", diff_pct),
                        min  = format!("{:.4}%", eff_min),
                        "Прямой арб: ниже минимума"
                    );
                    continue;
                }

                let flashloan_fee = self.flashloan_fee;
                // Мультипликативная формула: учитывает compound эффект комиссий.
                // ratio = сколько дорогой пул "стоит" относительно дешёвого.
                // net_diff = прибыль на единицу займа после всех комиссий (>0 = выгодно).
                let ratio    = 1.0 + diff_pct / 100.0;
                let net_diff = (1.0 - cheap.fee_tier) * (1.0 - expensive.fee_tier) * ratio
                    - (1.0 + flashloan_fee);
                let gas_cost_eth = GAS_UNITS_DIRECT as f64 * gas_price_gwei * 1e-9;

                if net_diff <= 0.0 {
                    debug!(
                        pair     = format!("{} vs {}", cheap.label, expensive.label),
                        net_diff = format!("{:.4}%", net_diff * 100.0),
                        "Прямой арб: поглощён комиссиями"
                    );
                    continue;
                }

                // Определяем токен займа из Aave whitelist
                let (flash_asset, flash_dec) = match find_flash_loan_asset(
                    cheap.token0, cheap.token1, weth_addr, &self.flash_tokens
                ) {
                    Some(x) => x,
                    None    => continue, // ни один токен пары не поддерживается Aave
                };
                let flash_is_token0  = flash_asset == cheap.token0;
                let asset_price_usd  = estimate_asset_price(prices, flash_asset, eth_price);
                let asset_scale      = 10f64.powi(flash_dec);
                let gas_cost_asset   = gas_cost_eth * eth_price / asset_price_usd;

                let optimal_loan = calculate_optimal_loan(
                    cheap, expensive, flashloan_fee, gas_cost_asset,
                    eth_price, flash_asset, flash_dec, asset_price_usd,
                );
                if optimal_loan <= 0.0 { continue; }

                // Реальная прибыль через V3 exact math или CPMM fallback
                //
                // Правильный порядок арбитража:
                //   1. ЗАНИМАЕМ flash_loan_asset
                //   2. ПОКУПАЕМ другой токен на ДЕШЁВОМ пуле (cheap)
                //   3. ПРОДАЁМ другой токен на ДОРОГОМ пуле (expensive)
                //   4. Возвращаем займ + fee, остаток = прибыль
                //
                // buy_zfo  = направление на cheap: flash_asset→other
                // sell_zfo = направление на expensive: other→flash_asset (обратное)
                // ── Направление свопа (FIX BUG-2) ──────────────────────────
                // Прибыльный цикл определяется ЦЕНОЙ, а не тем какой токен занят:
                //   token0 → token1 делаем на ДОРОГОМ пуле (больше token1 на выходе),
                //   token1 → token0 делаем на ДЕШЁВОМ пуле (больше token0 на выходе).
                // Flash-актив задаёт лишь ПОРЯДОК шагов (стартовый/конечный токен):
                //   flash = token0: шаг1 token0→token1 на EXPENSIVE, шаг2 token1→token0 на CHEAP
                //   flash = token1: шаг1 token1→token0 на CHEAP,     шаг2 token0→token1 на EXPENSIVE
                // Старый код всегда делал шаг1 на cheap → для flash=token0 это убыточная
                // (инвертированная) сторона: back/loan = P_cheap/P_exp < 1 → revert on-chain.
                let zfo1 =  flash_is_token0; // направление шага 1 (zero_for_one)
                let zfo2 = !flash_is_token0; // направление шага 2
                let (step1, step2): (&PoolPrice, &PoolPrice) =
                    if flash_is_token0 { (expensive, cheap) } else { (cheap, expensive) };

                let use_v3 = step1.is_v3 && step1.sqrt_price_x96 > 0
                          && step2.is_v3 && step2.sqrt_price_x96 > 0;

                let profit_asset = if use_v3 {
                    let mid  = crate::math::v3::simulate_swap(
                        optimal_loan * asset_scale,
                        step1.sqrt_price_x96, step1.liquidity, step1.fee_tier, zfo1,
                        step1.tick, step1.tick_spacing,
                    );
                    let back = crate::math::v3::simulate_swap(
                        mid,
                        step2.sqrt_price_x96, step2.liquidity, step2.fee_tier, zfo2,
                        step2.tick, step2.tick_spacing,
                    );
                    back / asset_scale - optimal_loan * (1.0 + flashloan_fee) - gas_cost_asset
                } else {
                    let (v1_0, v1_1) = virtual_reserves(step1);
                    let (v2_0, v2_1) = virtual_reserves(step2);
                    if v1_0 > 0.0 && v1_1 > 0.0 && v2_0 > 0.0 && v2_1 > 0.0 {
                        // zfo=true → token0→token1 → in=reserve0, out=reserve1
                        let mid  = if zfo1 { v3_amount_out(optimal_loan * asset_scale, v1_0, v1_1, step1.fee_tier) }
                                   else   { v3_amount_out(optimal_loan * asset_scale, v1_1, v1_0, step1.fee_tier) };
                        let back = if zfo2 { v3_amount_out(mid, v2_0, v2_1, step2.fee_tier) }
                                   else   { v3_amount_out(mid, v2_1, v2_0, step2.fee_tier) };
                        back / asset_scale - optimal_loan * (1.0 + flashloan_fee) - gas_cost_asset
                    } else {
                        // Нет данных о ликвидности → не можем достоверно оценить.
                        // НЕ эмитим фантомную прибыль (старый `loan*net_diff` рисовал
                        // несуществующий профит из mid-price без учёта slippage).
                        f64::NEG_INFINITY
                    }
                };
                let profit_usd = profit_asset * asset_price_usd;

                // $3.00 минимум: газ прямого арба ~$1.44 (360k × 2 gwei × $2k) + 2x буфер.
                // $1 не хватает: при движении цены за 400ms вся прибыль исчезает.
                if profit_usd < 3.00 { continue; }

                // МАРЖА к займу (FIX фантомов 2026-06-18): прибыль должна быть ≥0.15% от размера
                // займа, а не просто $3 абсолютных. На больших займах $3 — это 0.02% (бритвенно),
                // и симуляция съедает это проскальзыванием → on-chain «Insufficient for repay».
                // Требуя реальную маржу, отсекаем фантомы (детект $5-13 на 10 ETH = 0.03-0.07%),
                // оставляя арбы с настоящим запасом, который переживёт неточность симуляции.
                const MIN_PROFIT_MARGIN: f64 = 0.0010; // 0.10% от займа (смягчено 0.15→0.10 2026-06-19)
                if profit_asset < optimal_loan * MIN_PROFIT_MARGIN {
                    debug!(
                        pair   = format!("{} vs {}", cheap.label, expensive.label),
                        margin = format!("{:.4}%", profit_asset / optimal_loan.max(1e-9) * 100.0),
                        "Прямой арб: маржа ниже 0.15% от займа (фантом-фильтр)"
                    );
                    continue;
                }

                if profit_usd > best_profit {
                    best_profit = profit_usd;
                    best = Some(ArbOpportunity {
                        route: ArbRoute::Direct {
                            pool_buy:  cheap.clone(),
                            pool_sell: expensive.clone(),
                        },
                        estimated_profit_usd: profit_usd,
                        optimal_loan_eth:     optimal_loan,
                        pool_buy:             cheap.clone(),
                        pool_sell:            expensive.clone(),
                        price_diff:           diff_pct,
                        flash_loan_asset:     flash_asset,
                        flash_loan_decimals:  flash_dec,
                        flash_loan_is_token0: flash_is_token0,
                        asset_price_usd,
                        eth_price_usd:        eth_price,
                    });
                }
                    } // for &j
                } // for &i
            } // for (_, indices)

        best
    }

    // ─────────────────────────────────────────────────────────────
    // Треугольный арбитраж: pool1(A/B) → pool2(B/C) → pool3(C/A)
    //
    // Логика:
    //   1. Занимаем X токенов A (flashloan)
    //   2. Меняем A→B через pool1
    //   3. Меняем B→C через pool2
    //   4. Меняем C→A через pool3
    //   5. Возвращаем займ, остаток — прибыль
    // ─────────────────────────────────────────────────────────────

    fn find_triangle_arb(&self, prices: &[PoolPrice], gas_price_gwei: f64) -> Option<ArbOpportunity> {
        let mut best: Option<ArbOpportunity> = None;
        let mut best_profit = 0.0f64;

        let weth_addr = WETH;

        // Вычисляем один раз — не внутри O(n³) цикла
        let eth_price = estimate_eth_price(prices);
        let gas_cost_eth = GAS_UNITS_TRIANGLE as f64 * gas_price_gwei * 1e-9;

        // Граф-индекс: token → индексы пулов (только V3 с ликвидностью).
        // Сложность итерации: O(P_weth × D_b × D_c) вместо O(n³).
        // При 15 пулах: ~60 итераций вместо 3375.
        // При 50 пулах: ~300 итераций вместо 125 000.
        let mut token_to_pools: HashMap<Address, Vec<usize>> = HashMap::new();
        for (i, p) in prices.iter().enumerate() {
            if !p.is_v3 || p.liquidity == 0 { continue; }
            token_to_pools.entry(p.token0).or_default().push(i);
            token_to_pools.entry(p.token1).or_default().push(i);
        }

        let empty: Vec<usize> = Vec::new();
        let weth_pools = token_to_pools.get(&weth_addr).unwrap_or(&empty);

        for &i in weth_pools {
            let p1 = &prices[i]; // A→B (стартовый пул, содержит WETH)

            // WETH может быть token0 или token1 (Fix #2)
            let (token_a, token_b) = if p1.token0 == weth_addr {
                (p1.token0, p1.token1)
            } else {
                (p1.token1, p1.token0)
            };

            let b_pools = token_to_pools.get(&token_b).unwrap_or(&empty);

            for &j in b_pools {
                if j == i { continue; }
                let p2 = &prices[j]; // B→C

                // token_c = токен из p2 который не является token_b
                let token_c = if p2.token0 == token_b { p2.token1 } else { p2.token0 };

                // token_c не должен замыкать цепочку раньше времени
                if token_c == token_a { continue; }

                let c_pools = token_to_pools.get(&token_c).unwrap_or(&empty);

                for &k in c_pools {
                    if k == i || k == j { continue; }
                    let p3 = &prices[k]; // C→A

                    // p3 из c_pools гарантированно содержит token_c.
                    // Проверяем только что p3 также содержит token_a (WETH).
                    let p3_has_a = p3.token0 == token_a || p3.token1 == token_a;
                    if !p3_has_a { continue; }

                    // Все три пула должны быть разными контрактами
                    if p1.pool_address == p2.pool_address
                        || p1.pool_address == p3.pool_address
                        || p2.pool_address == p3.pool_address
                    {
                        continue;
                    }

                    // FIX BUG-1: все три пула должны быть наблюдены в одном блоке.
                    if p1.updated_at_block == 0
                        || p1.updated_at_block != p2.updated_at_block
                        || p2.updated_at_block != p3.updated_at_block
                    {
                        continue;
                    }

                    // ── Расчёт прибыли треугольника ──────────────
                    //
                    // price_ab = цена B в единицах A (сколько B за 1 A)
                    // price_bc = цена C в единицах B
                    // price_ca = цена A в единицах C
                    //
                    // Прибыль = price_ab * price_bc * price_ca - 1
                    // Если > 0, арбитраж прибылен до комиссий

                    let price_ab = get_price_a_to_b(p1, token_a, token_b);
                    let price_bc = get_price_a_to_b(p2, token_b, token_c);
                    let price_ca = get_price_a_to_b(p3, token_c, token_a);

                    if price_ab <= 0.0 || price_bc <= 0.0 || price_ca <= 0.0 {
                        continue;
                    }

                    // Gross profit ratio: сколько A получаем за 1 A
                    let gross_ratio = price_ab * price_bc * price_ca;

                    // Должен быть > 1 (иначе убыток)
                    if gross_ratio <= 1.0 {
                        continue;
                    }

                    let gross_profit_pct = (gross_ratio - 1.0) * 100.0;

                    // Мультипликативная формула для 3-hop:
                    // net_diff = (1-f1)×(1-f2)×(1-f3)×gross_ratio - (1+flash_fee)
                    // gross_ratio уже вычислен как price_ab × price_bc × price_ca.
                    // Require at least 0.5% gross spread above fees for triangle —
                    // 3x min_diff_pct because 3 hops compound slippage.
                    // Eliminates noise-driven arbs that look profitable in simulation
                    // but revert on-chain due to stale prices.
                    if gross_profit_pct < self.min_diff_pct * 3.0 { continue; }

                    let flashloan_fee = self.flashloan_fee;
                    let net_diff = (1.0 - p1.fee_tier)
                        * (1.0 - p2.fee_tier)
                        * (1.0 - p3.fee_tier)
                        * gross_ratio
                        - (1.0 + flashloan_fee);

                    if net_diff <= 0.0 {
                        debug!(
                            route    = format!("{} → {} → {}", p1.label, p2.label, p3.label),
                            gross    = format!("{:.4}%", gross_profit_pct),
                            net_diff = format!("{:.4}%", net_diff * 100.0),
                            "Треугольник: поглощён комиссиями"
                        );
                        continue;
                    }

                    // Golden section для 3-hop цепочки через virtual reserves
                    let optimal_loan = optimal_loan_triangle(
                        p1, token_a, token_b,
                        p2, token_b, token_c,
                        p3, token_c, token_a,
                        flashloan_fee,
                        gas_cost_eth,
                        eth_price,
                    );
                    if optimal_loan <= 0.0 { continue; }

                    // Реальная прибыль через AMM-математику
                    let profit_eth = triangle_profit(
                        optimal_loan,
                        p1, token_a, token_b,
                        p2, token_b, token_c,
                        p3, token_c, token_a,
                        flashloan_fee,
                        gas_cost_eth,
                    );
                    let profit_usd   = profit_eth * eth_price;

                    // $10 minimum (было $15, снижено 2026-07-05 вместе с кэпом займа 5→3 ETH):
                    // при меньшем займе прибыль просаживается, и $15 отфильтровал бы большинство
                    // реальных треугольников. При триангл-биде (floor 15%) цена фейла ~$2-3 →
                    // $10 это всё ещё 3-4× газа. Haircut 4%/тик уже консервирует оценку.
                    if profit_usd < 10.00 { continue; }

                    if profit_usd > best_profit {
                        best_profit = profit_usd;
                        // token_a == weth_addr гарантировано фильтром выше.
                        // flash_loan_is_token0: true если WETH является token0 пула p1.
                        // Может быть false для пулов типа cbETH/WETH (cbETH < WETH по адресу).
                        best = Some(ArbOpportunity {
                            route: ArbRoute::Triangle {
                                pool1:   p1.clone(),
                                pool2:   p2.clone(),
                                pool3:   p3.clone(),
                                token_a,
                                token_b,
                                token_c,
                            },
                            estimated_profit_usd: profit_usd,
                            optimal_loan_eth:     optimal_loan,
                            pool_buy:   p1.clone(),
                            pool_sell:  p3.clone(),
                            price_diff: gross_profit_pct,
                            flash_loan_asset:     weth_addr,
                            flash_loan_decimals:  18,
                            flash_loan_is_token0: p1.token0 == weth_addr,
                            asset_price_usd:      eth_price,
                            eth_price_usd:        eth_price,
                        });
                    }
                }
            }
        }

        best
    }
}

// ─────────────────────────────────────────────────────────────────
// Вспомогательные функции
// ─────────────────────────────────────────────────────────────────

/// Цена token_in → token_out через данный пул
/// Возвращает сколько token_out получим за 1 token_in
fn get_price_a_to_b(pool: &PoolPrice, token_in: Address, token_out: Address) -> f64 {
    if pool.token0 == token_in && pool.token1 == token_out {
        // pool.price = token1 per token0 → это и есть наша цена
        pool.price
    } else if pool.token0 == token_out && pool.token1 == token_in {
        // Обратное направление
        if pool.price > 0.0 { 1.0 / pool.price } else { 0.0 }
    } else {
        0.0
    }
}

/// Грубая оценка цены ETH в USD из доступных пулов
/// Ищем WETH/USDC пул
fn estimate_eth_price(prices: &[PoolPrice]) -> f64 {
    for p in prices {
        if (p.token0 == WETH && p.token1 == USDC)
            || (p.token0 == USDC && p.token1 == WETH)
        {
            if p.token0 == WETH {
                return p.price; // USDC per WETH
            } else {
                return if p.price > 0.0 { 1.0 / p.price } else { ETH_PRICE_FALLBACK };
            }
        }
    }

    // Fallback если нет WETH/USDC пула в списке
    ETH_PRICE_FALLBACK
}

/// Точный расчёт amountOut для V3 пула по формулам Uniswap V3 whitepaper.
///
/// Использует sqrtPriceX96 и ликвидность L напрямую — без аппроксимации виртуальными резервами.
/// CPMM-аппроксимация для V2 пулов (getReserves).
/// Используется как fallback когда sqrtPriceX96 недоступен.
// v3_amount_out_exact удалён — заменена tick-aware версией в math/v3.rs

/// Устаревшая CPMM-аппроксимация через виртуальные резервы — используется только
/// для треугольного арба где нет sqrtPriceX96 в промежуточных вызовах.
fn virtual_reserves(pool: &PoolPrice) -> (f64, f64) {
    if pool.is_v3 {
        if pool.liquidity == 0 || pool.price <= 0.0 { return (0.0, 0.0); }
        let price_raw = pool.price * 10f64.powi(pool.decimals1 - pool.decimals0);
        let sqrt_p    = price_raw.sqrt();
        let l         = pool.liquidity as f64;
        (l / sqrt_p, l * sqrt_p)
    } else {
        (pool.reserve0 as f64, pool.reserve1 as f64)
    }
}

/// Обёртка для обратной совместимости с треугольным арбом
fn v3_amount_out(amount_in: f64, reserve_in: f64, reserve_out: f64, fee: f64) -> f64 {
    if amount_in <= 0.0 || reserve_in <= 0.0 || reserve_out <= 0.0 { return 0.0; }
    let ai = amount_in * (1.0 - fee);
    ai * reserve_out / (reserve_in + ai)
}

/// Golden-section search: ищет x в [a, b] максимизирующий f(x)
/// Сходится за ~50 итераций при tol=1e-4
fn golden_section(f: impl Fn(f64) -> f64, mut a: f64, mut b: f64, tol: f64) -> f64 {
    const PHI: f64 = 0.618_033_988_749_895;
    let mut c = b - PHI * (b - a);
    let mut d = a + PHI * (b - a);
    let mut fc = f(c);
    let mut fd = f(d);
    while (b - a).abs() > tol {
        if fc < fd {
            a = c; c = d; fc = fd;
            d = a + PHI * (b - a); fd = f(d);
        } else {
            b = d; d = c; fd = fc;
            c = b - PHI * (b - a); fc = f(c);
        }
    }
    (a + b) / 2.0
}

/// ETH-эквивалент глубины пула: ищем WETH или USDC сторону и нормируем.
/// Результат используется как верхняя граница для размера займа.
fn pool_depth_eth(pool: &PoolPrice, vr0: f64, vr1: f64, eth_price: f64) -> f64 {
    let dec0 = 10f64.powi(pool.decimals0);
    let dec1 = 10f64.powi(pool.decimals1);

    if pool.token0 == WETH {
        vr0 / dec0
    } else if pool.token1 == WETH {
        vr1 / dec1
    } else if pool.token0 == USDC && eth_price > 0.0 {
        vr0 / dec0 / eth_price
    } else if pool.token1 == USDC && eth_price > 0.0 {
        vr1 / dec1 / eth_price
    } else {
        (vr0 / dec0).min(vr1 / dec1)
    }
}

/// Оптимальный займ через golden section + AMM-математику.
/// Верхняя граница поиска = 20% от глубины мелкого пула в цепочке.
/// Работает для любого flash loan токена (WETH, USDC, cbBTC, ...).
fn calculate_optimal_loan(
    cheap:          &PoolPrice,
    expensive:      &PoolPrice,
    flashloan_fee:  f64,
    gas_cost_asset: f64,  // стоимость газа в единицах base token
    eth_price:      f64,
    base_token:     Address,
    asset_decimals: i32,
    asset_price_usd: f64,
) -> f64 {
    let (vr_buy_t0, vr_buy_t1) = virtual_reserves(cheap);
    let (vr_sell_t0, vr_sell_t1) = virtual_reserves(expensive);

    let asset_scale  = 10f64.powi(asset_decimals);
    // Коэффициент перевода ETH → единицы base token
    let eth_to_asset = if asset_price_usd > 0.0 { eth_price / asset_price_usd } else { 1.0 };

    // Нет данных о ликвидности — консервативный fallback (мультипликативная формула)
    if vr_buy_t0 <= 0.0 || vr_sell_t0 <= 0.0 {
        let ratio = expensive.price / cheap.price;
        let net = (1.0 - cheap.fee_tier) * (1.0 - expensive.fee_tier) * ratio
            - (1.0 + flashloan_fee);
        return if net > 0.005 { 5.0 * eth_to_asset }
            else if net > 0.002 { 2.0 * eth_to_asset }
            else if net > 0.001 { 0.5 * eth_to_asset }
            else { 0.0 }
    }

    // Глубина пула в ETH → конвертируем в единицы base token.
    // КОНСЕРВАТИВНЕЕ (2026-06-18): кэп 10→5 ETH, доля глубины 20%→12%. Причина: virtual_reserves
    // ЗАВЫШАЮТ глубину концентрированных V3-пулов (cbBTC), из-за чего golden-section упирался в
    // кэп 10 ETH, а на таком размере реальный своп проскальзывает в разы сильнее симуляции →
    // фантомные «Insufficient for repay». Меньший займ = точнее симуляция = реальнее исполнение.
    let sell_depth = pool_depth_eth(expensive, vr_sell_t0, vr_sell_t1, eth_price) * eth_to_asset;
    let buy_depth  = pool_depth_eth(cheap,     vr_buy_t0,  vr_buy_t1,  eth_price) * eth_to_asset;
    let max_asset  = 6.0 * eth_to_asset; // эквивалент 6 ETH (смягчено 5→6 2026-06-19)
    let search_max = (sell_depth.min(buy_depth) * 0.15).max(0.001).min(max_asset);

    // ── Направление свопа — ТА ЖЕ логика что и в find_direct_arb (FIX BUG-2) ──
    // token0→token1 на EXPENSIVE, token1→token0 на CHEAP; flash-актив задаёт порядок.
    let flash_is_token0 = base_token == cheap.token0;
    let zfo1 =  flash_is_token0;
    let zfo2 = !flash_is_token0;
    let (step1, step2): (&PoolPrice, &PoolPrice) =
        if flash_is_token0 { (expensive, cheap) } else { (cheap, expensive) };
    let (v1_0, v1_1) = virtual_reserves(step1);
    let (v2_0, v2_1) = virtual_reserves(step2);

    let use_exact_v3 = step1.is_v3 && step1.sqrt_price_x96 > 0
                    && step2.is_v3 && step2.sqrt_price_x96 > 0;

    let profit_fn = |x_amount: f64| -> f64 {
        let x_raw = x_amount * asset_scale;

        let back = if use_exact_v3 {
            let mid = crate::math::v3::simulate_swap(
                x_raw, step1.sqrt_price_x96, step1.liquidity, step1.fee_tier, zfo1,
                step1.tick, step1.tick_spacing,
            );
            crate::math::v3::simulate_swap(
                mid, step2.sqrt_price_x96, step2.liquidity, step2.fee_tier, zfo2,
                step2.tick, step2.tick_spacing,
            )
        } else {
            let mid  = if zfo1 { v3_amount_out(x_raw, v1_0, v1_1, step1.fee_tier) }
                       else   { v3_amount_out(x_raw, v1_1, v1_0, step1.fee_tier) };
            if zfo2 { v3_amount_out(mid, v2_0, v2_1, step2.fee_tier) }
            else   { v3_amount_out(mid, v2_1, v2_0, step2.fee_tier) }
        };

        back / asset_scale - x_amount * (1.0 + flashloan_fee) - gas_cost_asset
    };

    let optimal = golden_section(profit_fn, 0.001, search_max, 1e-4);
    if profit_fn(optimal) <= 0.0 { return 0.0; }
    optimal.max(0.001).min(search_max)
}

/// Определяет токен займа для пары из Aave whitelist.
/// Предпочитает WETH если оба токена поддерживаются.
pub fn find_flash_loan_asset(
    token0:       Address,
    token1:       Address,
    weth:         Address,
    flash_tokens: &[(Address, i32)],
) -> Option<(Address, i32)> {
    let mut result: Option<(Address, i32)> = None;
    for (addr, dec) in flash_tokens {
        if *addr == token0 || *addr == token1 {
            match result {
                None                     => result = Some((*addr, *dec)),
                Some(_) if *addr == weth => result = Some((*addr, *dec)), // WETH приоритетнее
                _                        => {}
            }
        }
    }
    result
}

/// Возвращает цену токена в USD.
/// Для WETH — eth_price, для USDC — 1.0, для остальных ищет пул с WETH/USDC.
pub fn estimate_asset_price(prices: &[PoolPrice], asset: Address, eth_price: f64) -> f64 {
    const USDBC: Address = address!("d9aaec86b65d86f6a7b5b1b0c42ffa531710b6ca");

    if asset == WETH                  { return eth_price; }
    if asset == USDC || asset == USDBC { return 1.0; }

    for p in prices {
        if p.price <= 0.0 { continue; }
        if p.token0 == asset && p.token1 == WETH { return p.price * eth_price; }
        if p.token1 == asset && p.token0 == WETH { return eth_price / p.price;  }
        if p.token0 == asset && p.token1 == USDC { return p.price;              }
        if p.token1 == asset && p.token0 == USDC { return 1.0 / p.price;        }
    }
    eth_price // fallback для staked ETH вариантов
}

/// Свап через пул с учётом направления токенов.
/// V3 пулы: использует точную tick-aware математику из math/v3.rs.
/// V2 / нет данных: CPMM fallback через виртуальные резервы.
fn swap_through(
    amount_in: f64,
    pool:      &PoolPrice,
    token_in:  Address,
) -> f64 {
    if pool.is_v3 && pool.sqrt_price_x96 > 0 && pool.liquidity > 0 && amount_in > 0.0 {
        let zero_for_one = token_in == pool.token0;
        let out = crate::math::v3::simulate_swap(
            amount_in,
            pool.sqrt_price_x96,
            pool.liquidity,
            pool.fee_tier,
            zero_for_one,
            pool.tick,
            pool.tick_spacing,
        );
        if out > 0.0 { return out; }
    }
    let (vr0, vr1) = virtual_reserves(pool);
    if vr0 <= 0.0 || vr1 <= 0.0 { return 0.0; }
    if token_in == pool.token0 {
        v3_amount_out(amount_in, vr0, vr1, pool.fee_tier)
    } else {
        v3_amount_out(amount_in, vr1, vr0, pool.fee_tier)
    }
}

/// Функция прибыли для 3-hop цепочки (в ETH)
fn triangle_profit(
    x_eth:        f64,
    p1: &PoolPrice, ta: Address, tb: Address,
    p2: &PoolPrice, _tb: Address, tc: Address,
    p3: &PoolPrice, _tc: Address, _ta: Address,
    flashloan_fee: f64,
    gas_cost_eth:  f64,
) -> f64 {
    let x_raw   = x_eth * 1e18;
    let b_out   = swap_through(x_raw,  p1, ta);
    if b_out <= 0.0 { return f64::NEG_INFINITY; }
    let c_out   = swap_through(b_out,  p2, tb);
    if c_out <= 0.0 { return f64::NEG_INFINITY; }
    let a_out   = swap_through(c_out,  p3, tc);
    a_out / 1e18 - x_eth * (1.0 + flashloan_fee) - gas_cost_eth
}

/// Оптимальный займ для треугольного арба через golden section
fn optimal_loan_triangle(
    p1: &PoolPrice, ta: Address, tb: Address,
    p2: &PoolPrice, tb2: Address, tc: Address,
    p3: &PoolPrice, tc2: Address, ta2: Address,
    flashloan_fee: f64,
    gas_cost_eth:  f64,
    eth_price:     f64,
) -> f64 {
    // Нет ликвидности — пропускаем
    if p1.liquidity == 0 || p2.liquidity == 0 || p3.liquidity == 0 {
        return 0.0;
    }
    let (vr1_0, vr1_1) = virtual_reserves(p1);
    let (vr2_0, vr2_1) = virtual_reserves(p2);
    let (vr3_0, vr3_1) = virtual_reserves(p3);
    if vr1_0 <= 0.0 || vr2_0 <= 0.0 || vr3_0 <= 0.0 {
        return 0.0;
    }
    // Динамический лимит: 10% от глубины наименьшего пула, не более 3 ETH.
    // Кэп 5→3 ETH (2026-07-05): логи показали loan="5.0000" РОВНО на кэпе снова и снова —
    // та же подпись оверсайза, что у фантомных cbBTC-арбов (loan=10.0 на кэпе). Оптимизатор
    // недооценивает slippage на большом размере → переразмер → «Insufficient for repay».
    // Меньший заём = точнее симуляция = заметно выше шанс реального исполнения.
    let depth1 = pool_depth_eth(p1, vr1_0, vr1_1, eth_price);
    let depth2 = pool_depth_eth(p2, vr2_0, vr2_1, eth_price);
    let depth3 = pool_depth_eth(p3, vr3_0, vr3_1, eth_price);
    let search_max = (depth1.min(depth2).min(depth3) * 0.10)
        .max(0.001)
        .min(3.0);
    let f = |x: f64| triangle_profit(x, p1, ta, tb, p2, tb2, tc, p3, tc2, ta2, flashloan_fee, gas_cost_eth);
    let optimal = golden_section(f, 0.001, search_max, 1e-4);
    if f(optimal) <= 0.0 { return 0.0; }
    optimal.max(0.001).min(search_max)
}

#[cfg(test)]
mod tests {
    use crate::math::v3::simulate_swap;

    /// Фиксирует FIX BUG-2: прибыльный прямой арб-цикл это
    ///   token0→token1 на ДОРОГОМ пуле, затем token1→token0 на ДЕШЁВОМ.
    /// Обратный (старый, инвертированный) порядок ОБЯЗАН быть убыточным.
    /// Большой tick_spacing держит свопы в одном тике → haircut=1.0, формула точна.
    #[test]
    fn direct_arb_direction_is_profitable() {
        let l: u128 = 1_000_000_000_000_000_000;                  // 1e18 — глубокий пул
        let fee = 0.0001;                                         // 0.01%
        let ts  = 200_000;                                        // свопы в пределах одного тика
        let sqrt_cheap: u128 = 1_000_000_000_000_000_000_000_000; // 1e24
        let sqrt_exp:   u128 = 1_020_000_000_000_000_000_000_000; // +2% sqrt ≈ +4% цена
        let x = 1.0e15_f64;                                       // заём token0 (мал относительно пула)

        // ПРАВИЛЬНО: token0→token1 на EXPENSIVE, потом token1→token0 на CHEAP
        let mid_ok  = simulate_swap(x,      sqrt_exp,   l, fee, true,  0, ts);
        let back_ok = simulate_swap(mid_ok, sqrt_cheap, l, fee, false, 0, ts);
        assert!(back_ok > x, "правильное направление должно быть прибыльным: back={} x={}", back_ok, x);

        // ИНВЕРТИРОВАНО (старый баг): token0→token1 на CHEAP, потом token1→token0 на EXPENSIVE
        let mid_bad  = simulate_swap(x,       sqrt_cheap, l, fee, true,  0, ts);
        let back_bad = simulate_swap(mid_bad, sqrt_exp,   l, fee, false, 0, ts);
        assert!(back_bad < x, "инвертированное направление должно быть убыточным: back={} x={}", back_bad, x);
    }
}