// Точная математика Uniswap V3 с учётом пересечения тик-границ.
//
// Ключевые формулы из Uniswap V3 whitepaper:
//   sqrtPriceX96 при тике t: sqrt(1.0001^t) × 2^96
//
//   Своп token0→token1 (zero_for_one=true, цена ↓):
//     new_sqrt = (L × sqrtP) / (L + Δx × sqrtP / Q96)
//     Δy      = L × (sqrtP - new_sqrt) / Q96
//
//   Своп token1→token0 (zero_for_one=false, цена ↑):
//     new_sqrt = sqrtP + Δy × Q96 / L
//     Δx      = L × Q96 × (new_sqrt - sqrtP) / (sqrtP × new_sqrt)
//
// Без tick bitmap предполагается та же L после каждого пересечения тика
// (консервативная аппроксимация). Точность: ±1-5% для типичных свопов
// через 1-20 тиков в глубоких пулах.

/// 2^96 — делитель sqrtPriceX96
pub const Q96: f64 = 79_228_162_514_264_337_593_543_950_336.0;

/// 0.5 × ln(1.0001) — для формулы sqrt(1.0001^tick) = exp(tick × HALF_LN)
const HALF_LN_1_0001: f64 = 4.999_750_016_7e-5;

/// sqrtPriceX96 для данного тика: sqrt(1.0001^tick) × 2^96
pub fn sqrt_ratio_at_tick(tick: i32) -> f64 {
    (tick as f64 * HALF_LN_1_0001).exp() * Q96
}

/// Стандартный tick spacing для fee tier (Uniswap V3 / Aerodrome Slipstream)
pub fn tick_spacing_for_fee(fee: f64) -> i32 {
    if fee < 1.5e-4 { 1 }       // 0.01%
    else if fee < 6e-4 { 10 }   // 0.05%
    else if fee < 5e-3 { 60 }   // 0.30%
    else { 200 }                 // 1.00%
}

/// Симуляция V3 свопа с учётом пересечения тик-границ.
///
/// Итерирует до MAX_TICKS тиков. При пересечении предполагает ту же L
/// (т.к. без tickBitmap нет данных о ликвидности в соседних тиках).
///
/// Haircut: каждое пересечение тика = потенциальная ошибка завышения.
/// В реальных концентрированных пулах L часто падает при уходе от текущей цены.
/// Применяем 2.5% дисконт на каждое пересечение, максимум 20%.
/// Своп внутри одного тика (0 пересечений) — никакого дисконта, формула точна.
pub fn simulate_swap(
    amount_in_raw:  f64,
    sqrt_price_x96: u128,
    liquidity:      u128,
    fee:            f64,
    zero_for_one:   bool,
    tick:           i32,
    tick_spacing:   i32,
) -> f64 {
    const MAX_TICKS: usize = 30;

    if liquidity == 0 || sqrt_price_x96 == 0 || amount_in_raw <= 0.0 {
        return 0.0;
    }

    let ts = if tick_spacing > 0 { tick_spacing } else { 1 };
    let l  = liquidity as f64;

    let mut sqrt_p        = sqrt_price_x96 as f64;
    let mut remaining     = amount_in_raw * (1.0 - fee);
    let mut total_out     = 0.0;
    let mut curr_tick     = tick;
    let mut ticks_crossed = 0usize;

    for _ in 0..MAX_TICKS {
        if remaining <= 1.0 || sqrt_p <= 0.0 {
            break;
        }

        let lower_tick = curr_tick.div_euclid(ts) * ts;
        let upper_tick = lower_tick + ts;

        if zero_for_one {
            // Цена ↓: движемся к нижней границе текущего диапазона
            let lower_sqrt = sqrt_ratio_at_tick(lower_tick);

            if lower_sqrt <= 0.0 || lower_sqrt >= sqrt_p {
                // Граница недостижима или некорректна — считаем в «бесконечном» пуле
                let den = l + remaining * sqrt_p / Q96;
                if den > 0.0 {
                    let ns = l * sqrt_p / den;
                    total_out += l * (sqrt_p - ns) / Q96;
                }
                break;
            }

            // Сколько token0 нужно, чтобы достичь нижней границы
            let max_in = l * Q96 * (sqrt_p - lower_sqrt) / (lower_sqrt * sqrt_p);

            if remaining <= max_in {
                // Своп завершается внутри текущего диапазона
                let den = l + remaining * sqrt_p / Q96;
                if den > 0.0 {
                    let ns = l * sqrt_p / den;
                    total_out += l * (sqrt_p - ns) / Q96;
                }
                break;
            } else {
                // Пересекаем тик: выбираем весь диапазон и идём дальше
                total_out    += l * (sqrt_p - lower_sqrt) / Q96;
                remaining    -= max_in;
                sqrt_p        = lower_sqrt;
                curr_tick     = lower_tick - ts;
                ticks_crossed += 1;
            }
        } else {
            // Цена ↑: движемся к верхней границе текущего диапазона
            let upper_sqrt = sqrt_ratio_at_tick(upper_tick);

            if upper_sqrt <= sqrt_p {
                let ns = sqrt_p + remaining * Q96 / l;
                if ns > 0.0 {
                    total_out += l * Q96 * (ns - sqrt_p) / (sqrt_p * ns);
                }
                break;
            }

            let max_in = l * (upper_sqrt - sqrt_p) / Q96;

            if remaining <= max_in {
                let ns = sqrt_p + remaining * Q96 / l;
                if ns > 0.0 {
                    total_out += l * Q96 * (ns - sqrt_p) / (sqrt_p * ns);
                }
                break;
            } else {
                total_out    += l * Q96 * (upper_sqrt - sqrt_p) / (sqrt_p * upper_sqrt);
                remaining    -= max_in;
                sqrt_p        = upper_sqrt;
                curr_tick     = upper_tick;
                ticks_crossed += 1;
            }
        }
    }

    // Tick-bitmap haircut: дисконт за каждое пересечение тика.
    // ПОЧЕМУ агрессивно (2026-06-18): на концентрированных пулах (cbBTC и пр.) реальная L
    // быстро падает при уходе от текущего тика, а мы считаем по постоянной L → завышаем выход.
    // Это рождало ФАНТОМНЫЕ арбы (детект «профит», on-chain «Insufficient for repay»).
    // 0 пересечений (своп в пределах тика) → haircut=1.0, формула точна.
    // Каждое пересечение −4%, дно 0.65 (до 35% дисконта на больших свопах через тонкие пулы).
    let haircut = (1.0 - 0.040 * ticks_crossed as f64).max(0.65);
    total_out * haircut
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tick_zero_gives_q96() {
        let ratio = sqrt_ratio_at_tick(0);
        let rel_err = (ratio - Q96).abs() / Q96;
        assert!(rel_err < 1e-6, "sqrt_ratio_at_tick(0) should ≈ Q96, got {}", ratio);
    }

    #[test]
    fn positive_tick_above_q96() {
        assert!(sqrt_ratio_at_tick(100) > Q96);
    }

    #[test]
    fn negative_tick_below_q96() {
        assert!(sqrt_ratio_at_tick(-100) < Q96);
    }

    #[test]
    fn simulate_small_swap_matches_formula() {
        // Для малого свопа (в пределах одного тика) должно совпадать
        // с прямой формулой без тик-математики
        let sqrt_p = 3_800_000_000_000_000_000_000_000u128; // типичный WETH/USDC
        let l      = 1_000_000_000_000_000u128;
        let ai     = 1e14_f64; // 0.0001 ETH
        let fee    = 0.0005;

        let out_tick = simulate_swap(ai, sqrt_p, l, fee, true, -196000, 10);

        // Прямая формула
        let lf     = l as f64;
        let sp     = sqrt_p as f64;
        let ain    = ai * (1.0 - fee);
        let den    = lf + ain * sp / Q96;
        let ns     = lf * sp / den;
        let out_direct = lf * (sp - ns) / Q96;

        let rel_err = (out_tick - out_direct).abs() / out_direct.max(1.0);
        assert!(rel_err < 0.01, "Small swap should match direct formula: {} vs {}", out_tick, out_direct);
    }
}
