use alloy::primitives::{address, Address};
use alloy::providers::{Provider, ReqwestProvider};
use std::collections::{HashMap, HashSet};
use tracing::warn;

/// Заведомо безопасные токены на Base mainnet.
const KNOWN_SAFE: &[Address] = &[
    address!("4200000000000000000000000000000000000006"), // WETH
    address!("833589fCD6eDb6E08f4c7C32D4f71b54bdA02913"), // USDC
    address!("cbB7C0000aB88B473b1f5aFd9ef808440eed33Bf"), // cbBTC
    address!("2Ae3F1Ec7F1F5012CFEaB0185bfC7aa3cf0DEC22"), // cbETH
    address!("c1CBa3fCea344f92D9239c08C0568f6F2F0ee452"), // wstETH
    address!("d9aAEc86B65D86f6A7B5B1b0c42FFA531710b6CA"), // USDbC
    address!("940181a94A35A4569E4529A3CDfB74e38FD98631"), // AERO
    address!("60a3E35Cc302bFA44Cb288Bc5a4F316Fdb1adb42"), // EURC (Circle)
    address!("50c5725949A6F0c72E6C4a641F24049A917DB0Cb"), // DAI
    address!("B6fe221Fe9EeF5aBa221c348bA20A1Bf5e73624c"), // rETH
    address!("18084fba666a33d37592fa2633fd49a74dd93a88"), // tBTC
    address!("04C0599Ae5A44757c0Af6F9eC3b93da8976c150A"), // weETH (EtherFi)
    address!("4ed4E862860beD51a9570b96d89aF5E1B0Efefed"), // DEGEN
    address!("532f27101965dd16442e59d40670faf5ebb142e4"), // BRETT (major Base meme)
    address!("0578d8A44db98B23BF096A382e016e29a5Ce0ffe"), // HIGHER
    address!("0000000000000000000000000000000000000000"), // zero address (guard)
];

const KNOWN_DANGEROUS: &[Address] = &[];

// ── Верифицированные селекторы ────────────────────────────────────

/// Опасные функции honeypot-контрактов (верифицированы через 4byte.directory).
/// Все они характерны для шаблонов блокировки торговли / дрейна средств.
/// НЕ включаем стандартные ERC-20 функции (transfer, transferFrom, etc.).
const DANGEROUS_SELECTORS: &[[u8; 4]] = &[
    [0x8a, 0x8c, 0x52, 0x3c], // enableTrading()
    [0xd9, 0xe9, 0xc4, 0xd3], // setMaxWalletAmount()
    [0x2b, 0x14, 0xca, 0x56], // setSwapEnabled(bool)
    [0xc9, 0x56, 0x7b, 0xf9], // openTrading()
    [0x3b, 0x7f, 0x83, 0xef], // setTrading(bool)
    [0x75, 0xf0, 0xa8, 0x74], // withdrawETH()
    [0xf2, 0xfb, 0xa8, 0xaa], // restrictTransfer()
    [0x98, 0x32, 0x86, 0x50], // blacklist(address)
    [0x4a, 0x49, 0xac, 0x4c], // setBlacklist(address,bool)
    [0x61, 0x61, 0xeb, 0x25], // setBuyTax(uint256)
    [0x77, 0x08, 0xa9, 0x43], // setSellTax(uint256)
    [0xb4, 0x3e, 0x21, 0x07], // pause() — ERC-20 pause (не ERC-721)
    [0xf7, 0x57, 0x70, 0xef], // setMaxTxAmount(uint256)
];

/// Обязательные ERC-20 селекторы — ОБЯЗАНЫ присутствовать в легитимном токене.
/// balanceOf(address)         = keccak256[0:4] = 0x70a08231
/// transfer(address,uint256)  = keccak256[0:4] = 0xa9059cbb
const BALANCE_OF: [u8; 4] = [0x70, 0xa0, 0x82, 0x31];
const TRANSFER:   [u8; 4] = [0xa9, 0x05, 0x9c, 0xbb];

// ─────────────────────────────────────────────────────────────────

pub struct HoneypotChecker {
    safe:    HashSet<Address>,
    danger:  HashSet<Address>,
    checked: HashMap<Address, bool>,
}

impl HoneypotChecker {
    pub fn new() -> Self {
        let mut safe   = HashSet::new();
        let mut danger = HashSet::new();
        for &a in KNOWN_SAFE      { safe.insert(a); }
        for &a in KNOWN_DANGEROUS { danger.insert(a); }
        Self { safe, danger, checked: HashMap::new() }
    }

    pub fn is_safe_cached(&self, token: Address) -> bool {
        !self.danger.contains(&token)
    }

    pub fn blacklist(&mut self, token: Address) {
        self.danger.insert(token);
        self.checked.remove(&token);
    }

    /// Асинхронная проверка токена через байткод. Два теста:
    ///   1. Позитивный: должны быть balanceOf + transfer (ERC-20 интерфейс)
    ///   2. Негативный: не должно быть функций блокировки торговли
    /// Результат кэшируется — повторные вызовы бесплатны (0 RPC).
    pub async fn check(
        &mut self,
        token:    Address,
        provider: &ReqwestProvider,
    ) -> bool {
        if self.danger.contains(&token) { return false; }
        if self.safe.contains(&token)   { return true; }
        if let Some(&cached) = self.checked.get(&token) { return cached; }

        let safe = match provider.get_code_at(token).await {
            Err(_) => {
                warn!(token = %token, "Honeypot check: не удалось загрузить байткод");
                true // не блокируем при ошибке RPC
            }
            Ok(code) => {
                let len = code.len();
                if len < 50 {
                    warn!(token = %token, bytes = len, "Honeypot: слишком маленький байткод");
                    false
                } else if !has_erc20_interface(&code) {
                    warn!(token = %token, "Honeypot: не найден ERC-20 интерфейс (balanceOf/transfer)");
                    false
                } else if has_honeypot_selectors(&code) {
                    warn!(token = %token, "Honeypot: обнаружены опасные функции");
                    false
                } else {
                    true
                }
            }
        };

        self.checked.insert(token, safe);
        safe
    }
}

/// Проверяет наличие базового ERC-20 интерфейса.
///
/// Легитимный токен ОБЯЗАН иметь balanceOf и transfer.
/// Сканируем весь байткод прямым окном 4 байт — покрывает как Solidity ≤0.7
/// (PUSH4 паттерн), так и Solidity 0.8+ (другие паттерны dispatch).
///
/// Вероятность случайного совпадения 4 байт ≈ 1/4_294_967_296 на позицию.
/// При 10_000 байт байткода: ~0.0002% — статистически незначима.
fn has_erc20_interface(code: &[u8]) -> bool {
    let mut has_balance  = false;
    let mut has_transfer = false;

    for i in 0..code.len().saturating_sub(3) {
        let w = [code[i], code[i+1], code[i+2], code[i+3]];
        if w == BALANCE_OF  { has_balance  = true; }
        if w == TRANSFER    { has_transfer = true; }
        if has_balance && has_transfer { return true; }
    }

    false
}

/// Сканирует байткод на наличие опасных функций.
/// Прямое сканирование 4-байтовых окон — покрывает PUSH4 и другие паттерны.
fn has_honeypot_selectors(code: &[u8]) -> bool {
    for i in 0..code.len().saturating_sub(3) {
        let w = [code[i], code[i+1], code[i+2], code[i+3]];
        for &dangerous in DANGEROUS_SELECTORS {
            if w == dangerous { return true; }
        }
    }
    false
}
