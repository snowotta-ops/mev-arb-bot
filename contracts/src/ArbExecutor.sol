// SPDX-License-Identifier: MIT
pragma solidity ^0.8.24;

interface IERC20 {
    function balanceOf(address) external view returns (uint256);
    function transfer(address to, uint256 amount) external returns (bool);
    function approve(address spender, uint256 amount) external returns (bool);
    function allowance(address owner, address spender) external view returns (uint256);
}

interface IUniswapV3Pool {
    function swap(
        address recipient,
        bool zeroForOne,
        int256 amountSpecified,
        uint160 sqrtPriceLimitX96,
        bytes calldata data
    ) external returns (int256 amount0, int256 amount1);
}

// Aave V3 Pool — flash loan source #1 (комиссия 0.05%, бездонная ликвидность).
interface IAavePool {
    function flashLoan(
        address receiverAddress,
        address[] calldata assets,
        uint256[] calldata amounts,
        uint256[] calldata modes,
        address onBehalfOf,
        bytes calldata params,
        uint16 referralCode
    ) external;
}

// Balancer V2 Vault — flash loan source #2 (КОМИССИЯ 0%).
// Канонический адрес 0xBA12222222228d8Ba445958a75a0704d566BF2C8 на всех сетях, включая Base.
// tokens/amounts передаём как address[] — ABI-идентично IERC20[] (тот же селектор).
interface IBalancerVault {
    function flashLoan(
        address recipient,
        address[] calldata tokens,
        uint256[] calldata amounts,
        bytes calldata userData
    ) external;
}

/// Исполнитель арбитража с ДВУМЯ источниками флеш-займа.
///   source = 0 → Balancer V2 Vault  (0% комиссии — приоритетный путь)
///   source = 1 → Aave V3 Pool       (0.05%, fallback при нехватке ликвидности в Vault)
/// Один и тот же код свопов (_executeSwaps) обслуживает оба пути и оба вида арба
/// (прямой 2-hop и треугольный 3-hop — задаётся числом swap-шагов в params).
contract ArbExecutor {

    // Границы из Uniswap V3 TickMath
    uint160 internal constant MIN_SQRT_RATIO = 4295128739 + 1;
    uint160 internal constant MAX_SQRT_RATIO = 1461446703485210103287273052203988822378723970342 - 1;

    address public immutable owner;
    address public immutable aavePool;
    address public immutable balancerVault;

    mapping(address => bool) public authorizedCallers;

    uint256 private _status;
    uint256 private constant _NOT_ENTERED = 1;
    uint256 private constant _ENTERED     = 2;

    address private _swapCallee;

    event ArbitrageExecuted(address indexed token, uint256 amount, uint256 profit, uint256 timestamp);

    modifier onlyOwner() {
        require(msg.sender == owner, "Not owner");
        _;
    }

    modifier onlyAuthorized() {
        require(authorizedCallers[msg.sender] || msg.sender == owner, "Not authorized");
        _;
    }

    modifier nonReentrant() {
        require(_status != _ENTERED, "Reentrant call");
        _status = _ENTERED;
        _;
        _status = _NOT_ENTERED;
    }

    constructor(address _aavePool, address _balancerVault) {
        owner         = msg.sender;
        aavePool      = _aavePool;
        balancerVault = _balancerVault;
        authorizedCallers[msg.sender] = true;
        _status = _NOT_ENTERED;
    }

    // ── Точка входа ───────────────────────────────────────────────
    // source: 0 = Balancer (0% fee), 1 = Aave (0.05%). Бот выбирает по балансу Vault.

    function executeArbitrage(
        uint8   source,
        address token,
        uint256 amount,
        bytes calldata params,
        uint256 minProfit
    ) external onlyAuthorized nonReentrant {
        require(amount > 0, "Amount must be > 0");

        // userData един для обоих источников: токен берём из callback-массива.
        bytes memory userData = abi.encode(msg.sender, params, minProfit);

        if (source == 0) {
            // ── Balancer V2: 0% комиссии ──
            address[] memory tokens  = new address[](1);
            uint256[] memory amounts = new uint256[](1);
            tokens[0]  = token;
            amounts[0] = amount;
            IBalancerVault(balancerVault).flashLoan(address(this), tokens, amounts, userData);
        } else {
            // ── Aave V3: 0.05% комиссии, fallback ──
            address[] memory assets  = new address[](1);
            uint256[] memory amounts = new uint256[](1);
            uint256[] memory modes   = new uint256[](1);
            assets[0]  = token;
            amounts[0] = amount;
            modes[0]   = 0;
            IAavePool(aavePool).flashLoan(
                address(this), assets, amounts, modes, address(this), userData, 0
            );
        }
    }

    // ── Balancer V2 callback ──────────────────────────────────────
    // Vault шлёт токены ДО вызова, ждёт возврата amount+fee (fee=0) ВНУТРИ этого вызова.

    function receiveFlashLoan(
        address[] calldata tokens,
        uint256[] calldata amounts,
        uint256[] calldata feeAmounts,
        bytes    calldata userData
    ) external {
        require(msg.sender == balancerVault, "Only Balancer vault");
        // Доказательство, что займ инициирован НАШИМ executeArbitrage (Balancer не передаёт
        // initiator): nonReentrant держит _status=_ENTERED на всё время executeArbitrage,
        // внутри которого синхронно происходит этот callback. Прямой вызОв receiveFlashLoan
        // злоумышленником через Vault → _status=_NOT_ENTERED → revert.
        require(_status == _ENTERED, "No active flashloan");

        (address caller, bytes memory swaps, uint256 minProfit) =
            abi.decode(userData, (address, bytes, uint256));

        address token     = tokens[0];
        uint256 amount    = amounts[0];
        uint256 totalDebt = amount + feeAmounts[0]; // feeAmounts[0] == 0 на Balancer

        uint256 profit = _executeAndCheck(token, amount, totalDebt, caller, swaps, minProfit);

        // Возврат Balancer: ПРОСТО transfer обратно в Vault (без approve, в отличие от Aave).
        require(IERC20(token).transfer(balancerVault, totalDebt), "Repay to vault failed");

        if (profit > 0) {
            require(IERC20(token).transfer(caller, profit), "Profit transfer failed");
        }

        emit ArbitrageExecuted(token, amount, profit, block.timestamp);
    }

    // ── Aave V3 callback ──────────────────────────────────────────

    function executeOperation(
        address[] calldata assets,
        uint256[] calldata amounts,
        uint256[] calldata premiums,
        address initiator,
        bytes calldata params
    ) external returns (bool) {
        require(msg.sender == aavePool,      "Only Aave pool");
        require(initiator  == address(this), "Invalid initiator");

        (address caller, bytes memory swaps, uint256 minProfit) =
            abi.decode(params, (address, bytes, uint256));

        address token     = assets[0];
        uint256 amount    = amounts[0];
        uint256 totalDebt = amount + premiums[0];

        uint256 profit = _executeAndCheck(token, amount, totalDebt, caller, swaps, minProfit);

        // Возврат Aave: approve, Aave сам списывает totalDebt после возврата true.
        IERC20(token).approve(aavePool, totalDebt);

        if (profit > 0) {
            require(IERC20(token).transfer(caller, profit), "Profit transfer failed");
        }

        emit ArbitrageExecuted(token, amount, profit, block.timestamp);
        return true;
    }

    // ── Общая логика обоих источников ─────────────────────────────
    // Свопы + проверка достаточности на возврат + проверка минимальной прибыли.
    // Принципал защищён здесь: balanceAfter >= totalDebt ИЛИ revert (откат всей tx).

    function _executeAndCheck(
        address token,
        uint256 amount,
        uint256 totalDebt,
        address caller,
        bytes memory swaps,
        uint256 minProfit
    ) internal returns (uint256 profit) {
        require(authorizedCallers[caller] || caller == owner, "Unauthorized caller");

        _executeSwaps(token, amount, swaps);

        uint256 balanceAfter = IERC20(token).balanceOf(address(this));
        require(balanceAfter >= totalDebt, "Insufficient for repay");

        profit = balanceAfter - totalDebt;
        require(profit >= minProfit, "Profit below minimum");
    }

    // ── Исполнение свапов ─────────────────────────────────────────

    function _executeSwaps(address token, uint256 amount, bytes memory swaps) internal {
        require(swaps.length >= 63, "Need at least one swap");

        uint256 currentAmount = amount;
        address currentToken  = token;
        uint256 offset        = 0;

        while (offset + 63 <= swaps.length) {
            address pool     = _readAddress(swaps, offset);
            address tokenIn  = _readAddress(swaps, offset + 20);
            address tokenOut = _readAddress(swaps, offset + 40);

            require(tokenIn == currentToken, "Token chain mismatch");

            currentAmount = _swapV3(pool, tokenIn, currentAmount, tokenOut);
            currentToken  = tokenOut;
            offset       += 63;
        }
    }

    function _swapV3(
        address pool,
        address tokenIn,
        uint256 amountIn,
        address tokenOut
    ) internal returns (uint256 amountOut) {
        require(amountIn > 0, "Zero amountIn");
        // Защита от int256 overflow при касте (uint256 max >> int256 max если amountIn огромный)
        require(amountIn <= uint256(type(int256).max), "amountIn too large");

        bool zeroForOne = tokenIn < tokenOut;
        uint160 sqrtPriceLimitX96 = zeroForOne ? MIN_SQRT_RATIO : MAX_SQRT_RATIO;

        _swapCallee = pool;

        // try/catch: ловим overflow паники из пула (0x11) и другие revert-ы.
        // Если пул ревертит по любой причине — возвращаем понятную ошибку.
        int256 amount0;
        int256 amount1;
        try IUniswapV3Pool(pool).swap(
            address(this),
            zeroForOne,
            int256(amountIn),
            sqrtPriceLimitX96,
            abi.encode(tokenIn)
        ) returns (int256 _a0, int256 _a1) {
            amount0 = _a0;
            amount1 = _a1;
        } catch Panic(uint /*errorCode*/) {
            // Explicit panic catch (overflow 0x11, assert 0x01, etc.) from pool or callback.
            // catch (bytes memory) does NOT reliably catch panics in all Solidity versions.
            _swapCallee = address(0);
            revert("Pool panic");
        } catch Error(string memory reason) {
            _swapCallee = address(0);
            revert(reason);
        } catch (bytes memory) {
            _swapCallee = address(0);
            revert("Pool swap failed");
        }

        _swapCallee = address(0);

        // Безопасное получение amountOut:
        // При zeroForOne=true: мы продаём token0, получаем token1 (amount1 < 0).
        // При zeroForOne=false: мы продаём token1, получаем token0 (amount0 < 0).
        // Используем безопасное отрицание — проверяем что значение не int256.min.
        int256 received = zeroForOne ? amount1 : amount0;
        require(received < 0, "Unexpected delta sign");
        require(received != type(int256).min, "Amount overflow risk");
        amountOut = uint256(-received);
        require(amountOut > 0, "Swap returned 0");
    }

    // ── Swap callbacks ────────────────────────────────────────────

    // Uniswap V3 + Aerodrome Slipstream
    function uniswapV3SwapCallback(
        int256 amount0Delta,
        int256 amount1Delta,
        bytes calldata data
    ) external {
        _handleSwapCallback(amount0Delta, amount1Delta, data);
    }

    // PancakeSwap V3
    function pancakeV3SwapCallback(
        int256 amount0Delta,
        int256 amount1Delta,
        bytes calldata data
    ) external {
        _handleSwapCallback(amount0Delta, amount1Delta, data);
    }

    // Некоторые Algebra/Slipstream форки используют это имя
    function algebraSwapCallback(
        int256 amount0Delta,
        int256 amount1Delta,
        bytes calldata data
    ) external {
        _handleSwapCallback(amount0Delta, amount1Delta, data);
    }

    function _handleSwapCallback(
        int256 amount0Delta,
        int256 amount1Delta,
        bytes calldata data
    ) internal {
        require(msg.sender == _swapCallee, "Callback: bad caller");

        address tokenIn = abi.decode(data, (address));

        // Определяем сколько должны пулу: это ПОЛОЖИТЕЛЬНАЯ дельта.
        // Фикс: явно проверяем оба delta вместо предположения что второй всегда положительный.
        uint256 amountToPay;
        if (amount0Delta > 0) {
            amountToPay = uint256(amount0Delta);
        } else if (amount1Delta > 0) {
            amountToPay = uint256(amount1Delta);
        } else {
            revert("Callback: no positive delta");
        }

        require(
            IERC20(tokenIn).transfer(msg.sender, amountToPay),
            "Callback transfer failed"
        );
    }

    // ── Admin ─────────────────────────────────────────────────────

    function setAuthorizedCaller(address caller, bool authorized) external onlyOwner {
        authorizedCallers[caller] = authorized;
    }

    function revokeApproval(address token, address spender) external onlyOwner {
        IERC20(token).approve(spender, 0);
    }

    function rescueERC20(address token, uint256 amount) external onlyOwner {
        require(IERC20(token).transfer(owner, amount), "Rescue transfer failed");
    }

    function withdraw() external onlyOwner {
        (bool ok,) = payable(owner).call{value: address(this).balance}("");
        require(ok, "ETH transfer failed");
    }

    function _readAddress(bytes memory data, uint256 offset) internal pure returns (address addr) {
        require(data.length >= offset + 20, "Out of bounds");
        assembly {
            addr := shr(96, mload(add(add(data, 0x20), offset)))
        }
    }

    receive() external payable {}
}
