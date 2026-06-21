// SPDX-License-Identifier: MIT
pragma solidity ^0.8.19;
import "forge-std/Script.sol";
interface IArbExecutor {
    function executeArbitrage(
        uint8   source,
        address asset,
        uint256 amount,
        bytes calldata params,
        uint256 minProfit
    ) external;
}
contract TestArbReal is Script {
    address constant WETH = 0x4200000000000000000000000000000000000006;
    address constant USDC = 0xba50Cd2A20f6DA35D788639E581bca8d0B5d4D5f;
    function run() external {
        address executor = 0x0370b8C999a3BBc61262A71690Cc15c5e5bE284D;
        // Uniswap V3 pool WETH/USDC на Base Sepolia
        address pool = 0x4752ba5DBc23f44D87826276BF6Fd6b1C372aD24;
        // Кодируем 1 своп: pool(20) + tokenIn(20) + tokenOut(20) + fee(3) = 63 байта
        bytes memory params = abi.encodePacked(
            pool,   // адрес пула
            WETH,   // tokenIn
            USDC,   // tokenOut
            uint24(3000) // fee 0.3%
        );
        vm.startBroadcast();
        IArbExecutor(executor).executeArbitrage(
            0, // source: 0=Balancer, 1=Aave
            WETH,
            0.001 ether,
            params,
            0
        );
        vm.stopBroadcast();
    }
}
