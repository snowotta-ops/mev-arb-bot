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
contract TestArb is Script {
    address constant WETH = 0x4200000000000000000000000000000000000006;
    function run() external {
        address executor = 0x0370b8C999a3BBc61262A71690Cc15c5e5bE284D;
        vm.startBroadcast();
        IArbExecutor(executor).executeArbitrage(
            0, // source: 0=Balancer, 1=Aave
            WETH,
            0.001 ether,
            bytes(""),
            0
        );
        vm.stopBroadcast();
    }
}
