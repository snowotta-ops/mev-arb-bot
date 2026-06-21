// SPDX-License-Identifier: MIT
pragma solidity ^0.8.25;

import "forge-std/Script.sol";
import "../src/ArbExecutor.sol";

contract DeployScript is Script {
    // Base mainnet
    address constant AAVE_POOL       = 0xA238Dd80C259a72e81d7e4664a9801593F98d1c5;
    address constant BALANCER_VAULT  = 0xBA12222222228d8Ba445958a75a0704d566BF2C8;

    function run() external {
        vm.startBroadcast();
        ArbExecutor arb = new ArbExecutor(AAVE_POOL, BALANCER_VAULT);
        vm.stopBroadcast();
        console.log("ArbExecutor deployed at:", address(arb));
        console.log("  aavePool      :", arb.aavePool());
        console.log("  balancerVault :", arb.balancerVault());
        console.log("  owner         :", arb.owner());
    }
}
