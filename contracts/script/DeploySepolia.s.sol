// SPDX-License-Identifier: MIT
pragma solidity ^0.8.19;
import "forge-std/Script.sol";
import "../src/ArbExecutor.sol";
contract DeploySepolia is Script {
    address constant AAVE_POOL      = 0x8bAB6d1b75f19e9eD9fCe8b9BD338844fF79aE27;
    address constant BALANCER_VAULT = 0xBA12222222228d8Ba445958a75a0704d566BF2C8;
    function run() external {
        vm.startBroadcast();
        ArbExecutor executor = new ArbExecutor(AAVE_POOL, BALANCER_VAULT);
        console.log("ArbExecutor deployed at:", address(executor));
        vm.stopBroadcast();
    }
}
