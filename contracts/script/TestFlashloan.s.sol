// SPDX-License-Identifier: MIT
pragma solidity ^0.8.19;
import "forge-std/Script.sol";

// Минимальный тестовый контракт - просто берёт и возвращает флэшлоан
interface IPool {
    function flashLoan(
        address receiverAddress,
        address[] calldata assets,
        uint256[] calldata amounts,
        uint256[] calldata interestRateModes,
        address onBehalfOf,
        bytes calldata params,
        uint16 referralCode
    ) external;
}

interface IERC20 {
    function approve(address spender, uint256 amount) external returns (bool);
    function balanceOf(address account) external view returns (uint256);
}

contract FlashReceiver {
    address constant AAVE_POOL = 0x8bAB6d1b75f19e9eD9fCe8b9BD338844fF79aE27;
    address constant WETH = 0x4200000000000000000000000000000000000006;

    function executeOperation(
        address[] calldata assets,
        uint256[] calldata amounts,
        uint256[] calldata premiums,
        address initiator,
        bytes calldata params
    ) external returns (bool) {
        // Возвращаем флэшлоан сразу
        uint256 amountOwed = amounts[0] + premiums[0];
        IERC20(assets[0]).approve(AAVE_POOL, amountOwed);
        return true;
    }

    function testFlash() external {
        address[] memory assets = new address[](1);
        assets[0] = WETH;
        uint256[] memory amounts = new uint256[](1);
        amounts[0] = 0.001 ether;
        uint256[] memory modes = new uint256[](1);
        modes[0] = 0;

        IPool(AAVE_POOL).flashLoan(
            address(this), assets, amounts, modes,
            address(this), bytes(""), 0
        );
    }
}

contract TestFlashloan is Script {
    function run() external {
        vm.startBroadcast();
        FlashReceiver receiver = new FlashReceiver();
        receiver.testFlash();
        vm.stopBroadcast();
    }
}
