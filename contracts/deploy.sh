#!/bin/bash
forge create src/ArbExecutor.sol:ArbExecutor \
  --rpc-url https://mainnet.base.org \
  --private-key $1 \
  --constructor-args 0xA238Dd80C259a72e81d7e4664a9801593F98d1c5 \
  --broadcast
