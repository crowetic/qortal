# Consensus, activation and database audit

The integrated branch is suitable for development qualification. It includes consensus-sensitive AT and block processing changes inherited from the November optimizer. Historical mainnet replay and a rollout decision remain separate work.

## AT admission and execution

- Mainnet `blockchain.json` and `DeployAtTransaction` match `v6.1.9` byte for byte. The validator enforces the existing whitelist at candidate heights greater than 2,521,500, beginning at **2,521,501**. Code and serialized state are each bounded at **1,024 bytes**. See the [admission inventory](../at-deployment-approval.md).
- The optimizer changes how AT execution state is selected, reconstructed, stored and orphaned. It also fetches sync batches outside the lock and pins fork replacements to previously selected block summaries. Qualification should compare block signatures, AT state hashes and settlement outcomes across old and new builds. Include pruned/archived history, missing state and orphan/reapply at a fork.
- Preserve existing QORT-funded ATs and ACCT settlement. If a proved XMR construction needs a new AT hash or VM primitive, define its own activation height, deterministic verification and resource bounds. Test immediately before, at and after activation and after a reorg. Coordinate upgrades before anybody submits the new AT on mainnet. The integrated runtime has no approved XMR AT or swap primitive.
- Siddi's generator maps passed activation heights to zero. Its devnet therefore applies the existing whitelist from the first usable block. Future XMR prototype tests need an explicit devnet-only activation fixture.

## Repository compatibility

| Starting schema | Upgrade path |
| --- | --- |
| Production and Reticulum 53 | Reuse the shared migration 52 for `ArbitraryTransactions.created_when`. Migration 53→54 adds ARRR funding reserve and index, then 54→55 adds funding txid and trade-state deletion records. |
| QDN 55 | Migration 55→56 ensures common performance indexes. Migration 56→57 converts the AT store and adds indexed QDN keys and the durable dirty queue. |
| Optimizer 57 | Use the same schema and repository layout. Reticulum known peers have separate persistence. |

The version 57 AT migration changes the on-disk layout irreversibly for older binaries. Qualify real repository size, disk headroom, migration time and restart behavior before a rollout. A recovery exercise must start from an intact pre-migration repository and account for all later blocks and funded trades. Preserve current compatible trade recovery data and guard against duplicate settlement after restore.

## Network compatibility

Reticulum adds a separate transport and identity while retaining the TCP chain and QDN listeners and the existing strategy for archived-peer fallbacks. Verify old/new live TCP interoperation, archived sync from genesis to tip, and mesh behavior when gateways fail before production rollout. A fresh isolated devnet establishes its own chain connectivity and minting; historical mainnet validation remains open.

See [recorded checks](integration-test-results.md) and the [testnet plan](testnet-implementation-plan.md).
