# Core development branch audit

Audit date **2026-12-08**. The canonical checkout is `/home/crowetic/git-repos/crowetic/qortal`. The baseline identifies the published Core release.

| Role | Fetched reference | Commit |
| --- | --- | --- |
| Production | `qortal-upstream/master`, `origin/master`, `v6.1.9` | `108bf191d42d710ec617f535af30cfd82fc03c87` |
| QDN and wallet fixes | `origin/qdn-performance` | `6cde1866702c3cf1ac57e189b7e073dec58d86a9` |
| November data optimization | `origin/optimize-data-nov-2026` | `74c9494ac00a24a4f48f23c568fa952fa5ef97f7` |
| Included optimizer ancestor | `origin/optimize-data-Nov-2027` | `83b0f69a32b986e11bf684573188e2d44c8d38e6` |
| Reticulum | `qortal-upstream/reticulum` | `d5d4d041ce1ef460409f1aad740e3e01f9fcd186` |
| Older Reticulum checkout and fork ref | `reticulum`, `origin/reticulum` | `d00082fc992b365fcb74e479c6cb9b6aec259619` |
| XMR research | `origin/feat/xmr-trading` | `d22fac3bfd6880ad8544ce1d59fb83c43cd5b15b` |

The [v6.1.9 release](https://github.com/Qortal/qortal/releases/tag/v6.1.9) corroborates the production commit. Local `master` was at `8ad019769`, 20 commits behind. Local QDN, optimizer and XMR refs match the listed owner refs. Local `reticulum` tracks the upstream branch and was 486 commits behind. The newer tip contains Siddi's devnet generator and later gateway improvements.

Fetched all five configured remotes (`origin`, `qortal-upstream`, `ice`, `kennycud`, `phil`). The initial `git fetch --all --tags --jobs=5` updated branch refs but rejected the unrelated upstream `v4.7.1` tag due to diverging identities (`f3c31fbd2` locally versus `aeab1acbb` upstream). `git fetch --all --no-tags --jobs=5` succeeded. Both tag identities were preserved.

## Ancestry and overlap

Counts from `git rev-list --left-right --count A...B` are commits unique to each ref. Ancestors come from `git merge-base A B`.

| Left | Right | Common ancestor | Left / right |
| --- | --- | --- | --- |
| Production | QDN | `108bf191d` | 0 / 95 |
| Production | November optimization | `108bf191d` | 0 / 117 |
| Production | Reticulum | `59dfa19ea` | 122 / 353 |
| Production | XMR | `108bf191d` | 0 / 85 |
| QDN | November optimization | `d88d0f8d6` | 1 / 23 |
| November optimization | November 2027 | `83b0f69a3` | 3 / 0 |
| QDN | XMR | `09bc1a393` | 12 / 2 |
| November optimization | Reticulum | `59dfa19ea` | 239 / 353 |
| November optimization | XMR | `09bc1a393` | 34 / 2 |

QDN went first to retain its later ARRR contention and first-use recovery fixes. November 2026 contains the DB, AT and sync work and three commits beyond November 2027. Reticulum has cherry-picked and manually aligned production changes, including the same denormalized arbitrary-transaction timestamp migration, lightweight lookup, chat delegate and thread-dump scheduler. The branches differ in cache transactionality, TCP peer structure and sync lock scope. XMR's two unique commits add research and characterization tests. The XMR wallet primitives already come through QDN.

## Checkout preservation

The canonical checkout stayed on `feat/xmr-trading`. Its visible untracked directory was `tools/xmr-account-test/node_modules/` with 176 file-level entries. The initial inventory listed 77 registered worktrees, 36 prunable. Existing changes included HTLC and JSON recovery review worktrees and a fee package backup-test directory. Those checkouts were left in place. Integration and stage tests used separate worktrees.

See the [merge record](integration-merge-report.md) and [activation audit](consensus-and-activation-audit.md).
