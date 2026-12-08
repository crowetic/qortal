# Trading integration merge report

The integration branch is `integration/trading-next`. Its first parent starts at production `108bf191d42d710ec617f535af30cfd82fc03c87`. Each source has a separate two-parent merge.

| Stage | Merge commit | Second parent |
| --- | --- | --- |
| QDN performance | `898267da67eb890f715b4b2eeeec100f7bbbb0bf` | `6cde1866702c3cf1ac57e189b7e073dec58d86a9` |
| November data work | `621dd6b1bbd34a92eca320dcaf0578b7727edfd0` | `74c9494ac00a24a4f48f23c568fa952fa5ef97f7` |
| Reticulum | `9dc40269bc239e829284792e3a53c32e44183f30` | `d5d4d041ce1ef460409f1aad740e3e01f9fcd186` |
| XMR research | `10df8fc7b854e3f4daec673f50726b5657847e35` | `d22fac3bfd6880ad8544ce1d59fb83c43cd5b15b` |

QDN and the optimizer merged cleanly. Reticulum produced 25 conflicted paths.

| Area | Resolution |
| --- | --- |
| TCP I/O | Adopted the shared `Peer` interface and factory. Ported the optimizer's adaptive receive buffer, per-peer and global serialized-send budgets and queue cleanup to `IPPeer`. Kept Reticulum's inbound constructor initialization. Both selectors isolate peer processing and disconnect failures. |
| Startup and lifecycle | Start chain and QDN TCP before asynchronous mesh startup. Use one UPnP port mapper and the shared full-stack formatter for periodic and shutdown diagnostics. Keep PID-checked `stop.sh`, launcher memory settings, and Reticulum JVM access options. |
| Chain sync | Keep network fetches outside the blockchain lock, along with tip rechecks, bounded commits and fork pinning. |
| QDN storage | Keep indexed search, dirty queue, filesystem journal, after-commit publication and bounded lookups. Consolidate the duplicate metadata-hash lookup and preserve the later migrations in order. |
| QDN transport | Use the peer factory for direct TCP content peers. Exclude the sender and same TCP host from discovery rebroadcast while leaving distinct mesh peers eligible. Preserve the legacy mesh file-list address where TCP address discovery fails and mark it non-dialable. The existing mesh chunk sender still depends on the TCP-oriented queue. |
| Java 11 | Use Jinjava 2.7.7, since Reticulum's 2.8.4 contains Java 17 classes. Keep the existing Java 11 JGit pin and one Bouncy Castle provider family. Align Jackson with Jinjava 2.7.7. Align Jupiter and Vintage and declare JUnit 4.13.2 in test scope, with test-mint invariants independent of JUnit. |
| Utilities | Retain release-from-tag safeguards, Reticulum RNGit and gateway configuration, and Siddi's generator and runbooks. |

The XMR merge resolved three documentation conflicts and a historical browser-probe modify/delete conflict. The tree retains XMR primitives, network configuration, AT admission tests and executable protocol counterexamples. The maintained public account bridge check runs from `tools/xmr-account-test`. The historical probe's documentation points to its original executable source and lockfile at the XMR parent revision.

Follow-up commits include `712d051f2`, `ba0c078d6` and `d9e042e46`. See the [validation record](integration-test-results.md) and [architecture roadmap](trading-expansion-roadmap.md).

## Source delivery

The owner target is `origin/integration/trading-next`. The repository's committed GitHub workflow triggers on `master` and is test-only. This integration does not publish a release artifact or deploy a node. Local qualification and independent review provide the evidence for this development ref.
