# Integration test results

Java 11 on Linux x86-64. Runtime candidate `d9e042e466e5e6b3f1f0edb42719e3bd8f0924a0`. The packaged JAR is `qortal-6.1.9.jar`, SHA-256 `66cb348ed0b3fc06845d9d31773a30142aad773cc2e3c23c8e782935e8354a4c`. The JAR contains 1,236 Core classes and 175 Reticulum classes at Java 11 classfile level, and zero `org/junit/` classes. The test receipt is for a local candidate and the binary has no release or deployment status.

## Stage checks

| Stage | Result |
| --- | --- |
| QDN merge | **32 passed** covering XMR network/address/amount handling, local wallet primitives and Electrum protocol fixtures. |
| November data merge | **62 passed** covering archive retrieval and sync, partial progress, batches, AT data migration, and TCP loop and queue bounds. |
| Reticulum merge | Source and test compile succeeded on Java 11 after reconciling Reticulum's Java 17 Jinjava pin and duplicate repository method. The first mixed test run identified transitive JUnit 4.10. Aligning JUnit 4.13.2 and the two test engines allowed both suites to execute. |
| Integrated candidate | **136 passed** with zero skips in the targeted run. It covers the AT admission boundary, Monero primitives, QDN search and file lists including the mesh-address case, TCP buffer and selector checks, Reticulum announce and peer factory behavior, and synchronization. Packaging succeeded. |
| XMR protocol model | **10 passed**. The existing four counterexamples replay against the model. |
| XMR public account page | **Passed** in pinned Chromium with the mock Hub bridge. Exercised public-only output, restore comparison, denial and invalid-response handling. |
| Packaged BTC-family ACCT and tradebot | **70 passed** using the shaded JAR first on the classpath. Covered BTC, LTC, DOGE, DGB and RVN ACCT v3, trade presence and local wallet generation. |
| Packaged ARRR loopback RPC | **18 passed** using the shaded JAR first on the classpath. The existing synthetic lightwallet service exercised UTXO lookup, transaction recovery, block reads and deadline behavior over local gRPC. |
| Packaged HSQLDB path | Seeded a disposable file repository using the production source JAR at **53**, migrated it with the integration JAR to **57**, and reopened it at **57**. An account balance, an arbitrary transaction, its lower-case indexed name and the dirty queue were verified. Migration and reopen each took under three seconds on this small fixture. |

## Commands

Use OpenJDK 11. Add `-o` after populating the cache.

```sh
mvn -o -Dmaven.gitcommitid.nativegit=true -DskipJUnitTests=false \
  -Dtest=MoneroAddressTests,MoneroAmountsTests,MoneroNetworkSelectionTests,LocalWalletTests,ElectrumXProtocolTests,DeployAtApprovalTests test

mvn -o -Dmaven.gitcommitid.nativegit=true -DskipJUnitTests=false \
  -Dtest=SynchronizerArchiveFallbackTests,SynchronizerPartialProgressTests,BlockArchiveV1Tests,BlockArchiveV2Tests,BlockSummaryBatchTests,PeerBufferTests,NetworkLoopIsolationTests,PeerSendManagerBoundsTests,ATStoreMigrationTests test

mvn -B -Dmaven.gitcommitid.nativegit=true -DskipJUnitTests=false \
  -Dtest=DeployAtApprovalTests,MoneroAddressTests,MoneroAmountsTests,MoneroNetworkSelectionTests,RNSAnnounceCodecTest,RNSPeerFactoryScanTest,RNSNetworkTest,NetworkLoopIsolationTests,PeerBufferTests,PeerSendManagerBoundsTests,ArbitraryDataFileListRelayTests,QdnFileListAddressTests,SynchronizerPartialProgressTests,RngitQdnGatewayTests,ArbitraryLatestTransactionsTests,ArbitraryResourceSearchPlanTests test package

python3 -m unittest discover -s tools/xmr-trading -v
(cd tools/xmr-account-test && npm ci --ignore-scripts --offline && npm test)
```

The broad run used `surefire:test` on the just-built classes in a fresh Linux user/network namespace with loopback only. Maven used the pre-populated local repository and offline mode. The remaining local suites ran from another isolated checkout with the same compiled classes. Reproduction of inherited failures used the same isolation on the production and optimizer stage trees.

```sh
unshare -Urn bash -c 'ip link set lo up &&
  exec mvn -o -B -Dmaven.repo.local="$1" -DskipJUnitTests=false \
    "-DargLine=-Duser.home=$2" surefire:test' _ /path/to/cached-maven-repository /path/to/disposable-home
```

## Full suite and inherited failures

The full invocation completed **780 cases across 107 suites** before blocking in the external-chain wallet scan in `DigibyteTests`. Its completed cases had one failure, three errors and 21 skips. The complementary run completed **783 cases across 105 suites**, with eight failures, six errors and 13 skips. It covered the remaining local suites and omitted the already-started suites and legacy tests that contact public daemons.

Across both runs, **1,563 completed cases yielded 1,511 passes, 34 skips, 15 inherited failures or errors and three public-network errors**. The complete unfiltered run remains blocked. The local subset includes the 18 message and proof-of-work tests. Both network-bound attempts were terminated after the missing environment dependency was identified.

| Classification | Evidence |
| --- | --- |
| Inherited repository and voting tests | `RepositoryTests.testInterrupt` and `VotingRepositoryTests.testGetPollsByPrefixWithOffset` failed on integration, production `108bf191d`, and the pre-Reticulum optimizer integration `621dd6b1b` in the same environment. |
| Inherited QDN tests | The legacy binary PATCH test raised `MalformedInputException` on all three trees. The same 12 methods in `ArbitraryTransactionMetadataTests`, `ArbitraryDataTests` and `ArbitraryServiceTests` failed on all three trees. They cover fixed metadata digests, PATCH construction, and old service-validation expectations. |
| Public Electrum environment | `HtlcTests` had three connection errors in the loopback-only namespace. The monolithic run then waited in `DigibyteTests.testWalletAddressInfos`, whose fixture defaults to public DigiByte mainnet. Separately, the devnet generator's DigiByte `TEST3` profile has an empty server list. Run public-network reads against verified endpoints. Legacy wallet repair can broadcast when its fixture is funded. Exercise write-capable tests on disposable regtest or managed fixtures. The BTC-family ACCT and ARRR loopback tests above use controlled fixtures. |

## Isolated devnet smoke

**Passed on the packaged candidate.** Each API reported testnet with the Monero stagenet hint and the genesis faucet balance of 1,000,000 QORT. Nodes became ready 16.5 and 16.8 seconds after launch, and each saw one TCP peer before genesis. Both agreed on block 2 at 66.1 seconds after genesis. Each reported four Reticulum links, with BASE and DATA active in both nodes. Private configuration checks passed and both JVMs exited with status 0.

The harness used Siddi's Java generator with two private IPv4 hosts and a two-minute genesis lead time. Java nodes ran in separate, directly connected network namespaces, with no default IPv4 or IPv6 route. The harness disabled automatic updates and public bootstrap, set fixed development NTP, and used one minter per node. It read only local APIs and cleaned up its temporary nodes, databases and keys on exit. Run the local receipt harness against the packaged candidate as follows:

```sh
QORTAL_SMOKE_HOST_NETNS="$(readlink /proc/self/ns/net)" \
  unshare -Urn python3 /path/to/smoke-devnet.py /path/to/compiled-core /path/to/qortal-6.1.9.jar
```

## Baseline measurements and open qualification

A 100,000-row synthetic HSQLDB fixture returned 100 identical ordered rows. After three warmup queries, medians over 17 samples were **86.152 ms** for the production-shaped timestamp query and **0.398 ms** with the combined timestamp index and optimizer hint. Index creation took **84.070 ms** in memory. These measurements describe the synthetic SQL fixture. Production API throughput needs separate measurement. The repository's QDN explain-plan tests independently check that the intended index is selected.

Full historical mainnet and orphan replay, production-size migration and restart, live BTC-family swaps or ARRR lightwallet gRPC interoperability, whole mesh QDN chunk transfer, and Hub/Q-Wallets/Q-Trade journeys remain separate. The shaded artifact includes Netty 4.2 for Reticulum and gRPC components built for Netty 4.1. The loopback fixture covers plaintext RPC. Qualify real lightwallet TLS and protocol compatibility before distributing the candidate. No XMR swap, buy order or trade-key encryption code was implemented.

Raw qualification receipts and the disposable fixture harnesses are under `~/.local/state/codex/reports/qortal-trading-next-20261208/` on the build workstation.
