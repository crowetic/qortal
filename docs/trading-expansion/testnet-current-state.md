# Siddi's devnet implementation

Jürg Schulthess introduced the devnet generator at `1484ec940` and the custom-port usage example at `96bf85281`. Follow-on commits include Hub wallet exports (`a33c21e59`), fixed-network and restart changes (`0cd566684`, `57a6a2d5b`), test mesh announcements (`3a329b501`), and multiple configurable gateways (`1ac7b6a19`). The sources integrated here are from [upstream Reticulum at `d5d4d041c`](https://github.com/Qortal/qortal/commit/d5d4d041ce1ef460409f1aad740e3e01f9fcd186).

| Component | What it does |
| --- | --- |
| [DevnetGenerator](../../src/test/java/org/qortal/devnet/DevnetGenerator.java) | Generates a private chain from bundled mainnet rules or a supplied base, preserving asset transactions and using fresh genesis timestamp and accounts. Past features activate immediately, historical windows are closed and future sentinel triggers remain. |
| [make-devnet.sh](../../reticulum/rngit-livetest/make-devnet.sh) | Compiles test sources, computes the Maven test classpath and invokes the generator. Assumes Java, Maven and a populated dependency cache because it uses offline Maven. Accepts hostnames/IPv4, start lead time, output directory, per-node port increment, gateway count, mesh network name and passphrase and repeatable funded-account specs. |
| [Setup and deployment](../../reticulum/rngit-livetest/DEVNET-SETUP.md) | Copy common `devchain.json`, the per-node settings, matching JAR and generated `rngit/config`. Start in each node's own directory. Generate an API key and install exactly its own generated minting key before genesis. |
| [RNGit runbook](../../reticulum/rngit-livetest/DEVNET-RUNBOOK.md) and [Hub backup helper](../../reticulum/rngit-livetest/hub-wallet.py) | Exercise private QDN/RNGit and create Hub-compatible encrypted devnet wallet backups from generated accounts. The helper invokes Python and requires `bcrypt` and `cryptography`. Import test-only backups into a dedicated Hub profile. |
| [Older testnet workflow](../../testnet/README.md) | An independent, hand-configured single- or multi-node workflow. It can be used for lightweight fixture development. The generator covers reproducible multi-node bootstrap. |

## Genesis, access and recovery

Each node's prepared genesis includes a level-10 founder with a self reward-share, 1,000 QORT and minting-group membership. Each node receives only its own minting key. Default funded accounts cover a 1,000,000 QORT faucet, 10,000 QORT each for publisher and devuser and 1,000 QORT each for dev1–dev3. Generated `devnet-keys.json` is private, with mode 0600 on POSIX. Keep it off QDN and Git. These are disposable identities.

Testnet magic, a unique genesis, custom ports, per-node database directories, disabled public bootstrap, fixed IPv4 peers and a private IFAC mesh provide distinct layers of isolation. Use network egress controls for both TCP/QDN and Reticulum. The blockchain peer list is insufficient by itself, and a failed Reticulum template can fall back to a packaged public config. Same-host nodes require separate network namespaces or containers to avoid the shared-instance/control port collisions. Hostnames used for gateway/TCP topology must resolve to the correct addresses as seen by each node.

The generator prepares files. It does not orchestrate the node processes, wait for peering, or reset an existing cluster. All nodes should be running, peered and configured with the right minting keys before timestamp. Missing the first minting window can strand a fresh chain at height 1. To restart a disposable chain, stop the exact cluster, update the genesis timestamp everywhere and start with new DB directories. Treat a regenerated chain as a new environment for app data, even if the same fixture accounts are reused.

## App and foreign-chain status

Core currently reports Monero stagenet for Qortal testnet by default, but the generator provides no Monero daemon pool. Its BTC-family settings select `TEST3`, with no automatic Electrum provisioning. Hub can select the devnet API and use imported keys. Publish Q-Wallets and Q-Trade from the funded publisher and open from the devnet's QDN. Keep those profiles and app builds isolated from other networks. The current Hub XMR wallet is a desktop stagenet wallet, and the integrated branch provides no XMR swap.

The [smoke record](integration-test-results.md) records the isolated launch. The [implementation plan](testnet-implementation-plan.md) defines repeatable orchestration and foreign fixtures.
