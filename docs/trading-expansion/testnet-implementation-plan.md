# Reusable Qortal development testnet plan

Use [Siddi's generator](../../src/test/java/org/qortal/devnet/DevnetGenerator.java) as the source of genesis, node settings, gateway topology and genesis accounts. Add a lifecycle wrapper in a separate implementation task. The [current-state audit](testnet-current-state.md) describes the built-in behavior and its manual steps.

## 1. Create a repeatable Qortal environment

1. Accept a devnet ID, exact Core Git revision or verified JAR, topology, network mode, start lead time and optional fixture seed policy. Generate once, before starting any nodes. Record a public manifest of the genesis hash, Core build, network IDs, node endpoints and enabled protocol versions. Keep the generated keys in a separately permissioned directory.
2. Support a single-node loopback profile for RPC and fixture work and a two- or three-node isolated profile for real TCP, QDN and Reticulum. Reuse `make-devnet.sh` and generated per-node settings. Use fixed network endpoints, private IFAC credentials and one minting key per node in multi-node mode. Set development NTP and disable bootstrap and auto-update for an offline profile. Restrict API access and enforce actual egress isolation independently of Core settings.
3. Scaffold deployment, bind each process to its own directories, and confirm readiness before genesis. The wrapper should poll each API, verify the expected network/genesis, install its own minting key and confirm peering. After genesis, check block height, a common block signature, at least one second minter advancing the chain, TCP peers, Reticulum BASE/DATA links where enabled and QDN publish/retrieve.
4. Make stop and reset explicit and repeatable. Stop by recorded owned process, container or service identity. Refuse mismatched genesis, unexpected ports or an existing environment with a different manifest. Reset disposable state by making a new generation of data directories, and only remove a named prior generation after its ownership is verified. Surface a missed minting window before attempting recovery.
5. Test the same manifest generator in Docker Compose and multi-host mode. Compose should use an internal per-devnet network with one writable volume per node, identity and log directories by generation and a narrow loopback API publish. Resolve names from a bootstrap container on that network, or assign fixture subnet addresses in the manifest, before calling the existing generator. Multi-host should render the same per-node files and deploy via existing lifecycle automation, with internal address resolution, firewall allowlists and clocks checked before genesis. Avoid shared Reticulum listener and control ports across processes in the same network namespace.

## 2. Add foreign chain profiles

| Profile | Integration and proof |
| --- | --- |
| Monero isolated | Add a pinned loopback/private `monerod` regtest fixture, disposable miners and accounts and explicit format/network checks. Monero regtest may use mainnet-format addresses. Bind the fixture to an isolated endpoint and chain identity so that address format can never select live mainnet. Hub's local wallet requires a tested regtest adapter, and Core's future daemon pool needs a separate development-only capability. |
| Monero stagenet | Keep a distinct, explicitly networked profile for interoperability with the existing desktop wallet. Restrict Core/Hub routes to the selected stagenet service and manage fixture funds separately. Use no real-value QORT or XMR. |
| BTC-family local | Start with Bitcoin and Litecoin regtest where supported. Provide coin daemons plus Electrum-compatible indexers, choose the corresponding Core network settings, and assert network identity and confirmations. Run funding, claim and refund after controlling chain height or mock time. Extend DOGE, DGB and RVN when their actual regtest provider and fixtures are verified. |
| BTC-family public test | Provide an opt-in testnet profile only when protocol compatibility needs it. Select read-only cases for the public profile. The inherited wallet repair test can broadcast. Run it and other write-capable checks only with disposable funding on a controlled chain. |

For the first XMR protocol experiment, keep both the Qortal AT feature trigger and foreign-chain timing configurable in isolated fixtures. Use test-only activation values and check the normal whitelist still applies by default. Include malformed input, delayed observations, competing claims and chain reorg scenarios. Preserve encrypted per-trade state across process restart and recovery.

## 3. Connect the Qortal apps

Use a dedicated Hub profile pointed at a single named devnet Core and import encrypted fixture wallets made from the generated test accounts. Publish the matching Q-Wallets and Q-Trade packages from the devnet publisher. Keep app cache and wallet permissions scoped to the network and genesis. Add smoke checks for QORT balance, send approval, signed funding, existing BTC-family offer/accept/refund, and XMR wallet discovery before introducing XMR trade UI. Leave users a visible test-network identity and an API capability that can reject incompatible client builds.

Deliver an offline two-node CI smoke, a restart/reset test, one BTC-family round trip with refund, and an XMR wallet transport fixture before adding real-volume or multi-host qualification. Reticulum mesh QDN chunk delivery remains a separate integration exercise from observing mesh links.
