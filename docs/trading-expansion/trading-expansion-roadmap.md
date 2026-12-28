# Trading expansion roadmap

This consolidation integrates the Core branch histories, existing ACCTs and wallet support, Monero research, and Siddi's private devnet. It adds no new trade features. The boundaries below apply to subsequent implementation and supersede the earlier suggestion that Hub must run the entire XMR trade state machine.

## Custody and autonomous execution

- Hub derives, displays and signs with the primary wallet on-device. New trading APIs receive only the fully signed funding transaction and the public or explicitly authorized trade parameters. Primary wallet private spend keys, seeds, xprvs and private view keys stay with Hub.
- Core continues autonomous tradebot execution after the user authorizes and funds a trade. It may generate independent per-trade keys and operate limited funding wallets with explicit amounts, expiry, destinations and recovery behavior. Those keys are separate from primary wallets. Hub may close after authorization. The Core tradebot signs with its own limited keys and submits finalized transactions to the relevant network.
- Core manages foreign node selection, network validation, health, failover and chain reads. Hub retains primary wallet scanning and signing. Signed relay, protocol messages and public chain reads have distinct responsibilities. Never ask Q-Apps to carry raw signing material or wallet files.
- Preserve QORT-funded AT settlement and use existing ACCT paths whenever compatible. Future encryption secures Core's sensitive trade material at rest; shared recovery and key ownership still need explicit design.

## Network-wide dependency for XMR

Run the [native finality study](../native-finality-plan.md) alongside the
devnet and daemon transport work. Start with an observation-only prototype.
For step 3, require evidence of one irreversible QORT history at both lock
and settlement. Test unattended XMR recovery separately. Existing markets
and wallet transport can continue independently of this research.

## Sequencing

| Order | Deliverable and evidence |
| --- | --- |
| 1. Reusable development testnet | Adopt the [devnet plan](testnet-implementation-plan.md). Automate clean genesis, verified network isolation, minting, recovery, private Core/Hub/Q-App interoperability and BTC-family success/refund fixtures. |
| 2. Core-managed XMR daemon transport | Trace the pinned desktop wallet and implement the daemon pool and narrow signed relay with typed errors and exact atomic amounts. Use isolated tests for worker traffic, failover and lost relay replies. Mainnet Core-backed XMR wallet capability remains a separate release gate from trading. |
| 3. Prove XMR settlement | Freeze the claim/cancel/recovery transcript and funding order. Bind proofs, keys, fees and deadlines to both networks, both parties and the exact funded output. Prove unilateral recovery at each funded boundary under stated chain and monitoring assumptions. Test both roles, dead peers, expired or orphaned claims, and replays. Keep the [counterexamples](../monero-crosschain-trades.md) in the verification suite and review the proof independently. |
| 4. Scoped Core trade keys and storage | Define independent funded-wallet lifecycle, idempotent writes before relay, restart/resume behavior, and recovery in a second environment. For sensitive fields use AES-256-GCM with a node-local encryption key stored separately from the database, fresh nonces, authenticated record identity and version, and an operator recovery plan for the key and journal. Keep ordinary primary-wallet backup behavior intact. |
| 5. Buy-order advertisements | Define a signed, versioned P2P purchasing advertisement with exact amounts, network/genesis, expiry, replay protection and revocation/consumption rules. Hub funds an independent wallet with an approved, locally signed payment. On acceptance, create a conventional QORT sell AT and use the appropriate ACCT where compatible. Handle duplicate acceptance, funding conflicts, expiry and spent or abandoned advertisements. |
| 6. Client market and activation | Release Q-Trade changes after Core and Hub capabilities agree and both sides can recover unattended. Carry QORT at eight decimals and XMR at twelve using exact serialized amounts. Coordinate any AT hash or VM activation by height after integrated custody, performance and historical replay testing. Keep monitoring and recovery available if creation is turned off. |

Start with the devnet and Core XMR transport. Keep swap adjudication behind the protocol proof and test both funded branches through recovery before we expose a market. The [activation audit](consensus-and-activation-audit.md) identifies which changes need network coordination and which remain node-local.
