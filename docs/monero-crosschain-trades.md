# QORT / XMR trades: protocol and Core integration work

Status: research in progress; transport plan updated 2026-11-23. `feat/xmr-trading` starts from the
verified `qdn-performance` tip `09bc1a39325219d010bb059a096cc690e9169373`.
The matching Hub/Q-Wallets testing builds already support local Monero stagenet
scanning/payments, and the owner has reported a successful payment. That wallet
path supplies no cross-chain trade protocol. No trading AT, approved hash,
consensus opcode or trade-bot entry is enabled by this research increment.

The [trading expansion roadmap](trading-expansion/trading-expansion-roadmap.md)
records the later decision to retain autonomous Core tradebots with independent
trade-specific keys. The protocol research and deployed wallet boundary below
remain the starting evidence.

## Next milestone · 28 December 2026

The [native finality plan](native-finality-plan.md) takes the manual
decision experiment below into an isolated network simulation. Its first
goal is agreement on the QORT history. The separate requirement to recover
XMR when a participant and its publisher disappear remains open.

## Can Core supply one settlement decision? 23 December 2026

**No automatic final decision was found in the current branch.** The
[synchronizer](../src/main/java/org/qortal/controller/Synchronizer.java)
uses a 240-block divergence threshold during non-forced common-block searches.
That search policy does not certify any particular payout. The configured
[chain checkpoints](../src/main/resources/blockchain.json) pin specific
block signatures. The [validation path](../src/main/java/org/qortal/block/BlockChain.java)
checks them on non-lite top-only nodes, skips unavailable blocks and can
request a rebuild on mismatch. It supplies no fresh checkpoint for each
trade.

The first local trial assumed that two histories ending at height 40
would have different checkpoint signatures. That assertion failed even
though the AT paid the buyer in one history and refunded the seller in the
other. This observation is limited to the synthetic test chain. We cannot
use a later checkpoint alone as evidence of a particular trade outcome.

The [publisher experiment](../src/test/java/org/qortal/controller/tradebot/MoneroReleaseStore.java)
therefore requires an explicit decision naming the escrow, joint key,
deposit ID, price, outcome, payment height and checkpoint. It also checks
an earlier checkpoint covering the recorded lock height. The test supplies
these inputs directly and assumes a trusted local repository. It does not
authenticate an issuer or implement a network agreement protocol.

| Local history at height 40 | What the publisher receives | Result |
| --- | --- | --- |
| Sale | Missing decision or checkpoint before payment | Wait |
| Sale | Matching sale decision | Release seller packet |
| Refund after rewind | Original sale decision | Withhold buyer packet |
| Refund after rewind | Separate matching refund decision | Release buyer packet |

The [test](../src/test/java/org/qortal/controller/tradebot/MoneroOfferTests.java)
shows how to check a decision once supplied. It also shows why each node
choosing its own decision can still release both packets. A complete design
would need Core to agree on one outcome, preserve the corresponding QORT
payment through recovery and make that evidence available to returning
nodes. No consensus behavior changed or XMR moved. Keep funding disabled.

## Pre-staged release after the wallet exits, 23 December 2026

**The wallet can exit after authorization if its publisher stays available.**
This moves the availability requirement to a service controlled by the
sender. A sender who shuts down both can still prevent recovery.

The [local publisher fixture](../src/test/java/org/qortal/controller/tradebot/MoneroReleaseStore.java)
uses a separate directory for each owner and trade. It stages either a
recipient-encrypted packet or the opening key for an existing packet. After
the AT finishes, it checks the outcome, deposit ID, joint key, QORT transfers,
empty escrow and 12 further blocks. It records the packet and outcome digest
before handing anything back. A fresh instance checks the chain again and
can repeat the same delivery. The directory is trusted single-writer storage.
The digest detects mismatched records. It cannot prevent the owner from
reading, replacing, withholding or deleting them.

The [reversal test](../src/test/java/org/qortal/controller/tradebot/MoneroOfferTests.java)
uses two independently stored encrypted packets. The buyer's publisher
released the sale packet to the seller. The test then rewound through the
buyer approval and obtained a seller refund. The seller's publisher had
never recorded the sale and released the refund packet to the buyer. Both
recipients could then reproduce the joint public key. A comparison publisher
with one shared decision record refused the second delivery, leaving the
already delivered sale packet usable even after the QORT refund.

Two isolated wallet trials staged both opening keys after deposit verification
and before approval. After the final authorization, the sender wallet did no
more work. The local Core fixture withheld release during a payout rollback,
then reread the staged record after reminting. The sale paid 1 test QORT
and the refund returned 1.09999367 test QORT including unused reserve.
The correct recipient in each trial verified 0.098191600001 net fakechain
XMR. These were separate trials with one coordinator, one JVM per trial
and fresh store objects. They did not test independent hosts, a publisher
process restart, or crash durability. The deep reversal above used only
synthetic shares.

Keep funding disabled. Local records cannot make separate owners agree on
one permanent outcome. Sharing a record also introduces a dependency on
whoever controls it and cannot reverse a disclosure.

## Wallet release after QORT settlement, 23 December 2026

**Keep funding disabled.** A cooperating wallet can wait for payment before
sharing the key. The AT cannot compel that wallet to return.

The [sale and refund tests](../src/test/java/org/qortal/controller/tradebot/MoneroOfferTests.java)
separate the public AT authorization from the private key that opens a
recipient's encrypted packet. The tests assume correct packets, a known
paired AT, a synthetic deposit ID and a trusted local repository. The
sender keeps the opening key off chain. The AT still handles QORT.

| AT outcome | Who owes the opening key | What happens if they stop |
| --- | --- | --- |
| Buyer paid | Buyer owes the seller | Buyer has QORT and the seller lacks the buyer's XMR share. |
| Seller refunded | Seller owes the buyer | Seller has QORT and the buyer lacks the seller's XMR share. |

The test wallet checks the finished AT, outcome, joint key, deposit ID,
actual payments to both addresses and empty escrow. It waits for 12 more
blocks, an experimental interval with no finality guarantee. The public
witness alone failed to open the packet on both paths.

Removing the payout before release kept the key private. Reminting the
payment and waiting again allowed release. After sale delivery, the test
rewound through buyer approval and exercised a refund. The wallet refused
a second sale release, but the seller's saved key still opened the original
packet and reproduced the joint public key. This was a local rollback test
with synthetic shares. It did not transfer XMR on the reversed branch.

Two isolated Hub trials used disposable Monero fakechain wallets. The
coordinator simulated sender cooperation on both the first attempt and
retry after checking the reminted QORT payment. The sale paid 1 test QORT
to the buyer. The refund returned 1.09999367 test QORT including the unused
fee reserve to the seller. The seller collected 0.098191600001 test XMR on
sale and the buyer recovered the same net amount on refund. These trials
used separate test transport keys and did not test Java packet compatibility.

The next design must show how the recipient can finish if the sender
disappears immediately after QORT moves. It must also show that a refund
cannot restore QORT to a seller who already has the means to collect XMR.
Increasing the wait alone provides neither property.

## Seller availability and paired buyer messages, 23 December 2026

The [Core tests](../src/test/java/org/qortal/controller/tradebot/MoneroOfferTests.java)
use the paired escrow with a synthetic deposit ID. Once the seller has
approved that deposit (`READY`), the buyer can sign an approval and a claim
that references the approval signature. The tests read the block back to
check both messages and their order. These tests use the existing
`test-settings-v2-disable-reference.json` fixture. Under those post-trigger
rules, a correctly sized reference does not enforce a dependency. The default
test fixture rejects the pending reference with `INVALID_REFERENCE`.
Let H be the approval deadline.

| What reaches the chain | What the AT does |
| --- | --- |
| Both messages together, processed before H | Pays the buyer in one execution without another seller message. |
| Only the buyer approval, processed before H | Holds the QORT in `CLAIM_COMMITTED` past H. A relay can finish only if it has the claim witness. |
| Only the claim, referencing a missing approval | Stays in `READY`. The buyer witness is public and the seller can refund at expiry. |
| Both messages in block H − 1, processed at H | Leaves the seller refund available even though the buyer witness is already public. |

In both disclosure cases the seller recovered QORT. The seller's own share and the
claim read from the block reproduced the joint public key. This check used
synthetic shares and did not spend XMR. It required no rollback. A reference
between messages cannot make publication conditional on payment.

An isolated wallet trial used Hub `14bc357d` and Monero fakechain with two
local Qortal histories starting from the same deposit. Both wallets first
matched the unlocked output and deposit ID. With no seller approval, the AT
still held the price 12 blocks past H. The buyer could rescan the deposit
but lacked the seller witness. The lab then rewound Qortal to the checkpoint
before H. In this second history the seller approved and sent nothing else.
The buyer's two messages landed together and the AT paid 1 test QORT at
height 10. After a payout rollback and remint, the restored seller wallet
collected 0.098191600001 test XMR net. The trial used disposable wallets.
The successful sale required the earlier approval and does not recover the
first history.

Keep funding disabled. A wallet must not publish the claim on the assumption
that both messages will execute together before expiry. A separate problem
remains if the seller disappears after deposit but before approval. Expiry
alone cannot supply the missing seller refund witness.

## Two linked ATs, 23 December 2026

The offline [linked escrow](../src/main/java/org/qortal/controller/tradebot/MoneroTestnetAt.java)
can trigger a [sleeping companion](../src/test/java/org/qortal/controller/tradebot/MoneroSettlementRelay.java)
when it pays or refunds QORT. The escrow is deployed first. The companion
knows the escrow address, both recipients, both token hashes and a public
32-byte context. The seller includes the companion address in the escrow's
65-byte activation. This breaks the circular address dependency. The escrow
stores the supplied address. Both wallets would need to verify the actual
programs, terms and link before relying on it.

The [sale and refund tests](../src/test/java/org/qortal/controller/tradebot/MoneroOfferTests.java)
observe the following sequence on the local chain.

| Block | What changes |
| --- | --- |
| H | A participant's release token appears in an incoming message. The escrow has not paid yet. |
| H + 1 | The escrow settles QORT and sends the token to the companion in the same execution. |
| H + 2 | The companion verifies the sender and token hash, then sends the digest `SHA-256(token + context)` to the seller on sale or buyer on refund. |

The companion can wake for other messages. Only a matching message from
the escrow releases its output. This relies on the first program emitting
the signal only in its terminal payout branches. It is not a general query
of another AT's completion or a guarantee of finality.

**The link controls delivery timing, not first access.** Given the message
at H and the companion's public context, the intended recipient computes
the identical input and opens its saved packet before either AT finishes.
An outsider still needs the recipient's key. Removing all three blocks
restores both contracts but cannot revoke a saved copy. The tests also
reject a direct message containing a valid token from another sender on
a separate history. No live trading path uses this experimental link.

## Direct spend-share check in an unsaved VM preview, 23 December 2026

The [paired tests](../src/test/java/org/qortal/controller/tradebot/MoneroOfferTests.java)
try removing the encrypted packet from the payout path. Each wallet would
have to verify the two ordered public spend keys, the joint output and the
exact escrow program before funding. The buyer's public key goes in the
claim slot and the seller's in the refund slot. These are disposable trade
keys. A wallet must never publish an account seed or a reusable wallet key.

The [test VM](../src/test/java/org/qortal/at/MoneroSharePreview.java)
compares the public key derived from the current message's 32-byte trade
seed with the expected public key for the selected outcome. The proposed
sale or refund therefore reveals the actual share the recipient needs.
An unrelated seed or the opposite role's seed produces no payment. The
recipient combines the matching seed with its own share and checks the
joint public key. This avoids trusting the contents of a sealed packet.

**Current Core does not support this rule.** The test uses ordinary local
blocks to prepare the paired state. It changes the two hash checks only in
a private copy of the code for one VM execution. It compares the proposed
payments and execution fees with the escrow balance without saving the
result. Ordinary execution still checks hashes and leaves the trade pending.
The preview fee is a test accounting check. It does not price a new VM
function. No opcode is registered, no market is enabled and no actual
QORT settlement follows from a preview.

The Java preflight uses synthetic keys and a joint public key in place of a
complete Monero address commitment. It does not establish peer identity,
proof of possession, deposit validity or network finality. An implementation
would need to bind the exact address and agreement, validate both parties'
proofs and enforce the rule consistently at every node. A wallet-only check
cannot enforce a different AT payout rule. The same disclosure, permanent
silence and rollback risks remain. Keep funding disabled.

## Separate claim and refund packets, 23 December 2026

The paired AT can check two random release tokens instead of the actual
wallet shares. The [Core tests](../src/test/java/org/qortal/controller/tradebot/MoneroOfferTests.java)
give each recipient a correctly prepared local packet before approvals.
They use disposable Qortal accounts and synthetic shares. This changes the
test inputs only. The AT still compares hashes and handles QORT.

| Outcome | Who must publish | What the recipient needs |
| --- | --- | --- |
| Sale after paired approvals | Buyer publishes claim token | Seller's private key, stored sale packet and claim token |
| Refund after incomplete approvals and expiry | Seller publishes refund token | Buyer's private key, stored refund packet and refund token |

With the intended inputs, the correct recipient reconstructs the joint
commitment. The token for one outcome fails to open the opposite packet.
The token becomes usable as soon as the recipient sees it, including before
confirmation. An AT payout does not generate it. If the publisher disappears
before disclosure the recipient still lacks a necessary input.

**An authenticated packet can contain the wrong share.** A negative control
pays the buyer the full QORT price. The seller successfully decrypts its
packet but the resulting share fails to reproduce the joint commitment.
The AT cannot detect that mismatch. Checking it after payment is too late.
Any funding proposal needs a way to establish packet correctness before
exposure, preserve recovery material across restarts and handle a missing
publisher. These tests do not authorize funding.

## Encrypted delivery to both accounts, 23 December 2026

Can a Qortal AT deliver both packets together? The test-only
[envelope exchange](../src/test/java/org/qortal/controller/tradebot/MoneroEnvelopeExchange.java)
accepts the first 96-byte packet from each of two fixed accounts. Each
sender encrypts a disposable test share for the opposite Qortal public key.
The AT waits for both inputs, then emits three 32-byte messages per recipient
in one execution. A separate QORT escrow stays locked throughout the test.

The distinction is when a recipient can first **read** the information.
The [tests](../src/test/java/org/qortal/controller/tradebot/MoneroOfferTests.java)
check three points in the exchange.

* A buyer with the incoming transaction in its local unconfirmed pool can
  already open it. The AT has not processed either packet yet.
* The buyer can also open the copy in public AT state before submitting
  anything. The outsider's key fails. Refusing to submit the second packet
  leaves the first recipient with information the other party lacks.
* Both outgoing packets can appear in one block even when one decrypts
  correctly to a value that fails the trade commitment. The AT checks the
  sender and length. It cannot inspect the encrypted contents in this design.

Orphaning the delivery block and second submission does not revoke the
recipient's saved copy. Use account encryption for confidentiality from
other readers. Do not rely on AT forwarding to control first access or
put both spend shares into this exchange. A proposed improvement must
identify the missing input that makes each early packet unusable and show
how the rightful recipient obtains it even when the other trader stops.

## Paired deposit acknowledgments, 23 December 2026

The offline `pairedTrade` experiment fixes both traders, amounts, deadline
and commitments when the seller deploys the QORT escrow. It does not use
the public order book. The seller must activate the reservation before
the buyer funds. A reservation that expires before activation returns QORT.

After funding, each wallet should independently check its agreement and
the actual unlocked XMR deposit. Both send the same 64 bytes to the AT in
separately signed Qortal messages. The first 32 bytes are the joint wallet
commitment and the remaining 32 are the deposit transaction ID. The AT
authenticates the senders and compares the bytes. It has no Monero view.

| Messages processed before expiry | AT behavior |
| --- | --- |
| Only one participant approves | Pin that deposit ID and wait. A duplicate or a mismatch cannot commit. |
| Both approve the same deposit | Enter CLAIM_COMMITTED in either order, including in one block. |
| No matching pair by expiry | Require the seller's refund witness to return QORT. |

On a committed history, only the claim witness can pay the fixed buyer.
The seller's approval is public authorization. Its refund share must stay
private on the sale path. Publishing both spending shares would give both
participants access to the joint output. A rejected transaction can still
expose a share.

**This does not solve permanent silence or finality.** Before commitment
the seller can disappear without disclosing the refund. After commitment
the buyer can disappear without disclosing the claim. If the payment is
orphaned but both approvals remain, a relay can repeat a disclosed claim.
If the approvals themselves disappear, a seller that observed the claim
may still be able to refund QORT on the replacement history. The regression
tests exercise synthetic shares and QORT payments, without spending XMR.
Keep the candidate excluded from funded trading.

## Offline buyer acceptance experiment, 23 December 2026

The [claim intent candidate](../src/main/java/org/qortal/controller/tradebot/MoneroTestnetAt.java)
keeps QORT settlement in the AT. The seller wallet checks the XMR deposit
and sends its transaction ID. The AT records that authorization without
querying Monero. The buyer must independently check the trade and deposit.
This experiment uses a synthetic transaction ID and disposable shares.

1. In READY the selected buyer echoes the exact public ID before expiry.
   A claim secret is unnecessary at this step. The AT checks the height
   when it processes the message. An acceptance processed at expiry is too late.
2. The buyer must observe CLAIM_COMMITTED on its accepted history before
   disclosing its share. While that commitment survives, the deadline no
   longer closes the claim. A valid witness from any sender pays only the
   selected buyer. A relay can therefore repeat a disclosed claim.
3. Without acceptance, the previous witnessed refund rule remains in effect.
   A seller must never disclose its share after commitment. Even a rejected
   message can expose its contents to the buyer.

**Keep this candidate offline.** If the buyer disappears after acceptance
and before disclosure, the AT has no remaining refund path. A rollback that
removes acceptance can restore the refund path even after the buyer has
shared its secret. Seller disappearance before authorization also remains
unresolved. Neither party should treat a block count as a proven solution.
The next design must show how a surviving participant can complete or recover
at each handoff without leaving a competing exit usable after the sale.

The [Core tests](../src/test/java/org/qortal/controller/tradebot/MoneroOfferTests.java)
exercise the experimental program on the local test repository. It is excluded
from offer recognition. No market activation, wallet integration or consensus
change is part of this experiment.

## First executable milestone

- [AT admission characterization tests](../src/test/java/org/qortal/test/at/DeployAtApprovalTests.java)
  exercise the real validator before, at and after its activation boundary,
  spoofed metadata, historical recognition versus admission, all six latest
  trading programs, data-only changes and state-size enforcement.
- [An offline finite-state model](../tools/xmr-trading/README.md) generates
  counterexample traces for four incomplete protocols. Tests also establish
  reachable honest completion and early recovery paths, replay every reported
  trace and fail explicitly if exploration exceeds its bound.
- [The AT approval audit](at-deployment-approval.md) records the ten accepted
  hashes, exact enforcement boundary and a separate future activation plan.
  The [wallet roadmap](monero-support-plan.md) tracks integration milestones.

These are executable research checks, not a cryptographic implementation or a
claim that atomicity has been established. No database migration is introduced.

## Findings from the current Core

A new Monero trade protocol should have its own versioned AT and code hash. The
existing Bitcoin-family/Pirate ACCT implementations assume a compatible foreign
redemption mechanism. Registering XMR beside them does not supply that mechanism.

* `transaction/DeployAtTransaction.java` bounds code and serialized state to
  1024 bytes each. The wire decoder separately bounds creation bytes to 4096.
  When candidate block height is **greater than** `atValidateHeight` (2,521,500
  in the standard chain config), it compares Base58(SHA256(code)) with ten
  `APPROVED_CODE_HASHES`. From block **2,521,501**, unknown code is rejected as
  `INVALID_CREATION_BYTES` in transaction/block validation, regardless of labels.
* `crosschain/SupportedBlockchain.java` separately maps coin, ACCT name and exact
  code hash to implementations. `controller/tradebot/TradeBot.java` resolves those
  implementations and their persistent state handlers. A whitelist entry alone
  neither indexes nor executes an XMR trading workflow.
* The pinned CIYAM AT engine (`com.github.iceburst:AT:1b731d1`) supplies hashes,
  message handling, balances and payouts. Inspection of `FunctionCode` and
  `at/QortalFunctionCode.java` found no Edwards point/scalar verification or
  adaptor-signature primitive. Qortal transaction signature verification outside
  the AT VM is not an AT-accessible Monero verification primitive.

Adding an accepted AT hash changes consensus acceptance: older nodes can reject
blocks containing it. New VM behavior has the same coordination requirement.
An owner testing JAR cannot unilaterally activate a new protocol on Qortal mainnet.
Use an isolated Qortal test chain for the AT prototype, then arrange reviewed,
height-gated network activation and compatible node upgrades. Appending a hash to
the existing list gives no future activation boundary: it permits it immediately
past the old global trigger. A future XMR contract needs its own activation
height, with existing hashes and behavior preserved. Mainnet Qortal paired with
Monero stagenet is a wallet testing mode, not an isolated Qortal AT network.

## Why the existing HTLC cannot simply be copied

Monero lacks Bitcoin's script-based HTLC redemption path. The published
[Bitcoin/Monero protocol paper](https://arxiv.org/abs/2101.12332) uses adaptor
signatures; the [h4sh3d reference protocol](https://github.com/h4sh3d/xmr-btc-atomic-swap)
describes verifiably encrypted signatures and cross-curve proofs. Those are
primary references for the security argument, not drop-in Qortal implementations.
Qortal uses a different transaction/AT model and signature scheme from Bitcoin.

An AT that accepts a hash preimage does not prove that the preimage is the spend
share needed for the actual Monero deposit. A daemon's assertion that payment was
sent is not an atomicity proof. An ordinary `SEND_COIN` approval also does not
establish trade intent, refunds, counterparties or completion conditions.

## Roles and recovery requirements

For the first candidate transcript, call the party depositing QORT the **QORT
seller**, and the party depositing XMR the **QORT buyer**. A candidate joint-address
construction has the seller fund a Qortal escrow first, then the buyer fund a
Monero address whose spend key requires both independently verified shares.
This is a modeling convention, not a selected safe protocol. Both offer directions
must map to these economic roles explicitly; reversing a UI price does not prove
that funding order or recovery remains safe.

The model currently demonstrates:

| Incomplete rule | Counterexample |
| --- | --- |
| Buyer may claim only after the seller marks readiness; ordinary AT timeout returns QORT | Seller disappears after QORT funding, buyer funds XMR, AT refunds QORT; no unilateral Monero refund share exists. |
| Buyer may instead claim after a timeout without readiness | An unavailable seller's QORT can be claimed even when the buyer never funded XMR. A design requiring active early refund must state that monitoring assumption. |
| A claim reveals the buyer's spend share before confirmation | The claim can miss its inclusion deadline; QORT refunds while the public share still lets the seller take XMR. |
| A claim checks only an unrelated hash preimage | QORT pays out without revealing a usable spend share for the funded Monero output. |

These are deductions from the sandbox's stated transitions and abstractions,
not claims about vulnerabilities in an external implementation. A simple
two-secret escrow needs additional mechanisms or explicit availability
assumptions to address these cases. An AT has public state and cannot hide a
private refund share for later disclosure.

The next transcript must name every witness and verify its binding to the exact
trade, networks, parties, output, keys and refund destinations **before funding**.
For every funded boundary, document which already-held material allows completion
or recovery if either process or counterparty disappears. Include an encrypted
journal/backup contract for per-trade material, independent of the ordinary wallet
seed, before adding side effects. Pre-signed recovery transactions, adaptor
signatures and watchdog availability are candidates to investigate, not assumed
features of today's Hub wallet.

Choose confirmation and timeout budgets from explicit finality, inclusion,
network-delay and reorg assumptions. Budget Monero output unlock time, Qortal AT
message processing, payout/sweep fees and AT execution reserves separately.
A synchronized wallet and an unlocked output are different conditions. Model
publication of every revealing message separately from confirmation; orphaning a
transaction never makes its disclosed witness private again. No safe production
timeout values have been selected yet.

## Protocol choices to investigate before choosing bytecode

| Candidate | Required work | Main unresolved gate |
| --- | --- | --- |
| Adapt an established adaptor-signature construction to a Qortal escrow/payout transaction | Exact Qortal signing algebra, adaptor extraction, canonical scalars/points, pre-signed recovery transactions, transcript proofs | A full proof that either party can recover after every abort; Bitcoin ECDSA code cannot be reused unchanged |
| A purpose-built AT and joint Monero spend-key construction | Bind spend shares to the funded output and claim/refund paths; possibly bounded Edwards verification in the VM | Independent refund liveness: a public secret/point check alone does not create a unilateral Monero refund |

The [Athanor ETH/XMR implementation](https://github.com/athanorlabs/atomic-swap)
is a contract-based design reference, but its repository was archived on
2026-09-01. Do not adopt it as an actively maintained security dependency. Any
contract design must be re-derived for Qortal's AT timing, messages, reorgs and
cost/size limits. Prefer a narrowly scoped, reviewed primitive over embedding
large cryptographic proofs into every AT state.

These alternatives are research directions, not a claim that either is already
safe. Freeze one protocol transcript and recovery proof before implementing an
AT whitelist entry. In particular, reject a naive design in which a maker can
redeem QORT without a confirmed XMR deposit, or a failed counterparty must reveal
a secret voluntarily before the other party can recover locked XMR.

## Work packages and acceptance gates

1. **Protocol specification.** Assign QORT seller/XMR seller roles; define both
   network IDs, amounts (8-decimal QORT / 12-decimal XMR), per-trade keys, joint
   address/view-key ownership, authenticated transcript, bounded messages,
   confirmations, fee changes and timeout units. Enumerate every abort boundary,
   including one-sided funding, readiness withheld, claim/refund races, deep
   reorg, malicious subgroup points, duplicate messages and a restarted client.
   Produce a written atomicity/refund-liveness argument and independent review.
2. **Cryptographic prototype outside consensus.** Use disposable keys and local
   chains. Pin reviewed implementation dependencies and independent vectors;
   validate extraction and refund transactions under adversarial transcripts.
   Account wallet keys must never double as shared trade secrets. Ordinary Qortal
   account backups recover the wallet; any additional per-trade secret/transcript
   and pending recovery state require an explicit encrypted, recoverable design.
3. **AT/VM prototype.** Specify `MoneroACCTv1` only after step 1. Compile bytecode
   deterministically, assert the exact hash and size limits in tests. If needed,
   define a bounded, deterministic VM verification function with canonical input
   validation, subgroup checks, metered cost, invalid-input behavior and an
   activation height; test every boundary and rollback/orphan path. Do not run
   daemon RPC, wallet scanning or spend-key handling inside consensus execution.
4. **Core plumbing.** Register the frozen ACCT/code hash in `SupportedBlockchain`,
   add public trade data/API and presence handling, persistence/migrations and
   recovery semantics. Keep primary-wallet signing in Hub and use independently
   generated trade-specific keys for the autonomous Core state machine.
   Keep schema/index/migration changes on `performance-db-improvements`, per the
   owner's branch policy. Define a versioned 12-decimal trade DTO rather than
   changing the shared eight-decimal adapter. Decide checked signed-long limits
   versus wider storage explicitly. Add the exact deployment hash only with
   coordinated activation.
5. **Hub approval and Core execution.** Bind each approval to the account, both
   networks, counterparty, exact amounts, AT hash, escrow address, fee limits and
   timeout schedule. Hub signs primary-wallet funding locally. Core persists the
   encrypted trade-specific transcript before releasing any trade witness or
   submitting a transaction. It resumes monitoring and recovery after restart.
   Q-Apps receive public trade state and never receive private keys or spend shares.
6. **Testing and rollout.** Both trade directions, every abort/refund, unknown
   broadcast outcome, concurrent requests, malformed proofs, stale chain tips,
   reorgs and backup recovery must pass on isolated chains. Then use worthless
   test networks with independent review and a coordinated upgrade before
   considering real-value trading. Wallet-only Qortal-mainnet/stagenet testing
   does not authorize placing a real QORT trade offer.

## Next implementation queue

| Order | Deliverable | Evidence required before advancing |
| --- | --- | --- |
| 1 | Compare an adaptor-signature construction with a purpose-built AT construction | Exact signing algebra, proof dependencies, refund material, online/watchdog assumptions, bounded VM feasibility and a written decision. Reject any candidate that leaves a funded party dependent on voluntary cooperation. |
| 2 | Freeze a versioned transcript and extend the executable model | Both roles, withheld readiness, no foreign funding, delayed disclosure, reorgs, fee exhaustion and restart traces; safety/liveness claims state their assumptions. |
| 3 | Implement a local two-party cryptographic prototype | Independent positive/negative vectors for scalar/point validation, witness binding/extraction and actual completion/recovery on isolated chains. Independent cryptographic review remains required. |
| 4 | Specify `MoneroACCTv1` and any required VM primitive | Deterministic compiled hash/data layout, metered worst-case execution and size limits, admission/execution activation tests and existing-chain regressions. |
| 5 | Integrate public Core coordination with private Hub execution | Versioned capabilities/messages and crash-safe encrypted recovery, followed by Q-Trade offer/approval/recovery UI. Coordinate any schema work through the database branch. |

The next coding milestone is the transcript and local cryptographic prototype,
after selecting a construction whose recovery argument survives the modeled
failures. The final AT hash and network activation come after that evidence.
This initial branch needs no new JAR or service restart: production behavior,
the current AT list and database schema are unchanged.

## Planned Core-managed daemon transport

Owner decision, 2026-11-23: keep this work on `feat/xmr-trading` for a future
increment. This is a plan, not an implemented connector. Leave the already-tested
`qdn-performance` and matching Hub STAGENET pre-release code, configuration and
binaries unchanged. Direct STAGENET daemon access remains the current testing
path until a separate, compatible Core/Hub candidate passes the gates below.

The target connection path is:

```text
Q-App -> trusted Hub wallet/worker -> selected Qortal Core -> Monero daemon pool
```

Core owns daemon connections, candidate discovery/loading, network validation,
health checks, selection, load distribution and failover. Hub connects only to
the selected Core for XMR network operations, with no direct-daemon fallback.
Hub continues to derive keys, scan locally, prepare/sign payments, obtain
approvals and preserve encrypted caches and pending-payment journals. For this
wallet transport, Core receives public chain requests and locally signed transaction bytes, never root
seeds, private spend/view keys, wallet files or wallet-RPC signing requests.
This transport work does not enable mainnet wallets or cross-chain trading.

Implementation work packages:

1. **Transport contract.** Trace the pinned Hub worker's actual daemon calls,
   including binary scan traffic and transaction relay. Define a versioned,
   capability-advertised Core API with an explicit network and typed errors.
   Preserve exact integer and binary payloads. Allow only the required daemon
   operations; do not expose arbitrary URLs, unrestricted RPC or daemon admin
   methods. Select the authentication, hosted-node access and cancellation
   contract before implementing the adapter. A transport change must not move
   wallet cryptography into Core.
2. **Pool and discovery.** Load operator-configured seeds into separate pools for
   each supported Monero network. Define and verify a discovery source against
   the pinned daemon protocol before accepting discovered candidates; a peer
   address alone does not establish a usable RPC endpoint. Bound candidate
   counts, discovery frequency and probes. Validate endpoint, DNS and redirect
   policy, with explicitly configured local daemons supported. Q-Apps cannot
   add endpoints. Do not mix networks or silently enable a broader wallet mode.
3. **Health and load distribution.** Validate network/genesis, supported protocol,
   sync status, tip freshness and lag before serving a wallet. Track latency,
   failures and in-flight work; distribute load among healthy candidates while
   retaining a stable daemon for a bounded scan session. Apply cooldown/backoff
   to unhealthy nodes and bounded reselection after failure. Define how
   conflicting tips, all-unavailable pools and recovery are reported; never
   return an unavailable wallet as a zero balance. Health checks do not make a
   remote daemon's data trusted.
4. **Bounded forwarding and failure semantics.** Limit request/response sizes,
   concurrent scans, queues and connect/read/total deadlines so daemon work
   cannot exhaust Core's gateway threads or heap. Retry safe reads within one
   overall deadline. A relay timeout has an unknown submission outcome: retain
   the transaction hash and Hub journal, reconcile by hash, and do not blindly
   replay a state-changing call on another daemon or construct another payment.
   Return useful pool health/reason codes without logging private wallet data,
   credentials or full transaction bodies.
5. **Hub integration and compatibility.** Route both the service's daemon probes
   and the real wallet worker through Core, bound to the selected account, node
   and network. Invalidate stale requests on node/account switches. Require the
   new Core capability; an older Core must produce an upgrade/unavailable result
   rather than trigger direct Internet access. Preserve the frozen account
   derivation, ordinary Qortal backup recovery, permission flow and local signer.

Acceptance requires mock-daemon fault injection for discovery admission, wrong
networks, stale/busy nodes, malformed/oversized payloads, timeouts, concurrent
scans, pool exhaustion, failover and recovery. Use the actual pinned wallet
worker on local chains to verify scan/balance/history, reorg handling and lost
relay replies. Deny Hub outbound daemon access while allowing its selected Core
connection and demonstrate the complete wallet flow through Core. Check that
keys remain local and existing QDN/ARRR/other-wallet behavior is preserved under
load. Record a Core/Hub compatibility matrix and operator pool configuration
before a separate owner-authorized rollout. No runtime tests or builds are
claimed for this documentation update.

## Verification of this milestone

On 2026-11-20, Java 11 compiled all production/test sources and **141 selected
Core tests passed with zero failures, errors or skips**. This covers the ten new
admission tests, all six current v3 ACCT suites, BTC/LTC v1 suites, AT repository
tests and Monero address/amount/network tests. The offline model's **ten tests**
passed; its CLI emitted all four expected rejected-candidate traces. The legacy
browser probe's five Node fixture tests also passed; its browser scenarios and
Hub's runtime suite were not rerun for these documentation/test-only changes.

```bash
JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64 \
PATH=/usr/lib/jvm/java-11-openjdk-amd64/bin:$PATH \
mvn -o -B -Dmaven.gitcommitid.nativegit=true -DskipJUnitTests=false \
  -Dtest=DeployAtApprovalTests,ACCTTests,BitcoinACCTv3Tests,LitecoinACCTv3Tests,DogecoinACCTv3Tests,DigibyteACCTv3Tests,RavencoinACCTv3Tests,PirateChainACCTv3Tests,LitecoinACCTv1Tests,BitcoinACCTv1Tests,AtRepositoryTests,MoneroAddressTests,MoneroAmountsTests,MoneroNetworkSelectionTests \
  test
python3 -B -m unittest discover -s tools/xmr-trading -p 'test_*.py' -v
python3 -B tools/xmr-trading/protocol_model.py
```
