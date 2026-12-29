# Native finality for Qortal

**Research plan · 28 December 2026.** The first deliverable is an isolated
simulator and an observer that reports what it would finalize. Neither may
change minting, rewards, fork choice, AT execution or live trading.

The goal is for returning and continuously connected nodes to agree on the
same irreversible history under explicit fault assumptions. Payments, assets,
Q-Apps and tradebots could distinguish inclusion from finality. Synchronization,
bootstrap and pruning could use the same evidence once recovery is proven.
Finalizing a QDN publication record does not guarantee its files remain available.

## First experiment and outstanding risks

The [offline simulator](../tools/finality/README.md) is ready for synthetic
experiments and comparison of supplied account snapshots. It is a simplified
two-phase model. The first sweep used synthetic participation only. Historical replay,
a devnet voting observer and performance benchmarks remain open.

The first sweep covered 540 combinations across nine scenarios. In the
default 60/40 partition the last finalized height stayed at 20 while the
clock reached the example AT deadline at 36. Height 36 finalized at 52.
That result depends on the synthetic roster and zero message latency.
It does not select a production interval or demonstrate a safe refund.

| Risk | Evidence required before activation |
| --- | --- |
| Concentrated voting power | Compare account and operator weights across levels, founder treatment and reward shares. Report uncertainty in ownership. |
| One minter on several nodes | Show that simultaneous installations and restored backups cannot authorize conflicting votes. Deduplicating a single tally is insufficient. |
| Loss of quorum during a trade | Define what happens to each funded AT while blocks advance but finality stalls. Test expiry, recovery and both parties leaving. |
| Membership changes | Specify who authorizes the next roster, when penalties and cancellations apply, and how an offline node verifies each transition. |
| Resource costs | Compare voting against current batched rewards on low-powered nodes. Measure gossip, verification, storage and catch-up costs separately. |
| Finalized software error | Rehearse a safe halt, investigation and coordinated recovery. A local rollback cannot recover assets already transferred on another network. |
| Bootstrap and pruning | Show how a new node validates retained evidence from a documented starting point without relying on one bootstrap server. |

## First participation observations · 29 December 2026

The [read-only sampler](../tools/finality/README.md#observe-current-participation-on-one-core)
compares public online announcements from one Core. The first two samples
came through the configured Core connector. We replaced addresses with
temporary labels and applied the same sampler calculations offline.
Only aggregate figures are recorded here.

The node reported 100% sync. Its 18:10 UTC bucket contained 346 distinct
positive-level minters and the 18:20 bucket contained 345, all present
in the first. These are bucket start times. The reads were only a few
minutes apart, between reward windows, with status heights 2,849,828
through 2,849,832. The second observation was early in its bucket.
Membership used the underlying minter field. The level summary endpoint
can group sponsored reward shares differently.

| Policy | Initial weight | Votes needed by weight | Top 10 share | Weight seen again | Fewest highest-weight absences to miss quorum |
| --- | ---: | ---: | ---: | ---: | ---: |
| Equal | 346 | 231 | 2.89% | 99.71% | 116 |
| Effective level | 2,220 | 1,481 | 3.87% | 99.64% | 98 |
| Level capped at 5 | 1,683 | 1,123 | 2.97% | 99.70% | 113 |
| Effective minted count | 536,743,271 | 357,828,848 | 4.85% | 99.58% | 78 |
| Integer square root of count | 420,515 | 280,344 | 3.84% | 99.64% | 94 |

All five hypothetical thresholds were reachable **if every returning
minter voted**. That assumption remains untested. The comparison freezes
the first observation's weights. It cannot identify independent operators,
measure missed rounds or infer a safe voting interval. Prioritize comparing
ordinary and capped levels across complete payout cycles and several nodes
before selecting weights. Keep the other policies as controls.

## 1. Measure participation and simulate agreement

- [ ] Replay historical minting levels and reward-share ownership. Measure
  participation between payouts on the devnet. Record gaps where historical
  blocks cannot establish online participation. Existing online timestamps
  cannot serve as votes for a particular history.
- [ ] Start with one weight per underlying minting account equal to its
  effective level. Compare founder treatment, penalties and concentration
  under common ownership. Multiple reward shares must not multiply a vote.
  State which independence assumptions cannot be measured.
- [ ] Model a [GRANDPA-style protocol](https://arxiv.org/abs/2007.01560)
  with separate voting rounds alongside minting. Start with more than
  two-thirds of fixed eligible weight and assume less than one-third
  faulty weight. Specify vote locks, round transitions and restart behavior.
  A vote count alone cannot establish finality.
- [ ] Try two-block rounds first and compare three and five. Test a
  100-block voter refresh separately. Derive membership from previously
  finalized state, define the initial trusted roster and require an agreed
  handoff. Never shrink the denominator to the peers currently visible.
  Keep both schedules independent of the 1,000-block reward cycle.

Report configured and observed devnet block times alongside median and
95th-percentile time from inclusion to finality. Measure missed
rounds, catch-up time, bytes per peer, verification CPU and certificate
storage. Treat two to four minutes on a healthy network as a hypothesis.
Publish reproducible results and a recommendation before fixing parameters.

## 2. Verify recovery and define Core integration

- [ ] Test competing histories, partitions and healing, delayed votes,
  offline voters, voter changes, restarts, stale backups and mixed versions.
  With insufficient votes, keep the last decision and defer new finality.
  Never finalize on a timeout. Demonstrate recovery when quorum returns
  under the stated network assumptions.
- [ ] Specify evidence binding the network, voter set, round and exact
  history, including the AT outcomes a client relies on. Verify it on
  fresh and returning nodes. Retain the evidence needed after pruning.
- [ ] In simulation, allow ordinary fork choice above the finalized block.
  Reject any replacement of that block or its ancestors, even on a heavier
  fork. Cover synchronization, forced rollback, bootstrap and restore.
  Conflicting valid certificates must suspend finality and dependent
  settlements pending an explicit recovery procedure.
- [ ] Define a read-only finality API and deterministic rules for any future
  AT access. AT execution must never depend on a node's local message arrival
  order. Require independent protocol review, compatibility tests and a
  separate network activation decision before enforcement.

## 3. Apply the evidence to XMR settlement

- [ ] Require a finalized QORT lock before XMR funding and a finalized
  matching payout or refund before releasing outcome-specific information.
  Keep Monero verification outside Qortal consensus.
- [ ] Repeat the [competing-history tests](monero-crosschain-trades.md)
  with network-verified evidence replacing manually supplied decisions.
  Verify the same outcome after restart and bootstrap.
- [ ] Independently demonstrate recovery when the other wallet and its
  publisher disappear at each funded step. Verify packet contents before
  funding and prevent premature or conflicting disclosure. Finality alone
  cannot supply missing information.

Keep live funding disabled until both agreement and autonomous recovery
pass the [trading roadmap](trading-expansion/trading-expansion-roadmap.md)
review. The network study can proceed independently of XMR delivery.
