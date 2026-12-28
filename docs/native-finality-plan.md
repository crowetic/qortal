# Native finality for Qortal

**Research plan · 28 December 2026.** The first deliverable is an isolated
simulator and an observer that reports what it would finalize. Neither may
change minting, rewards, fork choice, AT execution or live trading.

The goal is for returning and continuously connected nodes to agree on the
same irreversible history under explicit fault assumptions. Payments, assets,
Q-Apps and tradebots could distinguish inclusion from finality. Synchronization,
bootstrap and pruning could use the same evidence once recovery is proven.
Finalizing a QDN publication record does not guarantee its files remain available.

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
