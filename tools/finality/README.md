# Offline Qortal finality simulator

This Python 3.10+ experiment tests assumptions from the
[native finality plan](../../docs/native-finality-plan.md). It reads no Core
database, connects to no peers, signs nothing and changes no consensus rules.
It models two voting phases with conservative locks. It does not implement
GRANDPA or prove agreement for Qortal.

## Reproduce the experiments

Run from the repository root. Each output line is one JSON object.

```sh
python3 -B -m unittest discover -s tools/finality
python3 -B tools/finality/simulator.py --scenario partition --trace
python3 -B tools/finality/simulator.py --scenario outage --blocks 300 --outage-end 280 --deadline 100
python3 -B tools/finality/simulator.py --scenario churn --refresh 100 --blocks 1000
python3 -B tools/finality/simulator.py --scenario healthy --accounts 5000 --interval 3 --policy capped
```

For the full sweep, each scenario compares 100, 1,000, 5,000 and 10,000
accounts, intervals of 2, 3 and 5 blocks, and all five weight policies.
Matrix mode overrides the individual size, interval and policy flags.

```sh
for scenario in healthy partition majority outage delayed restart restore churn operator
do
    python3 -B tools/finality/simulator.py --matrix --scenario "$scenario" || exit 1
done
```

## Rules and limits

- Default seed 7 generates 100 accounts with uniformly sampled levels 1–10.
  Minted counts use an illustrative quadratic curve with jitter. One operator
  owns the first 40% of accounts. These are synthetic inputs, not estimates
  of Qortal participation or the real level thresholds.
- Account weights are equal, level, capped at level 5, effective minted count,
  or integer square root of that count. The denominator includes absent
  minters. Each phase needs strictly more than two thirds of eligible weight.
- Each character of a synthetic history is one block. A connected group
  proposes one exact tip per round. Only supporters of a qualifying prevote
  can precommit. A precommit locks that voter to extensions of the tip even
  if the second phase falls short. This simple rule can stall indefinitely.
  There is no round-change proof, unlocking algorithm or adversarial scheduler.
- One observer tallies disjoint groups and immediately rejects proposals
  conflicting with its finalized history. A minority may still send such
  proposals in a real partition. The sweep does not simulate independent
  node clocks, message propagation, chain weight or peer convergence.
  Separate unit tests exercise two views, conflicting decisions and
  overlapping identities across installations.
- Handoffs use the first finalized tip at or beyond the refresh interval
  (default 100) since the last handoff. The initial roster, unique successor
  and correctly verified external decisions are assumed. The churn scenario
  replaces the last 20% of identities and resamples levels and minted counts
  for the entire roster. Other scenarios retain the same weights.
- At height 21, restart reconstructs an observer from a serialized snapshot.
  Restore compares a genesis snapshot to the current trusted journal. A
  mismatch or missing journal disables voting. If neither copy records prior
  progress, no mismatch can be detected. Real crash persistence, bootstrap,
  operator recovery and simultaneous rollback of both copies remain open.

## Reading a run

The default run covers 120 blocks. Disturbances span heights 21–50 inclusive.
Partition splits accounts 60/40 and majority splits them 80/20. Outage removes
all voters. Delayed drops the last 40% of precommits for that round. Operator
takes the shared operator offline. Percentages refer to accounts, not weight.
After the window, connected voters propose extensions of the observer's last
finalized prefix. Trace entries give branch, prevote weight and precommit
weight for each group, plus the epoch and full quorum threshold.

| Scenario, default level weights | Missed rounds | Final height at block 36 | Block when 36 finalized | Final height at 120 |
| --- | ---: | ---: | ---: | ---: |
| Healthy, majority, restart, churn | 0 | 36 | 36 | 120 |
| Partition, outage, delayed, operator | 15 | 20 | 52 | 120 |
| Stale restore | 50 | 20 | Never in run | 20 |

The deadline is an observation at a configured block height. It neither
executes an AT nor authorizes a refund. The gap between 36 and 52 illustrates
why an AT can expire before its history is final. The first progress metric
counts blocks after the window until the next successful round, even in the
healthy control. A null value means no such event was observed.

Cadence waits use nearest-rank percentiles over finalized blocks only, 60
seconds per block, and zero delivery or processing time. A block finalized
in its own round therefore has zero wait. Inspect the unfinalized count and
peak lag alongside the percentiles. Signature bytes count 64 bytes per
modeled vote across both phases, once per observer, excluding dropped votes,
headers, retransmissions, fanout and storage. These are accounting estimates.
Actual latency, peer bandwidth and verification CPU require devnet measurements.

## Compare two offline snapshots

Supply two JSON arrays of already eligible accounts, using stable anonymous
labels. Never include wallet data. Each row needs the underlying minter,
an operator grouping supplied by the analyst, effective level and effective
minted count. Resolve founder rules and penalties before export. Identical
duplicate minter rows collapse to one. Conflicting rows fail validation.

```json
[
  {"minter":"m1","operator":"group1","level":2,"minted":80000},
  {"minter":"m2","operator":"group2","level":1,"minted":10000}
]
```

```sh
python3 -B tools/finality/simulator.py --snapshot earlier.json --next-snapshot later.json
```

Omit the second file for a single distribution. This mode reports all five
policies independently of the simulator. Retention uses original weights
and counts only minters present in both arrays. The quorum comparison assumes
all retained accounts vote. Two observations cannot establish continuous
availability, common ownership or actual votes between payouts.

## Observe current participation on one Core

[observer.py](observer.py) is a separate read-only sampler. It sends HTTP GET
requests to a loopback Core only. It does not sign votes, read wallets or
change node state. Use the HTTP port and blockchain configuration matching
the local node. The default rules come from this checkout's
[blockchain.json](../../src/main/resources/blockchain.json).

```sh
python3 -B tools/finality/observer.py --port 12391
python3 -B tools/finality/observer.py --port 12391 --gap 610
```

The first command takes one observation. The second waits 610 seconds
after the account reads and checks a later online timestamp. Adjust the
gap to the network. The timestamp identifies a bucket, not the request
time. Observations at different points in the bucket can differ. Repeated
timestamps, empty windows, inconsistent levels, backward height movement
and a reward boundary during the first account pass stop the run.
A missing response does not establish zero participation.

1. Read the height and current online entries. Collapse reward shares by
   underlying minter address. Count level zero separately in the histogram
   and use only positive effective levels in the comparison. Core can
   also return zero on a failed effective-level lookup.
2. Fetch one public account record per included minter, sequentially with
   a 100 ms pause per call. Check effective level against Core's founder
   rule. Use minted blocks plus penalty and include the adjustment only
   through its configured removal height. The five policies use these
   inputs directly. The square root policy rounds down. A policy with
   zero total weight is marked unavailable.
3. Report aggregate weights and the integer threshold strictly above two
   thirds. The largest-first absence count is the minimum number of
   highest-weight accounts whose absence would leave insufficient weight.
   This assumes every remaining account votes. The ten largest weights
   are ranked separately for each policy.
4. For a later observation, count initial minters still present with a
   positive level using their original weights. Newly seen accounts cannot
   increase retention. Only aggregates go to stdout. No addresses or
   signatures are written to disk by the sampler.

Use a synchronized node and check its health independently. The API reads
are sequential and cannot guarantee a consistent snapshot during a reorg.
The candidate roster represents one node's online view. It does not check
full minting eligibility, validate peer signatures or establish operator
independence. Online announcements are not finality votes. The sampler
cannot establish continuous participation or infer finalization times.

Historical block decoding in [Blocks.java](../../src/main/java/org/qortal/utils/Blocks.java)
consults current repository mappings and levels. Reconstructing old voter
weights requires historical state or contemporaneous observations. Do not
treat missing online-account data between reward windows as zero activity.
