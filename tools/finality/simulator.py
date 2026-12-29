"""Offline weighted finality experiments. No Core, network, wallet or signing code."""
import argparse
from collections import Counter
from dataclasses import dataclass
from itertools import product
import json
from math import isqrt
from pathlib import Path
from random import Random

POLICIES = ("equal", "level", "capped", "minted", "sqrt")
SCENARIOS = ("healthy", "partition", "majority", "outage", "delayed", "restart",
             "restore", "churn", "operator")
SIZES = (100, 1000, 5000, 10000)


@dataclass(frozen=True)
class Account:
    minter: str
    operator: str
    level: int
    minted: int

    def weight(self, policy):
        if not self.minter or not self.operator or type(self.level) is not int or self.level < 1:
            raise ValueError("Provide eligible minters with positive effective levels")
        if type(self.minted) is not int or self.minted < 0:
            raise ValueError("Invalid effective minted count")
        return {"equal": 1, "level": self.level, "capped": min(5, self.level),
                "minted": self.minted, "sqrt": isqrt(self.minted)}[policy]


def roster(rows, policy, *, observation_only=False):
    """Multiple reward-share rows for the same minter carry one weight."""
    by_id = {}
    for account in rows:
        if not all(isinstance(label, str) and label.strip() for label in (account.minter, account.operator)):
            raise ValueError("Minter and operator labels must be nonempty strings")
        if by_id.setdefault(account.minter, account) != account:
            raise ValueError("Conflicting rows for one minter")
    weights = {k: a.weight(policy) for k, a in by_id.items()}
    if not observation_only and not sum(weights.values()):
        raise ValueError("No eligible weight")
    owners = Counter()
    for k, weight in weights.items():
        owners[by_id[k].operator] += weight
    return weights, owners


def participation(rows, policy, following=None):
    weights, owners = roster(rows, policy)
    total = sum(weights.values())
    report = dict(policy=policy, accounts=len(weights), operators=len(owners),
                  total_weight=total, largest_weight=max(owners.values()),
                  quorum=2 * total // 3 + 1)
    if following is not None:
        later, _ = roster(following, policy, observation_only=True)
        # Use the earlier denominator even when levels change between observations.
        retained = sum(w for k, w in weights.items() if k in later)
        report.update(retained_weight=retained, retained_accounts=len(weights.keys() & later.keys()),
                      retained_pct=round(100 * retained / total, 2),
                      enough_if_all_retained_vote=retained >= report["quorum"])
    return report


def synthetic(n, seed, epoch=0):
    # Illustrative level bands, not a sample of mainnet accounts.
    rng = Random(seed + epoch)
    for i in range(n):
        level = rng.randint(1, 10)
        # One operator controls the first 40%. Rotate the last 20% on handoff.
        name = f"m{i}" if i < 4 * n // 5 else f"m{i}.{epoch}"
        yield Account(name, "shared" if i < 2 * n // 5 else name,
                      level, 7200 * level * level + rng.randrange(7200))


@dataclass(frozen=True)
class Tally:
    target: str
    prevote: int
    precommit: int
    signatures: int


class Observer:
    """Conservative prefix locks. Each string character identifies one synthetic block."""

    def __init__(self, weights):
        self.final = ""
        self.locks = {}
        self.epoch = 0
        self.halted = False
        self._last_handoff = None
        self._install(weights)

    def _install(self, weights):
        if not weights or any(type(w) is not int or w < 0 for w in weights.values()) or not sum(weights.values()):
            raise ValueError("Invalid roster")
        self.weights = dict(weights)
        self.quorum = 2 * sum(weights.values()) // 3 + 1

    def handoff(self, authorized_tip, weights):
        # Assumes the new roster is uniquely determined by this finalized state.
        if self.halted or not authorized_tip or authorized_tip != self.final:
            raise ValueError("Unfinalized handoff")
        if self._last_handoff == authorized_tip:
            raise ValueError("Repeated handoff")
        self._install(weights)
        self._last_handoff = authorized_tip
        self.epoch += 1

    @classmethod
    def restart(cls, snapshot, journal):
        # Trusted external journal. A mismatch requires explicit recovery.
        stale = journal is None or snapshot != journal
        if journal is not None:
            snapshot = journal
        restored = cls(snapshot["weights"])
        restored.halted = stale or snapshot["halted"]
        restored.final = snapshot["final"]
        restored.epoch = snapshot["epoch"]
        restored.locks = snapshot["locks"].copy()
        restored._last_handoff = snapshot["handoff"]
        return restored

    def state(self):
        return {"epoch": self.epoch, "final": self.final, "locks": self.locks.copy(),
                "weights": self.weights.copy(), "handoff": self._last_handoff, "halted": self.halted}

    def observe_final(self, tip):
        """Assume an already verified decision. Never resolve a conflict by height."""
        if self.halted or self.final.startswith(tip):
            return
        if not tip.startswith(self.final):
            self.halted = True
            return
        self.final = tip

    def round(self, groups, delayed=()):
        """One proposal per connected group. Both phases use the full roster denominator."""
        if self.halted:
            return []
        seen = set()
        tallies = []
        delayed = set(delayed)
        pending = {}
        for tip, voters in groups:
            voters = set(voters)
            if seen.intersection(voters) or not voters.issubset(self.weights):
                raise ValueError("Duplicate across groups or unknown minter")
            seen.update(voters)
            if not tip.startswith(self.final) or len(tip) <= len(self.final):
                # A disconnected minority can keep proposing its stale branch.
                tallies.append(Tally(tip, 0, 0, 0))
                continue
            eligible = [v for v in voters if self.weights[v] and tip.startswith(self.locks.get(v, ""))]
            prevote = sum(self.weights[v] for v in eligible)
            commits = [v for v in eligible if v not in delayed] if prevote >= self.quorum else []
            pending.update(dict.fromkeys(commits, tip))
            tallies.append(Tally(tip, prevote, sum(self.weights[v] for v in commits),
                                 len(eligible) + len(commits)))
        self.locks.update(pending)
        for tally in tallies:
            if tally.precommit >= self.quorum:
                self.observe_final(tally.target)
        return tallies


def percentile(values, p):
    return sorted(values)[(len(values) * p + 99) // 100 - 1] if values else None


def simulate(n=100, interval=2, policy="level", scenario="healthy", blocks=120,
             refresh=100, seed=7, outage_end=50, deadline=36, trace=False):
    if min(n, interval, blocks, refresh, deadline) < 1 or outage_end <= 20:
        raise ValueError("Positive dimensions and outage end above 20 required")
    if scenario not in SCENARIOS or policy not in POLICIES:
        raise ValueError("Unknown scenario or policy")
    weights, owners = roster(synthetic(n, seed), policy)
    observer = Observer(weights)
    initial = observer.state()
    next_refresh = refresh
    signatures = missed = rounds = peak_lag = 0
    latency, events = [], []
    caught_up = deadline_final = deadline_decided = None
    for height in range(1, blocks + 1):
        disrupted = 20 < height <= outage_end
        if height == 21 and scenario in ("restart", "restore"):
            journal = observer.state()
            snapshot = initial if scenario == "restore" else observer.state()
            observer = Observer.restart(json.loads(json.dumps(snapshot)), journal)
        if height % interval == 0:
            ids = list(observer.weights)
            target = observer.final + "A" * (height - len(observer.final))
            groups = [(target, ids)]
            delayed = ()
            if disrupted:
                if scenario in ("partition", "majority"):
                    cut = n * (60 if scenario == "partition" else 80) // 100
                    competing = "A" * 20 + "B" * (height - 20)
                    groups = [("A" * height, ids[:cut]), (competing, ids[cut:])]
                elif scenario == "outage":
                    groups = []
                elif scenario == "operator":
                    groups = [(target, ids[2 * n // 5:])]
                elif scenario == "delayed":
                    delayed = ids[3 * n // 5:]
            old = observer.final
            epoch, threshold = observer.epoch, observer.quorum
            votes = observer.round(groups, delayed)
            rounds += 1
            signatures += sum(v.signatures for v in votes)
            new = observer.final
            if new == old:
                missed += 1
            else:
                latency.extend((height - h) * 60 for h in range(len(old) + 1, len(new) + 1))
                if height > outage_end and caught_up is None:
                    caught_up = height - outage_end
                if len(new) >= next_refresh:
                    if scenario == "churn":
                        weights, _ = roster(synthetic(n, seed, epoch + 1), policy)
                    observer.handoff(new, weights)
                    next_refresh = len(new) + refresh
            if trace:
                events.append(dict(height=height, epoch=epoch, quorum=threshold,
                                   votes=[(v.target[-1], v.prevote, v.precommit) for v in votes],
                                   finalized=len(new), halted=observer.halted))
        peak_lag = max(peak_lag, height - len(observer.final))
        if height == deadline:
            deadline_final = len(observer.final)
        if len(observer.final) >= deadline and deadline_decided is None:
            deadline_decided = height
    result = dict(scenario=scenario, accounts=n, policy=policy, interval=interval,
                  blocks=blocks, seed=seed, refresh=refresh, outage_end=outage_end,
                  initial_weight=sum(initial["weights"].values()),
                  largest_operator_pct=round(100 * max(owners.values()) / sum(owners.values()), 2),
                  rounds=rounds, missed_rounds=missed, finalized=len(observer.final),
                  unfinalized=blocks - len(observer.final), peak_lag_blocks=peak_lag,
                  median_cadence_wait_s=percentile(latency, 50), p95_cadence_wait_s=percentile(latency, 95),
                  signature_bytes=signatures * 64, handoffs=observer.epoch, halted=observer.halted,
                  deadline=deadline, finalized_at_deadline=deadline_final,
                  deadline_finalized_at=deadline_decided,
                  deadline_observation=("unreached" if deadline_final is None else
                                        "pending" if deadline_final < deadline else "covered"),
                  first_progress_after_window_blocks=caught_up)
    if trace:
        result["trace"] = events
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scenario", choices=SCENARIOS, default="healthy")
    parser.add_argument("--policy", choices=POLICIES, default="level")
    for name, default in (("accounts", 100), ("interval", 2), ("blocks", 120),
                          ("refresh", 100), ("seed", 7), ("outage-end", 50), ("deadline", 36)):
        parser.add_argument("--" + name, type=int, default=default)
    parser.add_argument("--trace", action="store_true")
    parser.add_argument("--matrix", action="store_true", help="all sizes, policies and intervals for one scenario")
    parser.add_argument("--snapshot", type=Path, help="analyze a local JSON array of eligible accounts only")
    parser.add_argument("--next-snapshot", type=Path, help="compare observed minters against the first roster")
    args = parser.parse_args()
    if args.next_snapshot and not args.snapshot:
        parser.error("--next-snapshot requires --snapshot")
    if args.snapshot:
        if args.matrix or args.trace:
            parser.error("snapshot analysis runs separately from simulation")
        rows = [Account(**row) for row in json.loads(args.snapshot.read_text())]
        following = None
        if args.next_snapshot:
            following = [Account(**row) for row in json.loads(args.next_snapshot.read_text())]
        for policy in POLICIES:
            print(json.dumps(participation(rows, policy, following)))
        return
    cases = product(SIZES, (2, 3, 5), POLICIES) if args.matrix else [(args.accounts, args.interval, args.policy)]
    for n, interval, policy in cases:
        print(json.dumps(simulate(n, interval, policy, args.scenario, args.blocks,
                                  args.refresh, args.seed, args.outage_end, args.deadline, args.trace)))


if __name__ == "__main__":
    main()
