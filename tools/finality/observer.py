"""Read-only, aggregate participation observations from one loopback Core."""
import argparse
from collections import Counter
from http.client import HTTPConnection, HTTPException
import json
from pathlib import Path
import re
import time

from simulator import Account, POLICIES, roster


CONFIG = Path(__file__).resolve().parents[2] / "src/main/resources/blockchain.json"


def get_local(port, path):
    # Fixed host, no redirects, credentials, environment proxies or writes.
    connection = HTTPConnection("127.0.0.1", port, timeout=15)
    try:
        connection.request("GET", path, headers={"Accept": "application/json"})
        response = connection.getresponse()
        if response.status != 200:
            raise ValueError(f"Core returned HTTP {response.status}")
        payload = response.read(16_777_217)
        if len(payload) > 16_777_216:
            raise ValueError("Core response exceeds limit")
        return json.loads(payload)
    finally:
        connection.close()


def integer(value, minimum=None):
    if type(value) is not int or (minimum is not None and value < minimum):
        raise ValueError("Invalid integer in Core observation")
    return value


def cohort(rows):
    if not isinstance(rows, list) or not rows:
        raise ValueError("Missing online window")
    levels = {}
    timestamps = set()
    for row in rows:
        address = row["minterAddress"]
        if not isinstance(address, str) or not re.fullmatch(r"[1-9A-HJ-NP-Za-km-z]{25,40}", address):
            raise ValueError("Invalid minter label")
        timestamps.add(integer(row["timestamp"], 1))
        level = integer(row["minterLevel"], 0)
        if levels.setdefault(address, level) != level:
            raise ValueError("Inconsistent level for one underlying minter")
    if len(timestamps) != 1:
        raise ValueError("Mixed online timestamps")
    return timestamps.pop(), levels


def observed_accounts(levels, details, height, config):
    removal = config["featureTriggers"]["mintedBlocksAdjustmentRemovalHeight"]
    accounts = []
    for name, level in levels.items():
        if not level:
            continue
        data = details[name]
        if data["address"] != name:
            raise ValueError("Account response mismatch")
        penalty = integer(data["blocksMintedPenalty"])
        actual = integer(data["level"], 0)
        if integer(data["flags"]) & 1 and not penalty:
            actual = config["founderEffectiveMintingLevel"]
        if level != actual:
            raise ValueError("Effective level changed during observation")
        minted = integer(data["blocksMinted"]) + penalty
        if height <= removal:
            minted += integer(data["blocksMintedAdjustment"])
        # Identity is only a placeholder for the simulator. Never infer operator counts.
        accounts.append(Account(name, name, level, integer(minted, 0)))
    return accounts


def policy_report(accounts, policy, later):
    weights, _ = roster(accounts, policy, observation_only=True)
    total = sum(weights.values())
    if total == 0:
        return dict(weight=0, unavailable="zero total weight")
    quorum = 2 * total // 3 + 1
    ordered = sorted(weights.values(), reverse=True)
    remaining = total
    for count, weight in enumerate(ordered, 1):
        remaining -= weight
        if remaining < quorum:
            break
    result = dict(weight=total, quorum=quorum, top10_pct=round(100 * sum(ordered[:10]) / total, 3),
                  largest_first_absences_to_miss_quorum=count)
    if later is not None:
        retained = sum(weight for name, weight in weights.items() if later.get(name, 0) > 0)
        result.update(retained_weight=retained, retained_pct=round(100 * retained / total, 3),
                      retained_meets_threshold=retained >= quorum)
    return result


def window(get):
    height = integer(get("/blocks/height"), 1)
    rows = get("/addresses/online")
    timestamp, levels = cohort(rows)
    return dict(height=height, timestamp_ms=timestamp, rows=len(rows), minters=len(levels),
                levels=dict(sorted(Counter(levels.values()).items()))), levels


def observe(get, config, gap=0, pace=0.1, sleep=time.sleep):
    first, levels = window(get)
    details = {}
    for name, level in levels.items():
        if level:
            sleep(pace)
            details[name] = get("/addresses/" + name)
    start = first["height"]
    end = integer(get("/blocks/height"), 1)
    batch = config["blockRewardBatchSize"]
    removal = config["featureTriggers"]["mintedBlocksAdjustmentRemovalHeight"]
    before_batches = start < config["blockRewardBatchStartHeight"]
    if (end < start or (before_batches and end != start)
            or end // batch != start // batch or start <= removal < end):
        raise ValueError("Unstable height or rules changed during account reads")
    accounts = observed_accounts(levels, details, start, config)
    if not accounts:
        raise ValueError("No positive-level accounts")
    report = dict(first=first, details_end_height=end, positive_level_minters=len(accounts))
    later = None
    if gap:
        sleep(gap)
        second, later = window(get)
        if second["timestamp_ms"] <= first["timestamp_ms"] or second["height"] < end:
            raise ValueError("Need a later online timestamp and nondecreasing height")
        report.update(second=second, retained_minters=sum(later.get(a.minter, 0) > 0 for a in accounts))
    report["policies"] = {p: policy_report(accounts, p, later) for p in POLICIES}
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, required=True, help="local Core HTTP port")
    parser.add_argument("--config", type=Path, default=CONFIG, help="matching blockchain.json")
    parser.add_argument("--gap", type=int, default=0, help="seconds to wait for another timestamp after account reads")
    args = parser.parse_args()
    if not 1 <= args.port <= 65535 or args.gap < 0:
        parser.error("Invalid port or gap")
    try:
        config = json.loads(args.config.read_text())
        report = observe(lambda path: get_local(args.port, path), config, args.gap)
    except (HTTPException, OSError, KeyError, TypeError, ValueError) as exc:
        parser.error(f"Observation stopped ({type(exc).__name__}). Check node, window and config.")
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
