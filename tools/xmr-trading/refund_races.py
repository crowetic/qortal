"""Offline V3 and hypothetical pre-authorized XMR refund schedules.

Start with QORT locked. Grant the seller perfect observation of the deposit,
and release the buyer share only on actual QORT payout. No reorg, signature
failure or fee failure is needed for these counterexamples. This deliberately
favors the proposals. The separate recovery_model tests disclosure races.
"""
from collections import deque
from dataclasses import asdict, dataclass, replace
from enum import Enum
import json
from typing import Dict, Iterator, Tuple


class Rule(str, Enum):
    WITNESS = "seller-witness"
    FIXED = "fixed-refund-for-one-position"
    IMMEDIATE = "hypothetical-position-independent-immediate"
    DELAYED = "hypothetical-position-independent-delayed"


@dataclass(frozen=True)
class State:
    deposit: str = ""  # none, predicted or shifted output position
    qort: str = "escrow"  # escrow, authorized, paid or returned
    xmr: str = "unfunded"  # unfunded, joint, seller or returned
    gone: str = ""  # one permanent outage
    claim_closed: bool = False
    refund_mature: bool = False


def transitions(rule: Rule, s: State) -> Iterator[Tuple[str, State]]:
    if not s.gone and s.deposit:
        for party in ("buyer", "seller"):
            yield party + "_stops", replace(s, gone=party)
    if not s.deposit and not s.claim_closed and s.gone != "buyer":
        for position in ("predicted", "shifted"):
            yield "deposit_" + position, replace(s, deposit=position, xmr="joint")
    if not s.claim_closed:
        yield "close_at_claim_window", replace(s, claim_closed=True)
        if s.qort == "escrow" and s.xmr == "joint" and s.gone != "seller":
            yield "seller_verifies_and_authorizes", replace(s, qort="authorized")
        if s.qort == "authorized" and s.gone != "buyer":
            # The AT cannot observe that a dishonest buyer refunded on Monero.
            yield "buyer_claims_qort", replace(s, qort="paid")
    elif s.qort in ("escrow", "authorized"):
        if rule == Rule.WITNESS:
            if s.gone != "seller":
                yield "seller_reveals_refund", replace(s, qort="returned")
        else:
            yield "at_returns_qort", replace(s, qort="returned")

    if s.xmr != "joint":
        return
    if s.qort == "paid" and s.gone != "seller":
        yield "seller_sweeps_xmr", replace(s, xmr="seller")
    if rule in (Rule.FIXED, Rule.DELAYED) and not s.refund_mature:
        # XMR and QORT clocks are independent. Even strict ordering alone is
        # insufficient if the seller's sweep loses the race at maturity.
        yield "xmr_refund_matures", replace(s, refund_mature=True)
    if s.gone == "buyer":
        return
    if (rule == Rule.WITNESS and s.qort == "returned"
            or rule == Rule.IMMEDIATE
            or rule == Rule.FIXED and s.refund_mature and s.deposit == "predicted"
            or rule == Rule.DELAYED and s.refund_mature):
        yield "buyer_recovers_xmr", replace(s, xmr="returned")


def explore(rule: Rule, max_states: int = 2000) -> Dict[State, Tuple[str, ...]]:
    paths = {State(): ()}
    queue = deque(paths)
    while queue:
        s = queue.popleft()
        for event, child in transitions(rule, s):
            if child in paths:
                continue
            if len(paths) >= max_states:
                raise RuntimeError("Incomplete exploration")
            paths[child] = paths[s] + (event,)
            queue.append(child)
    return paths


def report(rule: Rule) -> dict:
    paths = explore(rule)
    failures = {}
    for s, path in paths.items():
        case = None
        if (s.gone == "seller" and s.xmr == "joint" and s.claim_closed
                and s.qort != "paid" and not list(transitions(rule, s))):
            case = "buyer_stranded_after_seller_stops"
        if s.qort == "paid" and s.xmr == "returned" and not s.gone:
            case = "buyer_gets_both"
        if case:
            failures.setdefault(case, {"trace": path, "state": asdict(s)})
    return {"rule": rule.value, "states": len(paths), "counterexamples": failures}


if __name__ == "__main__":
    print(json.dumps({"funding_approved": False, "models": [report(r) for r in Rule]}, indent=2))
