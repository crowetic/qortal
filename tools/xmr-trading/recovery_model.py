"""Offline comparison of two hypothetical QORT/XMR escrow policies.

Start after the QORT lock and exchange of any required pre-signatures.
Assume perfect binding/extraction and a confirmed, spendable joint deposit.
Model knowledge at publication, independently of chain outcomes. These rules
are deliberately incomplete and do not implement cryptography or consensus.
"""
from collections import deque
from dataclasses import asdict, dataclass, replace
from enum import Enum
import json
from typing import Dict, Iterator, Optional, Tuple


@dataclass(frozen=True)
class RefundTiming:
    """Necessary timing test for a fixed Qortal transaction, in milliseconds.

    Assume synchronized clocks and a confirmed cancellation. Observe both
    exclusive cutoffs, including headroom to resubmit following a reorg.
    A nonempty interval establishes neither inclusion nor spend authority.
    """
    signed_timestamp: int
    expiry_period: int
    max_future: int
    cancel_confirmed: int
    compensation_opens: int
    restore_delay: int
    inclusion_delay: int
    rollback_margin: int

    def submission_interval(self) -> Optional[Tuple[int, int]]:
        """Inclusive endpoints, or None if even the assumed delays do not fit."""
        if any(type(value) is not int or value < 0 for value in asdict(self).values()):
            raise ValueError("Expected nonnegative integer milliseconds")
        if self.expiry_period == 0 or self.compensation_opens <= self.cancel_confirmed:
            raise ValueError("Invalid expiry period or compensation window")
        earliest = max(self.cancel_confirmed + self.restore_delay,
                       self.signed_timestamp - self.max_future)
        cutoff = min(self.signed_timestamp + self.expiry_period, self.compensation_opens)
        latest = cutoff - self.inclusion_delay - self.rollback_margin - 1
        # Transaction.isValidUnconfirmed can accept an early relay, but
        # Block.areTransactionsValid cannot include it before its timestamp.
        # Reserve the full delay budget starting when inclusion is possible.
        if max(earliest, self.signed_timestamp) > latest:
            return None
        return earliest, latest


class Policy(str, Enum):
    # Seller must reveal a share to refund. No compensation path.
    WITNESSED_AT = "witnessed-at"
    # Abstract cancel, adaptor refund and late compensation to the buyer.
    CANCEL_COMPENSATE = "cancel-compensate"


@dataclass(frozen=True)
class Trade:
    qort: str = "locked"  # locked, cancelled, paid, refunded, compensated
    xmr: str = "buyer"  # buyer, joint, seller, recovered
    authorized: bool = False
    buyer_share_seen: bool = False
    seller_share_seen: bool = False
    offline: str = ""  # one outage at a time
    restarted: bool = False
    fees_exhausted: bool = False
    expired: bool = False
    orphaned: str = ""  # at most one payout rollback


def transitions(policy: Policy, s: Trade) -> Iterator[Tuple[str, Trade]]:
    """One possible schedule step. No fairness or guaranteed inclusion."""
    buyer = s.offline != "buyer"
    seller = s.offline != "seller"
    can_submit = not (s.fees_exhausted or s.expired)
    if not s.offline and not s.restarted:
        for role in ("seller", "buyer"):
            yield role + "_stops", replace(s, offline=role)
    elif s.offline:
        # Optimistic assumption: a complete durable journal survives restart.
        yield s.offline + "_restores", replace(s, offline="", restarted=True)

    if s.qort == "locked":
        if buyer and s.xmr == "buyer":
            yield "fund_xmr", replace(s, xmr="joint")
        if seller and s.xmr == "joint" and not s.authorized:
            yield "authorize_claim", replace(s, authorized=True)
        if buyer and s.authorized and not s.buyer_share_seen:
            yield "publish_claim", replace(s, buyer_share_seen=True)
        if s.buyer_share_seen:
            yield "confirm_claim", replace(s, qort="paid")
        # Collapse the first timeout and confirmed cancellation into one step.
        # A previously broadcast claim can miss inclusion even if valid.
        yield "close_claim_window", replace(s, qort="cancelled")

    if s.qort == "cancelled":
        if not s.seller_share_seen and can_submit:
            if seller:
                yield "publish_refund", replace(s, seller_share_seen=True)
            yield "refund_fee_reserve_exhausted", replace(s, fees_exhausted=True)
            if policy == Policy.CANCEL_COMPENSATE:
                # Only this candidate relies on a fixed pre-signed refund.
                yield "presigned_refund_expires", replace(s, expired=True)
        if s.seller_share_seen:
            yield "confirm_refund", replace(s, qort="refunded")
        if policy == Policy.CANCEL_COMPENSATE and buyer:
            # The escrow cannot observe XMR funding. A missed refund can
            # therefore compensate even a buyer who never deposited.
            yield "late_compensation", replace(s, qort="compensated")

    if not s.orphaned:
        if s.qort == "paid":
            yield "orphan_claim", replace(s, qort="locked", orphaned="claim")
        if s.qort == "refunded":
            yield "orphan_refund", replace(s, qort="cancelled", orphaned="refund")

    # A recipient can act on an observed disclosure before confirmation,
    # after restart or after a rollback. Model successful sweeps as final.
    if s.xmr == "joint":
        if seller and s.buyer_share_seen:
            yield "sweep_xmr", replace(s, xmr="seller")
        if buyer and s.seller_share_seen:
            yield "recover_xmr", replace(s, xmr="recovered")


def explore(policy: Policy, max_states: int = 10000) -> Dict[Trade, Tuple[str, ...]]:
    """Shortest replayable trace for every reachable state, or fail explicitly."""
    start = Trade()
    paths = {start: ()}
    queue = deque([start])
    while queue:
        state = queue.popleft()
        for event, child in transitions(policy, state):
            if child in paths:
                continue
            if len(paths) >= max_states:
                raise RuntimeError("Recovery model exploration bound exceeded")
            paths[child] = paths[state] + (event,)
            queue.append(child)
    return paths


def findings(s: Trade) -> Iterator[str]:
    if s.qort == "refunded" and s.xmr == "seller":
        yield "seller_has_both"
    if s.qort == "compensated":
        if s.xmr == "buyer":
            yield "compensation_without_deposit"
        if s.xmr == "recovered":
            yield "buyer_has_both_after_refund_disclosure"
        if s.xmr == "joint" and not (s.buyer_share_seen or s.seller_share_seen):
            yield "compensation_leaves_joint_xmr_locked"
    if s.qort == "cancelled" and s.xmr == "joint" and not s.seller_share_seen:
        if s.offline == "seller" and not s.buyer_share_seen:
            yield "no_unilateral_xmr_recovery_during_seller_outage"
        if s.expired:
            yield "presigned_refund_unusable"
        if s.fees_exhausted:
            yield "refund_fee_shortfall"


def report(policy: Policy) -> dict:
    paths = explore(policy)
    cases = {}
    for state, trace in paths.items():
        for name in findings(state):
            if name not in cases:
                cases[name] = {"trace": trace, "state": asdict(state)}
    return {"policy": policy.value, "states": len(paths), "counterexamples": cases}


if __name__ == "__main__":
    print(json.dumps({"status": "incomplete models only, no settlement approval",
                      "results": [report(policy) for policy in Policy]}, indent=2))
