"""Two bound QORT offers, one mature buyer output and ideal final spend evidence.

Both offers are already irrevocably bound. The seller need never act again.
Each authorizes one exact payment. A durable, valid self-return is available
to an independent relay. This is a finite model, not a chain verifier.
"""
from collections import deque
from dataclasses import dataclass, replace
from enum import Enum
import json


class Rule(str, Enum):
    DISTINCT = "distinct-payments"
    SHARED = "same-payment-approved-twice"
    KNOWN_ONLY = "only-recognize-return"
    TIMEOUT = "refund-without-spend"
    NO_RELAY = "no-independent-return"


OFFERS = ("A", "B")
RETURN = "self-return"
OTHER = "other-buyer-spend"


@dataclass(frozen=True)
class State:
    buyer_online: bool = True
    due: bool = False
    pending: tuple = ()
    final: str = ""
    # In offer order. Each escrow makes its own decision from final evidence.
    escrow: tuple = ("bound", "bound")


def payment(rule, offer):
    return "pay-A" if rule == Rule.SHARED else "pay-" + offer


def settle(rule, offer, final):
    if not final:
        return "bound"
    if final == payment(rule, offer):
        return "buyer"
    if rule == Rule.KNOWN_ONLY and final != RETURN:
        return "bound"
    # By assumption this final spend consumes the same unique input and
    # permanently excludes this offer's exact payment.
    return "seller"


def moves(rule, state):
    if state.buyer_online:
        yield "buyer stops", replace(state, buyer_online=False)
    if not state.due:
        yield "deadline", replace(state, due=True)
    if not state.final:
        options = set()
        if state.buyer_online:
            options.update(payment(rule, offer) for offer in OFFERS)
            options.update((RETURN, OTHER))
        if state.due and rule != Rule.NO_RELAY:
            options.add(RETURN)
        for spend in sorted(options.difference(state.pending)):
            yield "publish " + spend, replace(state, pending=tuple(sorted(state.pending + (spend,))))
        for spend in state.pending:
            yield "confirm " + spend, replace(state, final=spend, pending=())
    for i, offer in enumerate(OFFERS):
        if state.escrow[i] != "bound":
            continue
        recipient = settle(rule, offer, state.final)
        if not state.final and state.due and rule == Rule.TIMEOUT:
            recipient = "seller"
        if recipient != "bound":
            escrow = list(state.escrow)
            escrow[i] = recipient
            yield "settle " + offer + " to " + recipient, replace(state, escrow=tuple(escrow))


def outcome(state):
    credits = state.escrow.count("buyer")
    if credits > 1:
        return "duplicate credit"
    if "bound" in state.escrow or not state.final:
        return "stalled"
    if state.final in (RETURN, OTHER):
        return "cancelled" if not credits else "buyer takes both"
    if not credits:
        return "uncompensated payment"
    if state.final != "pay-" + OFFERS[state.escrow.index("buyer")]:
        return "wrong offer"
    return "exchange"


def explore(rule, limit=5000):
    paths = {State(): ()}
    queue = deque(paths)
    while queue:
        state = queue.popleft()
        for event, child in moves(rule, state):
            if child in paths:
                continue
            if len(paths) >= limit:
                raise RuntimeError("Incomplete exploration")
            paths[child] = paths[state] + (event,)
            queue.append(child)
    return paths


def report(rule):
    paths = explore(rule)
    examples = {}
    for state, trace in paths.items():
        if not list(moves(rule, state)):
            examples.setdefault(outcome(state), trace)
    return dict(rule=rule.value, states=len(paths), terminal_examples=examples)


if __name__ == "__main__":
    print(json.dumps(dict(funding_approved=False, models=[report(rule) for rule in Rule]), indent=2))
