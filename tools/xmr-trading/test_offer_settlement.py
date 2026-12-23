import unittest

from offer_settlement import OFFERS, OTHER, RETURN, Rule, State, explore, moves, outcome, report


def replay(rule, *events):
    state = State()
    for event in events:
        state = dict(moves(rule, state))[event]
    return state


class OfferSettlementTests(unittest.TestCase):
    def test_distinct_payments_conserve_credit_at_every_step(self):
        expected = {"pay-A": ("buyer", "seller"), "pay-B": ("seller", "buyer"),
                    RETURN: ("seller", "seller"), OTHER: ("seller", "seller")}
        terminals = set()
        for state in explore(Rule.DISTINCT):
            if not state.final:
                self.assertEqual(state.escrow, ("bound", "bound"))
            else:
                for result, target in zip(state.escrow, expected[state.final]):
                    self.assertIn(result, ("bound", target))
                self.assertFalse(state.pending)
            if not list(moves(Rule.DISTINCT, state)):
                self.assertIn(state.final, expected)
                self.assertEqual(state.escrow, expected[state.final])
                terminals.add(state.final)
        self.assertEqual(terminals, set(expected))

    def test_silent_participants_leave_a_relay_path_only_with_durable_return(self):
        prefix = ("buyer stops", "deadline")
        no_copy = replay(Rule.NO_RELAY, *prefix)
        self.assertFalse(list(moves(Rule.NO_RELAY, no_copy)))
        self.assertEqual(outcome(no_copy), "stalled")
        recovered = replay(Rule.DISTINCT, *prefix, "publish self-return", "confirm self-return",
                           "settle B to seller", "settle A to seller")
        self.assertEqual(outcome(recovered), "cancelled")

    def test_return_and_two_payments_can_race_after_buyer_stops(self):
        prefix = ("publish pay-A", "publish pay-B", "buyer stops", "deadline", "publish self-return")
        pending = replay(Rule.DISTINCT, *prefix)
        self.assertEqual(set(dict(moves(Rule.DISTINCT, pending))),
                         {"confirm pay-A", "confirm pay-B", "confirm self-return"})
        for winner in pending.pending:
            confirmed = replay(Rule.DISTINCT, *prefix, "confirm " + winner)
            self.assertEqual(len(list(moves(Rule.DISTINCT, confirmed))), len(OFFERS))
            for event, child in moves(Rule.DISTINCT, confirmed):
                self.assertTrue(event.startswith("settle "))
                self.assertEqual(child.final, winner)

    def test_distinct_offer_names_alone_do_not_prevent_double_credit(self):
        state = replay(Rule.SHARED, "publish pay-A", "confirm pay-A",
                       "settle A to buyer", "settle B to buyer")
        self.assertEqual(outcome(state), "duplicate credit")

    def test_unrecognized_spend_can_stall_both_offers(self):
        state = replay(Rule.KNOWN_ONLY, "publish " + OTHER, "confirm " + OTHER,
                       "buyer stops", "deadline")
        self.assertFalse(list(moves(Rule.KNOWN_ONLY, state)))
        self.assertEqual(state.escrow, ("bound", "bound"))

    def test_timeout_can_refund_before_pending_payment_wins(self):
        state = replay(Rule.TIMEOUT, "publish pay-B", "buyer stops", "deadline",
                       "settle B to seller", "confirm pay-B", "settle A to seller")
        self.assertEqual(outcome(state), "uncompensated payment")

    def test_examples_replay_to_terminal_states(self):
        for rule in Rule:
            for name, trace in report(rule)["terminal_examples"].items():
                state = replay(rule, *trace)
                self.assertEqual(outcome(state), name)
                self.assertFalse(list(moves(rule, state)))
        with self.assertRaises(RuntimeError):
            explore(Rule.DISTINCT, limit=2)
