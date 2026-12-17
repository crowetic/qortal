import unittest

from refund_races import Rule, State, explore, report, transitions


def replay(rule, *events):
    state = State()
    for event in events:
        state = dict(transitions(rule, state))[event]
    return state


class RefundRaceTests(unittest.TestCase):
    def test_early_exit_cannot_receive_an_unfunded_order(self):
        for rule in Rule:
            for s in explore(rule):
                if s.qort == "paid":
                    self.assertTrue(s.deposit)
                if s.xmr == "seller":
                    self.assertEqual(s.qort, "paid")

    def test_both_success_and_buyer_disappearance_have_real_paths_in_each_model(self):
        for rule in Rule:
            paid = replay(rule, "deposit_shifted", "seller_verifies_and_authorizes",
                          "buyer_claims_qort", "seller_sweeps_xmr")
            self.assertEqual((paid.qort, paid.xmr), ("paid", "seller"))
            refund = "seller_reveals_refund" if rule == Rule.WITNESS else "at_returns_qort"
            stopped = replay(rule, "deposit_shifted", "buyer_stops", "close_at_claim_window", refund)
            self.assertEqual(stopped.qort, "returned")

    def test_seller_disappears_immediately_after_the_deposit(self):
        for rule in Rule:
            s = replay(rule, "deposit_shifted", "seller_stops", "close_at_claim_window")
            if rule != Rule.WITNESS:
                s = dict(transitions(rule, s))["at_returns_qort"]
            if rule in (Rule.FIXED, Rule.DELAYED):
                s = dict(transitions(rule, s))["xmr_refund_matures"]
            if rule in (Rule.FIXED, Rule.WITNESS):
                self.assertEqual(list(transitions(rule, s)), [])
                self.assertEqual(s.xmr, "joint")
            else:
                self.assertEqual(dict(transitions(rule, s))["buyer_recovers_xmr"].xmr, "returned")

    def test_fixed_refund_control_on_matching_position(self):
        s = replay(Rule.FIXED, "deposit_predicted", "seller_stops", "close_at_claim_window",
                   "at_returns_qort", "xmr_refund_matures", "buyer_recovers_xmr")
        self.assertEqual((s.qort, s.xmr), ("returned", "returned"))

    def test_delayed_refund_is_blocked_until_maturity(self):
        for s in explore(Rule.DELAYED):
            if not s.refund_mature:
                self.assertNotIn("buyer_recovers_xmr", dict(transitions(Rule.DELAYED, s)))

    def test_even_ordered_deadlines_leave_a_post_claim_race(self):
        prefix = ("deposit_shifted", "seller_verifies_and_authorizes", "buyer_claims_qort",
                  "close_at_claim_window", "xmr_refund_matures")
        for winner, expected in (("buyer_recovers_xmr", "returned"), ("seller_sweeps_xmr", "seller")):
            s = replay(Rule.DELAYED, *prefix, winner)
            self.assertEqual((s.qort, s.xmr), ("paid", expected))
            self.assertNotIn("seller_sweeps_xmr", dict(transitions(Rule.DELAYED, s)))
            self.assertNotIn("buyer_recovers_xmr", dict(transitions(Rule.DELAYED, s)))

    def test_early_refund_can_race_a_previously_authorized_claim(self):
        s = replay(Rule.DELAYED, "deposit_shifted", "seller_verifies_and_authorizes",
                   "xmr_refund_matures", "buyer_recovers_xmr", "buyer_claims_qort")
        self.assertEqual((s.qort, s.xmr), ("paid", "returned"))

    def test_reports_are_replayable_and_do_not_hide_known_failures(self):
        stranded = "buyer_stranded_after_seller_stops"
        both = "buyer_gets_both"
        for rule, expected in ((Rule.WITNESS, {stranded}), (Rule.FIXED, {stranded, both}),
                               (Rule.IMMEDIATE, {both}), (Rule.DELAYED, {both})):
            cases = report(rule)["counterexamples"]
            self.assertEqual(set(cases), expected)
            for case in cases.values():
                self.assertEqual(replay(rule, *case["trace"]), State(**case["state"]))

    def test_limit_never_implies_safety(self):
        with self.assertRaises(RuntimeError):
            explore(Rule.DELAYED, max_states=1)
