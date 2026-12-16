from dataclasses import replace
import json
from pathlib import Path
import unittest

from recovery_model import Policy, RefundTiming, Trade, explore, findings, report, transitions


def replay(policy, *events):
    state = Trade()
    for event in events:
        state = dict(transitions(policy, state))[event]
    return state


class RefundTimingTests(unittest.TestCase):
    # Synthetic offsets except for the actual configured Core expiry.
    def setUp(self):
        path = Path(__file__).resolve().parents[2] / "src/main/resources/blockchain.json"
        expiry = json.loads(path.read_text(encoding="utf-8"))["transactionExpiryPeriod"]
        self.timing = RefundTiming(signed_timestamp=0, expiry_period=expiry, max_future=0,
                                   cancel_confirmed=expiry - 100, compensation_opens=expiry + 500,
                                   restore_delay=20, inclusion_delay=50, rollback_margin=29)

    def test_timestamp_expiry_is_exclusive_even_if_compensation_is_later(self):
        only = self.timing.expiry_period - 80
        self.assertEqual((only, only), self.timing.submission_interval())
        self.assertIsNone(replace(self.timing, rollback_margin=30).submission_interval())

    def test_compensation_can_cut_off_an_otherwise_valid_signature(self):
        earlier = self.timing.expiry_period - 1
        self.assertIsNone(replace(self.timing, compensation_opens=earlier).submission_interval())

    def test_early_relay_does_not_make_a_future_timestamp_includable(self):
        cutoff = self.timing.compensation_opens
        future = replace(self.timing, signed_timestamp=cutoff, max_future=100)
        self.assertIsNone(future.submission_interval())
        self.assertIsNone(replace(future, signed_timestamp=cutoff - 79).submission_interval())
        valid = replace(future, signed_timestamp=cutoff - 80)
        self.assertEqual((cutoff - 180, cutoff - 80), valid.submission_interval())
        self.assertEqual((cutoff - 80, cutoff - 80),
                         replace(valid, max_future=0).submission_interval())

    def test_integer_intervals_match_pool_and_block_constraints(self):
        for signed in range(10):
            for allowed in range(4):
                for delay in range(4):
                    timing = RefundTiming(signed, 6, allowed, 2, 9, 1, delay, 1)
                    possible = []
                    for relay in range(10):
                        if relay < 3 or signed > relay + allowed:
                            continue
                        inclusion = max(relay, signed) + delay
                        if inclusion + 1 < 9 and inclusion + 1 < signed + 6:
                            possible.append(relay)
                    expected = (min(possible), max(possible)) if possible else None
                    self.assertEqual(expected, timing.submission_interval(), timing)

    def test_invalid_time_budgets_are_rejected(self):
        for invalid in (-1, True, 0.1, None):
            with self.assertRaises(ValueError):
                replace(self.timing, restore_delay=invalid).submission_interval()
        with self.assertRaises(ValueError):
            replace(self.timing, compensation_opens=self.timing.cancel_confirmed).submission_interval()


class RecoveryTests(unittest.TestCase):
    def test_all_states_and_shortest_examples_replay(self):
        for policy in Policy:
            for state, events in explore(policy).items():
                self.assertEqual(state, replay(policy, *events))
                self.assertEqual(len(list(transitions(policy, state))),
                                 len(dict(transitions(policy, state))))
            for name, example in report(policy)["counterexamples"].items():
                self.assertIn(name, findings(replay(policy, *example["trace"])))

    def test_no_claim_before_authorized_deposit(self):
        for policy in Policy:
            for state in explore(policy):
                if state.qort == "paid":
                    self.assertTrue(state.authorized and state.buyer_share_seen)
                    self.assertNotEqual("buyer", state.xmr)
                if state.qort == "refunded":
                    self.assertTrue(state.seller_share_seen)

    def test_both_roles_can_resume_honest_completion_and_refund(self):
        for policy in Policy:
            for role in ("buyer", "seller"):
                restart = (role + "_stops", role + "_restores")
                paid = replay(policy, "fund_xmr", "authorize_claim", "publish_claim",
                              *restart, "confirm_claim", "sweep_xmr")
                self.assertEqual(("paid", "seller"), (paid.qort, paid.xmr))
                refund = replay(policy, "fund_xmr", "close_claim_window", "publish_refund",
                                *restart, "confirm_refund", "recover_xmr")
                self.assertEqual(("refunded", "recovered"), (refund.qort, refund.xmr))

    def test_witnessed_refund_stalls_until_seller_returns(self):
        state = replay(Policy.WITNESSED_AT, "seller_stops", "fund_xmr", "close_claim_window")
        self.assertIn("no_unilateral_xmr_recovery_during_seller_outage", findings(state))
        self.assertEqual({"seller_restores", "refund_fee_reserve_exhausted"},
                         set(dict(transitions(Policy.WITNESSED_AT, state))))

    def test_unconfirmed_or_orphaned_claim_can_cost_buyer_both_assets(self):
        for policy in Policy:
            for rollback in ((), ("confirm_claim", "orphan_claim")):
                state = replay(policy, "fund_xmr", "authorize_claim", "publish_claim",
                               *rollback, "close_claim_window", "publish_refund",
                               "confirm_refund", "sweep_xmr")
                self.assertIn("seller_has_both", findings(state))

    def test_compensation_can_pay_without_funding(self):
        state = replay(Policy.CANCEL_COMPENSATE, "seller_stops",
                       "close_claim_window", "late_compensation")
        self.assertIn("compensation_without_deposit", findings(state))
        self.assertNotIn("compensation_without_deposit", report(Policy.WITNESSED_AT)["counterexamples"])

    def test_compensation_does_not_return_locked_monero(self):
        state = replay(Policy.CANCEL_COMPENSATE, "fund_xmr", "seller_stops",
                       "close_claim_window", "late_compensation")
        self.assertIn("compensation_leaves_joint_xmr_locked", findings(state))

    def test_refund_publication_or_reorg_can_cost_seller_both_assets(self):
        for rollback in ((), ("confirm_refund", "orphan_refund")):
            state = replay(Policy.CANCEL_COMPENSATE, "fund_xmr", "close_claim_window",
                           "publish_refund", *rollback, "recover_xmr", "late_compensation")
            self.assertIn("buyer_has_both_after_refund_disclosure", findings(state))

    def test_restart_does_not_replenish_fees_or_refresh_a_signature(self):
        for event in ("refund_fee_reserve_exhausted", "presigned_refund_expires"):
            state = replay(Policy.CANCEL_COMPENSATE, "fund_xmr", "close_claim_window",
                           event, "seller_stops", "seller_restores")
            self.assertNotIn("publish_refund", dict(transitions(Policy.CANCEL_COMPENSATE, state)))

    def test_truncated_search_is_not_a_result(self):
        with self.assertRaisesRegex(RuntimeError, "bound exceeded"):
            explore(Policy.WITNESSED_AT, max_states=2)


if __name__ == "__main__":
    unittest.main()
