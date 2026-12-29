import json
import unittest

from simulator import Account, Observer, POLICIES, SCENARIOS, participation, roster, simulate


class ObserverTests(unittest.TestCase):
    def setUp(self):
        self.node = Observer(dict.fromkeys("abcd", 1))

    def test_strict_two_thirds_and_duplicate_vote(self):
        node = Observer({"a": 2, "b": 1})
        tally, = node.round([("A", "aa")])
        self.assertEqual((2, 0, 1), (tally.prevote, tally.precommit, tally.signatures))
        self.assertEqual("", node.final)
        node.round([("A", "ab")])
        self.assertEqual("A", node.final)

    def test_unknown_or_double_voter_rejected_before_state_changes(self):
        for bad in ("x", "a"):
            before = self.node.state()
            with self.assertRaises(ValueError):
                self.node.round([("A", "abc"), ("B", bad)])
            self.assertEqual(before, self.node.state())

    def test_votes_do_not_pool_across_histories(self):
        self.node.round([("A", "ab"), ("B", "cd")])
        self.assertEqual("", self.node.final)
        self.node.round([("BB", "abc")])
        self.node.round([("AAAA", "abcd")])
        self.assertEqual("BB", self.node.final)

    def test_partial_precommit_lock_survives_restart(self):
        self.node.round([("A", "abcd")], delayed="cd")
        self.assertEqual("", self.node.final)
        journal = self.node.state()
        node = Observer.restart(json.loads(json.dumps(journal)), journal)
        node.round([("BB", "abcd")])
        self.assertEqual("", node.final)
        node.round([("AAA", "abcd")])
        self.assertEqual("AAA", node.final)

    def test_conflicting_decisions_halt_even_after_restart(self):
        self.node.observe_final("AA")
        self.node.observe_final("A")
        self.assertFalse(self.node.halted)
        self.node.observe_final("ABB")
        state = self.node.state()
        node = Observer.restart(state, state)
        self.assertTrue(node.halted)
        self.assertEqual([], node.round([("AAA", "abcd")]))
        self.assertEqual("AA", node.final)

    def test_unverified_restore_cannot_vote(self):
        old = self.node.state()
        self.node.round([("A", "abcd")])
        for journal in (None, self.node.state()):
            restored = Observer.restart(old, journal)
            self.assertTrue(restored.halted)
            self.assertEqual([], restored.round([("BB", "abcd")]))

    def test_handoff_only_once_on_finalized_tip(self):
        with self.assertRaises(ValueError):
            self.node.handoff("A", {"e": 1})
        self.node.round([("A", "abcd")])
        self.node.handoff("A", {"e": 1})
        state = self.node.state()
        node = Observer.restart(state, state)
        with self.assertRaises(ValueError):
            node.handoff("A", {"f": 1})
        with self.assertRaises(ValueError):
            node.round([("AA", "abc")])
        node.round([("AB", "e")])
        self.assertEqual("AB", node.final)

    def test_minters_and_operators_are_distinct(self):
        a = Account("a", "host", 8, 100)
        b = Account("b", "host", 1, 16)
        for policy, expected in zip(POLICIES, (2, 9, 6, 116, 14)):
            weights, owners = roster([a, a, b], policy)
            self.assertEqual(2, len(weights))
            self.assertEqual({"host": expected}, owners)
        with self.assertRaises(ValueError):
            roster([a, Account("a", "other", 8, 100)], "equal")

    def test_retention_uses_original_weight_and_threshold(self):
        first = [Account("a", "x", 2, 16), Account("b", "x", 1, 4)]
        later = [Account("a", "x", 10, 100), Account("c", "z", 8, 64)]
        report = participation(first, "level", later)
        self.assertEqual(1, report["retained_accounts"])
        self.assertEqual(2, report["retained_weight"])
        self.assertFalse(report["enough_if_all_retained_vote"])

    def test_empty_and_zero_weight_observations(self):
        first = [Account("a", "x", 2, 16)]
        self.assertEqual(0, participation(first, "level", [])["retained_accounts"])
        later = [Account("a", "x", 1, 0)]
        self.assertEqual(16, participation(first, "minted", later)["retained_weight"])
        with self.assertRaises(ValueError):
            participation([], "equal", first)

    def test_identity_labels_must_be_strings(self):
        for value in (True, 1, [], "  "):
            with self.assertRaises(ValueError):
                roster([Account(value, "x", 1, 1)], "equal")
            with self.assertRaises(ValueError):
                roster([Account("a", value, 1, 1)], "equal")

    def test_independent_partition_views_and_rejoin(self):
        other = Observer(dict.fromkeys("abcd", 1))
        self.node.round([("A", "abc")])
        other.round([("B", "d")])
        self.assertEqual("", other.final)
        other.observe_final(self.node.final)
        for node in (self.node, other):
            node.round([("AA", "abcd")])
            self.assertEqual("AA", node.final)

    def test_shared_voter_cannot_be_assumed_independent_across_hosts(self):
        # Two inconsistent installations counting the same identities invalidate
        # the single-authority assumption. Imported conflicting outcomes must halt.
        other = Observer(dict.fromkeys("abcd", 1))
        self.node.round([("A", "abc")])
        other.round([("B", "bcd")])
        self.node.observe_final(other.final)
        self.assertTrue(self.node.halted)

    def test_invalid_inputs(self):
        for weights in ({}, {"v": 0}, {"v": -2}, {"v": 0.5}):
            with self.assertRaises(ValueError):
                Observer(weights)
        with self.assertRaises(ValueError):
            simulate(interval=0)


class ScenarioTests(unittest.TestCase):
    def test_deterministic_trace(self):
        for scenario in SCENARIOS:
            self.assertEqual(simulate(scenario=scenario, trace=True),
                             simulate(scenario=scenario, trace=True))

    def test_partition_does_not_change_denominator(self):
        r = simulate(scenario="partition", policy="equal", trace=True)
        split = r["trace"][10]
        self.assertEqual([("A", 60, 0), ("B", 40, 0)], split["votes"])
        self.assertEqual(67, split["quorum"])
        self.assertEqual(20, r["finalized_at_deadline"])
        self.assertEqual("pending", r["deadline_observation"])
        self.assertEqual(52, r["deadline_finalized_at"])
        self.assertEqual(120, r["finalized"])
        self.assertEqual(15, r["missed_rounds"])

    def test_majority_extends_one_history(self):
        r = simulate(scenario="majority", policy="equal", trace=True)
        self.assertEqual(120, r["finalized"])
        self.assertEqual(0, r["missed_rounds"])
        self.assertEqual(("B", 0, 0), r["trace"][11]["votes"][1])

    def test_extended_outage_stops_handoffs(self):
        r = simulate(scenario="outage", blocks=300, outage_end=300)
        self.assertEqual(0, r["handoffs"])
        self.assertEqual(280, r["unfinalized"])
        self.assertIsNone(r["deadline_finalized_at"])
        self.assertIsNone(r["first_progress_after_window_blocks"])

    def test_renewed_quorum_after_delays_and_operator_loss(self):
        for scenario in ("delayed", "operator"):
            r = simulate(scenario=scenario, policy="equal")
            self.assertEqual(20, r["finalized_at_deadline"])
            self.assertEqual(2, r["first_progress_after_window_blocks"])
            self.assertEqual(120, r["finalized"])

    def test_restart_and_stale_restore(self):
        self.assertEqual(120, simulate(scenario="restart")["finalized"])
        r = simulate(scenario="restore")
        self.assertTrue(r["halted"])
        self.assertEqual(20, r["finalized"])

    def test_rotation_and_tail(self):
        r = simulate(scenario="churn", interval=3, blocks=205, trace=True)
        self.assertEqual(2, r["handoffs"])
        self.assertEqual(1, r["unfinalized"])
        self.assertNotEqual(r["trace"][0]["quorum"], r["trace"][-1]["quorum"])

    def test_signature_budget(self):
        r = simulate(n=10000, interval=2, blocks=6)
        self.assertEqual(10000 * 2 * 3 * 64, r["signature_bytes"])
        self.assertEqual(60, r["p95_cadence_wait_s"])
        self.assertEqual("unreached", r["deadline_observation"])
