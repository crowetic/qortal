import hashlib
import unittest
from dataclasses import replace

from nacl.signing import SigningKey

from funding_transcript import Boundary, Negotiation, ObservedLock, Proposal, audit
from lock_prototype import Terms, prove, public
from recovery_model import Policy, RefundTiming, Trade, transitions


def scalar(n):
    return n.to_bytes(32, 'little')


def fixture(policy=Policy.WITNESSED_AT):
    keys = (SigningKey(b's' * 32), SigningKey(b'b' * 32))
    terms = Terms(b'g' * 32, b't' * 32, *(bytes(k.verify_key) for k in keys),
                  public(scalar(7)), public(scalar(11)), public(scalar(13)),
                  100_000_000, 100_000_000_001, 200)
    artifacts = [hashlib.sha256(x).digest() for x in
                 (b'deploy', b'claim', b'refund', b'output', b'sweep', b'recovery')]
    proposal = Proposal(terms, policy, *artifacts, 500_000, 5_000_000, 3, 10, 39, 100)
    record = ObservedLock(b'a'*64, b'k'*128, 40, 42, proposal.at_creation)
    negotiation = Negotiation(proposal, prove(terms, 'seller', scalar(7)), prove(terms, 'buyer', scalar(11)))
    return keys, negotiation, record


def signatures(keys, negotiation, stage, record=None):
    return tuple(key.sign(negotiation.message(role, stage, record)).signature
                 for role, key in zip(('seller', 'buyer'), keys))


class FundingTranscriptTests(unittest.TestCase):
    def test_proposal_vector_and_last_feasible_inclusion(self):
        _, n, record = fixture()
        self.assertEqual(n.proposal.commitment().hex(),
                         '187e827c9ba734331f3ba653805720228e9b2d3e1f7363aeb9eb8db6cb672d43')
        last = replace(n, proposal=replace(n.proposal, earliest_lock_height=98))
        last.message('buyer', Boundary.BEFORE_XMR, replace(record, height=98, current_height=100))
        with self.assertRaises(ValueError):
            last.message('buyer', Boundary.BEFORE_XMR, replace(record, height=97, current_height=100))

    def test_signatures_bind_both_parties_and_reject_cross_round_replay(self):
        keys, n, record = fixture()
        first, second = Boundary.BEFORE_QORT, Boundary.BEFORE_XMR
        setup = signatures(keys, n, first)
        approval = signatures(keys, n, second, record)
        n.check_signatures(first, *setup)
        n.check_signatures(second, *approval, record)
        # Two observers can have different tips but the same confirmed lock.
        n.check_signatures(second, *approval, replace(record, current_height=100))
        for invalid in (setup[::-1], (setup[0], b''), (setup[0], approval[1]), approval):
            with self.assertRaises(ValueError):
                n.check_signatures(first, *invalid)
        with self.assertRaises(ValueError):
            n.check_signatures(first, *setup, record)
        with self.assertRaises(ValueError):
            n.check_signatures(second, *setup, record)
        with self.assertRaises(ValueError):
            n.check_signatures(second, *approval, None)
        for changes in (dict(deployment=b'b'*64), dict(block=b'z'*128), dict(height=39),
                        dict(block=b'z'*64), dict(current_height=41), dict(current_height=101),
                        dict(height=38), dict(height=True), dict(creation_hash=b'o'*32)):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                n.check_signatures(second, *approval, replace(record, **changes))

    def test_terms_and_proof_substitutions_change_the_agreement(self):
        keys, n, _ = fixture()
        stage = Boundary.BEFORE_QORT
        signed = signatures(keys, n, stage)
        p = n.proposal
        for changes in (dict(policy=Policy.CANCEL_COMPENSATE), dict(claim=b'c'*32), dict(refund=b'r'*32),
                        dict(terms=replace(p.terms, trade_id=b'u'*32)), dict(at_creation=b'd'*32),
                        dict(xmr_output_plan=b'x'*32), dict(seller_sweep_destination=b's'*32),
                        dict(buyer_recovery_destination=b'b'*32), dict(qort_fee_reserve=2),
                        dict(xmr_sweep_fee_cap=3), dict(last_deposit_height=90), dict(earliest_lock_height=40),
                        dict(qort_confirmations=1), dict(xmr_confirmations=1)):
            altered = replace(n, proposal=replace(p, **changes))
            with self.subTest(fields=list(changes)), self.assertRaises(ValueError):
                altered.check_signatures(stage, *signed)
        for proof in (n.buyer_proof, b'', prove(p.terms, 'seller', scalar(7))):
            with self.assertRaises(ValueError):
                replace(n, seller_proof=proof).check_signatures(stage, *signed)

    def test_bad_values_fail_before_signing(self):
        _, n, _ = fixture()
        p = n.proposal
        for changes in (dict(last_deposit_height=200), dict(qort_confirmations=True),
                        dict(earliest_lock_height=1), dict(qort_confirmations=101),
                        dict(earliest_lock_height=99), dict(xmr_confirmations=0), dict(xmr_sweep_fee_cap=p.terms.xmr_atomic),
                        dict(qort_fee_reserve=2**63-1), dict(claim=bytes(32)), dict(claim=p.refund),
                        dict(policy=Policy.WITNESSED_AT.value)):
            with self.assertRaises(ValueError):
                replace(p, **changes).commitment()

    def test_agreement_does_not_eliminate_disclosure_races(self):
        for policy in Policy:
            keys, n, lock = fixture(policy)
            stage = Boundary.BEFORE_XMR
            n.check_signatures(stage, *signatures(keys, n, stage, lock), lock)
            result = audit(n.proposal)
            self.assertFalse(result['funding_enabled'])
            expected = {'claim_orphaned', 'claim_unconfirmed'}
            if policy == Policy.CANCEL_COMPENSATE:
                expected.update({'refund_orphaned', 'refund_unconfirmed'})
                self.assertIn('no_usable_presigned_refund_interval', result['blockers'])
                timing = RefundTiming(0, 200, 0, 10, 100, 20, 10, 10)
                viable = audit(n.proposal, timing)
                self.assertNotIn('no_usable_presigned_refund_interval', viable['blockers'])
                self.assertFalse(viable['funding_enabled'])
            self.assertEqual(expected, set(result['races']))
            for name, race in result['races'].items():
                branch, outcome = name.split('_')
                self.assertEqual('publish_' + branch, race['through_disclosure'][-1])
                state = Trade()
                for event in race['through_disclosure'] + race['opposing_outcome']:
                    state = dict(transitions(policy, state))[event]
                self.assertEqual(outcome == 'orphaned', state.orphaned == branch)
                self.assertEqual(('refunded', 'seller') if branch == 'claim' else ('compensated', 'recovered'),
                                 (state.qort, state.xmr))
