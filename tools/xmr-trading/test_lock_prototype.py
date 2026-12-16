import unittest
from dataclasses import replace

from lock_prototype import Terms, ORDER, prove, public, verify


def scalar(n):
    return n.to_bytes(32, 'little')


TERMS = Terms(b'g' * 32, b't' * 32, public(scalar(3)), public(scalar(5)), public(scalar(7)),
              public(scalar(11)), public(scalar(13)), 100_000_000, 100_000_000_001, 5)


class LockTests(unittest.TestCase):
    def test_joint_key_and_proofs(self):
        self.assertEqual(public(scalar(18)), TERMS.joint_spend())
        self.assertEqual(TERMS.commitment().hex(), '2bdf1d231b9067615838e7a14b7b3c68ef41ea337b9a708cd816bf87cc8ca505')
        for role, key in [('seller', 7), ('buyer', 11)]:
            proof = prove(TERMS, role, scalar(key))
            self.assertTrue(verify(TERMS, role, proof))
            self.assertNotEqual(proof, prove(TERMS, role, scalar(key)))
            self.assertFalse(verify(TERMS, 'buyer' if key == 7 else 'seller', proof))
            self.assertFalse(verify(TERMS, role, proof[:32] + scalar(ORDER)))
            self.assertFalse(verify(TERMS, role, bytes(32) + proof[32:]))
            for change in [dict(qortal_genesis=b'h'*32), dict(trade_id=b'u'*32), dict(seller=public(scalar(9))),
                           dict(buyer_spend=public(scalar(9))), dict(view=public(scalar(9))),
                           dict(qort_units=1), dict(xmr_atomic=1), dict(refund_height=6)]:
                self.assertFalse(verify(replace(TERMS, **change), role, proof))

    def test_rejects_invalid_shares_and_terms(self):
        for share in [scalar(0), scalar(ORDER), b'x']:
            with self.assertRaises(ValueError):
                public(share)
        for change in [dict(seller_spend=bytes(32)), dict(buyer_spend=TERMS.seller_spend),
                       dict(buyer_spend=public(scalar(ORDER-7))), dict(xmr_atomic=True),
                       dict(view=TERMS.joint_spend()), dict(seller=TERMS.buyer_spend),
                       dict(qort_units=2**63), dict(refund_height=-1)]:
            with self.assertRaises(ValueError):
                replace(TERMS, **change).commitment()
