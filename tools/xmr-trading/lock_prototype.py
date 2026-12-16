"""Offline stagenet key-share experiment. No deposit address, transaction or recovery authority."""
from dataclasses import dataclass
import hashlib
import secrets
import struct

from nacl import bindings as sodium

ORDER = 2**252 + 27742317777372353535851937790883648493
DOMAIN = b'Qortal/XMR/stagenet/lock/v0\0'
STAGENET = bytes.fromhex('76ee3cc98646292206cd3e86f74d88b4dcc1d937088645e9b0cbca84b7ce74eb')


def valid_scalar(value):
    return type(value) is bytes and len(value) == 32 and 0 < int.from_bytes(value, 'little') < ORDER


def public(share):
    if not valid_scalar(share):
        raise ValueError('Noncanonical secret share')
    return sodium.crypto_scalarmult_ed25519_base_noclamp(share)


def point(value):
    if type(value) is not bytes or len(value) != 32 or not sodium.crypto_core_ed25519_is_valid_point(value):
        raise ValueError('Invalid point')
    return value


@dataclass(frozen=True)
class Terms:
    qortal_genesis: bytes
    trade_id: bytes
    seller: bytes
    buyer: bytes
    seller_spend: bytes
    buyer_spend: bytes
    view: bytes
    qort_units: int
    xmr_atomic: int
    refund_height: int

    def joint_spend(self):
        if self.seller_spend == self.buyer_spend:
            raise ValueError('Duplicate shares')
        return point(sodium.crypto_core_ed25519_add(point(self.seller_spend), point(self.buyer_spend)))

    def commitment(self):
        for field in (self.qortal_genesis, self.trade_id):
            if type(field) is not bytes or len(field) != 32 or not any(field):
                raise ValueError('Expected a nonzero 32-byte identifier')
        keys = (point(self.seller), point(self.buyer), point(self.seller_spend), point(self.buyer_spend),
                point(self.view), self.joint_spend())
        if len(set(keys)) != len(keys):
            raise ValueError('Reused key')
        for amount in (self.qort_units, self.xmr_atomic):
            if type(amount) is not int or not 0 < amount < 2**63:
                raise ValueError('Amount outside AT range')
        if type(self.refund_height) is not int or not 1 < self.refund_height < 2**31:
            raise ValueError('Invalid refund height')
        terms = (DOMAIN + STAGENET + self.qortal_genesis + self.trade_id + b''.join(keys)
                 + struct.pack('>QQI', self.qort_units, self.xmr_atomic, self.refund_height))
        return hashlib.sha256(terms).digest()


def challenge(terms, role, nonce_point):
    if role not in ('seller', 'buyer'):
        raise ValueError('Unknown role')
    message = DOMAIN + b'proof/' + role.encode('ascii') + terms.commitment() + point(nonce_point)
    return sodium.crypto_core_ed25519_scalar_reduce(hashlib.sha512(message).digest())


def prove(terms, role, share):
    if public(share) != (terms.seller_spend if role == 'seller' else terms.buyer_spend):
        raise ValueError('Share mismatch')
    nonce = (1 + secrets.randbelow(ORDER - 1)).to_bytes(32, 'little')
    r = public(nonce)
    c = challenge(terms, role, r)
    return r + sodium.crypto_core_ed25519_scalar_add(nonce, sodium.crypto_core_ed25519_scalar_mul(c, share))


def verify(terms, role, proof):
    if type(proof) is not bytes or len(proof) != 64 or not valid_scalar(proof[32:]):
        return False
    try:
        c = challenge(terms, role, proof[:32])
        key = terms.seller_spend if role == 'seller' else terms.buyer_spend
        return valid_scalar(c) and public(proof[32:]) == sodium.crypto_core_ed25519_add(
            proof[:32], sodium.crypto_scalarmult_ed25519_noclamp(c, key))
    except ValueError:
        return False
