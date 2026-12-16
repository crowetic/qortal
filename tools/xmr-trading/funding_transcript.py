"""Offline QORT/XMR negotiation experiment. No wallet, AT or funding permission.

Both parties sign the same ordered spend-share proofs, planned settlement
artifacts and fee limits. Matching signatures establish agreement only. They
cannot establish that a refund works or that a deposit exists.
"""
from dataclasses import dataclass
from enum import Enum
import hashlib
import struct
from typing import Optional

from nacl.exceptions import BadSignatureError
from nacl.signing import VerifyKey

from lock_prototype import Terms, verify
from recovery_model import Policy, RefundTiming, explore

DOMAIN = b'Qortal/XMR/stagenet/negotiation/v1\0'
POLICIES = {Policy.WITNESSED_AT: 1, Policy.CANCEL_COMPENSATE: 2}


class Boundary(Enum):
    BEFORE_QORT = 1
    BEFORE_XMR = 2


def digest32(value: bytes) -> bytes:
    if type(value) is not bytes or len(value) != 32 or not any(value):
        raise ValueError('Expected a non-empty SHA-256 commitment')
    return value


def unsigned(value: int, bits: int) -> int:
    if type(value) is not int or not 0 < value < 1 << bits:
        raise ValueError('Invalid unsigned field')
    return value


@dataclass(frozen=True)
class Proposal:
    terms: Terms
    policy: Policy
    # Digests of the exact, independently reconstructed candidate artifacts.
    # The XMR plan is a template, never a claim that a future output exists.
    at_creation: bytes
    claim: bytes
    refund: bytes
    xmr_output_plan: bytes
    seller_sweep_destination: bytes
    buyer_recovery_destination: bytes
    qort_fee_reserve: int
    xmr_sweep_fee_cap: int
    qort_confirmations: int
    xmr_confirmations: int
    earliest_lock_height: int
    last_deposit_height: int

    def commitment(self) -> bytes:
        if type(self.policy) is not Policy:
            raise ValueError('Unknown settlement model')
        terms = self.terms.commitment()
        artifacts = (self.at_creation, self.claim, self.refund, self.xmr_output_plan,
                     self.seller_sweep_destination, self.buyer_recovery_destination)
        encoded = b''.join(digest32(value) for value in artifacts)
        if len(set(artifacts)) != len(artifacts):
            raise ValueError('Reused settlement commitment')
        limits = struct.pack('>QQIIII', unsigned(self.qort_fee_reserve, 63),
                             unsigned(self.xmr_sweep_fee_cap, 63),
                             unsigned(self.qort_confirmations, 31),
                             unsigned(self.xmr_confirmations, 31),
                             unsigned(self.earliest_lock_height, 31),
                             unsigned(self.last_deposit_height, 31))
        if self.earliest_lock_height < 2 or self.earliest_lock_height + self.qort_confirmations - 1 > self.last_deposit_height:
            raise ValueError('No confirmed lock fits before the deposit deadline')
        if self.last_deposit_height >= self.terms.refund_height:
            raise ValueError('Deposit deadline reaches the refund window')
        if self.xmr_sweep_fee_cap >= self.terms.xmr_atomic or self.terms.qort_units + self.qort_fee_reserve >= 2**63:
            raise ValueError('Invalid fee budget')
        return hashlib.sha256(DOMAIN + bytes([POLICIES[self.policy]]) + terms + encoded + limits).digest()


@dataclass(frozen=True)
class ObservedLock:
    """Synthetic local observation, never evidence supplied by the other party."""
    deployment: bytes
    block: bytes
    height: int
    current_height: int
    creation_hash: bytes

    def commitment(self, proposal: Proposal) -> bytes:
        for value, size in ((self.deployment, 64), (self.block, 128)):
            if type(value) is not bytes or len(value) != size or not any(value):
                raise ValueError('Invalid Qortal reference')
        unsigned(self.height, 31)
        unsigned(self.current_height, 31)
        if digest32(self.creation_hash) != proposal.at_creation:
            raise ValueError('Unexpected AT deployment')
        if self.height < proposal.earliest_lock_height:
            raise ValueError('Premature QORT lock')
        if self.current_height - self.height + 1 < proposal.qort_confirmations:
            raise ValueError('Insufficient QORT confirmations')
        if self.current_height > proposal.last_deposit_height:
            raise ValueError('Deposit window closed')
        # Local tip is a freshness check, not shared signing data. An orphan
        # that changes the inclusion block invalidates the second round.
        return hashlib.sha256(DOMAIN + b'lock\0' + self.deployment + self.block
                              + struct.pack('>I', self.height) + self.creation_hash).digest()


@dataclass(frozen=True)
class Negotiation:
    proposal: Proposal
    seller_proof: bytes
    buyer_proof: bytes

    def commitment(self) -> bytes:
        body = self.proposal.commitment()
        for role, proof in (('seller', self.seller_proof), ('buyer', self.buyer_proof)):
            if not verify(self.proposal.terms, role, proof):
                raise ValueError('Spend share does not match the terms')
        return hashlib.sha256(DOMAIN + b'proofs\0' + body + self.seller_proof + self.buyer_proof).digest()

    def message(self, role: str, boundary: Boundary, lock_record: Optional[ObservedLock] = None) -> bytes:
        """Reconstruct locally. Round two commits the specific observed QORT lock."""
        if role not in ('seller', 'buyer') or type(boundary) is not Boundary:
            raise ValueError('Unknown signer or boundary')
        if boundary == Boundary.BEFORE_QORT and lock_record is not None:
            raise ValueError('Unexpected lock before funding')
        if boundary == Boundary.BEFORE_XMR and type(lock_record) is not ObservedLock:
            raise ValueError('Missing observed QORT lock')
        body = self.commitment()
        lock = lock_record.commitment(self.proposal) if lock_record else b''
        return DOMAIN + b'accept\0' + role.encode('ascii') + bytes([boundary.value]) + body + lock

    def check_signatures(self, boundary: Boundary, seller: bytes, buyer: bytes,
                         lock_record: Optional[ObservedLock] = None) -> None:
        """Check a single round. No journal, freshness proof or transfer authority."""
        for role, signature in (('seller', seller), ('buyer', buyer)):
            if type(signature) is not bytes or len(signature) != 64:
                raise ValueError('Missing or malformed participant signature')
            key = self.proposal.terms.seller if role == 'seller' else self.proposal.terms.buyer
            message = self.message(role, boundary, lock_record)
            try:
                VerifyKey(key).verify(message, signature)
            except BadSignatureError as error:
                raise ValueError('Participant signature mismatch') from error


def disclosure_races(policy: Policy) -> dict:
    """Shortest traces where a payout can reverse after an irreversible disclosure."""
    races = {}
    for state, trace in explore(policy).items():
        if state.qort == 'refunded' and state.xmr == 'seller':
            branch, event = 'claim', 'publish_claim'
        elif state.qort == 'compensated' and state.xmr == 'recovered':
            branch, event = 'refund', 'publish_refund'
        else:
            continue
        route = 'orphaned' if state.orphaned == branch else 'unconfirmed'
        key = f'{branch}_{route}'
        if key not in races:
            split = trace.index(event) + 1
            races[key] = {'through_disclosure': trace[:split], 'opposing_outcome': trace[split:]}
    return races


def audit(proposal: Proposal, timing: Optional[RefundTiming] = None) -> dict:
    """Review a hypothetical negotiation, independent of signature success.

    Timing is a local stress assumption. No peer-supplied time budget or
    bounded model search can prove a path safe for real funding.
    """
    commitment = proposal.commitment()
    reasons = ['joint_funds_need_counterparty_disclosure']
    if proposal.policy == Policy.CANCEL_COMPENSATE:
        if timing is None or timing.submission_interval() is None:
            reasons.append('no_usable_presigned_refund_interval')
        reasons.append('compensation_possible_without_deposit')
    elif timing is not None:
        raise ValueError('Witnessed AT has no presigned refund')
    races = disclosure_races(proposal.policy)
    return dict(proposal=commitment.hex(), funding_enabled=False, blockers=reasons, races=races)
