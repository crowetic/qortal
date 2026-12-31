//! Minimal JNI shim for measuring the in-Java-process cost of Orchard bundle verification.
//!
//! Design notes for Phase 1 (see docs/Anon QORT/phase1-native-boundary-and-protocol-versioning.md):
//! - The native library holds no Qortal consensus state; it only parses a serialized bundle
//!   and verifies proof + RedPallas signatures for a caller-supplied sighash.
//! - The default bundle version used for the benchmark is `orchard_v2` (ProtocolVersion::V2,
//!   FixedPostNu6_2 circuit), which allows cross-address transfers and matches the candidate
//!   described in the Phase 1 decision record.
//! - Errors are returned as Java exceptions (IllegalArgumentException for malformed input;
//!   verification failure returns false).

use jni::objects::{JByteArray, JClass, JObjectArray};
use jni::sys::{
    jboolean, jbyteArray, jint, jlong, jobjectArray, jstring, JNI_FALSE, JNI_TRUE,
};
use jni::JNIEnv;

use incrementalmerkletree::frontier::Frontier;
use incrementalmerkletree::{Hashable, Level, Position};
use orchard::builder::{Builder, BundleType};
use orchard::bundle::{Authorization, Authorized, Bundle, BundleError, BundleVersion, Flags, TxVersion};
use orchard::circuit::{OrchardCircuitVersion, ProvingKey, VerifyingKey};
use orchard::keys::{FullViewingKey, Scope, SpendAuthorizingKey, SpendingKey};
use orchard::note::{ExtractedNoteCommitment, Note, Nullifier, TransmittedNoteCiphertext};
use orchard::note_encryption::{NoteBytesData, OrchardDomain};
use orchard::primitives::redpallas;
use orchard::tree::{Anchor, MerkleHashOrchard, MerklePath};
use orchard::value::{NoteValue, ValueCommitment};
use orchard::{Action, Proof};
use rand::rngs::StdRng;
use rand::SeedableRng;
use std::collections::BTreeMap;
use std::sync::{Mutex, OnceLock};

const HEADER_LEN: usize = 1 + 1 + 1 + 1 + 8 + 32; // version, bundle_version, n_actions, flags, value_balance, anchor
const ACTION_LEN: usize = 32 + 32 + 32 + 32 + 32 + 580 + 80; // nf, rk, cmx, epk, cv_net, enc, out
const SPEND_AUTH_SIG_LEN: usize = 64;
const BINDING_SIG_LEN: usize = 64;
const MAX_ACTIONS: usize = 16;
const PAYLOAD_VERSION: u8 = 1;
const BUNDLE_VERSION_ORCHARD_V2: u8 = 2;
const VERSION_STRING: &str =
    "qortal-shielded-jni 0.1.0 (orchard 0.17.0, circuit FixedPostNu6_2, V5 commitment)";

static VERIFYING_KEY: OnceLock<VerifyingKey> = OnceLock::new();

fn verifying_key() -> &'static VerifyingKey {
    VERIFYING_KEY.get_or_init(|| VerifyingKey::build(OrchardCircuitVersion::FixedPostNu6_2))
}

fn bundle_version() -> BundleVersion {
    BundleVersion::orchard_v2()
}

fn read_i64_le(bytes: &[u8]) -> i64 {
    let mut arr = [0u8; 8];
    arr.copy_from_slice(&bytes[..8]);
    i64::from_le_bytes(arr)
}

// Structured verification result codes, matching org.qortal.shielded.ShieldedNative.VerifyResult.
const VR_OK: jint = 0;
const VR_INVALID_VERSION: jint = 1;
const VR_INVALID_ACTION_COUNT: jint = 2;
const VR_INVALID_FLAGS: jint = 3;
const VR_INVALID_ANCHOR: jint = 4;
const VR_MALFORMED: jint = 5;
const VR_PROOF_INVALID: jint = 6;
const VR_SPEND_AUTH_INVALID: jint = 7;
const VR_BINDING_INVALID: jint = 8;

#[derive(Debug)]
enum ParseFailure {
    Version,
    ActionCount,
    Flags,
    Anchor,
    Malformed,
}

impl ParseFailure {
    fn code(&self) -> jint {
        match self {
            ParseFailure::Version => VR_INVALID_VERSION,
            ParseFailure::ActionCount => VR_INVALID_ACTION_COUNT,
            ParseFailure::Flags => VR_INVALID_FLAGS,
            ParseFailure::Anchor => VR_INVALID_ANCHOR,
            ParseFailure::Malformed => VR_MALFORMED,
        }
    }
}

/// Parse the pinned Qortal shielded-payload envelope (version 1):
///   version: u8 (=1)
///   bundle_version_byte: u8 (=2 => orchard_v2)
///   n_actions: u8 (1..=MAX_ACTIONS)
///   flags: u8
///   value_balance: i64 LE
///   anchor: [u8; 32]
///   actions: n * 820 bytes
///   spend_auth_sigs: n * 64
///   binding_sig: 64
///   proof_len: u32 LE
///   proof: proof_len bytes
fn parse_bundle(payload: &[u8]) -> Result<Bundle<Authorized, i64>, ParseFailure> {
    if payload.len() < HEADER_LEN {
        return Err(ParseFailure::Malformed);
    }
    let payload_version = payload[0];
    if payload_version != PAYLOAD_VERSION {
        return Err(ParseFailure::Version);
    }
    let bundle_version_byte = payload[1];
    if bundle_version_byte != BUNDLE_VERSION_ORCHARD_V2 {
        return Err(ParseFailure::Version);
    }
    let n = payload[2] as usize;
    if n == 0 || n > MAX_ACTIONS {
        return Err(ParseFailure::ActionCount);
    }
    let version = bundle_version();
    let flags_byte = payload[3];
    let flags = Flags::from_byte(flags_byte, version).ok_or(ParseFailure::Flags)?;
    let value_balance = read_i64_le(&payload[4..12]);
    let mut anchor_bytes = [0u8; 32];
    anchor_bytes.copy_from_slice(&payload[12..44]);
    let anchor =
        Option::<Anchor>::from(Anchor::from_bytes(anchor_bytes)).ok_or(ParseFailure::Anchor)?;

    let mut cursor = HEADER_LEN;
    let needed = n
        .checked_mul(ACTION_LEN + SPEND_AUTH_SIG_LEN)
        .and_then(|v| v.checked_add(BINDING_SIG_LEN + 4))
        .ok_or(ParseFailure::Malformed)?;
    if payload.len().saturating_sub(cursor) < needed {
        return Err(ParseFailure::Malformed);
    }

    let mut actions_in = Vec::with_capacity(n);
    for _ in 0..n {
        let chunk = &payload[cursor..cursor + ACTION_LEN];
        let nf = {
            let mut b = [0u8; 32];
            b.copy_from_slice(&chunk[0..32]);
            Option::<Nullifier>::from(Nullifier::from_bytes(&b)).ok_or(ParseFailure::Malformed)?
        };
        let rk = {
            let mut b = [0u8; 32];
            b.copy_from_slice(&chunk[32..64]);
            redpallas::VerificationKey::<redpallas::SpendAuth>::try_from(b)
                .map_err(|_| ParseFailure::Malformed)?
        };
        let cmx = {
            let mut b = [0u8; 32];
            b.copy_from_slice(&chunk[64..96]);
            Option::<ExtractedNoteCommitment>::from(ExtractedNoteCommitment::from_bytes(&b))
                .ok_or(ParseFailure::Malformed)?
        };
        let epk_bytes = {
            let mut b = [0u8; 32];
            b.copy_from_slice(&chunk[96..128]);
            b
        };
        let cv_net = {
            let mut b = [0u8; 32];
            b.copy_from_slice(&chunk[128..160]);
            Option::<ValueCommitment>::from(ValueCommitment::from_bytes(&b))
                .ok_or(ParseFailure::Malformed)?
        };
        let enc_ciphertext = NoteBytesData::<580>({
            let mut b = [0u8; 580];
            b.copy_from_slice(&chunk[160..160 + 580]);
            b
        });
        let out_ciphertext = {
            let mut b = [0u8; 80];
            b.copy_from_slice(&chunk[160 + 580..160 + 580 + 80]);
            b
        };
        let encrypted_note = TransmittedNoteCiphertext {
            epk_bytes,
            enc_ciphertext,
            out_ciphertext,
        };
        actions_in.push((nf, rk, cmx, encrypted_note, cv_net));
        cursor += ACTION_LEN;
    }

    let mut auth_sigs = Vec::with_capacity(n);
    for _ in 0..n {
        let mut b = [0u8; 64];
        b.copy_from_slice(&payload[cursor..cursor + 64]);
        auth_sigs.push(redpallas::Signature::<redpallas::SpendAuth>::from(b));
        cursor += 64;
    }
    let binding_sig = {
        let mut b = [0u8; 64];
        b.copy_from_slice(&payload[cursor..cursor + 64]);
        redpallas::Signature::<redpallas::Binding>::from(b)
    };
    cursor += 64;
    let proof_len = {
        let mut b = [0u8; 4];
        b.copy_from_slice(&payload[cursor..cursor + 4]);
        u32::from_le_bytes(b) as usize
    };
    cursor += 4;
    if payload.len().saturating_sub(cursor) != proof_len {
        return Err(ParseFailure::Malformed);
    }
    let proof = Proof::new(payload[cursor..].to_vec());

    let mut actions = Vec::with_capacity(n);
    for (i, (nf, rk, cmx, encrypted_note, cv_net)) in actions_in.into_iter().enumerate() {
        let action = Action::from_parts(nf, rk, cmx, encrypted_note, cv_net, auth_sigs[i].clone())
            .map_err(|_| ParseFailure::Malformed)?;
        actions.push(action);
    }
    let nonempty = nonempty::NonEmpty::from_vec(actions).ok_or(ParseFailure::Malformed)?;
    let auth = Authorized::from_parts(proof, binding_sig);
    Bundle::try_from_parts(nonempty, flags, value_balance, anchor, auth, version).map_err(|e| {
        match e {
            BundleError::UnrepresentableFlags => ParseFailure::Flags,
            _ => ParseFailure::Malformed,
        }
    })
}

fn sighash_commitment(bundle: &Bundle<Authorized, i64>) -> Result<[u8; 32], String> {
    bundle
        .commitment(TxVersion::V5)
        .map(|c| c.into())
        .map_err(|e| format!("commitment error: {e:?}"))
}

fn verify_with_sighash(bundle: &Bundle<Authorized, i64>, vk: &VerifyingKey, sighash: [u8; 32]) -> i32 {
    if bundle.verify_proof(vk).is_err() {
        return -3;
    }
    for action in bundle.actions().iter() {
        if action.rk().verify(&sighash, action.authorization()).is_err() {
            return -4;
        }
    }
    if bundle
        .binding_validating_key()
        .verify(&sighash, bundle.authorization().binding_signature())
        .is_err()
    {
        return -5;
    }
    0
}

fn verify_full(
    bundle: &Bundle<Authorized, i64>,
    vk: &VerifyingKey,
    sighash: [u8; 32],
) -> Result<(), String> {
    match verify_with_sighash(bundle, vk, sighash) {
        0 => Ok(()),
        -3 => Err("proof verification failed".to_string()),
        -4 => Err("spend authorization signature invalid".to_string()),
        -5 => Err("binding signature invalid".to_string()),
        code => Err(format!("verification failed with code {code}")),
    }
}

#[no_mangle]
pub extern "system" fn Java_org_qortal_shieldedjni_OrchardJniBench_nativeParseAndVerify(
    env: JNIEnv,
    _class: JClass,
    payload: jbyteArray,
) -> jboolean {
    let bytes = match env.convert_byte_array(unsafe { JByteArray::from_raw(payload) }) {
        Ok(b) => b,
        Err(_) => return JNI_FALSE,
    };
    let bundle = match parse_bundle(&bytes) {
        Ok(b) => b,
        Err(_) => return JNI_FALSE,
    };
    let sighash = match sighash_commitment(&bundle) {
        Ok(s) => s,
        Err(_) => return JNI_FALSE,
    };
    match verify_full(&bundle, verifying_key(), sighash) {
        Ok(()) => JNI_TRUE,
        Err(_) => JNI_FALSE,
    }
}

#[no_mangle]
pub extern "system" fn Java_org_qortal_shieldedjni_OrchardJniBench_nativeParseOnly(
    env: JNIEnv,
    _class: JClass,
    payload: jbyteArray,
) -> jint {
    let bytes = match env.convert_byte_array(unsafe { JByteArray::from_raw(payload) }) {
        Ok(b) => b,
        Err(_) => return -1,
    };
    match parse_bundle(&bytes) {
        Ok(b) => b.actions().len() as jint,
        Err(_) => -1,
    }
}

/// Returns nanoseconds per proof-only verification (or a negative error code).
#[no_mangle]
pub extern "system" fn Java_org_qortal_shieldedjni_OrchardJniBench_nativeProofVerifyOnly(
    env: JNIEnv,
    _class: JClass,
    payload: jbyteArray,
    reps: jint,
) -> jlong {
    let bytes = match env.convert_byte_array(unsafe { JByteArray::from_raw(payload) }) {
        Ok(b) => b,
        Err(_) => return -1,
    };
    let bundle = match parse_bundle(&bytes) {
        Ok(b) => b,
        Err(_) => return -2,
    };
    let vk = verifying_key();
    // Warm the verifying key once outside the timed loop.
    if bundle.verify_proof(vk).is_err() {
        return -3;
    }
    let start = std::time::Instant::now();
    for _ in 0..reps.max(1) {
        if bundle.verify_proof(vk).is_err() {
            return -3;
        }
    }
    start.elapsed().as_nanos() as jlong
}

/// Serialize the payload header and per-action effecting data (the bytes covered by the QSVP
/// sighash) from any bundle state that exposes effecting data.
fn serialize_effecting<T: Authorization<Anchor = Anchor>>(bundle: &Bundle<T, i64>) -> Vec<u8> {
    let n = bundle.actions().len();
    let mut out = Vec::with_capacity(HEADER_LEN + n * ACTION_LEN);
    out.push(PAYLOAD_VERSION);
    out.push(BUNDLE_VERSION_ORCHARD_V2);
    out.push(n as u8);
    out.push(bundle.flag_byte());
    out.extend_from_slice(&bundle.value_balance().to_le_bytes());
    out.extend_from_slice(&bundle.anchor().to_bytes());
    for action in bundle.actions().iter() {
        out.extend_from_slice(&action.nullifier().to_bytes());
        let rk: [u8; 32] = action.rk().into();
        out.extend_from_slice(&rk);
        out.extend_from_slice(&action.cmx().to_bytes());
        let enc = action.encrypted_note();
        out.extend_from_slice(&enc.epk_bytes);
        out.extend_from_slice(&action.cv_net().to_bytes());
        out.extend_from_slice(enc.enc_ciphertext.as_ref());
        out.extend_from_slice(&enc.out_ciphertext);
    }
    out
}

/// Serialize a fully authorized bundle in the QSVP payload envelope v1.
fn serialize_authorized_bundle(bundle: &Bundle<Authorized, i64>) -> Vec<u8> {
    let mut out = serialize_effecting(bundle);
    for action in bundle.actions().iter() {
        let sig: [u8; 64] = action.authorization().into();
        out.extend_from_slice(&sig);
    }
    let binding: [u8; 64] = bundle.authorization().binding_signature().into();
    out.extend_from_slice(&binding);
    let proof_bytes: &[u8] = bundle.authorization().proof().as_ref();
    out.extend_from_slice(&(proof_bytes.len() as u32).to_le_bytes());
    out.extend_from_slice(proof_bytes);
    out
}

/// Build a valid 2-action shielding test bundle and serialize it in the payload envelope.
/// Exposed only for the Phase 1 Java benchmark harness; not part of the node API.
#[no_mangle]
pub extern "system" fn Java_org_qortal_shieldedjni_OrchardJniBench_nativeMakeTestBundle<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
) -> jbyteArray {
    use orchard::builder::{Builder, BundleType};
    use orchard::keys::{FullViewingKey, Scope, SpendingKey};
    use rand::rngs::StdRng;
    use rand::SeedableRng;

    let sk = match SpendingKey::from_bytes([7u8; 32]).into_option() {
        Some(sk) => sk,
        None => return std::ptr::null_mut(),
    };
    let fvk = FullViewingKey::from(&sk);
    let recipient = fvk.address_at(0u32, Scope::External);
    let mut rng = StdRng::seed_from_u64(0x51_4f52_54);

    let anchor: Anchor = MerkleHashOrchard::empty_root(32.into()).into();
    let mut builder = match Builder::new(
        BundleType::DEFAULT,
        bundle_version(),
        Flags::SPENDS_DISABLED,
        anchor,
    ) {
        Ok(b) => b,
        Err(_) => return std::ptr::null_mut(),
    };
    if builder
        .add_output(None, recipient, NoteValue::from_raw(1234), [0u8; 512])
        .is_err()
    {
        return std::ptr::null_mut();
    }
    let (unauth, _) = match builder.build::<i64>(&mut rng) {
        Ok(Some(v)) => v,
        _ => return std::ptr::null_mut(),
    };
    let sighash: [u8; 32] = match unauth.commitment(TxVersion::V5) {
        Ok(c) => c.into(),
        Err(_) => return std::ptr::null_mut(),
    };
    let pk = ProvingKey::build(OrchardCircuitVersion::FixedPostNu6_2);
    let proven = match unauth.create_proof(&pk, &mut rng) {
        Ok(p) => p,
        Err(_) => return std::ptr::null_mut(),
    };
    let bundle = match proven.apply_signatures(&mut rng, sighash, &[]) {
        Ok(b) => b,
        Err(_) => return std::ptr::null_mut(),
    };

    let out = serialize_authorized_bundle(&bundle);
    match env.byte_array_from_slice(&out) {
        Ok(arr) => arr.into_raw(),
        Err(_) => std::ptr::null_mut(),
    }
}

#[no_mangle]
pub extern "system" fn Java_org_qortal_shieldedjni_OrchardJniBench_nativeVersion<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
) -> jstring {
    env.new_string(VERSION_STRING)
        .map(|v| v.into_raw())
        .unwrap_or(std::ptr::null_mut())
}

/// Return the V5 commitment/sighash the Phase 1 test bundle was signed under.
#[no_mangle]
pub extern "system" fn Java_org_qortal_shieldedjni_OrchardJniBench_nativeBundleCommitment(
    env: JNIEnv,
    _class: JClass,
    payload: jbyteArray,
) -> jbyteArray {
    let bytes = match env.convert_byte_array(unsafe { JByteArray::from_raw(payload) }) {
        Ok(b) => b,
        Err(_) => return std::ptr::null_mut(),
    };
    let bundle = match parse_bundle(&bytes) {
        Ok(b) => b,
        Err(_) => return std::ptr::null_mut(),
    };
    let sighash = match sighash_commitment(&bundle) {
        Ok(s) => s,
        Err(_) => return std::ptr::null_mut(),
    };
    match env.byte_array_from_slice(&sighash) {
        Ok(arr) => arr.into_raw(),
        Err(_) => std::ptr::null_mut(),
    }
}

// Minimal node-facing entry points for org.qortal.shielded.ShieldedNative. These are the
// Phase 1 in-Core boundary and do not yet participate in consensus validation.

#[no_mangle]
pub extern "system" fn Java_org_qortal_shielded_ShieldedNative_nativeVersion<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
) -> jstring {
    env.new_string(VERSION_STRING)
        .map(|v| v.into_raw())
        .unwrap_or(std::ptr::null_mut())
}

#[no_mangle]
pub extern "system" fn Java_org_qortal_shielded_ShieldedNative_nativeParseOnly(
    env: JNIEnv,
    _class: JClass,
    payload: jbyteArray,
) -> jint {
    let bytes = match env.convert_byte_array(unsafe { JByteArray::from_raw(payload) }) {
        Ok(b) => b,
        Err(_) => return -1,
    };
    match parse_bundle(&bytes) {
        Ok(b) => b.actions().len() as jint,
        Err(_) => -1,
    }
}

#[no_mangle]
pub extern "system" fn Java_org_qortal_shielded_ShieldedNative_nativeVerify(
    env: JNIEnv,
    _class: JClass,
    payload: jbyteArray,
    sighash: jbyteArray,
) -> jint {
    let bytes = match env.convert_byte_array(unsafe { JByteArray::from_raw(payload) }) {
        Ok(b) => b,
        Err(_) => return -1,
    };
    let sighash_bytes = match env.convert_byte_array(unsafe { JByteArray::from_raw(sighash) }) {
        Ok(b) => b,
        Err(_) => return -1,
    };
    if sighash_bytes.len() != 32 {
        return -1;
    }
    let bundle = match parse_bundle(&bytes) {
        Ok(b) => b,
        Err(_) => return -2,
    };
    let mut sighash_array = [0u8; 32];
    sighash_array.copy_from_slice(&sighash_bytes);
    verify_with_sighash(&bundle, verifying_key(), sighash_array)
}

#[no_mangle]
pub extern "system" fn Java_org_qortal_shielded_ShieldedNative_nativeVerifyProofOnly(
    env: JNIEnv,
    _class: JClass,
    payload: jbyteArray,
) -> jint {
    let bytes = match env.convert_byte_array(unsafe { JByteArray::from_raw(payload) }) {
        Ok(b) => b,
        Err(_) => return -1,
    };
    let bundle = match parse_bundle(&bytes) {
        Ok(b) => b,
        Err(_) => return -2,
    };
    if bundle.verify_proof(verifying_key()).is_ok() {
        0
    } else {
        -3
    }
}

// ---------------------------------------------------------------------------
// Phase 2: structured verification results, batch verification, commitment-tree
// operations, and the test-only wallet.
// ---------------------------------------------------------------------------

/// Pure-Rust SHA-256 (FIPS 180-4). Used for the QSVP sighash domain separation in the
/// test wallet; the node's consensus sighash is computed in Java by
/// `org.qortal.shielded.QsvpSighash` and passed in as 32 bytes.
fn sha256(data: &[u8]) -> [u8; 32] {
    const K: [u32; 64] = [
        0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4,
        0xab1c5ed5, 0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe,
        0x9bdc06a7, 0xc19bf174, 0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f,
        0x4a7484aa, 0x5cb0a9dc, 0x76f988da, 0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7,
        0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967, 0x27b70a85, 0x2e1b2138, 0x4d2c6dfc,
        0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85, 0xa2bfe8a1, 0xa81a664b,
        0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070, 0x19a4c116,
        0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
        0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7,
        0xc67178f2,
    ];
    let mut h: [u32; 8] = [
        0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab,
        0x5be0cd19,
    ];

    let bit_len = (data.len() as u64).wrapping_mul(8);
    let mut padded = Vec::with_capacity(data.len() + 72);
    padded.extend_from_slice(data);
    padded.push(0x80);
    while padded.len() % 64 != 56 {
        padded.push(0);
    }
    padded.extend_from_slice(&bit_len.to_be_bytes());

    for chunk in padded.chunks_exact(64) {
        let mut w = [0u32; 64];
        for (i, word) in chunk.chunks_exact(4).enumerate() {
            w[i] = u32::from_be_bytes([word[0], word[1], word[2], word[3]]);
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16]
                .wrapping_add(s0)
                .wrapping_add(w[i - 7])
                .wrapping_add(s1);
        }
        let (mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut hh) =
            (h[0], h[1], h[2], h[3], h[4], h[5], h[6], h[7]);
        for i in 0..64 {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ ((!e) & g);
            let temp1 = hh
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(K[i])
                .wrapping_add(w[i]);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let temp2 = s0.wrapping_add(maj);
            hh = g;
            g = f;
            f = e;
            e = d.wrapping_add(temp1);
            d = c;
            c = b;
            b = a;
            a = temp1.wrapping_add(temp2);
        }
        h[0] = h[0].wrapping_add(a);
        h[1] = h[1].wrapping_add(b);
        h[2] = h[2].wrapping_add(c);
        h[3] = h[3].wrapping_add(d);
        h[4] = h[4].wrapping_add(e);
        h[5] = h[5].wrapping_add(f);
        h[6] = h[6].wrapping_add(g);
        h[7] = h[7].wrapping_add(hh);
    }

    let mut out = [0u8; 32];
    for (i, word) in h.iter().enumerate() {
        out[i * 4..i * 4 + 4].copy_from_slice(&word.to_be_bytes());
    }
    out
}

fn verify_result_code(bundle: &Bundle<Authorized, i64>, sighash: [u8; 32]) -> jint {
    match verify_with_sighash(bundle, verifying_key(), sighash) {
        0 => VR_OK,
        -3 => VR_PROOF_INVALID,
        -4 => VR_SPEND_AUTH_INVALID,
        -5 => VR_BINDING_INVALID,
        _ => VR_MALFORMED,
    }
}

#[no_mangle]
pub extern "system" fn Java_org_qortal_shielded_ShieldedNative_nativeVerifyResult(
    env: JNIEnv,
    _class: JClass,
    payload: jbyteArray,
    sighash: jbyteArray,
) -> jint {
    let bytes = match env.convert_byte_array(unsafe { JByteArray::from_raw(payload) }) {
        Ok(b) => b,
        Err(_) => return -1,
    };
    let sighash_bytes = match env.convert_byte_array(unsafe { JByteArray::from_raw(sighash) }) {
        Ok(b) => b,
        Err(_) => return -1,
    };
    if sighash_bytes.len() != 32 {
        return -1;
    }
    let bundle = match parse_bundle(&bytes) {
        Ok(b) => b,
        Err(failure) => return failure.code(),
    };
    let mut sighash_array = [0u8; 32];
    sighash_array.copy_from_slice(&sighash_bytes);
    verify_result_code(&bundle, sighash_array)
}

fn read_object_array_element_bytes(
    env: &mut JNIEnv,
    array: &JObjectArray,
    index: jint,
) -> Option<Vec<u8>> {
    let element = env.get_object_array_element(array, index).ok()?;
    let byte_array = JByteArray::from(element);
    let result = env.convert_byte_array(&byte_array).ok();
    let _ = env.delete_local_ref(byte_array);
    result
}

/// Batch verification. Returns the index of the first failing payload, -1 if all payloads
/// verify, or -2 for an argument/conversion error.
#[no_mangle]
pub extern "system" fn Java_org_qortal_shielded_ShieldedNative_nativeVerifyBatch<'local>(
    mut env: JNIEnv<'local>,
    _class: JClass<'local>,
    payloads: jobjectArray,
    sighashes: jobjectArray,
) -> jint {
    if payloads.is_null() || sighashes.is_null() {
        return -2;
    }
    let payload_array = unsafe { JObjectArray::from_raw(payloads) };
    let sighash_array = unsafe { JObjectArray::from_raw(sighashes) };
    let count = match env.get_array_length(&payload_array) {
        Ok(len) => len,
        Err(_) => return -2,
    };
    let sighash_count = match env.get_array_length(&sighash_array) {
        Ok(len) => len,
        Err(_) => return -2,
    };
    if count != sighash_count {
        return -2;
    }

    for i in 0..count {
        let payload_bytes = match read_object_array_element_bytes(&mut env, &payload_array, i) {
            Some(b) => b,
            None => return -2,
        };
        let sighash_bytes = match read_object_array_element_bytes(&mut env, &sighash_array, i) {
            Some(b) => b,
            None => return -2,
        };
        if sighash_bytes.len() != 32 {
            return -2;
        }
        let bundle = match parse_bundle(&payload_bytes) {
            Ok(b) => b,
            Err(_) => return i,
        };
        let mut sighash = [0u8; 32];
        sighash.copy_from_slice(&sighash_bytes);
        if verify_result_code(&bundle, sighash) != VR_OK {
            return i;
        }
    }
    -1
}

// Frontier serialization (owned by Qortal, little-endian):
//   u8 version (=1)
//   u8 present (0 = empty frontier, 1 = present)
//   if present:
//     u64 position LE
//     32-byte leaf
//     u8 ommer_count
//     ommer_count * 32-byte ommer
fn serialize_frontier(frontier: &Frontier<MerkleHashOrchard, 32>) -> Vec<u8> {
    let mut out = Vec::new();
    out.push(1u8);
    match frontier.value() {
        None => out.push(0u8),
        Some(non_empty) => {
            out.push(1u8);
            out.extend_from_slice(&u64::from(non_empty.position()).to_le_bytes());
            out.extend_from_slice(&non_empty.leaf().to_bytes());
            let ommers = non_empty.ommers();
            out.push(ommers.len() as u8);
            for ommer in ommers {
                out.extend_from_slice(&ommer.to_bytes());
            }
        }
    }
    out
}

fn deserialize_frontier(bytes: &[u8]) -> Option<Frontier<MerkleHashOrchard, 32>> {
    if bytes.len() < 2 || bytes[0] != 1 {
        return None;
    }
    match bytes[1] {
        0 => {
            if bytes.len() == 2 {
                Some(Frontier::empty())
            } else {
                None
            }
        }
        1 => {
            if bytes.len() < 2 + 8 + 32 + 1 {
                return None;
            }
            let position = u64::from_le_bytes(bytes[2..10].try_into().ok()?);
            let leaf = MerkleHashOrchard::from_bytes(bytes[10..42].try_into().ok()?).into_option()?;
            let ommer_count = bytes[42] as usize;
            if bytes.len() != 43 + ommer_count * 32 {
                return None;
            }
            let mut ommers = Vec::with_capacity(ommer_count);
            for i in 0..ommer_count {
                let start = 43 + i * 32;
                let ommer =
                    MerkleHashOrchard::from_bytes(bytes[start..start + 32].try_into().ok()?)
                        .into_option()?;
                ommers.push(ommer);
            }
            Frontier::from_parts(Position::from(position), leaf, ommers).ok()
        }
        _ => None,
    }
}

#[no_mangle]
pub extern "system" fn Java_org_qortal_shielded_ShieldedNative_nativeTreeEmptyFrontier<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
) -> jbyteArray {
    match env.byte_array_from_slice(&serialize_frontier(&Frontier::empty())) {
        Ok(arr) => arr.into_raw(),
        Err(_) => std::ptr::null_mut(),
    }
}

#[no_mangle]
pub extern "system" fn Java_org_qortal_shielded_ShieldedNative_nativeTreeDefaultRoot<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
) -> jbyteArray {
    let root = MerkleHashOrchard::empty_root(Level::from(32)).to_bytes();
    match env.byte_array_from_slice(&root) {
        Ok(arr) => arr.into_raw(),
        Err(_) => std::ptr::null_mut(),
    }
}

#[no_mangle]
pub extern "system" fn Java_org_qortal_shielded_ShieldedNative_nativeTreeAppend<'local>(
    mut env: JNIEnv<'local>,
    _class: JClass<'local>,
    frontier_bytes: jbyteArray,
    cmx_array: jobjectArray,
) -> jbyteArray {
    let bytes = match env.convert_byte_array(unsafe { JByteArray::from_raw(frontier_bytes) }) {
        Ok(b) => b,
        Err(_) => return std::ptr::null_mut(),
    };
    let mut frontier = match deserialize_frontier(&bytes) {
        Some(f) => f,
        None => return std::ptr::null_mut(),
    };
    if cmx_array.is_null() {
        return std::ptr::null_mut();
    }
    let cmx_objects = unsafe { JObjectArray::from_raw(cmx_array) };
    let count = match env.get_array_length(&cmx_objects) {
        Ok(len) => len,
        Err(_) => return std::ptr::null_mut(),
    };

    let mut leaves = Vec::with_capacity(count as usize);
    for i in 0..count {
        let element = match read_object_array_element_bytes(&mut env, &cmx_objects, i) {
            Some(b) => b,
            None => return std::ptr::null_mut(),
        };
        if element.len() != 32 {
            return std::ptr::null_mut();
        }
        let mut array = [0u8; 32];
        array.copy_from_slice(&element);
        let cmx = match Option::<ExtractedNoteCommitment>::from(ExtractedNoteCommitment::from_bytes(&array)) {
            Some(cmx) => cmx,
            None => return std::ptr::null_mut(),
        };
        leaves.push(MerkleHashOrchard::from_cmx(&cmx));
    }

    if !frontier.append_batch(&leaves) {
        return std::ptr::null_mut();
    }
    let serialized = serialize_frontier(&frontier);
    match env.byte_array_from_slice(&serialized) {
        Ok(arr) => arr.into_raw(),
        Err(_) => std::ptr::null_mut(),
    }
}

#[no_mangle]
pub extern "system" fn Java_org_qortal_shielded_ShieldedNative_nativeTreeRoot<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    frontier_bytes: jbyteArray,
) -> jbyteArray {
    let bytes = match env.convert_byte_array(unsafe { JByteArray::from_raw(frontier_bytes) }) {
        Ok(b) => b,
        Err(_) => return std::ptr::null_mut(),
    };
    let frontier = match deserialize_frontier(&bytes) {
        Some(f) => f,
        None => return std::ptr::null_mut(),
    };
    let root = frontier.root().to_bytes();
    match env.byte_array_from_slice(&root) {
        Ok(arr) => arr.into_raw(),
        Err(_) => std::ptr::null_mut(),
    }
}

#[no_mangle]
pub extern "system" fn Java_org_qortal_shielded_ShieldedNative_nativeTreeSize(
    env: JNIEnv,
    _class: JClass,
    frontier_bytes: jbyteArray,
) -> jlong {
    let bytes = match env.convert_byte_array(unsafe { JByteArray::from_raw(frontier_bytes) }) {
        Ok(b) => b,
        Err(_) => return -1,
    };
    match deserialize_frontier(&bytes) {
        Some(f) => f.tree_size() as jlong,
        None => -1,
    }
}

// ---------------------------------------------------------------------------
// Test-only wallet state. Never called by node consensus code.
// ---------------------------------------------------------------------------

struct TestWallet {
    sk_bytes: [u8; 32],
    notes: Vec<(Note, u64)>,
}

struct TestState {
    leaves: Vec<MerkleHashOrchard>,
    frontier: Frontier<MerkleHashOrchard, 32>,
    wallets: BTreeMap<i32, TestWallet>,
    rng_counter: u64,
}

impl TestState {
    fn new() -> Self {
        Self {
            leaves: Vec::new(),
            frontier: Frontier::empty(),
            wallets: BTreeMap::new(),
            rng_counter: 0,
        }
    }

    fn ensure_wallet(&mut self, wallet_id: i32) -> &mut TestWallet {
        self.wallets.entry(wallet_id).or_insert_with(|| TestWallet {
            sk_bytes: deterministic_spending_key_bytes(wallet_id),
            notes: Vec::new(),
        })
    }

    fn next_seed(&mut self) -> u64 {
        self.rng_counter = self.rng_counter.wrapping_add(1);
        0x5150_5254_0000_0000u64 ^ (self.rng_counter.wrapping_mul(0x9E37_79B9_7F4A_7C15))
    }

    fn record_bundle_outputs(&mut self, bundle: &Bundle<Authorized, i64>) -> Result<(), ()> {
        let start = self.leaves.len() as u64;
        for action in bundle.actions().iter() {
            let hash = MerkleHashOrchard::from_cmx(action.cmx());
            if !self.frontier.append(hash) {
                return Err(());
            }
            self.leaves.push(hash);
        }
        for (action_index, action) in bundle.actions().iter().enumerate() {
            let domain = OrchardDomain::for_action(action);
            let position = start + action_index as u64;
            for wallet in self.wallets.values_mut() {
                let sk = match SpendingKey::from_bytes(wallet.sk_bytes).into_option() {
                    Some(sk) => sk,
                    None => continue,
                };
                let fvk = FullViewingKey::from(&sk);
                let ivk = fvk.to_ivk(Scope::External).prepare();
                if let Some((note, _recipient, _memo)) =
                    zcash_note_encryption::try_note_decryption(&domain, &ivk, action)
                {
                    wallet.notes.push((note, position));
                }
            }
        }
        Ok(())
    }
}

static TEST_STATE: OnceLock<Mutex<TestState>> = OnceLock::new();
static PROVING_KEY: OnceLock<ProvingKey> = OnceLock::new();

fn test_state() -> &'static Mutex<TestState> {
    TEST_STATE.get_or_init(|| Mutex::new(TestState::new()))
}

fn proving_key() -> &'static ProvingKey {
    PROVING_KEY.get_or_init(|| ProvingKey::build(OrchardCircuitVersion::FixedPostNu6_2))
}

fn deterministic_spending_key_bytes(wallet_id: i32) -> [u8; 32] {
    let mut counter = 0u64;
    loop {
        let mut seed = Vec::with_capacity(28);
        seed.extend_from_slice(b"QortalTestWallet");
        seed.extend_from_slice(&wallet_id.to_le_bytes());
        seed.extend_from_slice(&counter.to_le_bytes());
        let candidate = sha256(&seed);
        if SpendingKey::from_bytes(candidate).into_option().is_some() {
            return candidate;
        }
        counter = counter.wrapping_add(1);
    }
}

fn qsvp_sighash(outer_prefix: &[u8], effecting_prefix: &[u8]) -> [u8; 32] {
    let mut buf = Vec::with_capacity(13 + outer_prefix.len() + effecting_prefix.len());
    buf.extend_from_slice(b"QortalQSVP-v1");
    buf.extend_from_slice(outer_prefix);
    buf.extend_from_slice(effecting_prefix);
    sha256(&buf)
}

fn subtree_hash(leaves: &[MerkleHashOrchard], start: u64, height: u8) -> MerkleHashOrchard {
    if start >= leaves.len() as u64 {
        return MerkleHashOrchard::empty_root(Level::from(height));
    }
    if height == 0 {
        return leaves[start as usize];
    }
    let left = subtree_hash(leaves, start, height - 1);
    let right = subtree_hash(leaves, start + (1u64 << (height - 1)), height - 1);
    MerkleHashOrchard::combine(Level::from(height - 1), &left, &right)
}

fn merkle_path(leaves: &[MerkleHashOrchard], position: u64) -> Option<MerklePath> {
    if position >= leaves.len() as u64 {
        return None;
    }
    let mut auth_path = [MerkleHashOrchard::empty_leaf(); 32];
    for level in 0..32u8 {
        let sibling_subtree = ((position >> level) ^ 1) as u64;
        let start = sibling_subtree << level;
        auth_path[level as usize] = subtree_hash(leaves, start, level);
    }
    Some(MerklePath::from_parts(position as u32, auth_path))
}

#[no_mangle]
pub extern "system" fn Java_org_qortal_shielded_ShieldedNative_nativeTestReset<'local>(
    _env: JNIEnv<'local>,
    _class: JClass<'local>,
) {
    let mut guard = match test_state().lock() {
        Ok(g) => g,
        Err(poisoned) => poisoned.into_inner(),
    };
    *guard = TestState::new();
}

/// Test-only: build a SHIELD (`SPENDS_DISABLED`) bundle paying `value` to the test wallet
/// and return the serialized payload. `outer_prefix` is the Qortal outer signing bytes
/// (including the payload-length prefix).
#[no_mangle]
pub extern "system" fn Java_org_qortal_shielded_ShieldedNative_nativeTestShield<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    wallet_id: jint,
    value: jlong,
    outer_prefix: jbyteArray,
) -> jbyteArray {
    if value <= 0 {
        return std::ptr::null_mut();
    }
    let outer = match env.convert_byte_array(unsafe { JByteArray::from_raw(outer_prefix) }) {
        Ok(b) => b,
        Err(_) => return std::ptr::null_mut(),
    };
    let mut guard = match test_state().lock() {
        Ok(g) => g,
        Err(poisoned) => poisoned.into_inner(),
    };
    let state = &mut *guard;
    let sk_bytes = state.ensure_wallet(wallet_id).sk_bytes;
    let sk = match SpendingKey::from_bytes(sk_bytes).into_option() {
        Some(sk) => sk,
        None => return std::ptr::null_mut(),
    };
    let fvk = FullViewingKey::from(&sk);
    let address = fvk.address_at(0u32, Scope::External);
    let anchor = Anchor::from(state.frontier.root());
    let mut rng = StdRng::seed_from_u64(state.next_seed());

    let mut builder = match Builder::new(
        BundleType::DEFAULT,
        bundle_version(),
        Flags::SPENDS_DISABLED,
        anchor,
    ) {
        Ok(b) => b,
        Err(_) => return std::ptr::null_mut(),
    };
    if builder
        .add_output(
            None,
            address,
            NoteValue::from_raw(value as u64),
            [0u8; 512],
        )
        .is_err()
    {
        return std::ptr::null_mut();
    }
    let (unauth, _) = match builder.build::<i64>(&mut rng) {
        Ok(Some(v)) => v,
        _ => return std::ptr::null_mut(),
    };
    let effecting = serialize_effecting(&unauth);
    let sighash = qsvp_sighash(&outer, &effecting);
    let proven = match unauth.create_proof(proving_key(), &mut rng) {
        Ok(p) => p,
        Err(_) => return std::ptr::null_mut(),
    };
    let bundle = match proven.apply_signatures(&mut rng, sighash, &[]) {
        Ok(b) => b,
        Err(_) => return std::ptr::null_mut(),
    };
    if state.record_bundle_outputs(&bundle).is_err() {
        return std::ptr::null_mut();
    }
    let out = serialize_authorized_bundle(&bundle);
    match env.byte_array_from_slice(&out) {
        Ok(arr) => arr.into_raw(),
        Err(_) => std::ptr::null_mut(),
    }
}

/// Test-only: build a spend bundle (SHIELDED_PAYMENT when `unshield_value == 0`, UNSHIELD
/// when `unshield_value > 0`) spending the wallet's stored note at `note_index`.
#[no_mangle]
pub extern "system" fn Java_org_qortal_shielded_ShieldedNative_nativeTestSpend<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    wallet_id: jint,
    note_index: jint,
    output_value: jlong,
    recipient_wallet_id: jint,
    unshield_value: jlong,
    outer_prefix: jbyteArray,
) -> jbyteArray {
    if output_value < 0 || unshield_value < 0 {
        return std::ptr::null_mut();
    }
    let outer = match env.convert_byte_array(unsafe { JByteArray::from_raw(outer_prefix) }) {
        Ok(b) => b,
        Err(_) => return std::ptr::null_mut(),
    };
    let mut guard = match test_state().lock() {
        Ok(g) => g,
        Err(poisoned) => poisoned.into_inner(),
    };
    let state = &mut *guard;
    let (note, note_position) = match state
        .wallets
        .get(&wallet_id)
        .and_then(|wallet| wallet.notes.get(note_index as usize))
    {
        Some((note, position)) => (*note, *position),
        None => return std::ptr::null_mut(),
    };
    let sk_bytes = state.ensure_wallet(wallet_id).sk_bytes;
    let sk = match SpendingKey::from_bytes(sk_bytes).into_option() {
        Some(sk) => sk,
        None => return std::ptr::null_mut(),
    };
    let fvk = FullViewingKey::from(&sk);
    let own_address = fvk.address_at(0u32, Scope::External);

    let recipient_sk_bytes = state.ensure_wallet(recipient_wallet_id).sk_bytes;
    let recipient_sk = match SpendingKey::from_bytes(recipient_sk_bytes).into_option() {
        Some(sk) => sk,
        None => return std::ptr::null_mut(),
    };
    let recipient_address = FullViewingKey::from(&recipient_sk).address_at(0u32, Scope::External);

    let note_value = note.value().inner();
    if (output_value as u64).saturating_add(unshield_value as u64) > note_value {
        return std::ptr::null_mut();
    }
    let change_value = note_value - output_value as u64 - unshield_value as u64;

    let path = match merkle_path(&state.leaves, note_position) {
        Some(p) => p,
        None => return std::ptr::null_mut(),
    };
    let anchor = Anchor::from(state.frontier.root());
    let mut rng = StdRng::seed_from_u64(state.next_seed());

    let mut builder = match Builder::new(
        BundleType::DEFAULT,
        bundle_version(),
        Flags::ENABLED,
        anchor,
    ) {
        Ok(b) => b,
        Err(_) => return std::ptr::null_mut(),
    };
    if builder.add_spend(fvk.clone(), note, path).is_err() {
        return std::ptr::null_mut();
    }
    if output_value > 0
        && builder
            .add_output(
                None,
                recipient_address,
                NoteValue::from_raw(output_value as u64),
                [0u8; 512],
            )
            .is_err()
    {
        return std::ptr::null_mut();
    }
    if change_value > 0
        && builder
            .add_change_output(
                fvk.clone(),
                None,
                own_address,
                NoteValue::from_raw(change_value),
                [0u8; 512],
            )
            .is_err()
    {
        return std::ptr::null_mut();
    }
    let (unauth, _) = match builder.build::<i64>(&mut rng) {
        Ok(Some(v)) => v,
        _ => return std::ptr::null_mut(),
    };
    let effecting = serialize_effecting(&unauth);
    let sighash = qsvp_sighash(&outer, &effecting);
    let proven = match unauth.create_proof(proving_key(), &mut rng) {
        Ok(p) => p,
        Err(_) => return std::ptr::null_mut(),
    };
    let ask = SpendAuthorizingKey::from(&sk);
    let bundle = match proven.apply_signatures(&mut rng, sighash, &[ask]) {
        Ok(b) => b,
        Err(_) => return std::ptr::null_mut(),
    };
    if state.record_bundle_outputs(&bundle).is_err() {
        return std::ptr::null_mut();
    }
    let out = serialize_authorized_bundle(&bundle);
    match env.byte_array_from_slice(&out) {
        Ok(arr) => arr.into_raw(),
        Err(_) => std::ptr::null_mut(),
    }
}
