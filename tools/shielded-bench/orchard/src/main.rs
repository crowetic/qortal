//! Phase 1 benchmark harness for the Orchard candidate of the Qortal Shielded Value Pool.
//!
//! Measures proving, verification, batch validation, invalid-proof handling, wire sizes,
//! wallet note-scanning throughput, Merkle-tree operations, memory, determinism and
//! sustained load. Produces a JSON report on stdout (and optionally to a file).
//!
//! Usage:
//!   cargo run --release -- [--quick] [--out path] [--circuits fixed|post-nu6-3|all]

use std::collections::hash_map::DefaultHasher;
use std::env;
use std::fs;
use std::hash::{Hash, Hasher};
use std::io::{self, Write};
use std::time::Instant;

use incrementalmerkletree::{Hashable, Marking, Position, Retention};
use nonempty::NonEmpty;
use orchard::builder::{Builder, BundleType, UnauthorizedBundle};
use orchard::bundle::{Authorized, BatchValidator, BundleVersion, Flags, TxVersion};
use orchard::circuit::{OrchardCircuitVersion, ProvingKey, VerifyingKey};
use orchard::keys::{
    FullViewingKey, PreparedIncomingViewingKey, Scope, SpendAuthorizingKey, SpendingKey,
};
use orchard::note::{ExtractedNoteCommitment, Note};
use orchard::note_encryption::{
    OrchardDomain, COMPACT_NOTE_SIZE, ENC_CIPHERTEXT_SIZE, NOTE_PLAINTEXT_SIZE,
};
use orchard::tree::{Anchor, MerkleHashOrchard, MerklePath};
use orchard::value::NoteValue;
use orchard::{Address, Bundle, Proof};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use serde_json::{json, Value};
use shardtree::store::memory::MemoryShardStore;
use shardtree::ShardTree;
use zcash_note_encryption::try_note_decryption;

type CommitTree = ShardTree<MemoryShardStore<MerkleHashOrchard, u32>, 32, 16>;
type OwnedBundle = Bundle<Authorized, i64>;

const ZAT: u64 = 1;

fn main() {
    let args: Vec<String> = env::args().collect();
    let quick = args.iter().any(|a| a == "--quick");
    let out_path = args
        .iter()
        .position(|a| a == "--out")
        .and_then(|i| args.get(i + 1))
        .cloned();
    let circuits_arg = args
        .iter()
        .position(|a| a == "--circuits")
        .and_then(|i| args.get(i + 1))
        .cloned()
        .unwrap_or_else(|| "fixed".to_string());

    let mut report = json!({
        "harness": "qortal-shielded-bench/orchard",
        "orchard_crate_version": "0.17.0",
        "quick": quick,
        "host": host_info(),
    });

    let circuit_versions: Vec<(&str, OrchardCircuitVersion)> = match circuits_arg.as_str() {
        "all" => vec![
            ("fixed_post_nu6_2", OrchardCircuitVersion::FixedPostNu6_2),
            ("post_nu6_3", OrchardCircuitVersion::PostNu6_3),
        ],
        "post-nu6-3" => vec![("post_nu6_3", OrchardCircuitVersion::PostNu6_3)],
        _ => vec![("fixed_post_nu6_2", OrchardCircuitVersion::FixedPostNu6_2)],
    };

    // ---------------------------------------------------------------
    // Key generation
    // ---------------------------------------------------------------
    println!("[1/9] Generating proving/verifying keys...");
    let mut keygen_results = Vec::new();
    let mut fixed_keys: Option<(ProvingKey, VerifyingKey)> = None;
    let mut post_keys: Option<(ProvingKey, VerifyingKey)> = None;

    for (label, cv) in &circuit_versions {
        let mem_before = read_mem();
        let t0 = Instant::now();
        let vk = VerifyingKey::build(*cv);
        let vk_secs = t0.elapsed().as_secs_f64();
        let mem_after_vk = read_mem();

        let t1 = Instant::now();
        let pk = ProvingKey::build(*cv);
        let pk_secs = t1.elapsed().as_secs_f64();
        let mem_after_pk = read_mem();

        let vk_from_pk = pk.verifying_key();

        keygen_results.push(json!({
            "circuit_version": label,
            "verifying_key_build_secs": vk_secs,
            "proving_key_build_secs": pk_secs,
            "rss_before_kb": mem_before.rss_kb,
            "rss_after_vk_kb": mem_after_vk.rss_kb,
            "rss_after_pk_kb": mem_after_pk.rss_kb,
            "peak_rss_kb": mem_after_pk.peak_rss_kb,
            "verifying_key_circuit_debug": format!("{:?}", vk_from_pk.circuit_version()),
        }));
        println!(
            "  {label}: VK {:.2}s, PK {:.2}s, RSS {:.0} MB (peak {:.0} MB)",
            vk_secs,
            pk_secs,
            mem_after_pk.rss_kb as f64 / 1024.0,
            mem_after_pk.peak_rss_kb as f64 / 1024.0
        );

        match *cv {
            OrchardCircuitVersion::FixedPostNu6_2 => fixed_keys = Some((pk, vk)),
            OrchardCircuitVersion::PostNu6_3 => post_keys = Some((pk, vk)),
            OrchardCircuitVersion::InsecurePreNu6_2 => {}
        }
    }
    report["keygen"] = Value::Array(keygen_results);

    let (pk, vk) = fixed_keys
        .as_ref()
        .or(post_keys.as_ref())
        .expect("at least one circuit version selected");

    // ---------------------------------------------------------------
    // Deterministic test wallet and shielding bundle
    // ---------------------------------------------------------------
    println!("[2/9] Building test notes and a shielding bundle...");
    let mut rng = StdRng::seed_from_u64(0x0051_4f52_5441_4c); // "QORTAL"-ish seed
    let sk = SpendingKey::from_bytes([7u8; 32]).unwrap();
    let sk2 = SpendingKey::from_bytes([9u8; 32]).unwrap();
    let fvk = FullViewingKey::from(&sk);
    let fvk2 = FullViewingKey::from(&sk2);
    let external = fvk.address_at(0u32, Scope::External);
    let external2 = fvk2.address_at(0u32, Scope::External);
    let verify_ivk = PreparedIncomingViewingKey::new(&fvk.to_ivk(Scope::External));
    let verify_ivk2 = PreparedIncomingViewingKey::new(&fvk2.to_ivk(Scope::External));

    let bundle_version = BundleVersion::orchard_v2();

    let shielding_start = Instant::now();
    let shielding_bundle = build_shielding_bundle(pk, &mut rng, bundle_version, &external, 5_000 * ZAT);
    let shielding_total_secs = shielding_start.elapsed().as_secs_f64();

    let shielding_note = find_note(&shielding_bundle, &verify_ivk).expect("shielding note decrypts");
    let shielding_cmx: ExtractedNoteCommitment = shielding_note.commitment().into();

    let shielding_bundle2 = build_shielding_bundle(pk, &mut rng, bundle_version, &external2, 3_000 * ZAT);
    let shielding_note2 = find_note(&shielding_bundle2, &verify_ivk2).expect("shielding note 2 decrypts");
    let shielding_cmx2: ExtractedNoteCommitment = shielding_note2.commitment().into();

    let (root2, paths) = two_leaf_tree(&shielding_cmx, &shielding_cmx2);
    let path_a = paths[0].clone();
    let path_b = paths[1].clone();

    let shield_ask = SpendAuthorizingKey::from(&sk);
    let shield_ask2 = SpendAuthorizingKey::from(&sk2);

    report["test_bundle"] = json!({
        "total_build_prove_sign_secs": shielding_total_secs,
        "value_balance": shielding_bundle.value_balance(),
        "actions": shielding_bundle.actions().len(),
        "flags_byte": shielding_bundle.flag_byte(),
    });

    // ---------------------------------------------------------------
    // Proving timings
    // ---------------------------------------------------------------
    println!("[3/9] Measuring proving times...");
    let proving_reps = if quick { 2 } else { 5 };
    let warmup = 1usize;

    let shielding_prove = time_bundle_creation(
        || build_shielding_bundle(pk, &mut rng, bundle_version, &external, 5_000 * ZAT),
        warmup,
        proving_reps,
    );

    let shielded_payment_prove = time_bundle_creation(
        || {
            build_spend_bundle(
                pk,
                &mut rng,
                bundle_version,
                &fvk,
                shielding_note,
                path_a.clone(),
                root2.into(),
                &[(&external, 4_000 * ZAT)],
                &[&shield_ask],
            )
        },
        warmup,
        proving_reps,
    );

    let two_spend_prove = time_bundle_creation(
        || {
            build_two_spend_bundle(
                pk,
                &mut rng,
                bundle_version,
                &fvk,
                shielding_note,
                path_a.clone(),
                &fvk2,
                shielding_note2,
                path_b.clone(),
                root2.into(),
                &[(&external, 2_000 * ZAT), (&external2, 3_000 * ZAT)],
                &[&shield_ask, &shield_ask2],
            )
        },
        warmup,
        proving_reps,
    );

    let unshielding_prove = time_bundle_creation(
        || {
            build_unshielding_bundle(
                pk,
                &mut rng,
                bundle_version,
                &fvk,
                shielding_note,
                path_a.clone(),
                root2.into(),
                &[&shield_ask],
            )
        },
        warmup,
        proving_reps,
    );

    report["proving"] = json!({
        "shielding_1note_2actions": shielding_prove,
        "shielded_payment_1spend_1out_2actions": shielded_payment_prove,
        "shielded_payment_2spend_2out_4actions": two_spend_prove,
        "unshielding_1spend_2actions": unshielding_prove,
    });

    // Fresh bundles for verification benchmarks.
    let mut verify_rng = StdRng::seed_from_u64(0xDEADBEEF);
    let bundle_shield = build_shielding_bundle(pk, &mut verify_rng, bundle_version, &external, 7_000 * ZAT);
    let bundle_payment = build_spend_bundle(
        pk,
        &mut verify_rng,
        bundle_version,
        &fvk,
        shielding_note,
        path_a.clone(),
        root2.into(),
        &[(&external, 4_000 * ZAT)],
        &[&shield_ask],
    );
    let bundle_unshield = build_unshielding_bundle(
        pk,
        &mut verify_rng,
        bundle_version,
        &fvk,
        shielding_note,
        path_a.clone(),
        root2.into(),
        &[&shield_ask],
    );

    // ---------------------------------------------------------------
    // Single verification timings
    // ---------------------------------------------------------------
    println!("[4/9] Measuring verification times...");
    let verify_reps = if quick { 20 } else { 100 };
    let verify_shield_proof = time_loops(verify_reps, || {
        bundle_shield.verify_proof(vk).unwrap();
    });
    let verify_payment_proof = time_loops(verify_reps, || {
        bundle_payment.verify_proof(vk).unwrap();
    });
    let verify_unshield_proof = time_loops(verify_reps, || {
        bundle_unshield.verify_proof(vk).unwrap();
    });
    let verify_payment_full = time_loops(verify_reps, || {
        verify_bundle_full(&bundle_payment, vk).unwrap();
    });

    // Invalid proofs: flip first byte (early failure) and last byte (late failure).
    let mut bad_first_bytes = bundle_payment.authorization().proof().as_ref().to_vec();
    bad_first_bytes[0] ^= 0x01;
    let bad_first = replace_proof(&bundle_payment, bad_first_bytes);
    let mut bad_last_bytes = bundle_payment.authorization().proof().as_ref().to_vec();
    let last = bad_last_bytes.len() - 1;
    bad_last_bytes[last] ^= 0x01;
    let bad_last = replace_proof(&bundle_payment, bad_last_bytes);

    let invalid_first = time_loops(verify_reps.min(20), || {
        assert!(bad_first.verify_proof(vk).is_err());
    });
    let invalid_last = time_loops(verify_reps.min(20), || {
        assert!(bad_last.verify_proof(vk).is_err());
    });

    // Invalid binding signature: verify the real signature against a wrong sighash.
    let valid_sighash = bundle_sighash(&bundle_payment);
    let mut wrong_sighash = valid_sighash;
    wrong_sighash[0] ^= 0xff;
    let invalid_sig = time_loops(verify_reps.min(20), || {
        let bvk = bundle_payment.binding_validating_key();
        assert!(bvk
            .verify(&wrong_sighash, bundle_payment.authorization().binding_signature())
            .is_err());
    });

    report["verification"] = json!({
        "reps": verify_reps,
        "single_proof_verify_shielding_2actions": verify_shield_proof,
        "single_proof_verify_shielded_payment_2actions": verify_payment_proof,
        "single_proof_verify_unshielding_2actions": verify_unshield_proof,
        "full_bundle_verify_proof_plus_redpallas_2actions": verify_payment_full,
        "invalid_proof_flip_first_byte": invalid_first,
        "invalid_proof_flip_last_byte": invalid_last,
        "invalid_binding_signature_wrong_sighash": invalid_sig,
    });

    // ---------------------------------------------------------------
    // Batch validation
    // ---------------------------------------------------------------
    println!("[5/9] Measuring batch validation...");
    let batch_sizes: Vec<usize> = if quick {
        vec![1, 2, 4, 8, 16]
    } else {
        vec![1, 2, 4, 8, 16, 32, 64]
    };
    let batch_reps = if quick { 1 } else { 3 };
    let mut batch_results = Vec::new();
    for &n in &batch_sizes {
        let pool = [&bundle_shield, &bundle_payment, &bundle_unshield];
        let mut times = Vec::new();
        for _ in 0..batch_reps {
            let start = Instant::now();
            let mut validator = BatchValidator::new(vk);
            for i in 0..n {
                let b = pool[i % pool.len()];
                let sighash = bundle_sighash(b);
                validator.add_bundle(b, sighash).unwrap();
            }
            let ok = validator.validate(&mut verify_rng);
            assert!(ok, "batch of {n} should validate");
            times.push(start.elapsed().as_secs_f64());
        }
        let mean = times.iter().sum::<f64>() / times.len() as f64;
        batch_results.push(json!({
            "bundles": n,
            "mean_secs": mean,
            "per_bundle_ms": mean * 1000.0 / n as f64,
            "runs": times,
        }));
    }
    report["batch_validation"] = Value::Array(batch_results);

    // ---------------------------------------------------------------
    // Sizes
    // ---------------------------------------------------------------
    println!("[6/9] Recording sizes...");
    let size_table = (1..=4)
        .map(|n| {
            let proof = Proof::expected_proof_size(n);
            let action_effect = 32 * 5 + ENC_CIPHERTEXT_SIZE + 80;
            let action_auth = 64;
            let bundle_header = 1 + 8 + 32;
            let binding_sig = 64;
            json!({
                "actions": n,
                "proof_bytes": proof,
                "actions_effect_bytes": action_effect * n,
                "actions_authorizing_sig_bytes": action_auth * n,
                "bundle_header_bytes": bundle_header,
                "binding_sig_bytes": binding_sig,
                "total_orchard_bundle_bytes_incl_proof": proof + action_effect * n + action_auth * n + binding_sig + bundle_header,
                "total_orchard_bundle_bytes_received_without_auth": action_effect * n + bundle_header,
            })
        })
        .collect::<Vec<_>>();

    let shielding_actual_proof_bytes = bundle_shield.authorization().proof().as_ref().len();
    let payment_actual_proof_bytes = bundle_payment.authorization().proof().as_ref().len();
    let unshield_actual_proof_bytes = bundle_unshield.authorization().proof().as_ref().len();

    report["sizes"] = json!({
        "constants": {
            "compact_note_size": COMPACT_NOTE_SIZE,
            "note_plaintext_size": NOTE_PLAINTEXT_SIZE,
            "enc_ciphertext_size": ENC_CIPHERTEXT_SIZE,
            "epk_bytes": 32,
            "out_ciphertext_bytes": 80,
            "spend_auth_sig_bytes": 64,
            "binding_sig_bytes": 64,
            "nullifier_bytes": 32,
            "rk_bytes": 32,
            "cmx_bytes": 32,
            "cv_net_bytes": 32,
            "anchor_bytes": 32,
            "value_balance_bytes": 8,
            "flags_bytes": 1,
        },
        "actual_bundle_proof_bytes": {
            "shielding_2actions": shielding_actual_proof_bytes,
            "shielded_payment_2actions": payment_actual_proof_bytes,
            "unshielding_2actions": unshield_actual_proof_bytes,
        },
        "table": size_table,
    });

    // ---------------------------------------------------------------
    // Wallet sync / note scanning
    // ---------------------------------------------------------------
    println!("[7/9] Measuring note scanning (wallet sync)...");
    let scan_results = measure_note_scanning(&mut rng);
    let (tree_insert, tree_witness) = measure_merkle_tree(if quick { 2_000 } else { 20_000 });
    report["wallet_sync"] = json!({
        "note_scanning": scan_results,
        "merkle_tree": tree_insert,
        "merkle_witness": tree_witness,
    });

    // ---------------------------------------------------------------
    // Determinism
    // ---------------------------------------------------------------
    println!("[8/9] Checking determinism...");
    report["determinism"] = measure_determinism(pk, vk, &external, bundle_version);

    // ---------------------------------------------------------------
    // Sustained load and memory
    // ---------------------------------------------------------------
    println!("[9/9] Running sustained-load loop...");
    let sustained_load_iters = if quick { 3 } else { 20 };
    let sustained_verify_iters = if quick { 100 } else { 1000 };
    let mem_start = read_mem();
    let t0 = Instant::now();
    let mut proof_sizes = Vec::new();
    for i in 0..sustained_load_iters {
        let b = build_shielding_bundle(pk, &mut rng, bundle_version, &external, 1_000 * ZAT + i);
        proof_sizes.push(b.authorization().proof().as_ref().len());
        b.verify_proof(vk).unwrap();
    }
    let load_prove_secs = t0.elapsed().as_secs_f64();
    let mem_mid = read_mem();

    let t1 = Instant::now();
    for _ in 0..sustained_verify_iters {
        bundle_payment.verify_proof(vk).unwrap();
    }
    let load_verify_secs = t1.elapsed().as_secs_f64();
    let mem_end = read_mem();

    report["sustained_load"] = json!({
        "prove_iterations": sustained_load_iters,
        "prove_total_secs": load_prove_secs,
        "prove_mean_secs": load_prove_secs / sustained_load_iters as f64,
        "verify_iterations": sustained_verify_iters,
        "verify_total_secs": load_verify_secs,
        "verify_mean_ms": load_verify_secs * 1000.0 / sustained_verify_iters as f64,
        "rss_before_kb": mem_start.rss_kb,
        "rss_after_proving_kb": mem_mid.rss_kb,
        "rss_after_verifying_kb": mem_end.rss_kb,
        "peak_rss_kb": mem_end.peak_rss_kb,
        "rss_delta_after_proving_kb": mem_mid.rss_kb as i64 - mem_start.rss_kb as i64,
        "rss_delta_after_verifying_kb": mem_end.rss_kb as i64 - mem_mid.rss_kb as i64,
        "rss_delta_total_kb": mem_end.rss_kb as i64 - mem_start.rss_kb as i64,
        "proof_sizes": proof_sizes,
    });

    report["conclusion"] = json!({
        "notes": "Raw crate measurements only; see the Phase 1 benchmark report for interpretation against Qortal block budgets.",
    });

    let pretty = serde_json::to_string_pretty(&report).expect("report serialises");
    println!("\n=== RESULTS JSON ===");
    println!("{pretty}");
    if let Some(path) = out_path {
        fs::write(&path, &pretty).expect("write report");
        println!("\nWrote {path}");
    }
    io::stdout().flush().ok();
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

struct MemInfo {
    rss_kb: u64,
    peak_rss_kb: u64,
}

fn read_mem() -> MemInfo {
    let mut rss_kb = 0u64;
    let mut peak_rss_kb = 0u64;
    if let Ok(text) = fs::read_to_string("/proc/self/status") {
        for line in text.lines() {
            if line.starts_with("VmRSS:") {
                rss_kb = parse_kb(line);
            } else if line.starts_with("VmHWM:") {
                peak_rss_kb = parse_kb(line);
            }
        }
    }
    MemInfo {
        rss_kb,
        peak_rss_kb,
    }
}

fn parse_kb(line: &str) -> u64 {
    line.split_whitespace()
        .nth(1)
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(0)
}

fn host_info() -> Value {
    let cpu_model = fs::read_to_string("/proc/cpuinfo")
        .ok()
        .and_then(|t| {
            t.lines()
                .find(|l| l.starts_with("model name"))
                .map(|l| l.split(':').nth(1).unwrap_or("").trim().to_string())
        })
        .unwrap_or_default();
    let cpu_count = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(0);
    let mem_total_kb = fs::read_to_string("/proc/meminfo")
        .ok()
        .and_then(|t| {
            t.lines()
                .find(|l| l.starts_with("MemTotal:"))
                .map(parse_kb)
        })
        .unwrap_or(0);
    json!({
        "os": env::consts::OS,
        "arch": env::consts::ARCH,
        "cpu_model": cpu_model,
        "cpu_count": cpu_count,
        "mem_total_kb": mem_total_kb,
        "binary_profile": if cfg!(debug_assertions) { "debug" } else { "release" },
        "rayon_threads": std::env::var("RAYON_NUM_THREADS").ok(),
    })
}

fn two_leaf_tree(
    cmx_a: &ExtractedNoteCommitment,
    cmx_b: &ExtractedNoteCommitment,
) -> (MerkleHashOrchard, Vec<MerklePath>) {
    let leaf_a = MerkleHashOrchard::from_cmx(cmx_a);
    let leaf_b = MerkleHashOrchard::from_cmx(cmx_b);
    let mut tree: CommitTree = ShardTree::new(MemoryShardStore::empty(), 100);
    tree.append(leaf_a, Retention::Marked).unwrap();
    tree.append(
        leaf_b,
        Retention::Checkpoint {
            id: 1,
            marking: Marking::Marked,
        },
    )
    .unwrap();
    let root = tree.root_at_checkpoint_id(&1).unwrap().unwrap();
    let max_pos = tree.max_leaf_position(None).unwrap().unwrap();
    let mut paths = Vec::new();
    for pos in 0..=u64::from(max_pos) {
        let position: Position = pos.into();
        let path = tree
            .witness_at_checkpoint_id(position, &1)
            .unwrap()
            .unwrap();
        paths.push(path.into());
    }
    (root, paths)
}

fn find_note(bundle: &OwnedBundle, ivk: &PreparedIncomingViewingKey) -> Option<Note> {
    bundle.actions().iter().find_map(|action| {
        let domain = OrchardDomain::for_action(action);
        try_note_decryption(&domain, ivk, action).map(|(note, _, _)| note)
    })
}

fn bundle_sighash(bundle: &OwnedBundle) -> [u8; 32] {
    bundle.commitment(TxVersion::V5).unwrap().into()
}

fn build_shielding_bundle(
    pk: &ProvingKey,
    rng: &mut StdRng,
    bundle_version: BundleVersion,
    recipient: &Address,
    value: u64,
) -> OwnedBundle {
    let anchor = MerkleHashOrchard::empty_root(32.into()).into();
    let mut builder = Builder::new(
        BundleType::DEFAULT,
        bundle_version,
        Flags::SPENDS_DISABLED,
        anchor,
    )
    .unwrap();
    builder
        .add_output(None, *recipient, NoteValue::from_raw(value), [0u8; 512])
        .unwrap();
    let (unauthorized, _meta) = builder.build::<i64>(&mut *rng).unwrap().unwrap();
    prove_and_sign(unauthorized, pk, rng, &[])
}

#[allow(clippy::too_many_arguments)]
fn build_spend_bundle(
    pk: &ProvingKey,
    rng: &mut StdRng,
    bundle_version: BundleVersion,
    fvk: &FullViewingKey,
    note: Note,
    merkle_path: MerklePath,
    anchor: Anchor,
    outputs: &[(&Address, u64)],
    signing_keys: &[&SpendAuthorizingKey],
) -> OwnedBundle {
    let mut builder = Builder::new(
        BundleType::DEFAULT,
        bundle_version,
        bundle_version.default_flags(),
        anchor,
    )
    .unwrap();
    builder.add_spend(fvk.clone(), note, merkle_path).unwrap();
    for (recipient, value) in outputs {
        builder
            .add_output(None, **recipient, NoteValue::from_raw(*value), [0u8; 512])
            .unwrap();
    }
    let (unauthorized, _meta) = builder.build::<i64>(&mut *rng).unwrap().unwrap();
    prove_and_sign(unauthorized, pk, rng, signing_keys)
}

#[allow(clippy::too_many_arguments)]
fn build_two_spend_bundle(
    pk: &ProvingKey,
    rng: &mut StdRng,
    bundle_version: BundleVersion,
    fvk_a: &FullViewingKey,
    note_a: Note,
    path_a: MerklePath,
    fvk_b: &FullViewingKey,
    note_b: Note,
    path_b: MerklePath,
    anchor: Anchor,
    outputs: &[(&Address, u64); 2],
    signing_keys: &[&SpendAuthorizingKey; 2],
) -> OwnedBundle {
    let mut builder = Builder::new(
        BundleType::DEFAULT,
        bundle_version,
        bundle_version.default_flags(),
        anchor,
    )
    .unwrap();
    builder.add_spend(fvk_a.clone(), note_a, path_a).unwrap();
    builder.add_spend(fvk_b.clone(), note_b, path_b).unwrap();
    for (recipient, value) in outputs {
        builder
            .add_output(None, **recipient, NoteValue::from_raw(*value), [0u8; 512])
            .unwrap();
    }
    let (unauthorized, _meta) = builder.build::<i64>(&mut *rng).unwrap().unwrap();
    prove_and_sign(unauthorized, pk, rng, signing_keys)
}

#[allow(clippy::too_many_arguments)]
fn build_unshielding_bundle(
    pk: &ProvingKey,
    rng: &mut StdRng,
    bundle_version: BundleVersion,
    fvk: &FullViewingKey,
    note: Note,
    merkle_path: MerklePath,
    anchor: Anchor,
    signing_keys: &[&SpendAuthorizingKey],
) -> OwnedBundle {
    // Unshielding spends a note and creates no shielded output; the positive value balance
    // is credited to a transparent recipient. Outputs are disabled, so the builder contains
    // only the real spend and its padding dummy action.
    let mut builder = Builder::new(
        BundleType::DEFAULT,
        bundle_version,
        Flags::OUTPUTS_DISABLED,
        anchor,
    )
    .unwrap();
    builder.add_spend(fvk.clone(), note, merkle_path).unwrap();
    let (unauthorized, _meta) = builder.build::<i64>(&mut *rng).unwrap().unwrap();
    prove_and_sign(unauthorized, pk, rng, signing_keys)
}

fn prove_and_sign(
    unauthorized: UnauthorizedBundle<i64>,
    pk: &ProvingKey,
    rng: &mut StdRng,
    signing_keys: &[&SpendAuthorizingKey],
) -> OwnedBundle {
    let sighash: [u8; 32] = unauthorized.commitment(TxVersion::V5).unwrap().into();
    let asks: Vec<SpendAuthorizingKey> = signing_keys.iter().map(|ask| (*ask).clone()).collect();
    let proven = unauthorized.create_proof(pk, &mut *rng).unwrap();
    proven.apply_signatures(rng, sighash, &asks).unwrap()
}

fn verify_bundle_full(bundle: &OwnedBundle, vk: &VerifyingKey) -> Result<(), String> {
    bundle
        .verify_proof(vk)
        .map_err(|e| format!("proof: {e:?}"))?;
    let sighash = bundle_sighash(bundle);
    for action in bundle.actions().iter() {
        action
            .rk()
            .verify(&sighash, action.authorization())
            .map_err(|e| format!("spend auth: {e:?}"))?;
    }
    bundle
        .binding_validating_key()
        .verify(&sighash, bundle.authorization().binding_signature())
        .map_err(|e| format!("binding: {e:?}"))?;
    Ok(())
}

fn replace_proof(bundle: &OwnedBundle, proof_bytes: Vec<u8>) -> OwnedBundle {
    let proof = Proof::new(proof_bytes);
    let auth = Authorized::from_parts(
        proof,
        bundle.authorization().binding_signature().clone(),
    );
    let actions: NonEmpty<_> = bundle.actions().clone();
    Bundle::try_from_parts(
        actions,
        *bundle.flags(),
        *bundle.value_balance(),
        *bundle.anchor(),
        auth,
        bundle.bundle_version(),
    )
    .expect("bundle parts remain valid")
}

fn time_bundle_creation<F>(mut f: F, warmup: usize, reps: usize) -> Value
where
    F: FnMut() -> OwnedBundle,
{
    for _ in 0..warmup {
        let _ = f();
    }
    let mut times = Vec::with_capacity(reps);
    for _ in 0..reps {
        let start = Instant::now();
        let b = f();
        let secs = start.elapsed().as_secs_f64();
        assert!(!b.actions().is_empty());
        times.push(secs);
    }
    let mean = times.iter().sum::<f64>() / times.len() as f64;
    let min = times.iter().cloned().fold(f64::INFINITY, f64::min);
    let max = times.iter().cloned().fold(0.0, f64::max);
    json!({
        "reps": reps,
        "times_secs": times,
        "mean_secs": mean,
        "min_secs": min,
        "max_secs": max,
    })
}

fn time_loops<F: FnMut()>(reps: usize, mut f: F) -> Value {
    let start = Instant::now();
    for _ in 0..reps {
        f();
    }
    let total = start.elapsed().as_secs_f64();
    json!({
        "reps": reps,
        "total_secs": total,
        "mean_ms": total * 1000.0 / reps as f64,
    })
}

fn measure_note_scanning(rng: &mut StdRng) -> Value {
    const SCAN_ACTIONS: usize = 1024;
    let sk = SpendingKey::from_bytes([7u8; 32]).unwrap();
    let fvk = FullViewingKey::from(&sk);
    let recipient = fvk.address_at(0u32, Scope::External);
    let ivk_own = PreparedIncomingViewingKey::new(&fvk.to_ivk(Scope::External));

    let sk_other = SpendingKey::from_bytes([8u8; 32]).unwrap();
    let fvk_other = FullViewingKey::from(&sk_other);
    let ivk_other = PreparedIncomingViewingKey::new(&fvk_other.to_ivk(Scope::External));

    let anchor = MerkleHashOrchard::empty_root(32.into()).into();
    let mut builder = Builder::new(
        BundleType::UNPADDED,
        BundleVersion::orchard_v2(),
        Flags::SPENDS_DISABLED,
        anchor,
    )
    .unwrap();
    for i in 0..SCAN_ACTIONS {
        builder
            .add_output(
                None,
                recipient,
                NoteValue::from_raw(1_000 + i as u64),
                [0u8; 512],
            )
            .unwrap();
    }
    let (bundle, _meta) = builder.build::<i64>(&mut *rng).unwrap().unwrap();
    let actions: Vec<_> = bundle.actions().iter().cloned().collect();
    assert_eq!(actions.len(), SCAN_ACTIONS);

    let mut found = 0usize;
    let start = Instant::now();
    for _ in 0..10 {
        found = 0;
        for action in &actions {
            let domain = OrchardDomain::for_action(action);
            if try_note_decryption(&domain, &ivk_own, action).is_some() {
                found += 1;
            }
        }
    }
    let own_secs = start.elapsed().as_secs_f64();
    assert_eq!(found, SCAN_ACTIONS);
    let own_actions = 10 * SCAN_ACTIONS;

    let mut false_matches = 0usize;
    let start = Instant::now();
    for _ in 0..10 {
        false_matches = 0;
        for action in &actions {
            let domain = OrchardDomain::for_action(action);
            if try_note_decryption(&domain, &ivk_other, action).is_some() {
                false_matches += 1;
            }
        }
    }
    let other_secs = start.elapsed().as_secs_f64();
    assert_eq!(false_matches, 0);

    let domain = OrchardDomain::for_action(&actions[0]);
    let (note, _, _memo) = try_note_decryption(&domain, &ivk_own, &actions[0]).unwrap();

    json!({
        "scan_actions_per_bundle": SCAN_ACTIONS,
        "matching_ivk": {
            "actions_scanned": own_actions,
            "total_secs": own_secs,
            "actions_per_sec": own_actions as f64 / own_secs,
            "micros_per_action": own_secs * 1e6 / own_actions as f64,
            "notes_found": found,
        },
        "non_matching_ivk": {
            "actions_scanned": own_actions,
            "total_secs": other_secs,
            "actions_per_sec": own_actions as f64 / other_secs,
            "micros_per_action": other_secs * 1e6 / own_actions as f64,
            "false_matches": false_matches,
        },
        "sample_decrypted_note_version": format!("{:?}", note.version()),
        "sample_decrypted_value": note.value().inner(),
        "compact_note_size": COMPACT_NOTE_SIZE,
        "enc_ciphertext_size": ENC_CIPHERTEXT_SIZE,
    })
}

fn measure_merkle_tree(n_leaves: usize) -> (Value, Value) {
    let mut rng = StdRng::seed_from_u64(0x51_4f52_54);
    let mut leaves = Vec::with_capacity(n_leaves);
    let mut attempts = 0usize;
    while leaves.len() < n_leaves {
        let mut bytes = [0u8; 32];
        rng.fill_bytes(&mut bytes);
        attempts += 1;
        if let Some(cmx) = Option::<ExtractedNoteCommitment>::from(
            ExtractedNoteCommitment::from_bytes(&bytes),
        ) {
            leaves.push(MerkleHashOrchard::from_cmx(&cmx));
        }
    }

    let mut tree: CommitTree = ShardTree::new(MemoryShardStore::empty(), 100);
    let start = Instant::now();
    for (i, leaf) in leaves.iter().enumerate() {
        tree.append(
            *leaf,
            if i == n_leaves - 1 {
                Retention::Checkpoint {
                    id: 0,
                    marking: Marking::Marked,
                }
            } else {
                Retention::Marked
            },
        )
        .unwrap();
    }
    let insert_secs = start.elapsed().as_secs_f64();
    let root = tree.root_at_checkpoint_id(&0).unwrap().unwrap();

    let witness_reps = 100usize;
    let start = Instant::now();
    for i in 0..witness_reps {
        let pos = Position::from(((i * 977) % n_leaves) as u64);
        let path = tree
            .witness_at_checkpoint_id(pos, &0)
            .unwrap()
            .unwrap();
        let _: MerklePath = path.into();
    }
    let witness_secs = start.elapsed().as_secs_f64();

    // Cached witness path: the first read populates ommer caches in the tree, later reads reuse
    // them. Measure a fresh position per cached call (still populates its own path) and a
    // repeated position (fully warm).
    let cached_first_pos = Position::from(0u64);
    let start = Instant::now();
    let path = tree
        .witness_at_checkpoint_id_caching(cached_first_pos, &0)
        .unwrap()
        .unwrap();
    let _: MerklePath = path.into();
    let cached_first_secs = start.elapsed().as_secs_f64();

    let cached_reps = 100usize;
    let start = Instant::now();
    for _ in 0..cached_reps {
        let path = tree
            .witness_at_checkpoint_id_caching(cached_first_pos, &0)
            .unwrap()
            .unwrap();
        let _: MerklePath = path.into();
    }
    let cached_repeat_secs = start.elapsed().as_secs_f64();

    // Warm the measurement positions once (populating ommer caches), then measure the same
    // distinct positions again.
    let measurement_positions: Vec<Position> = (0..witness_reps)
        .map(|i| Position::from(((i * 977) % n_leaves) as u64))
        .collect();
    for pos in &measurement_positions {
        let _ = tree
            .witness_at_checkpoint_id_caching(*pos, &0);
    }
    let start = Instant::now();
    for pos in &measurement_positions {
        let path = tree
            .witness_at_checkpoint_id_caching(*pos, &0)
            .unwrap()
            .unwrap();
        let _: MerklePath = path.into();
    }
    let cached_warm_secs = start.elapsed().as_secs_f64();

    (
        json!({
            "leaves": n_leaves,
            "cmx_sampling_attempts": attempts,
            "total_secs": insert_secs,
            "inserts_per_sec": n_leaves as f64 / insert_secs,
            "micros_per_insert": insert_secs * 1e6 / n_leaves as f64,
            "root_hex_prefix": hex_prefix(&root.to_bytes(), 8),
        }),
        json!({
            "witness_reps": witness_reps,
            "uncached_total_secs": witness_secs,
            "uncached_mean_ms": witness_secs * 1000.0 / witness_reps as f64,
            "cached_first_call_ms": cached_first_secs * 1000.0,
            "cached_repeat_reps": cached_reps,
            "cached_repeat_mean_ms": cached_repeat_secs * 1000.0 / cached_reps as f64,
            "cached_warm_distinct_reps": witness_reps,
            "cached_warm_distinct_mean_ms": cached_warm_secs * 1000.0 / witness_reps as f64,
        }),
    )
}

fn hex_prefix(bytes: &[u8], n: usize) -> String {
    bytes
        .iter()
        .take(n)
        .map(|b| format!("{b:02x}"))
        .collect()
}

fn measure_determinism(
    pk: &ProvingKey,
    vk: &VerifyingKey,
    recipient: &Address,
    bundle_version: BundleVersion,
) -> Value {
    let anchor = MerkleHashOrchard::empty_root(32.into()).into();

    let prove_with_seed = |seed: u64| -> Vec<u8> {
        let mut rng = StdRng::seed_from_u64(seed);
        let mut builder = Builder::new(
            BundleType::DEFAULT,
            bundle_version,
            Flags::SPENDS_DISABLED,
            anchor,
        )
        .unwrap();
        builder
            .add_output(None, *recipient, NoteValue::from_raw(12_345), [0u8; 512])
            .unwrap();
        let (unauthorized, _) = builder.build::<i64>(&mut rng).unwrap().unwrap();
        let sighash: [u8; 32] = unauthorized.commitment(TxVersion::V5).unwrap().into();
        let proven = unauthorized.create_proof(pk, &mut rng).unwrap();
        let b = proven.apply_signatures(&mut rng, sighash, &[]).unwrap();
        let mut h = DefaultHasher::new();
        b.authorization().proof().as_ref().hash(&mut h);
        h.finish().to_be_bytes().to_vec()
    };

    let a = prove_with_seed(42);
    let b = prove_with_seed(42);
    let c = prove_with_seed(43);

    let same_seed_equal = a == b;
    let different_seed_differs = a != c;

    let mut builder = Builder::new(
        BundleType::DEFAULT,
        bundle_version,
        Flags::SPENDS_DISABLED,
        anchor,
    )
    .unwrap();
    builder
        .add_output(None, *recipient, NoteValue::from_raw(12_345), [0u8; 512])
        .unwrap();
    let mut rng = StdRng::seed_from_u64(44);
    let (unauthorized, _) = builder.build::<i64>(&mut rng).unwrap().unwrap();
    let sighash: [u8; 32] = unauthorized.commitment(TxVersion::V5).unwrap().into();
    let proven = unauthorized.create_proof(pk, &mut rng).unwrap();
    let b2 = proven.apply_signatures(&mut rng, sighash, &[]).unwrap();
    let valid = b2.verify_proof(vk).is_ok();

    json!({
        "same_seed_proof_hash_equal": same_seed_equal,
        "different_seed_proof_hash_differs": different_seed_differs,
        "hash_seed42": hex_prefix(&a, a.len()),
        "hash_seed43": hex_prefix(&c, c.len()),
        "fresh_proof_valid": valid,
    })
}
