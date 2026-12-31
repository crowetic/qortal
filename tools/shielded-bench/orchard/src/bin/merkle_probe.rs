//! Focused probe of ShardTree witness costs as a function of shard height and tree size.
//!
//! The main harness measured ~1.1 s per witness for a 20,000-leaf tree with SHARD_HEIGHT=16
//! and an in-memory store. This probe checks whether that is dominated by shard-level
//! recomputation and compares smaller shard heights.

use std::time::Instant;

use incrementalmerkletree::{Marking, Position, Retention};
use orchard::note::ExtractedNoteCommitment;
use orchard::tree::{MerkleHashOrchard, MerklePath};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use serde_json::json;
use shardtree::store::memory::MemoryShardStore;
use shardtree::ShardTree;

fn sample_leaves(n: usize) -> Vec<MerkleHashOrchard> {
    let mut rng = StdRng::seed_from_u64(0x51_4f52_54);
    let mut leaves = Vec::with_capacity(n);
    while leaves.len() < n {
        let mut bytes = [0u8; 32];
        rng.fill_bytes(&mut bytes);
        if let Some(cmx) =
            Option::<ExtractedNoteCommitment>::from(ExtractedNoteCommitment::from_bytes(&bytes))
        {
            leaves.push(MerkleHashOrchard::from_cmx(&cmx));
        }
    }
    leaves
}

fn probe<const SHARD_HEIGHT: u8>(leaves: &[MerkleHashOrchard], label: &str) -> serde_json::Value {
    type Store = MemoryShardStore<MerkleHashOrchard, u32>;

    let mut tree: ShardTree<Store, 32, SHARD_HEIGHT> = ShardTree::new(Store::empty(), 100);
    let start = Instant::now();
    for (i, leaf) in leaves.iter().enumerate() {
        tree.append(
            *leaf,
            if i == leaves.len() - 1 {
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

    let start = Instant::now();
    let root = tree.root_at_checkpoint_id(&0).unwrap().unwrap();
    let root_secs = start.elapsed().as_secs_f64();

    let reps = 10usize;
    let mut witness_secs = vec![];
    for i in 0..reps {
        let pos = Position::from((((i * 977) + 1) % leaves.len()) as u64);
        let start = Instant::now();
        let path = tree.witness_at_checkpoint_id(pos, &0).unwrap().unwrap();
        let _: MerklePath = path.into();
        witness_secs.push(start.elapsed().as_secs_f64());
    }
    let witness_mean = witness_secs.iter().sum::<f64>() / witness_secs.len() as f64;

    // Try filling the cap cache via root_caching first, then re-measure witnesses.
    let start = Instant::now();
    let _ = tree.root_at_checkpoint_id_caching(&0).unwrap();
    let root_cached_secs = start.elapsed().as_secs_f64();

    let start = Instant::now();
    let pos = Position::from(((leaves.len() / 2).max(1)) as u64);
    let _ = tree
        .witness_at_checkpoint_id_caching(pos, &0)
        .unwrap()
        .unwrap();
    let witness_cached_secs = start.elapsed().as_secs_f64();

    // Error path: witness outside checkpoint range.
    let before = Instant::now();
    let out_of_range = tree
        .witness_at_checkpoint_id(Position::from(leaves.len() as u64), &0)
        .map(|opt| opt.is_some());
    let out_of_range_secs = before.elapsed().as_secs_f64();

    json!({
        "variant": label,
        "shard_height": SHARD_HEIGHT,
        "leaves": leaves.len(),
        "insert_secs": insert_secs,
        "root_secs": root_secs,
        "root_hex_prefix": root.to_bytes().iter().take(4).map(|b| format!("{b:02x}")).collect::<String>(),
        "witness_reps": reps,
        "witness_secs": witness_secs,
        "witness_mean_ms": witness_mean * 1000.0,
        "root_cached_secs": root_cached_secs,
        "witness_cached_secs": witness_cached_secs,
        "out_of_range_result_is_ok": matches!(out_of_range, Ok(_)),
        "out_of_range_secs": out_of_range_secs,
    })
}

fn main() {
    let leaves_2000 = sample_leaves(2000);
    let leaves_20000 = sample_leaves(20000);

    let mut results = vec![];

    // Small shard heights keep the per-shard witness cost low.
    results.push(probe::<8>(&leaves_2000, "sh8_2000"));
    results.push(probe::<12>(&leaves_2000, "sh12_2000"));
    results.push(probe::<16>(&leaves_2000, "sh16_2000"));

    results.push(probe::<8>(&leaves_20000, "sh8_20000"));
    results.push(probe::<12>(&leaves_20000, "sh12_20000"));
    results.push(probe::<16>(&leaves_20000, "sh16_20000"));

    let report = json!({
        "probe": "merkle-witness",
        "host_arch": std::env::consts::ARCH,
        "results": results,
    });
    println!("{}", serde_json::to_string_pretty(&report).unwrap());
}
