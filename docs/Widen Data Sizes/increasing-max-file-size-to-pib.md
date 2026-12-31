# Increasing the QDN Max File Size to PiB Scale

This document collects the approaches, tradeoffs, and other considerations for
raising the QDN maximum file size from the old 2 GiB limit toward PiB scale. It
is written to be shared with reviewers and other node operators. It describes
what the current branch (`transaction` v6, 64-bit `size` fields) does, where the
real limits are, why a PiB-scale consensus cap is not practically reachable yet,
and what would have to change to get there.

## 1. Summary

- Transaction v6 widens the ARBITRARY transaction `size` field from 32 bits to
  64 bits. The initial consensus cap is **8 GiB**, chosen because that is a
  tested size with comfortable margin below the current metadata message
  transport ceiling; the wire field itself allows up to `2^53 - 1` bytes (about
  8 PiB) while remaining exact in JavaScript numbers.
- Widening the transaction field is necessary but **not sufficient**. A QDN
  file is split into 512 KiB chunks, and the list of chunk hashes is carried in
  a single metadata JSON message.
- The **sender** limit for a network message is 10 MB, which allows about
  **98 GiB** of file (roughly 201,000 chunks).
- The **receiver** in this code base currently allocates its read buffer from
  `Network.maxMessageSize` (`4 + 1 + 4 + maxBlockSize` = 2,097,161 bytes, about
  2 MiB). A message larger than that buffer can never finish arriving, so the
  practical metadata ceiling on today's network is about **19-20 GiB**, not
  98 GiB.
- Reaching 1 PiB, let alone 8 PiB, requires changing how chunk lists are
  transported (compact binary lists, hierarchical manifests, Merkle roots, etc.)
  and/or raising the receive buffer. Each option has different compatibility,
  memory, and denial-of-service tradeoffs.
- Recommendation: **stage the rollout**. Start with a cap that is actually
  tested and serviceable (see Section 8), fix the transport independently, then
  raise the consensus cap once the larger sizes can really be published and
  downloaded.

## 2. What the current branch changes

Relevant changes in this branch:

- `ArbitraryTransaction` v6 serialises the raw data `size` as 8 bytes instead of
  4. v5 and older keep the 4-byte layout.
- The `ArbitraryTransactions.size` and `ArbitraryResourcesCache.size` database
  columns are widened from `INT` to `BIGINT`. The widening runs on every node
  start, independently of the numeric migration version, so nodes that used an
  overlapping migration number cannot silently keep the 32-bit column.
- `ArbitraryDataFile.MAX_FILE_SIZE` is the consensus cap for v6. It is currently
  `8 GiB`. The 64-bit field can represent up to `2^53 - 1` bytes (about 8 PiB),
  which stays within exact IEEE-754 double range for JSON consumers, but the
  initial cap is intentionally lower until metadata transport can service
  larger files. The legacy v5 cap remains 2 GiB.
- A separate `MAX_LOCAL_FILE_SIZE` exists so local sanity checks can be tuned
  without changing consensus.
- The auto-update publishing scripts write the v6 8-byte size field once the
  fork is active.

The transaction field is only one of several ceilings.

## 3. Where the real ceilings are

### 3.1 Chunking

| Constant | Value |
| --- | --- |
| `CHUNK_SIZE` | 512 KiB (524,288 bytes) |
| `MAX_CHUNK_SIZE` | 1 MiB |
| Chunk hash | SHA-256, 32 bytes |
| Hash encoding in metadata JSON | Base58, roughly 43-44 characters |

A file is split into 512 KiB chunks. Every chunk hash is written into the
metadata JSON (`ArbitraryDataTransactionMetadata`), which is itself a single
arbitrary file/message. The metadata must be transmitted and parsed as one
message.

### 3.2 Message limits

There are two different limits in the code, and they do not match:

1. **Sender limit**: `Message.MAX_DATA_SIZE` and
   `ArbitraryMetadataMessage.MAX_DATA_SIZE` are both 10 MB
   (`10 * 1024 * 1024`). A metadata message may be up to 10 MB.
2. **Receiver limit**: `Network.maxMessageSize` is computed as
   `4 + 1 + 4 + BlockChain.getMaxBlockSize()`. With the current
   `maxBlockSize` of 2,097,152 bytes, that is **2,097,161 bytes** (about 2 MiB).
   `Peer.readChannel()` allocates one `ByteBuffer` of this size per read and
   never grows it. `Message.fromByteBuffer()` returns `null` for an incomplete
   message, so a message larger than the buffer can never complete — the peer
   stalls rather than raising a clean error.

Consequences:

- A 10 MB metadata message can be built and sent, but a normal peer cannot
  receive it. This is the difference between the theoretical 98 GiB and the
  practical ~19.7 GiB.
- Chunk data messages are at most 512 KiB and fit comfortably, which is why
  multi-gigabyte downloads can already work even though the metadata does not.

### 3.3 Metadata size arithmetic

The metadata JSON is pretty-printed. Each chunk is one JSON string containing a
Base58 hash, about 43-44 characters plus quotes and indentation, roughly
**52 bytes per chunk**.

| Transport envelope | Usable metadata bytes | Chunks at 52 B | File size (512 KiB chunks) |
| --- | ---: | ---: | ---: |
| 10 MB sender limit | ~10,485,675 | ~201,647 | **~98.4 GiB** |
| 2 MiB receiver buffer | ~2,097,076 | ~40,328 | **~19.7 GiB** |

Notes:

- 10 MB sender limit: `(10,485,760 - ~85 overhead) / 52 = 201,647` chunks;
  `201,647 * 524,288 = 105,712,424,960` bytes, about 98.4 GiB.
- 2 MiB receiver buffer: `(2,097,161 - 85) / 52 = 40,328` chunks;
  `40,328 * 524,288 = 21,141,028,864` bytes, about 19.7 GiB.
- These numbers assume the default pretty-printed JSON. A compact encoding would
  move them by roughly 1.6x (see Section 5).

The raw binary hash list message (`ArbitraryDataFileListMessage`) uses 32-byte
hashes with no Base58/JSON overhead:

| Envelope | Chunks | File size |
| --- | ---: | ---: |
| 2 MiB receiver buffer | ~65,531 | ~32 GiB |
| 10 MB sender limit | ~327,675 | ~160 GiB |

So even raw hash lists do not reach PiB scale in a single message.

### 3.4 PiB arithmetic

| Target | Chunks at 512 KiB | Raw hashes (32 B) | Base58 JSON (~52 B/chunk) |
| --- | ---: | ---: | ---: |
| 1 PiB (2^50 B) | 2,147,483,648 (`2^31`) | 64 GiB | ~104 GiB (~111 GB) |
| 8 PiB (2^53 B) | ~17.18 billion (`2^34`) | 512 GiB | ~893 GB (~832 GiB) |

Additional observations:

- 1 PiB at 512 KiB chunking is `2^31` chunks, which is one more than the maximum
  signed 32-bit integer (`2,147,483,647`). Any chunk index, count, or loop
  counter that is still an `int` cannot address a full 1 PiB file. The largest
  file that fits an `int` chunk count is 1 PiB minus 512 KiB. The branch widens
  the transaction size field, but chunk-list/index code still uses `int` in
  places and must be audited before PiB claims.
- Base58 JSON metadata for a 1 PiB file is about 104 GiB, and for 8 PiB about
  893 GB. That cannot be a single message under any plausible buffer size.

## 4. What "PiB support" would have to mean

To publish, transfer, and download a PiB-scale file, all of the following must
hold, not just the transaction `size` field:

1. Consensus accepts the size and stores it (done by v6 `BIGINT`, up to the
   chosen cap).
2. The metadata/chunk list can be transported: either it fits a message, or it
   is split/hierarchical.
3. Chunk indexes and counts are 64-bit (or at least unsigned 32-bit for the
   sub-PiB range) everywhere, including `ChunkFiles`, streaming, and resumed
   downloads.
4. Nodes have disk, temp space, memory, and bandwidth to handle such files.
5. API/UI consumers can represent the sizes without precision loss (the
   `2^53 - 1` maximum field value is chosen for JavaScript double exactness;
   the initial consensus cap is lower, see Section 6).
6. There is a way for wallets to know which wire version/layout applies before
   signing (see Section 7.7).

## 5. Approaches and tradeoffs

### A. Staged cap now, raise later (recommended first step)

Keep the 64-bit wire format but set the consensus cap to a size that is
actually tested and serviceable, then raise it as transport and testing catch
up.

- **Pros**: no protocol risk; avoids promising a cap that the network cannot
  deliver; makes the sparse-file and ZIP tests reliable; easy to reason about;
  can be raised with a future feature trigger.
- **Cons**: does not by itself reach PiB; requires a future consensus change to
  raise the cap again.
- **Key point**: the cap is a policy constant, not a wire-format constraint. The
  64-bit field can already represent more.

### B. Raise the peer receive buffer / message limit

Increase `Network.maxMessageSize` (or make it configurable) so 10 MB metadata
messages can actually arrive.

- **Pros**: relatively small code change; unlocks the sender's 10 MB limit
  (~98 GiB, subject to chunk-list overhead) without changing the metadata
  format.
- **Cons**: every peer allocates the buffer per connection; raising it to 10 MB
  multiplies per-connection memory and makes large-message DoS easier. It only
  gets to the sender's 10 MB ceiling (about 98 GiB), not PiB. Also changes
  network resource behavior for all message types, not just metadata.
- **Verdict**: necessary to reconcile sender and receiver limits, but not a PiB
  solution.

### C. Compact binary metadata / hash list

Replace the Base58 JSON chunk list with a compact binary encoding (or send the
raw 32-byte hash list as the primary payload, with JSON only for human metadata).

- **Pros**: removes Base58 (about 1.6x) and JSON punctuation overhead; at the
  10 MB sender limit this moves the ceiling to roughly 160 GiB; simpler than
  hierarchical manifests; still batched as one message.
- **Cons**: new format with compatibility/versioning concerns; clients and
  tooling that parse metadata JSON must be updated; still bounded by message
  size and still not PiB; needs fork gating.
- **Verdict**: good incremental step for the 100 GiB range, not PiB.

### D. Larger chunks

Increase `CHUNK_SIZE` (for example 1 MiB, 16 MiB, or 1 GiB) to reduce chunk
count.

- **Pros**: linear reduction in chunk count and metadata size; at 1 GiB chunks a
  PiB file is only about 1 million chunks (metadata ~52 MB in Base58 JSON, still
  too large for one message, but much smaller).
- **Cons**: larger chunks must themselves fit the peer buffer (a 1 GiB chunk
  cannot be sent in one message without a streaming path); harder
  retransmission/resume granularity; more wasted bandwidth on failure; changes
  hashes and existing file identities if applied to existing data; memory spikes
  when processing chunks.
- **Verdict**: useful only alongside a chunk-streaming protocol; not sufficient
  alone.

### E. Hierarchical / paged manifests

Split the chunk list into a tree: a small root manifest references leaf
manifests, each covering a bounded number of chunks.

- **Pros**: scales to arbitrary size (PiB and beyond) without large single
  messages; each manifest fits the 2 MiB buffer; compatible with
  content-addressed storage (each leaf is itself a file/hash).
- **Cons**: new protocol and data model; publication must build and store the
  manifest tree; download/streaming must fetch and verify leaves; garbage
  collection must track references; existing single-manifest files need a
  fallback path; more complex failure/resume logic.
- **Verdict**: the most direct route to true PiB support, but a substantial
  protocol project.

### F. Merkle root + indexed chunk requests with proofs

Put only a Merkle root in metadata; request chunks by index and verify proofs.

- **Pros**: O(1) metadata regardless of file size; elegant for very large files;
  proofs are small.
- **Cons**: breaks the current "here is the complete list of chunk hashes"
  model; peers must serve proofs and chunk indexes; more cryptographic and
  protocol work; changes how missing-chunk detection and repair work; not
  compatible with current `ArbitraryDataFileListMessage` behavior without
  versioning.
- **Verdict**: long-term design, significant effort.

### G. Multiple transactions / parts (application level)

Publish a large file as several independently published/arbitrary transactions
(parts) chained or referenced by an index file.

- **Pros**: no consensus or message changes; can work today for large data with
  ordinary multi-gigabyte caps; each part fits the current metadata limit.
- **Cons**: multiple fees and signatures; application/wallet-level reassembly;
  failure handling across parts; not a single QDN file; poor UX; still bounded
  by per-part metadata.
- **Verdict**: workaround, not a protocol feature; useful for users who need
  very large content before a protocol solution lands.

### H. Raise `Message.MAX_DATA_SIZE` alone

Simply allow much larger messages.

- **Pros**: trivial in code.
- **Cons**: PiB metadata would require hundreds of GB in a single message;
  impossible in practice and a serious memory/DoS risk. Even at the receiver's
  current 2 MiB, the sender's 10 MB is already larger than what can be received.
- **Verdict**: not viable as a PiB solution; only relevant as a bounded
  sender/receiver alignment (Section 5B).

### Comparison

| Approach | Reaches PiB? | Protocol change | Main risk |
| --- | --- | --- | --- |
| A. Staged cap | No (policy step) | No | Needs future cap raise |
| B. Bigger receive buffer | No (~98 GiB with 10 MB) | Small | Memory/DoS |
| C. Compact binary metadata | No (~160 GiB at 10 MB) | Moderate | Compatibility |
| D. Larger chunks | Not alone | Moderate | Streaming/retransmit |
| E. Hierarchical manifests | Yes | Large | Complexity |
| F. Merkle root + proofs | Yes | Large | Protocol redesign |
| G. Multiple transactions | Workaround | No | Fees/UX/reassembly |
| H. Bigger messages | No | Trivial | Memory/DoS |

## 6. Why 8 PiB is the largest sensible field value, not the initial cap

`2^53 - 1` bytes (about 8 PiB) is the largest integer that fits exactly in a
JavaScript `Number` (IEEE-754 double, exact integers up to `2^53`). Qortal's API
is JSON-based, and wallets/apps are often JavaScript, so this avoids silent
rounding of sizes in API responses.

That makes 8 PiB a reasonable **maximum representable** value for the 64-bit
wire field, but not a good **initial** value if the network cannot transport or
test it. The initial code therefore sets the consensus cap to **8 GiB**. The
reviewer's point stands: start with a limit that has been really tested and
raise it later.

## 7. Other considerations

### 7.1 32-bit integer overflow elsewhere

`AES.getEncryptedFileSize` previously computed the encrypted size in `int`,
overflowing above 2 GiB. That caused files between 2 and 4 GiB to be treated as
small enough to fit on-chain. This branch fixes the arithmetic to use `long`.
A similar audit is needed for any other size math (`(int)` casts, index
calculations, buffer allocations) before large caps are enabled.

### 7.2 ZIP and large-file handling

- `ArbitraryDataWriter` may store or deflate files in a ZIP before encryption.
  `MAX_STORED_SIZE` must track the local file limit, not the old consensus
  constant.
- ZIP64 is required for archives/files above 4 GiB; the writer and tests must
  be exercised with sparse files or real large files.
- Sparse-file tests behave differently on ext4 vs ecryptfs/tmpfs. An 8 PiB
  sparse file cannot be created on ext4 (max file size is much lower), which is
  why a sparse test near the cap fails. A lower initial cap (for example 8 GiB)
  keeps the test meaningful and portable.

### 7.3 Memory, disk, and bandwidth

- Encryption, compression, and chunking should remain streaming where possible.
  Avoid reading an entire large file into memory.
- Local publishing needs temporary disk space for the compressed/encrypted
  output and chunks, potentially a multiple of the original size.
- Download/rebuild needs space for all chunks plus the reconstructed file.
- Bandwidth for PiB-scale transfers is enormous; peer timeouts, retry, and
  backoff behavior matter as much as the consensus cap.

### 7.4 Download API

`ArbitraryResource` must set `Content-Length` with `setContentLengthLong`;
casting to `int` truncates downloads above 4 GiB. Other API paths returning
sizes as `int` should be audited for the same problem.

### 7.5 Database migration

- The migration number space is shared with other branches. Colliding with
  another PR's step can cause a node to skip the widening and keep a 32-bit
  column.
- This branch therefore does not add a new numbered migration step for the
  widening. `widenArbitrarySizeColumn` is called unconditionally on every start
  (like the ARRR column ensures), so the column type is self-healing regardless
  of which migration number a node's database reached and no collision with
  another branch's step can skip it.
- The widening must tolerate minimal test schemas that do not contain the
  arbitrary tables (and log rather than fail).

### 7.6 Auto-update scripts

The Perl and Python publishing scripts build raw transaction bytes themselves.
Writing the size field with 4 bytes after the fork produces an invalid v6
transaction. Both scripts now query `/utils/transactionversion/{timestamp}`
and emit 8 bytes for v6 (4 bytes for v5), while Python dry-run mode remains
free of network/key access.

### 7.7 API and wallet concerns

Before signing a publish, a wallet needs to know:

- whether the active wire version uses a 4-byte or 8-byte size field (or simply
  the transaction version for its timestamp);
- what the v6 start timestamp is;
- what the layout of the transaction is for its type and version.

The API should expose the v6 start timestamp and a timestamp-to-version lookup,
and `/utils/layout/ARBITRARY` should reflect the active version rather than
always showing `LONG`.

### 7.8 Testing

Suggested coverage for any cap/format change:

- fixed expected signing bytes and signed/serialized bytes for one v6 publish;
- a publish above 2 GiB saved to the database and read back;
- AES size arithmetic above 2 GiB without allocating huge files;
- migration tests at both the current and higher schema versions;
- layout/version API tests;
- script tests for both 4-byte and 8-byte encodings.

### 7.9 Consensus and rollout

- The cap and wire layout must be tied to feature triggers so all nodes agree.
- Changing the cap later is a consensus change; changing how chunk lists are
  transported is a larger network protocol change and needs its own versioning
  and activation plan.
- Avoid lowering `MAX_LOCAL_FILE_SIZE` below the consensus cap, otherwise a node
  could accept data from the network and then reject it locally.

## 8. Recommendation

1. **Start with a serviceable, tested cap.** Keep the 64-bit wire format but
   set the initial `MAX_FILE_SIZE` to a value the current metadata message and
   local tooling can really handle. **8 GiB** (already set in this branch) fits
   comfortably in the 2 MiB receiver buffer (about 16,384 chunks, metadata
   ~0.85 MB), works with sparse-file ZIP tests on common filesystems, and
   leaves room to raise later. 16 GiB is about the practical limit of the
   current receiver buffer.
2. **Fix the transport before raising past ~19 GiB.** Align the sender and
   receiver message limits (Section 5B), and consider compact binary metadata
   (Section 5C) if the goal is the ~100 GiB range.
3. **Plan PiB separately.** True PiB support needs hierarchical manifests
   (Section 5E) or Merkle/indexed chunk requests (Section 5F), plus 64-bit chunk
   indexes and streaming. That is a separate protocol project, not a change to
   the transaction size field.
4. **Expose fork/version information.** Add API endpoints for the v6 start
   timestamp and timestamp-to-version lookup, and make the layout endpoint
   version-aware so wallets and scripts can build correct transactions.
5. **Keep the migration self-healing.** Widen the columns on every start and
   avoid migration-number collisions.

## 9. Open questions

- The branch currently uses 8 GiB as the initial cap. Should it stay at 8 GiB
  until transport work lands, or be raised to the 16 GiB receiver-buffer ceiling
  after live testing?
- Should raising the peer receive buffer be per-message-type (metadata only) or
  global? What memory budget per peer is acceptable?
- Is compact binary metadata acceptable as a fork-gated format, or should JSON
  remain the only metadata encoding?
- Which PiB-scale design is preferred: hierarchical manifests, Merkle/indexed
  chunks, or a hybrid?
- How should chunk indexes and counts be widened without breaking existing
  databases and API responses?
- What is the minimum live-node testing required before raising the cap beyond
  the current tested range?
