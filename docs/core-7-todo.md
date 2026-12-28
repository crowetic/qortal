# Core 7.0 backlog

## QDN

- [ ] **Restore incremental PATCH updates for every multi-file resource.**
  When a website, app or other multi-file publication changes, a node with
  the previous version should reuse unchanged files and download only new
  and changed file contents plus the metadata needed to apply the update.

### PATCH implementation and acceptance checks

Automatic publishing currently selects PUT in `ArbitraryDataTransactionBuilder`.
`ArbitraryDataWriter` rejects PATCH and `ArbitraryDataBuilder` expects a single
PUT. Address publishing, reconstruction, mirroring and retention together.

- [ ] Compare against the prior revision. Represent additions, edits, deletions
  and renames, including nested paths and binary files. Avoid resending identical
  content for a rename. Choose a fresh PUT when a delta would cost more.
- [ ] Identify the exact base revision and verify the reconstructed result.
  Preserve the last usable version on interruption or an invalid update.
  Define bounded update chains and a recovery path for missing bases.
- [ ] Have cold nodes fetch the required base and missing updates. Preserve
  dependencies during cleanup and handle restarts, chain reorganizations
  and compatibility with existing PUT-only publications and clients.
- [ ] Update [mirroring](qdn-mirroring.md) previews and budget admission to
  include only missing dependencies. Count each locally held layer once.
- [ ] Measure network transfers on two nodes. Mirror a site containing 100 files,
  edit one file, then verify that the other 99 file payloads never cross the
  network again. Compare the final file tree byte-for-byte with a clean build.
  Repeat for a non-website multi-file service, a cold node, multiple updates,
  a deleted file, a rename, an interrupted transfer and an unavailable base.

## Native finality research

- [ ] Run the [native finality study](native-finality-plan.md) on an isolated
  devnet. Compare two-, three- and five-block voting intervals independently
  of reward distribution. Publish the safety assumptions, recovery results
  and measured costs before proposing any consensus change.

This backlog item covers research only. Activation has no assigned release.
