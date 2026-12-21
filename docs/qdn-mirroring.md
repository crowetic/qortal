# QDN mirroring

Mirroring automatically fetches eligible publications from selected names.
Choose `MIRRORED_OR_VIEWED` (default) or `MIRRORED` as the Core
`storagePolicy`. The older `FOLLOWED_OR_VIEWED` and `FOLLOWED` spellings
still work. `ALL` ignores selective mirroring rules. `VIEWED` and `NONE`
do not automatically fetch mirrored publications.

## Management API

All calls use Core's protected API. Send the configured `X-API-KEY` header
and use `Content-Type: application/json` for policy updates.

| Request | Result |
| --- | --- |
| GET /mirroring | Complete editable policy including its revision |
| POST /mirroring | Replace the complete policy and return the saved revision and rules |
| GET /mirroring/names | Distinct names from all `followedNames*` lists, including paused names |
| POST /mirroring/names?name=Alice | Add Alice to the primary list and return current membership as a boolean |
| DELETE /mirroring/names?name=Alice | Remove Alice from the primary list and return current membership across all lists |
| GET /mirroring/effective/Alice | Filters inherited by Alice, independent of membership, blocks and storage policy |

To start a restricted mirror, read the current policy, edit it, save it and
then add the name. This order avoids an unrestricted download window. Use
the revision from GET. HTTP 409 means another client saved first. Read again
and reapply your edits. An omitted name in a replacement loses its override.
Rules alone never add names. Changes apply to subsequent download decisions
without a restart. Already queued or active transfers may finish.

Here is a complete first save for an empty configuration. Alice mirrors
images with identifiers starting with `travel-` from the last 30 days,
under 5 MiB per publication. Bob is paused. Other mirrored names inherit
the 10 MiB limit and video exclusion.

```json
{
  "version": 1,
  "revision": 0,
  "defaults": {
    "sizeUnderBytes": 10485760,
    "excludeServices": ["VIDEO"]
  },
  "profiles": {
    "recent-images": {
      "services": ["IMAGE"],
      "maxAgeDays": 30
    }
  },
  "names": {
    "Alice": {
      "profile": "recent-images",
      "identifierPrefix": "travel-",
      "sizeUnderBytes": 5242880
    },
    "Bob": { "enabled": false }
  }
}
```

## Rule resolution

Start with defaults, apply the selected profile, then apply per-name values.
Each supplied field replaces the inherited value, including lists. Omitted
or null fields inherit. Only names can reference profiles. Names and profile
keys match case-insensitively. All resulting conditions must pass.

* `enabled` defaults to true. False pauses automatic downloads. An explicit
  true can override an inherited false.
* `services` and `excludeServices` are nonempty lists of exact Core service
  names. Exclusion wins when a service appears in both.
* `identifierPrefix` is case-sensitive and requires a matching identifier.
* `maxAgeDays` is a positive number of rolling 24-hour periods measured from
  the publication timestamp. The cutoff itself qualifies.
* `sizeUnderBytes` is a positive, exclusive limit. Unknown and nonpositive
  sizes and unsupported updates are skipped for selective downloads.
  Core measures the declared payload size of the newest PUT. The limit
  does not bound reconstructed size, total disk use or manual downloads.

Paused names retain membership. Removing a name leaves its rules available
for reuse. A true DELETE result means another list still mirrors the name.
Removing membership can affect ordinary cleanup under `MIRRORED`. Pausing
or tightening rules does not itself delete existing content.

Blocks, global storage and public/private checks still apply. Metadata,
manual requests, notifications and the legacy `followedonly` search parameter
retain their existing behavior.

## Compatibility and recovery

Membership shares the original `followedNames` list with older clients.
Core initially reads legacy `followRules` from settings. The first policy
save writes the supplied document under `<listsPath>/.mirroring/policy.json`.
That file takes precedence on subsequent starts. Legacy settings must still
be valid. Core refuses to load an invalid policy instead of silently dropping
restrictions.

After installing an updated Core, verify GET /mirroring, membership and the
effective filters. Compare publications on either side of a cutoff in the
data monitor. To undo a policy edit, resubmit the prior document with the
current revision. To return to legacy settings, stop Core, move the policy
file outside the lists directory, verify the legacy settings and restart.
Before downgrading Core, use the legacy storage policy spellings and review
any restrictions the older version cannot enforce.

## Per-name budgets and previews

Set `budgetBytes` on defaults, a profile or an individual name. The value
is a nonnegative byte count. Zero stops new automatic payload downloads.
An inherited budget applies separately to each name using that profile.
Omit the field at every level for unlimited mirroring under the usual node
storage checks.

Use the same protected API to estimate a name before adding it.

| Request | Result |
| --- | --- |
| GET /mirroring/preview?name=Alice | Estimate using the current policy |
| POST /mirroring/preview?name=Alice | Estimate using a proposed complete policy without saving it |

For example, POST this candidate to preview a 1 GiB budget for Alice.

```json
{
  "version": 1,
  "revision": 0,
  "defaults": {},
  "profiles": {},
  "names": { "Alice": { "budgetBytes": 1073741824 } }
}
```

Both calls leave membership, policy, reservations and transfer queues alone.
The response includes the effective rule, policy revision and separate flags
for membership, blocking, selective storage mode and global storage availability.
The estimate models selective mirroring if enabled for that name. A blocked
or inactive name can therefore show potential downloads even though actual
downloads remain subject to all normal checks.

* `resources` counts the newest publication per service and identifier.
  `localResources` counts complete local PUT heads. `skipped` groups the other
  excluded heads by reason.
* `localBytes` charges the declared size of all complete local hashed payloads
  for the name, including older versions and manually viewed data.
  `pendingBytes` counts outstanding reservations that are still missing.
* `selectedResources` and `additionalBytes` estimate new downloads.
  The newest eligible publications get first choice. A publication that
  cannot fit is skipped so a smaller one can still be selected. Exact fits
  qualify. `remainingBytes` reports unallocated capacity after selection.
  Without a budget, the budget and remaining fields are omitted.
* A fresh PUT replaces the previous version. This Core build cannot reconstruct
  PATCH publications. The preview flags them as unsupported updates. See the
  [Core 7.0 backlog](core-7-todo.md) for incremental updates.

The budget is an admission estimate. It does not delete data or cap physical
disk usage. Complete files and complete chunk sets count once per signature.
Partial transfers are estimated at their full declared size when selected.
Metadata, filesystem overhead and extracted copies are outside this estimate.
Two background scanners share in-memory reservations for 15 minutes to allow
asynchronous transfers to finish. Failed requests may temporarily consume
that allowance. Restarting clears reservations. Manual downloads, late arrivals
and other writes can exceed a budget. Subsequent scans account for completed
payloads before admitting further downloads.
