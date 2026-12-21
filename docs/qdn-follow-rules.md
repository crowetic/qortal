# Selective QDN follows

Follow a name using the existing followed names list. Add optional restrictions
to `settings.json` and restart Core to apply them. For example, this configuration
automatically downloads Alice's publications under 10 MiB, Bob's images only,
and Carol's websites under 2 MiB.

```json
{
  "storagePolicy": "FOLLOWED_OR_VIEWED",
  "followRules": [
    { "name": "Alice", "sizeUnderBytes": 10485760 },
    { "name": "Bob", "services": ["IMAGE"] },
    { "name": "Carol", "services": ["WEBSITE"], "sizeUnderBytes": 2097152 }
  ]
}
```

Merge these fields into your existing settings. Keep one rule per name.
Names match case-insensitively. Specify a positive byte threshold, a nonempty
list of exact Core service names, or both. When both are present the publication
must satisfy both conditions. A size equal to the threshold fails the check,
as does a missing or nonpositive size when a threshold applies.

## Scope

* A rule only restricts automatic payload downloads in `FOLLOWED` and
  `FOLLOWED_OR_VIEWED`. A rule alone never follows a name. Unfollowing leaves
  the rule dormant until the name is followed again. Removing a rule restores
  unrestricted following for that name.
* Blocked names, public/private settings and available storage still take
  precedence. `ALL` continues to mirror all eligible publications. `VIEWED`
  and `NONE` do not start downloading followed publications.
* Core checks the declared transaction payload size before fetching. A PUT and
  each PATCH are evaluated separately. A small update can qualify even when
  its base does not. This setting cannot bound the total bytes for a name,
  the unpacked size, or the cost of building a resource on demand.
* Existing files, cleanup rules, manual requests, metadata discovery,
  notifications and followed-only searches are unaffected.

To verify a rule, compare the data monitor for two new publications from the
same followed name on opposite sides of the threshold. The background scan
reports `excluded by follow rule` for a rejected publication. To roll back,
remove `followRules` and restart Core.
