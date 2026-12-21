# QDN mirroring and legacy follow rules

See [QDN mirroring](qdn-mirroring.md) for the live API, profiles, filters,
storage policy names and migration instructions.

Existing settings such as the following still seed the mirroring policy
until the first API save. Membership remains in the existing name lists.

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
