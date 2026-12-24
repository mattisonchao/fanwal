# Skills

User guides for fanwal, one folder per topic.

- [getting-started](getting-started/SKILL.md): open a log, append, read with cursors, a replication follower's cursor (ack and rewind), trim (by hand or up to the applied offset), hooks, truncate and delete. A runnable example.
- [architecture](architecture/SKILL.md): how writes, the cache, cursors and segment files work, and what to tune.
- [metrics](metrics/SKILL.md): export a log's metrics through OpenTelemetry; every metric and attribute.
- [formats](formats/SKILL.md): the two segment formats, V1 and V2, and moving a log from V1 to V2.
- [migrating](migrating/SKILL.md): moving from 0.5 to 0.6: every removed API and what replaces it.
