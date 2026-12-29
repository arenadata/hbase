<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-->

# Backup creation metadata

FULL and INCREMENTAL backups can store a creation-time snapshot in both
`backup:system` and the image's `.backup.manifest`. The manifest travels with the
backup directory. Older backups remain readable without conversion.

The snapshot records the explicitly selected backup set name, source cluster ID,
creator, source, HBase and backup-client versions, description and labels.
The recorded set name remains available even after the set is deleted.

## Enable metadata writes

`hbase.backup.metadata.write.enabled` defaults to `false`. First upgrade the
backup client and protocol modules used by every producer, maintenance CLI and
active or standby HMaster. Then set this property to `true` in the effective
HBase configuration of each producer. To record a cluster display name, set
`hbase.backup.source.cluster.name`. This setting controls
`labels["source_cluster_name"]` even when a caller supplies that key. The
writer replaces it with the configured name or omits it when the setting is blank.

Older code can discard metadata when merge, partial deletion or HMaster truncate
rewrites a catalog record or manifest. Keep metadata writes disabled until these
writers are upgraded. Turning the flag off stops new metadata; keep compatible
writers for backups that already contain it.

With writes disabled, HBase rejects an explicit description or any caller-supplied
label before the backup starts. A backup without either can run and omits the
creation metadata.
Cluster ID and HBase version are optional: a failed or slow cluster-metrics
lookup leaves them absent without failing the backup.

## Create and inspect

After enabling writes, create a backup using an existing backup set:

```sh
hbase backup create full hdfs:///backups/payments -s payments \
  --description 'Before month-end close' --label team=finance --label env=prod
hbase backup create incremental hdfs:///backups/payments -s payments \
  --description 'After month-end close' --label team=finance
hbase backup describe <backup_id> --show-metadata
hbase backup history -p hdfs:///backups/payments --show-metadata
```

The native CLI records `source=CLI` and the current Hadoop user. The historical
set name is captured only when the caller explicitly supplies a backup set;
selecting the same tables with `-t` does not infer a set name. Filesystem history
reads metadata from the image manifests and skips `.tmp` and directories without
a published manifest.

With metadata enabled, the CLI and Java API add the reserved label
`backup_set_instance_id` when the requested tables match the named set before
incremental expansion. If the selection is stale or the client cannot verify
the set, the backup can still record the requested name without a UUID.
Explicit table lists have no set identity.

HBase assigns a UUID on first registration in `meta:uuid` on the existing
`backupset:<name>` row. Editing the table list preserves the UUID. Deleting
the set removes its UUID, so a new set with the same name gets a new identity.
Existing backups retain their original metadata. If the metadata family uses
a finite TTL, an edit that updates only the tables can leave the list visible
after its UUID expires. The next registration assigns a new UUID.

The description accepts up to 1,024 UTF-16 code units. CLI `--label` and Java
`BackupMetadata.Builder.putLabels` write to the same `labels` map. Keys are
case-sensitive, must be nonblank and cannot contain `=`. Values must be nonempty.
The CLI splits each `--label` at the first `=`, so `--label team=a=b` stores
`a=b` as its value. The CLI rejects duplicate keys.

This Java request sets the same label as `--label team=finance`.

```java
BackupMetadata metadata = BackupMetadata.newBuilder()
    .putLabels("team", "finance")
    .build();
requestBuilder.withMetadata(metadata);
```

Merge retains the surviving image's metadata. Each ancestor keeps its own
metadata in its own manifest; dependent-image references do not duplicate it.
ADH stores metadata in field 1000 of both the catalog record and the manifest
image, leaving low field numbers available for upstream. Catalog and manifest
rewrites preserve unknown protobuf fields.

## Incremental backups after TRUNCATE

With backups enabled, `BackupMasterObserver` marks the FULL base of a truncated
table in each backup root. The marker applies to the entire image. The image
remains restorable at its original point in time.

An INCREMENTAL request covers the live tables in the root's incremental set,
even if the caller names only one of them. Under the native backup lock the
client selects the latest COMPLETE FULL for each of these tables. A failed FULL,
a FULL in another root or a FULL of an unrelated table cannot replace a marked
base. If any selected base is marked, the default client takes a FULL of the
expanded set. To reject the request with `IncrementalBackupsDisallowedException`
and require an explicit FULL, set the following option in the Java request.

```java
BackupRequest request = new BackupRequest.Builder()
    .withBackupType(BackupType.INCREMENTAL)
    .withTargetRootDir("hdfs:///backups/payments")
    .withFailOnDisallowedIncrementals(true)
    .build();
admin.backupTables(request);
```

For example, take a FULL of `ledger`, then a separate FULL of `payments` in
the same root. Truncate `payments` and take a new FULL of `payments`. The next
incremental still needs older WAL files for `ledger`. Replaying those files for
`payments` could bring back rows deleted by TRUNCATE. HBase groups tables by
their last WAL checkpoint on each RegionServer and replays only the files needed
by each group. Distinct checkpoints can require additional WALPlayer and DistCp
jobs. After a successful incremental the tables share the new checkpoints.

If the tables have checkpoints for different sets of RegionServers, take one
FULL of all live tables in the root's incremental set before retrying. A server
missing from one table's checkpoint has no reliable lower bound for that table.
If a selected WAL moves, the reader also checks the archive. A missing input
fails the backup even when `wal.input.ignore.missing.files` is enabled for other
jobs. A permanently lost WAL requires a new FULL from verified source data.

### Catalog compatibility and rollback

The marker lives in `backup:system`, row `session:<backupId>`, column
`session:context`. It is independent of `hbase.backup.metadata.write.enabled`.
The portable `.backup.manifest` does not carry it.

| BackupInfo input | Result |
| --- | --- |
| Neither flag present | No recorded restriction |
| Only `disallowFurtherIncrementals` (14) or `incremental_backup_disallowed` (1001) | Use the stored boolean |
| Both flags present | Either true blocks the incremental. Conflicting values produce a warning. |
| Apache field 14 (repeated string) | Preserve the WAL paths as unknown fields. They do not set the flag. |

This transition release writes both boolean fields on ordinary catalog writes.
Reading a row leaves its value and TTL unchanged. No catalog scan, manifest
conversion or backup data rewrite is required for the upgrade.

1. Pause scheduled and manual backup operations, merge, delete, repair and
   TRUNCATE. Wait for running operations to finish.
2. Upgrade `hbase-backup` and `hbase-protocol-shaded` together on active and
   standby masters and on client hosts. Rebuild applications embedding
   `hbase-backup-shaded`. Restart processes using these libraries.
3. Check a FULL, TRUNCATE, strict incremental rejection, replacement FULL,
   incremental and restore on an isolated table before resuming jobs.

Older ADH readers that support the field 14 boolean can read dual-written
records. Rolling back also restores their older base selection and WAL replay
behavior. Take a fresh FULL of the entire affected set before resuming
incrementals on those versions. Use readers that also preserve field 1000
if creation metadata is enabled. Existing incorrect incrementals cannot be
repaired by changing the catalog flag. Validate suspect recovery points against
known data and start a new chain from verified source data.

Apache HBASE-30322 assigns fields 14–17 to incremental backup data. When merging
that schema, keep the upstream numbers, read legacy field 14 **varints** from
unknown fields, and write the ADH flag only at 1001. Once a writer can emit
1001 alone, this transition release is the oldest rollback target for the flag.

## Regression checks

Run the focused tests with the module's JUnit Jupiter provider.

```sh
tests=TestBackupMetadata,TestFullBackupSet,TestBackupSystemTable,TestOfflineBackupHistory
tests="$tests,TestMapReduceRestoreToOriginalSplitsJob,TestRestoreToolSnapshotSplits"
tests="$tests,TestBackupInfoWireCompatibility,TestBackupTruncateUpgrade"
tests="$tests,TestDisallowIncrementalBackups,TestIncrementalBackupManager"
mvn -B -ntp -pl hbase-backup -am -Dhadoop.profile=3.0 \
  -Dtest="$tests" -Dsurefire.failIfNoSpecifiedTests=false package
```

They cover legacy catalog and manifest fixtures, metadata preservation during
record rewrites and merge, CLI labels, disabled writes, offline history and
multi-region restore layout and split boundaries. Mini-cluster tests exercise
concurrent UUID registration, set edits and recreation, and a full backup and
restore of a named set. They also verify pre-upgrade catalog rows, strict
rejection, automatic FULL fallback and restoration across a TRUNCATE when
tables in a shared root have different WAL checkpoints.

## Shaded client

The Hadoop 3 profile of `hbase-backup-shaded` bundles the ADH 4.5 Ozone filesystem
client `org.apache.ozone:ozone-filesystem-hadoop3:2.1.2.1-4.5.0-2`, including the
`o3fs` and `ofs` providers. Build it with the same native backup and protocol code:

```sh
mvn -B -ntp -pl hbase-shaded/hbase-backup-shaded -am \
  -Dhadoop.profile=3.0 -DskipTests package
```
