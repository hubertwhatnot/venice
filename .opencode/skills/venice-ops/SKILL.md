---
name: venice-ops
description:
  Use when operating or auditing a Venice cluster on Kubernetes - listing/creating/updating stores, checking partitions,
  compression or push duration, fetching records, running push jobs, cloning stores across data-prod/data-stage, or
  needing the venice-client pod, controller URL, cluster name, or kubectl context
---

# Venice Ops via venice-client

## Overview

All ops run through the `venice-client-0` pod in the `venice` k8s namespace. Admin operations go to the controller;
reads go through the router.

## Environment

| What           | Value                                                |
| -------------- | ---------------------------------------------------- |
| Client pod     | `venice-client-0` (namespace `venice`)               |
| Controller URL | `http://venice-controller:5555`                      |
| Cluster name   | `venice-cluster0`                                    |
| ZooKeeper      | `venice-zookeeper.venice.svc.cluster.local:2181`     |
| Router         | `venice-router:7777`                                 |
| Admin tool jar | `/opt/venice/bin/venice-admin-tool-all.jar` (on pod) |

### Fabrics

Every value above is **identical in both fabrics**. The only thing that selects a fabric is the kubectl context:

| Fabric     | kubectl context                   |
| ---------- | --------------------------------- |
| data-stage | `use1-data-stage-eks-01-eng-user` |
| data-prod  | `use1-data-prod-eks-01-eng-user`  |

**Pass `--context` on every command when more than one fabric is in play.** A bare `kubectl exec` targets the current
context, which is often data-prod. Copy-pasteable commands with no `--context` are how you mutate prod while believing
you're in stage.

Shell aliases (from `~/.aliases` on the workstation):

```bash
venice-client            # interactive shell into venice-client-0
venice-pf                # port-forward router to localhost:7777
venice-controller <N>    # shell into venice-controller-N
venice-server <N>        # shell into venice-server-N
venice-zookeeper <N>     # shell into venice-zookeeper-N
```

## Non-interactive commands (for agents/scripts)

Wrap everything in `kubectl exec`:

```bash
kubectl exec venice-client-0 -n venice -- <command>
```

The examples in this section omit `--context` for brevity and therefore target the **current** context. Add
`--context <ctx>` (see Fabrics above) to every one of them before running anything that mutates.

### Admin tool shorthand

```bash
ADMIN='java -jar /opt/venice/bin/venice-admin-tool-all.jar --url http://venice-controller:5555 --cluster venice-cluster0'
```

### List stores

```bash
kubectl exec venice-client-0 -n venice -- java -jar /opt/venice/bin/venice-admin-tool-all.jar \
  --list-stores --url http://venice-controller:5555 --cluster venice-cluster0
```

### Describe store (partition count, quotas, versions)

```bash
kubectl exec venice-client-0 -n venice -- java -jar /opt/venice/bin/venice-admin-tool-all.jar \
  --describe-store --url http://venice-controller:5555 --cluster venice-cluster0 --store <store>
```

First `"partitionCount"` in output is the store-level setting; later ones are per-version.

`--describe-store` does **not** include schemas. Use `--schemas` for those.

### Update store (e.g. partition count)

```bash
kubectl exec venice-client-0 -n venice -- java -jar /opt/venice/bin/venice-admin-tool-all.jar \
  --update-store --url http://venice-controller:5555 --cluster venice-cluster0 --store <store> \
  --partition-count 10
```

Other common flags: `--storage-quota -1`, `--incremental-push-enabled true`, `--read-quota <n>` (reads/sec, takes effect
immediately).

**Note:** partition count changes apply to the NEXT pushed version; existing versions keep their old count.

### Helper scripts on the pod (`/opt/venice/`)

| Script                 | Usage                                                           | Purpose                           |
| ---------------------- | --------------------------------------------------------------- | --------------------------------- |
| `create-store.sh`      | `<url> <cluster> <store> <key-schema-file> <value-schema-file>` | **demo only — see warning below** |
| `fetch.sh`             | `<router-url> <store> <key>`                                    | single-key read via thin client   |
| `fast-client-fetch.sh` | `<store> <key>`                                                 | read via fast client (uses zk)    |
| `run-vpj.sh`           | `<vpj-properties-file>`                                         | run a Venice Push Job             |
| `avro-to-json.sh`      | `<file.avro>`                                                   | dump avro file as JSON            |

**Do not use the pod's `/opt/venice/create-store.sh` for real stores.** It is the upstream OSS quickstart demo helper,
and after `--new-store` it unconditionally runs:

```
--update-store --storage-quota -1 --incremental-push-enabled true
```

An unlimited storage quota and incremental push force-enabled match almost no real store. It takes no flags to opt out.
Use `--new-store` plus your own `--update-store` instead (see the pre-creating section below), or
`venice-tools/create-store.sh` for a fresh store with a placeholder schema.

Worked example (verified; use `http://` scheme for the router, `bash` prefix works regardless of exec bits):

```bash
kubectl exec venice-client-0 -n venice -- bash /opt/venice/fetch.sh \
  http://venice-router:7777 <store> <key>
# prints key=..., value=... (value=null if key absent)
```

Sample data and configs live in `/opt/venice/sample-data/` (`batch-push-data`, `inc-push-data`, `schema`,
`single-dc-configs`, `multi-dc-configs`).

## Pre-creating a store in prod based on stage

Cloning an existing stage store into prod before anything is pushed to it. Do not use `create-store.sh` for this — it
hardcodes `--storage-quota -1 --incremental-push-enabled true`, which contradicts most stage stores.

Set these once:

```bash
STAGE=use1-data-stage-eks-01-eng-user; PROD=use1-data-prod-eks-01-eng-user
JAR=/opt/venice/bin/venice-admin-tool-all.jar
A=(--url http://venice-controller:5555 --cluster venice-cluster0)   # array, not a string
STORE=<store>
```

`A` must be a bash/zsh **array** expanded as `"${A[@]}"`. An unquoted string `A="--url ... --cluster ..."` does not
word-split in zsh — the admin tool receives it as one giant argument and fails.

**1. Read the source config and confirm the target is absent.** Abort if the target exists — this recipe assumes
creation, and `--update-store` on a live store is a different, riskier operation.

```bash
kubectl --context $STAGE exec venice-client-0 -n venice -- java -jar $JAR --describe-store "${A[@]}" --store $STORE

kubectl --context $PROD exec venice-client-0 -n venice -- java -jar $JAR --describe-store "${A[@]}" --store $STORE \
  2>/dev/null | grep -q STORE_NOT_FOUND && echo "absent, safe to create" || echo "ALREADY EXISTS - STOP"
```

Use the `grep -q` form, not a bare `grep errorType` — `errorType` is present in both the found and not-found responses
(as `null` when the store exists), so it exits 0 either way and silently fails to abort.

**2. Copy the schemas out of stage exactly.** Retyping them by hand is how namespaces, docstrings, and field defaults
silently drift. Pipe them straight from the stage controller onto the prod pod:

```bash
schema() {  # schema <store> <key|value>
  kubectl --context $STAGE exec -i venice-client-0 -n venice -- python3 - "$1" "$2" <<'PY'
import json,sys,urllib.request
S,W=sys.argv[1],sys.argv[2]; C="http://venice-controller:5555"; CL="venice-cluster0"
g=lambda u:json.load(urllib.request.urlopen(u,timeout=30))
L=g(f"{C}/leader_controller?cluster_name={CL}")["url"]
if W=="key":
    sys.stdout.write(g(f"{L}/get_key_schema?cluster_name={CL}&store_name={S}")["schemaStr"])
else:
    v=sorted(g(f"{L}/get_all_value_schema?cluster_name={CL}&store_name={S}")["schemas"],key=lambda x:int(x["id"]))
    assert len(v)==1, f"{len(v)} value schemas {[x['id'] for x in v]}: --add-schema ids 2+ after creating"
    sys.stdout.write(v[0]["schemaStr"])
PY
}
schema $STORE key   | kubectl --context $PROD exec -i venice-client-0 -n venice -- tee /tmp/ks.avsc
schema $STORE value | kubectl --context $PROD exec -i venice-client-0 -n venice -- tee /tmp/vs.avsc
```

The assert is the guard: if it trips, the store has multiple value schemas. `--new-store` registers only id 1, so
`--add-schema` the rest in id order after step 3.

**3. Create with `--owner` set at creation** (otherwise the owner becomes whoever ran the command):

```bash
kubectl --context $PROD exec venice-client-0 -n venice -- java -jar $JAR --new-store "${A[@]}" \
  --store $STORE --owner <stage-owner> \
  --key-schema-file /tmp/ks.avsc --value-schema-file /tmp/vs.avsc
```

**4. Apply every setting in ONE `--update-store`.** Set them explicitly rather than trusting the target cluster's
defaults to match the source cluster's — cluster defaults differ between fabrics and drift over time. Setting a value
that is already correct is a no-op, so over-specifying is safe; under-specifying is silent breakage.

REQUIRED — the value for each of these comes from step 1's output, never from memory. This table is the high-risk
subset, not the complete set of settable fields; step 5's diff is the authority on completeness:

| Setting                 | Flag                                      | Read from field                        |
| ----------------------- | ----------------------------------------- | -------------------------------------- |
| Partitions              | `--partition-count`                       | `partitionCount`                       |
| Read quota / RCU        | `--read-quota`                            | `readQuotaInCU`                        |
| Size cap                | `--storage-quota`                         | `storageQuotaInByte`                   |
| Batch get limit         | `--batch-get-limit`                       | `batchGetLimit`                        |
| Compression             | `--compression-strategy`                  | `compressionStrategy`                  |
| Client decompression    | `--client-decompression-enabled`          | `clientDecompressionEnabled`           |
| Access control          | `--access-control`                        | `accessControlled`                     |
| Read compute            | `--read-computation-enabled`              | `readComputationEnabled`               |
| Write compute           | `--write-computation-enabled`             | `writeComputationEnabled`              |
| Chunking                | `--chunking-enabled`                      | `chunkingEnabled`                      |
| Auto schema register    | `--auto-schema-register-push-job-enabled` | `schemaAutoRegisterFromPushJobEnabled` |
| Backup strategy         | `--backup-strategy`                       | `backupStrategy`                       |
| Backup retention        | `--backup-version-retention-day`          | `backupVersionRetentionMs` ÷ 86400000  |
| Replication factor      | `--replication-factor`                    | `replicationFactor`                    |
| Bootstrap timeout       | `--bootstrap-to-online-timeout`           | `bootstrapToOnlineTimeoutInHours`      |
| Max record size         | `--max-record-size-bytes`                 | `maxRecordSizeBytes`                   |
| Compaction              | `--enable-compaction`                     | `compactionEnabled`                    |
| Storage node read quota | `--storage-node-read-quota-enabled`       | `storageNodeReadQuotaEnabled`          |
| Incremental push        | `--incremental-push-enabled`              | `incrementalPushEnabled`               |
| Native replication      | `--native-replication-enabled`            | `nativeReplicationEnabled`             |
| Active/active           | `--active-active-replication-enabled`     | `activeActiveReplicationEnabled`       |

`compressionStrategy` is the one that bites: the cluster default is `NO_OP`, but many stores are `GZIP`. Omit the flag
and you get a silently different store that still passes a casual eyeball check.

```bash
kubectl --context $PROD exec venice-client-0 -n venice -- java -jar $JAR --update-store "${A[@]}" \
  --store $STORE \
  --partition-count <n> --read-quota <n> --storage-quota <n> --batch-get-limit <n> \
  --compression-strategy <s> --client-decompression-enabled <b> --access-control <b> \
  --read-computation-enabled <b> --write-computation-enabled <b> --chunking-enabled <b> \
  --auto-schema-register-push-job-enabled <b> --backup-strategy <s> --backup-version-retention-day <n> \
  --replication-factor <n> --bootstrap-to-online-timeout <n> --max-record-size-bytes <n> \
  --enable-compaction <b> --storage-node-read-quota-enabled <b> --incremental-push-enabled <b> \
  --native-replication-enabled <b> --active-active-replication-enabled <b>
```

**5. Verify with a normalized full-config diff — not a spot check of the fields you remember setting.** The point is to
catch the settings you _didn't_ think about.

```bash
vdump() {  # vdump <context> <store>
  kubectl --context "$1" exec -i venice-client-0 -n venice -- python3 - "$2" <<'PY'
import json,sys,urllib.request
S=sys.argv[1]; C="http://venice-controller:5555"; CL="venice-cluster0"
g=lambda u:json.load(urllib.request.urlopen(u,timeout=30))
L=g(f"{C}/leader_controller?cluster_name={CL}")["url"]
s=g(f"{L}/store?cluster_name={CL}&store_name={S}")["store"]
drop={"versions","currentVersion","largestUsedVersionNumber","largestUsedRTVersionNumber",
      "latestVersionPromoteToCurrentTimestamp","coloToCurrentVersions","kafkaBrokerUrl",
      "reservedVersion","lowWatermark","previousCurrentVersion","storeDeadStatusReasons"}
for k in sorted(s):
    if k not in drop: print(k,"=",json.dumps(s[k],sort_keys=True))
print("KEY_SCHEMA =",g(f"{L}/get_key_schema?cluster_name={CL}&store_name={S}")["schemaStr"])
for v in sorted(g(f"{L}/get_all_value_schema?cluster_name={CL}&store_name={S}")["schemas"],key=lambda x:int(x["id"])):
    print("VALUE_SCHEMA",v["id"],"=",json.dumps(json.loads(v["schemaStr"]),sort_keys=True))
PY
}
diff <(vdump $STAGE $STORE) <(vdump $PROD $STORE)
```

The dropped fields are per-version or cluster-scoped and are _expected_ to differ; everything else must match.

**Pass criterion: the diff contains exactly one hunk, `partitionCount`** (or is empty, if you weren't changing
partitions). Any other hunk is a miss — feed it back into another `--update-store` and re-diff. Do not report the store
as done before the diff is clean.

One round is usually enough, because the step-4 table covers the fields that differ from cluster defaults. If extra
hunks do appear, they are fields the table doesn't cover; two need value-less flags rather than `--flag <value>`:

| Extra hunk                                                        | Fix                                              |
| ----------------------------------------------------------------- | ------------------------------------------------ |
| `storeMetaSystemStoreEnabled` / `storeMetadataSystemStoreEnabled` | `--disable-meta-store`                           |
| `daVinciPushStatusStoreEnabled`                                   | `--disable-davinci-push-status-store`            |
| anything else                                                     | the matching `--update-store` flag from `--help` |

### Gotchas

- `backupVersionRetentionMs` is milliseconds; `--backup-version-retention-day` takes days. 604800000 → `7`.
- Don't set `--num-versions-to-preserve` when the source reads `0`; `0` is the "unset" sentinel and the flag may reject
  it. The step 5 diff confirms it landed as `0`.
- `--get-store-acl` returns HTTP 501 on these clusters — no ACL authorizer is wired up. `accessControlled: true` is just
  the `--access-control` store flag; there is no principal list to copy.
- `kafkaBrokerUrl` legitimately differs between fabrics. It is cluster-derived, not settable per store.
- Partition count on a not-yet-pushed store needs no repartition dance — the "applies to the NEXT pushed version" caveat
  is satisfied trivially because version 1 doesn't exist yet.
- If the store will be loaded by `WhatnotVenicePushJob --entityType=ONE_KEY`, that job flips the store to hybrid +
  incremental push on its first push. Mirror stage now; expect those two fields to change later.

## Verification pattern

Always check before and after a mutating change:

```bash
# before + after each update (grep for the field you changed, e.g. partitionCount, readQuotaInCU):
kubectl exec venice-client-0 -n venice -- java -jar /opt/venice/bin/venice-admin-tool-all.jar \
  --describe-store --url http://venice-controller:5555 --cluster venice-cluster0 --store <store> \
  2>/dev/null | grep -m1 <field>
```

## Audit Venice entities in data-prod

Use this workflow when asked to audit/propose improvements for all production entities. It is read-only through the
report; mutations require a second, explicit approval with selected stores/settings.

The repo-local script combines store configuration from the controller with each current version's latest completed
record in `venice_system_store_push_job_details_store`:

```bash
python3 .opencode/skills/venice-ops/scripts/audit-prod.py > /tmp/venice-prod-audit.md
```

It always uses context `use1-data-prod-eks-01-eng-user`; do not edit the script to rely on the current kubectl context.

### Audit rules

| Finding                 | Exact rule                                                                                                             | Source                          |
| ----------------------- | ---------------------------------------------------------------------------------------------------------------------- | ------------------------------- |
| Slow push               | current version's `jobDurationInMs > 600000`                                                                           | `PushJobDetails` system store   |
| Under-partitioned       | store-level configured `partitionCount < 10`                                                                           | controller `/store` response    |
| Ineffective compression | store compression is not `NO_OP`, valid counters exist, and `1 - totalCompressedValueBytes / totalRawValueBytes < 20%` | store config + `PushJobDetails` |
| Large value             | latest completed push has `largestUncompressedValueSizeBytes > 409600` (400 KiB)                                       | `PushJobDetails`                |

- Audit user stores only; exclude names beginning `venice_system_store_`.
- `partitionCount` means the store setting for the _next_ pushed version, not a current version's physical partition
  count.
- Missing/negative push byte counters are `n/a`, not zero; do not make a compression recommendation from them.
- Negative savings means compression increased size and should be prioritized for a `NO_OP` experiment.
- Missing/negative maximum-value counters are `n/a`; exactly 400 KiB is not a finding.
- Use `totalCompressedValueBytes`; strategy-specific counters such as `totalGzipCompressedValueBytes` may be zero even
  when GZIP was used.
- This workflow evaluates the latest/current completed push only, not currently running pushes.

### Required output

Return the generated Markdown report, which includes:

1. Summary counts.
2. Slow-push table, sorted by duration descending.
3. Under-partitioned table, sorted by partition count then store.
4. Ineffective-compression table, worst savings first.
5. Large-value table, largest value first, including store, version, partitions, maximum KiB, records, and raw GiB.
6. Evidence-based suggestions.
7. This exact safety state: `No changes were made.`

### Suggestions and approval gate

- For `<10` partitions, suggest `--partition-count 10`; prioritize stores that are also slow or large.
- For compression savings below 20%, suggest testing `NO_OP` on the next version; never claim it will improve
  performance without a measured follow-up push.
- For slow pushes already at 10+ partitions, separate writer time from ingestion/status-polling time using
  `overallStatus` before suggesting more partitions.
- Large-value findings are informational and do not generate mutation commands.
- Present the exact proposed store names, old/new values, and commands. Ask for explicit approval of selected rows.
- After approval, re-read each store immediately before mutation, apply only approved changes with explicit
  `--context use1-data-prod-eks-01-eng-user`, and verify each changed field afterward.
- Never infer approval from the audit request itself.

Fixture check (no cluster access):

```bash
python3 .opencode/skills/venice-ops/tests/test_audit_prod.py
```

## Common mistakes

- Running admin tool from the workstation: controller is only reachable in-cluster (or via port-forward). Use the client
  pod.
- Forgetting `--cluster venice-cluster0`: admin tool errors without it.
- Expecting existing versions to repartition after `--update-store --partition-count`: they don't; only the next push
  picks it up.
- `[WARN] Running admin tool without SSL` is normal for this cluster; not an error.
