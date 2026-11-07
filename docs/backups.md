# Backups

Backups are optional. If you omit `spec.backup`, the cluster makes no backups.

## Example

```yaml
spec:
  backup:
    schedule: "0 2 * * *"                # full backups, cron, UTC unless CRON_TZ=<zone> is given
    incrementalSchedule: "*/15 * * * *"  # optional
    volume:
      claim:                             # or claimName: <existing ReadWriteMany claim>
        size: 100Gi
        storageClassName: filestore      # a class that supports ReadWriteMany
    retention:
      maxChains: 7
      # maxAge: 168h
      # maxBytes: 500Gi
    # clusterID: kv/kahuna               # default: <namespace>/<name>
    # macKeySecretRef: {name: my-key, key: key}
    # timeout: 1h
    # suspend: false
```

## Backup types

| Type | API call | Content |
|---|---|---|
| Full | `POST /v1/backups/coordinated` | All partitions at one point in time. |
| Incremental | `POST /v1/backups/incremental` | The log written after the last backup. |

A *chain* is one full backup and the incrementals that follow it.

## How the operator runs backups

1. All nodes mount one shared volume at `/backup/<name>`. Thus all nodes read one backup catalog.
2. The first full backup starts when the cluster is steady after you add `backup`.
3. After that, each backup type runs on its own schedule. Missed runs become one run, as with a
   CronJob.
4. Only the leader of the meta partition accepts a full backup. The operator tries each ready node
   until one node accepts.
5. The backup runs in the background. The operator gets the result on a later pass. Scaling and
   rollouts do not wait for backups.

A cluster is *steady* when all of these conditions are true:

- Bootstrap is complete.
- The roster is converged.
- All pods are ready with the current configuration and image.

When you turn on backups, the pods restart. The first backup waits until the restart is complete.

## Status and retries

`status.backup` shows the last backup ID and type, the schedule times, and the failures.

The `BackupFailing` condition is `True` while the last attempt failed. The operator tries a failed
backup again after a delay. The delay starts at 1 minute and doubles to a maximum of 30 minutes. If the
parent of an incremental is not in the catalog, the operator starts a new chain with a full backup.

Some refusals are temporary. The operator tries again after 15 seconds and does not count them as
failures:

| Refusal | Cause |
|---|---|
| `NotBackupCoordinator` | No node leads the meta partition yet, for example after bootstrap. |
| `CutUnverified` | The node became the leader a short time ago. |
| `TopologyChanged` | The cluster topology changed during the backup. |
| `PartitionCaptureFailed` | The data of one node did not arrive. |

During these retries, `BackupFailing` is `False` with reason `BackupWaiting`.
`status.backup.unclaimedSince` shows when the retries started. After 5 minutes without a
backup, the operator counts a failure.

## Retention

The `retention` fields set the `--backup-retention-*` server flags. The server deletes whole chains.
It always keeps the newest chain.

The operator turns off the periodic cleanup (`--backup-gc-interval 0`). That cleanup can delete a
backup that a different node writes on the shared volume at the same time. The node that makes a
backup still does a cleanup after the backup.

## Volume

A cluster with more than one node needs a **ReadWriteMany** volume, because all nodes mount it.

Most default StorageClasses are block storage and do not support ReadWriteMany. Examples are Kind
`local-path`, AWS EBS, GCE Persistent Disk and Azure Disk. Use a file storage class, for example NFS,
Filestore, EFS, Azure Files or CephFS. Or, put the name of your own claim in `claimName`.

The operator makes a claim with the name `<name>-backup`. It asks for ReadWriteMany, or for
ReadWriteOnce on a single-node cluster.

If the claim does not bind, no pod starts, and the cluster stays in bootstrap. The
`BackupVolumeReady` condition shows the cause, for example a `ProvisioningFailed` event. Until the
claim binds, the operator replaces it when `volume.claim` changes. Thus you can correct
`storageClassName` without a manual delete. After the claim binds, the operator does not change it.

### Volume on a single-node Kind cluster

Kind has only the `local-path` class. A hostPath volume gives a ReadWriteMany claim. This is correct
only because all pods run on one node. The e2e tests use this method.

```yaml
apiVersion: v1
kind: PersistentVolume
metadata:
  name: kahuna-backup
spec:
  capacity: {storage: 5Gi}
  accessModes: [ReadWriteMany]
  storageClassName: manual
  persistentVolumeReclaimPolicy: Retain
  hostPath: {path: /var/local/kahuna-backup, type: DirectoryOrCreate}
---
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: kahuna-backup
  namespace: kahuna
spec:
  accessModes: [ReadWriteMany]
  storageClassName: manual
  volumeName: kahuna-backup
  resources: {requests: {storage: 5Gi}}
```

Then set `spec.backup.volume.claimName: kahuna-backup`.

## What stays after you delete the cluster

The `<name>-backup` claim and the `<name>-backup-mac` Secret have no owner reference. Thus they stay
when you delete the `KahunaCluster` or remove `backup`. The Secret holds the key that signs the
backups. The server does not restore a signed backup without its key.

## Backups with a replication factor

This section applies when `replication.factor` is less than the maximum node count
(`autoscaling.maxReplicas`, or `replicas`). Then no node holds all partitions.

- Kahuna 1.12.5 and later make a full backup from the partitions of each node, at one point in time.
  The backup holds all partitions.
- An older server makes a backup of only the partitions on the node that makes it. Restore does not
  accept that backup.

Thus, when `image` has a release tag before 1.12.5, the operator makes no backups. `BackupFailing`
is then `True` with reason `UnsupportedImage`. The operator cannot read the version of an image
without a release tag, for example `latest`, a branch build or a digest. It makes backups with such
an image.

A backup also waits until all pods run the current `image`. During an image rollout, an older node
cannot send its partitions.

## Restore

The operator does not restore backups. Restore manually with the steps in the
[server backup guide](https://github.com/kahunakv/kahuna/blob/main/docs/backups-and-point-in-time-recovery-guide.md).

> **Security:** The backup endpoints have no authentication. Any client that can reach the plaintext
> port of a node can start a backup or read the catalog. Use a NetworkPolicy to limit access.
