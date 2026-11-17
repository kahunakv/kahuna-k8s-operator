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

Or, keep the backups in a Google Cloud Storage bucket. Then no volume is shared:

```yaml
spec:
  backup:
    schedule: "0 2 * * *"
    incrementalSchedule: "*/15 * * * *"
    gcs:
      bucket: acme-kahuna-backups
      # prefix: prod/kahuna/             # default: <namespace>/<name>/
      # credentialsSecretRef: {name: kahuna-gcs-key, key: key.json}   # default: workload identity
      # options:
      #   gcs.deletion-policy-reaction: fail
    retention:
      maxChains: 7
```

Set `volume` or `gcs`, not both. See [Google Cloud Storage](#google-cloud-storage).

## Backup types

| Type | API call | Content |
|---|---|---|
| Full | `POST /v1/backups/coordinated` | All partitions at one point in time. |
| Incremental | `POST /v1/backups/incremental` | The log written after the last backup. |

A *chain* is one full backup and the incrementals that follow it.

## How the operator runs backups

1. All nodes read one backup catalog: a shared volume that each node mounts at `/backup/<name>`, or
   a prefix in a bucket.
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
backup that a different node writes to the shared volume or bucket at the same time. The node that
makes a backup still does a cleanup after the backup.

## Volume

This section applies to `backup.volume`.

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

## Google Cloud Storage

With `backup.gcs`, each node loads the `gcs` backup target from the
[Kahuna.Storage.Gcs](https://github.com/kahunakv/kahuna-gcs) extension. All nodes read the catalog
in the bucket, so the cluster needs no ReadWriteMany volume. This needs **Kahuna 1.16.3 or later**.
With an older release tag in `image`, `BackupFailing` is `True` with reason `UnsupportedImage`, and
a node does not start with the gcs flags.

### Before you start

1. Make the bucket. Kahuna and the operator never make it. By default, Kahuna does not start unless
   the bucket has **uniform bucket-level access** and **public access prevention set to enforced**.
   See [bucket requirements](https://github.com/kahunakv/kahuna-gcs/blob/main/docs/bucket-requirements.md).
2. Give the nodes an identity with `storage.buckets.get` and the object permissions, for example
   `roles/storage.objectAdmin` and `roles/storage.legacyBucketReader` on the bucket. See
   [authentication](https://github.com/kahunakv/kahuna-gcs/blob/main/docs/authentication.md).
   - On GKE, use workload identity. Set `spec.serviceAccountName` to a Kubernetes service account
     that is bound to a Google service account.
   - Where workload identity is not available, put a service-account key file in a Secret and set
     `credentialsSecretRef`. The operator mounts it read-only and passes `gcs.credentials-path`.

A node that cannot use the bucket stops at startup with exit code 1. The last line of its log
starts with `Kahuna stopped because`. The operator rolls one node at a time, so only the first
node stops, and the rollout waits.

### The extension bundle

By default, an init container named `fetch-backup-extension` gets the bundle:

1. It downloads the `Kahuna.Storage.Gcs` package (1.16.3 by default) from nuget.org.
2. It refuses the package if its SHA-256 is not `extension.package.sha256`.
3. It keeps the package on the data volume, in `/storage/extensions`.
4. It extracts `tools/kahuna-extension/` into a volume that the server reads.

A node downloads the package only one time. A node that restarts uses its copy, so it starts
also when nuget.org is not available. A new node, or a new version, needs the package source.

To use a different package version, give its digest too:

```yaml
    gcs:
      bucket: acme-kahuna-backups
      extension:
        package:
          version: 1.17.0
          sha256: <sha256sum of the .nupkg>
          # url: https://mirror.example.com/kahuna.storage.gcs.1.17.0.nupkg
          # image: alpine:3.24.4         # needs sh, wget, sha256sum and unzip
```

The package must be built against a `Kahuna.Core` version that is equal to or lower than the
server version. If it is not, the node does not start, and its log names the two versions.

If the pods cannot get to nuget.org or a mirror, put the bundle in your own image and give its path.
Then no init container runs:

```yaml
spec:
  image: registry.example.com/kahuna-with-gcs:1.17.3
  backup:
    gcs:
      bucket: acme-kahuna-backups
      extension:
        assemblyPath: /opt/kahuna/backup-gcs/Kahuna.Storage.Gcs.dll
```

Keep the bundle folder as it is in the package: the DLL finds its dependencies through the
`.deps.json` file next to it.

The extension is fully trusted code. It runs in the server process with the privileges of the
server.

### Where the data goes

| Path | Content |
|---|---|
| `gs://<bucket>/<prefix>` | The manifests and artifacts. The default prefix is `<namespace>/<name>/`. Give each cluster a different prefix. |
| `/storage/backup-scratch` | A full backup before the upload. It is on the data volume, so RocksDB makes the checkpoint from hard links. Keep space for one full backup on the data volume. |
| `/storage/backup` | The node's own `--pitr-backup-dir`. The catalog is in the bucket, so this directory stays empty. |

### Other settings

Put other `gcs.*` keys of the
[configuration page](https://github.com/kahunakv/kahuna-gcs/blob/main/docs/configuration.md) in
`options`. Do not put `gcs.bucket`, `gcs.prefix` or `gcs.credentials-path` there. They have their
own fields. The server does not start if it does not know a `gcs.*` key.

If `extraArgs` also has `--extension-assembly` or `--extension-option`, for example for a storage
engine, the operator adds those values to its own. The server refuses a flag that is given two
times.

### Testing without Google Cloud

The e2e tests use [fake-gcs-server](https://github.com/fsouza/fake-gcs-server). The emulator
checks no access control, so turn off the bucket checks:

```yaml
      options:
        gcs.emulator-base-uri: http://fake-gcs.kahuna.svc.cluster.local:4443/storage/v1/
        gcs.require-uniform-bucket-level-access: "false"
        gcs.require-public-access-prevention: "false"
```

Do not use these options with a real bucket.

## What stays after you delete the cluster

The `<name>-backup` claim and the `<name>-backup-mac` Secret have no owner reference. Thus they stay
when you delete the `KahunaCluster` or remove `backup`. The objects in a bucket also stay. The
Secret holds the key that signs the backups. The server does not restore a signed backup without its
key.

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
