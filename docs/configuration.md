# Configuration

## Server flags

Typed fields set the important server flags: `spec.raft`, `spec.transactions`, `spec.workers` and
`spec.storage`. All tuning fields are optional. If you omit a field, the operator does not pass the
flag, and the server default applies.

For a flag without a typed field, use `spec.extraArgs`. The operator adds these values after all
other flags:

```yaml
spec:
  extraArgs: ["--max-concurrent-sessions", "1"]
```

A configuration change restarts the pods one at a time. A change to `replicas` does not restart
pods.

## Fields you cannot change

The API server rejects a change to these fields. CEL rules in the CRD do this check, so no webhook is
necessary.

| Field | Reason |
|---|---|
| `spec.partitions` | The server builds the partition map once, at bootstrap. |
| `spec.storage.backend`, `.revision`, `.walBackend`, `.walRevision` | A change makes the existing data unreadable. |

## Server version

The operator needs **Kahuna 1.8.1 or later**:

- From 1.8.x, a configured keystore turns off all plaintext listeners unless
  `--allow-plaintext-listener` is set. The probes and the operator use the plaintext port, so the
  operator always sets this flag.
- An older server stops at startup, because it does not know that flag.

`spec.image` defaults to `kahunakv/kahuna:1.21.4`, not to `latest`. A `latest` tag restarts the
cluster at each registry push. Also, the operator generates flags for a specific version. Change the
tag only after you compare the flags with that release.

The default applies only when you create a cluster. An existing cluster keeps its image until you
change it. Before an upgrade, read the upgrade notes of each release between the two versions. For
example, Kahuna 1.15.6 adds default limits on client input and connections. It also marks each
RocksDB store with the Raft endpoint of its node, so a store cannot move to a different node.

Three changes between 1.17.3 and 1.21.4 can affect an upgrade:

- **Do not upgrade from a version before 1.10.1 directly to 1.19.0 or later.** From 1.19.0, a server
  writes settled transactions in a form that a server before 1.10.1 reads incorrectly. During the
  rolling restart, the old nodes can lose committed values without an error. Upgrade to 1.17.3 first.
  When `status.currentImage` shows 1.17.3, upgrade to the newer version.
- From 1.18.2, `--kv-write-precise-wake` is on by default and takes `true` or `false`. If `extraArgs`
  contains the bare flag, remove it before the upgrade.
- From 1.20.0, a server can abort a transaction whose session was lost. A server before 1.20.0 does not
  check the age of the transaction when it applies that abort, so the setting must be off while the two
  versions run together. When you upgrade from a version before 1.20.0, change the image and add the
  flag in the same edit:

  ```yaml
  spec:
    image: kahunakv/kahuna:1.21.4
    extraArgs: ["--lost-session-presumed-abort", "false"]
  ```

  Do not add the flag before you change the image: an older server does not know it and stops at
  startup. When `status.currentImage` shows the new version, remove the flag. This restarts the nodes
  one more time. An upgrade from 1.20.2 does not need the flag.

Some flags depend on the version in the image tag:

| Field | Kahuna 1.16.9 and later | Older |
|---|---|---|
| `raft.enableCheckQuorum` | `--raft-enable-check-quorum true` or `false`. The bare flag stops the server. | The bare flag for `true`. `false` has no effect. |
| `backup.gcs` | Needs 1.16.3 or later. | The node does not start. |

The operator cannot read the version of an image without a release tag, for example `latest`, a
branch build or a digest. It uses the flags of the newest release for such an image.

## Related pages

- [TLS](tls.md)
- [Autoscaling](autoscaling.md)
- [Backups](backups.md)
