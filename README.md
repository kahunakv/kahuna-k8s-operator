# Kahuna Kubernetes Operator (Alpha)

A Kubernetes operator for [Kahuna](https://github.com/kahunakv/kahuna). Kahuna is a distributed
key/value store, lock manager and sequencer. It uses the Raft consensus protocol.

The operator creates Kahuna clusters, and it adds and removes nodes safely. A Kahuna cluster changes
its members one at a time, and each change needs agreement from a majority of nodes. A plain
StatefulSet cannot do this. [Concepts](docs/concepts.md) explains why.

## Quick start

You need a Kubernetes cluster, `kubectl` and `helm`.

1. Install the operator:

   ```bash
   helm install kahuna-operator ./charts/kahuna-operator \
     --namespace kahuna-system --create-namespace
   ```

2. Put a PKCS#12 keystore in a Secret. Each node needs it for TLS. To let cert-manager make the
   keystore, see [TLS](docs/tls.md).

   ```bash
   kubectl create secret generic kahuna-tls --from-file=certificate.pfx=/path/to/certificate.pfx
   ```

3. Create a cluster:

   ```yaml
   apiVersion: kahuna.kahunakv.io/v1alpha1
   kind: KahunaCluster
   metadata:
     name: kahuna
   spec:
     replicas: 3        # 3 nodes tolerate one failure. 2 is rejected.
     partitions: 3      # you cannot change this later
     storage:
       data:
         size: 100Gi
     tls:
       secretRef:
         name: kahuna-tls
   ```

4. Wait until `PHASE` is `Running`:

   ```
   $ kubectl get kahunacluster
   NAME     DESIRED   READY   VOTERS   PHASE     AGE
   kahuna   3         3       3        Running   12m
   ```

Before you upgrade the chart, read the CRD caveat in the [chart README](charts/kahuna-operator/README.md).
Helm does not upgrade CRDs.

## What the operator does

| Function | Description |
|---|---|
| Provisions | Creates the Services, PVCs, ConfigMap, PodDisruptionBudget and StatefulSet. |
| Bootstraps | Starts all founding nodes together. Shows `Running` when all nodes vote in the cluster. |
| Scales | Adds or removes one node at a time. Each node leaves the cluster before the operator deletes its pod. |
| Autoscales | Optional. Changes the node count with write traffic. |
| Backs up | Optional. Makes scheduled full and incremental backups to a shared volume or a Google Cloud Storage bucket. |
| Upgrades | Restarts one node at a time. Stops when the cluster membership is not stable. |
| Reports | Shows the members and the `Available`, `Progressing` and `RosterConverged` conditions in `status`. |

## Documentation

| Page | Content |
|---|---|
| [Concepts](docs/concepts.md) | Terms, and the design rules of the operator |
| [Configuration](docs/configuration.md) | Server flags, fields you cannot change, supported Kahuna versions |
| [TLS](docs/tls.md) | Keystore setup, with or without cert-manager |
| [Autoscaling](docs/autoscaling.md) | Scale on write traffic |
| [Backups](docs/backups.md) | Scheduled backups, volume and bucket requirements, restore |
| [Operations](docs/operations.md) | Procedures and diagnosis for a running cluster |
| [Limitations](docs/limitations.md) | Known gaps and missing features |
| [Development](docs/development.md) | Build, test and run the operator locally |
| [Helm chart](charts/kahuna-operator/README.md) | Chart values, upgrades and uninstall |
