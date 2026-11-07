# Development

## Prerequisites

- Go, Docker and `make`
- [Kind](https://kind.sigs.k8s.io/), to run a local Kubernetes cluster
- `kubectl` and `helm`

## Commands

```bash
make test                                    # unit tests and envtest
make test-e2e                                # e2e tests; creates and deletes its own Kind cluster
make helm-lint                               # copy the generated CRD and RBAC to the chart, then lint
make docker-build IMG=kahuna-operator:dev
kind load docker-image kahuna-operator:dev --name <cluster>
make install                                 # install the CRDs
make deploy IMG=kahuna-operator:dev
kubectl apply -f config/samples/kahuna_v1alpha1_kahunacluster.yaml
```

## Run the operator in the cluster

The operator connects to nodes by pod IP. Your computer cannot reach pod IPs in a Kind cluster, so
`make run` cannot read the roster. Deploy the operator in the cluster, or use a port-forward.

## Build a Kahuna image

```bash
cd ../kahuna && docker build -f docker/Dockerfile.standalone -t kahunakv/kahuna:dev .
```

The standard single-node image works as a cluster member. The operator replaces the entrypoint of
the image with its own startup script.

## What the e2e tests verify

`make test-e2e` runs 9 specs on a Kind cluster, with the published `kahunakv/kahuna` image. A run
takes approximately 8 minutes. CI runs the tests on each push and pull request.

- Bootstrap to 3 Voters in approximately 20 seconds, with exactly one StatefulSet revision.
- A key/value write and read through the client Service.
- A scale from 3 to 5 nodes, one node at a time. The existing pods do not restart. Both new nodes
  start with `--join-existing`.
- A scale from 5 to 3 nodes, one node at a time. Each node leaves through `POST /v1/cluster/leave`
  before the operator removes its pod.
- A rolling upgrade, one pod at a time, with 3 Voters during the full upgrade and 0 restarts.
- Data written before the scale is readable after the scale from 3 to 5 to 3.
- The API server rejects `replicas: 2` and a change to `partitions`.
- A replication factor on a cluster that started with 3 nodes. Each data partition gets a replica
  set. After a scale to 4 nodes, each partition has exactly 3 Voters.
- cert-manager issues a PKCS#12 keystore with a generated password. The cluster bootstraps from it
  in less than 40 seconds, with `KeystoreReady=True`.
