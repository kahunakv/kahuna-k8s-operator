# Concepts

This page explains the terms that the other pages use. It also explains the design rules of the
operator.

## Terms

| Term | Meaning |
|---|---|
| Kahuna | A distributed key/value store, lock manager and sequencer. |
| Node | One Kahuna server. The operator runs each node in one pod. |
| Raft | The consensus protocol that Kahuna uses. A change is final only when a majority of voters accept it. |
| Quorum | The majority of voters that must agree on a change. For 3 voters, the quorum is 2. |
| Roster | The list of cluster members that the cluster agreed on through Raft. Read it at `GET /v1/cluster/membership`. |
| Voter | A roster member that votes on every change. |
| Learner | A new roster member that receives data but does not vote yet. It becomes a Voter after it catches up. |
| Partition | One part of the key space. Each partition has its own Raft group. |
| Replication factor | The number of copies of each data partition (1 to 3). Without it, every node holds every partition. |
| Placement | The map of which node holds which partition copy. Read it at `GET /v1/cluster/placement`. |
| Rebalancer | The server process that moves partition copies between nodes. |
| Kommander | The Raft library inside Kahuna. |

## Why a plain StatefulSet is not sufficient

A Kahuna node gets its identity, its peer list and its join mode from startup flags. Each node gets
different values. Also, the cluster adds or removes one member at a time, and each change must keep a
quorum. The operator sets these flags and controls these changes.

## Design rules

Each rule prevents a specific failure. Do not change a rule without a test for that failure.

1. **The roster is the source of truth, not Kubernetes.** A running pod is not always a member. A
   roster entry can stay after its pod is gone. The operator gates each membership step on the
   roster. It matches members to pods by endpoint, not by node ID.
2. **The StatefulSet uses `podManagementPolicy: Parallel`.** With `OrderedReady`, pod-0 must be
   ready before pod-1 starts. But pod-0 is not ready until a quorum forms, and a quorum needs pod-1.
   Bootstrap then stops permanently.
3. **The peer Service uses `publishNotReadyAddresses: true`.** Peers must find each other in DNS
   before any of them is ready.
4. **`--initial-cluster` does not include the node itself.** Before the first roster exists,
   Kommander uses this list as its peer set. A self entry makes the quorum count wrong.
5. **The replica count is not in the pod template.** Pods read it from a `topology.env` file at
   startup. Thus a scale from 3 to 5 nodes does not restart the 3 existing nodes.
6. **`status.bootstrapSize` does not change after creation.** A node compares its ordinal with this
   number. A lower ordinal forms the cluster. A higher ordinal joins with `--join-existing` as a
   Learner.
7. **The liveness probe does not use `/v1/cluster/health`.** That endpoint returns 503 while a node
   is not yet a serving member. A restart does not fix that state. Liveness checks only that the
   server answers. Readiness checks membership.
8. **Scale-down removes the member before it deletes the pod.** The operator calls
   `POST /v1/cluster/leave` and waits until the cluster commits the removal. If the node does not
   answer, or it is the last voter, the scale stops. The operator never deletes a live member as a
   fallback.
9. **A step is complete when the data moved, not only when the roster changed.** Before the next
   membership change, the operator reads placement. It waits while a partition copy is in transit or
   is still on a node that left. Servers before 1.9.11 have no placement, so the operator uses the
   roster only. If the operator cannot read placement, it waits.
10. **The operator reads the `KahunaCluster` without the cache.** The autoscaler writes the chosen
    size to `status.autoscaling`. A cached read can be one write old. With an old size, the operator
    can grow the cluster again and bring back a node that it removed.
11. **`replicas: 2` is rejected.** Two voters have a quorum of 2, so they tolerate no failure.
12. **A change between 1 node and many nodes is rejected.** One node runs in standalone mode, with a
    different quorum model and disk identity. The standalone roster also shows two placeholder
    voters (`embedded-witness-N:0`). The operator ignores them.
