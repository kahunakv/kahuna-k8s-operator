# Autoscaling

Autoscaling is optional. The operator adds or removes nodes based on write traffic. It keeps the node
count between a minimum and a maximum. It changes one node at a time.

For the terms on this page, see [Concepts](concepts.md#terms). For procedures and diagnosis, see
[Operations](operations.md).

## Example

```yaml
spec:
  replicas: 4            # start size only, when autoscaling is on
  replication:
    factor: 3            # 1 to 3 copies of each data partition
  autoscaling:
    minReplicas: 3
    maxReplicas: 9
    targetWritesPerSecond: 2000   # direct writes per node
    targetQueueDepth: 32          # pending client proposals per node
    # scaleUpStabilizationSeconds: 60
    # scaleDownStabilizationSeconds: 300
    # tolerancePercent: 10
```

## How the operator decides

1. It reads `GET /v1/dashboard/metrics` on each ready node.
2. It calculates two signals, as an average per node:
   - The write rate, from `kahuna.kv.write.admitted`. This counts direct writes only.
     Transactional writes show in the queue depth.
   - The queue depth, from `raft.executor.client_queue_depth`.
3. It calculates a recommended size: current size × (largest signal ÷ its target). A value inside
   the tolerance band causes no change. This is the same rule that the HorizontalPodAutoscaler uses.
4. It waits until the recommendation stays the same for the full stabilization window.
5. It adds or removes one node.
6. It waits until the step is complete before it starts a new window.

A step is complete when all of these conditions are true:

- The roster is converged.
- No partition copy is in transit.
- No partition copy is on a node that left.
- Each node holds some data partitions. The operator waits a maximum of 5 minutes for this
  condition. The server rebalancer can stop before each node has data, for example when there are
  more nodes than partition copies.

To remove a node, the autoscaler uses the same steps as a manual scale-down. See
[Concepts](concepts.md#design-rules), rule 8.

## Status

`status.autoscaling` shows the decision: `desiredReplicas`, `recommendedReplicas`, the measured
signals and the window timestamps. While autoscaling is on, the operator ignores `spec.replicas`
after the first pass. If you remove `spec.autoscaling`, `spec.replicas` sets the size again.

The `AutoscalingLimited` condition tells why the autoscaler does not scale.

## Why `replication` is necessary

Without a replication factor, each node holds each partition. Then a new node adds one more copy of
all data and one more voter on each write. Cost increases, but write capacity does not.

With `factor: 3`, the operator sets these server flags:

| Flag | Purpose |
|---|---|
| `--raft-replication-factor 3` | Keeps 3 copies of each data partition. |
| `--raft-enable-placement-rebalancer` | Moves partition copies to new nodes. Without it, a new node gets no data. |
| `--raft-max-concurrent-replica-transfers 4` | Moves data faster than the server default. |
| `--raft-max-replica-moves-per-pass 8` | Moves data faster than the server default. |
| `--raft-replica-count-deadband 0` | Fills new nodes fully. |

With the server defaults, a new node got few partitions after 15 minutes and stayed underfilled.
If data movement slows client traffic too much, override these flags in `extraArgs`.

## Turn on a factor for an existing cluster

You can set a factor at any cluster size, at creation or later. Some partitions then start with a
copy on every node. Kahuna 1.12.3 and later convert these partitions to the factor. Older servers do
not convert them.

While any data partition has a copy on every node, the operator does not grow the cluster past 3
nodes. `AutoscalingLimited` shows this limit. On Kahuna 1.12.3 and later, the limit stops after some
rebalancer passes. On an older server, the limit stays until you create the cluster again with more
nodes than the factor.

## When the autoscaler holds

The autoscaler does not guess signals. It does not scale, and it sets `AutoscalingLimited`, when it
cannot read the metrics of a ready node. This includes `--disable-dashboard` in `extraArgs`. It never
scales down with metrics from only some nodes, because the missing node can be the leader with the
load.
