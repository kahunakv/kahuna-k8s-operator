# Limitations

## Known gaps

- **No admin key.** Kahuna 1.15 can require an admin key for node removal, backups and other
  cluster operations. The operator cannot send this key. Do not set `--admin-api-key-file` in
  `extraArgs`. If you do, the server answers the leave and backup calls of the operator with 401.
  Scale-down then stops, and backups fail. Without the key, any client that can reach the client
  port can do these operations. Each node logs a warning at startup. Use a NetworkPolicy to limit
  access to that port.
- **A node that was away for a long time can fail to rejoin.** The cluster deletes old Raft log
  entries (compaction). If the node needs deleted entries, it cannot catch up. Load a recent backup
  on the node first. See section 8 of the
  [cluster membership operations guide](https://github.com/kahunakv/kahuna/blob/main/docs/cluster-membership-operations-guide.md).
- **No Prometheus endpoint.** Kahuna gives metrics only as JSON at `/v1/dashboard/metrics`. The
  autoscaler reads that endpoint. Thus the chart has no ServiceMonitor.
- **New nodes do not start from a backup.** A new node starts empty. The leader sends it a snapshot
  and the recent log. Kahuna 1.12.3 can load a node from a backup
  (`--pitr-bootstrap-from latest`), but only from a backup that holds all partitions. Kahuna 1.12.5
  and later make such backups with a replication factor. The operator does not use this feature
  yet.
- **Backups go only to a shared volume.** The standard server has no GCS backup provider (Kahuna
  task `19b5142e`). Thus a bucket cannot hold backups yet.
- **`nodeId` shows 0 for founding members.** Kommander makes the first roster from discovery, which
  gives endpoints but not node IDs. A founding node never sends the Join call that replaces the 0
  (`RaftSystemCoordinator.cs:469`). This is intentional in Kahuna and has no effect, because the
  roster and the operator use endpoints. The 0 shows in `kahuna.control --cluster-members` and in
  `status.members[].nodeID`.

## Not implemented

- Restore, as a CRD or as a field. The server has a `/v1/restore` endpoint.
- Backups to GCS, and new nodes that start from these backups. The server must support GCS first.
