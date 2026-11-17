/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// Tuning fields are pointers throughout: an unset field means "do not emit the flag" so the
// Kahuna server's own default applies. Mirroring defaults here would fork them silently the
// next time upstream changes one.

// StorageBackend selects a Kahuna persistence backend.
// +kubebuilder:validation:Enum=rocksdb;sqlite;memory
type StorageBackend string

const (
	StorageBackendRocksDB StorageBackend = "rocksdb"
	StorageBackendSQLite  StorageBackend = "sqlite"
	StorageBackendMemory  StorageBackend = "memory"
)

// ClusterPhase is a coarse, human-oriented summary of what the operator is currently doing.
// Conditions carry the precise state; this exists for `kubectl get`.
// +kubebuilder:validation:Enum=Pending;Bootstrapping;Running;ScalingUp;ScalingDown;Upgrading;Degraded
type ClusterPhase string

const (
	PhasePending       ClusterPhase = "Pending"
	PhaseBootstrapping ClusterPhase = "Bootstrapping"
	PhaseRunning       ClusterPhase = "Running"
	PhaseScalingUp     ClusterPhase = "ScalingUp"
	PhaseScalingDown   ClusterPhase = "ScalingDown"
	PhaseUpgrading     ClusterPhase = "Upgrading"
	PhaseDegraded      ClusterPhase = "Degraded"
)

// Condition types set by the operator.
const (
	// ConditionAvailable is true when a quorum of Voters is ready and serving.
	ConditionAvailable = "Available"
	// ConditionProgressing is true while the operator is mid-bootstrap, mid-scale, or mid-upgrade.
	ConditionProgressing = "Progressing"
	// ConditionRosterConverged is true when the committed Raft roster matches the desired replica set.
	ConditionRosterConverged = "RosterConverged"
	// ConditionDegraded is true when the cluster cannot reach or hold its desired state.
	ConditionDegraded = "Degraded"
	// ConditionAutoscalingLimited is true when the autoscaler wants a size it is not allowed to
	// reach: a bound, an unreadable signal, or a replication factor the cluster cannot yet honour.
	ConditionAutoscalingLimited = "AutoscalingLimited"
	// ConditionBackupFailing is true when the latest scheduled backup failed, or the backup schedule
	// cannot be parsed. It stays false while backups succeed or wait for the cluster to settle.
	ConditionBackupFailing = "BackupFailing"
	// ConditionBackupVolumeReady is true when the backup claim is bound and every node can mount it.
	// While it is false because the claim is not bound, no pod can start, and the message names the
	// cause, such as a provisioner that cannot give ReadWriteMany. Only a cluster that backs up to a
	// volume has it.
	ConditionBackupVolumeReady = "BackupVolumeReady"
)

// PVCRetentionPolicy controls what happens to a node's PersistentVolumeClaims when its pod is
// removed by a scale-down.
// +kubebuilder:validation:Enum=Retain;Delete
type PVCRetentionPolicy string

const (
	// PVCRetentionRetain keeps the PVCs so a re-scale-up reuses the data (and stays above the
	// Raft compaction floor). This is the default: deleting a Raft node's data is not reversible.
	PVCRetentionRetain PVCRetentionPolicy = "Retain"
	// PVCRetentionDelete reclaims the volumes when the node is scaled away.
	PVCRetentionDelete PVCRetentionPolicy = "Delete"
)

// VolumeSpec describes one PersistentVolumeClaim template.
type VolumeSpec struct {
	// size is the requested capacity for the volume.
	// +required
	Size resource.Quantity `json:"size"`

	// storageClassName selects the StorageClass. Unset uses the cluster default.
	// +optional
	StorageClassName *string `json:"storageClassName,omitempty"`

	// accessModes for the claim. Defaults to ReadWriteOnce.
	// +optional
	AccessModes []corev1.PersistentVolumeAccessMode `json:"accessModes,omitempty"`
}

// StorageSpec configures Kahuna persistence. The backend and revision fields are immutable:
// changing any of them on a live cluster makes existing data unreadable.
type StorageSpec struct {
	// backend is the KV/locks persistence backend (--storage). Immutable.
	// +kubebuilder:default=rocksdb
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="storage.backend is immutable"
	// +optional
	Backend StorageBackend `json:"backend,omitempty"`

	// revision is the on-disk storage revision (--storage-revision). Immutable.
	// +kubebuilder:default="v1"
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="storage.revision is immutable"
	// +optional
	Revision string `json:"revision,omitempty"`

	// walBackend is the Raft write-ahead-log backend (--wal-storage). Immutable.
	// +kubebuilder:default=rocksdb
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="storage.walBackend is immutable"
	// +optional
	WALBackend StorageBackend `json:"walBackend,omitempty"`

	// walRevision is the on-disk WAL revision (--wal-revision). Immutable.
	// +kubebuilder:default="v1"
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="storage.walRevision is immutable"
	// +optional
	WALRevision string `json:"walRevision,omitempty"`

	// data is the PVC template for the key-value/locks data directory.
	// +required
	Data VolumeSpec `json:"data"`

	// wal is an optional separate PVC template for the Raft WAL. Give the WAL its own (fast)
	// volume when write latency matters — WAL writes are fsync-bound. When omitted the WAL
	// lives in a subdirectory of the data volume.
	// +optional
	WAL *VolumeSpec `json:"wal,omitempty"`

	// syncWrites enables durable synchronous WAL writes. Defaults to true (the server default).
	// Setting it false emits --disable-wal-sync-writes: faster, but a node can lose recently
	// acknowledged writes on an unclean shutdown. Do not disable in production.
	// +optional
	SyncWrites *bool `json:"syncWrites,omitempty"`

	// directReads enables RocksDB direct-I/O reads. Defaults to true (the server default).
	// Set false (emits --disable-rocksdb-direct-reads) on CSI drivers that do not support O_DIRECT.
	// +optional
	DirectReads *bool `json:"directReads,omitempty"`

	// sharedMemory enables a single RocksDB block cache and write-buffer manager shared between
	// the KV backend and the Raft WAL. Requires both backends to be rocksdb.
	// +optional
	SharedMemory *bool `json:"sharedMemory,omitempty"`

	// sharedMemoryBudgetMB is the total shared RocksDB block-cache budget in MiB. With sharedMemory
	// on, it defaults to 320.
	// +kubebuilder:validation:Minimum=1
	// +optional
	SharedMemoryBudgetMB *int32 `json:"sharedMemoryBudgetMB,omitempty"`

	// sharedMemtableBudgetMB is the shared memtable sub-budget in MiB. Must be <= sharedMemoryBudgetMB.
	// With sharedMemory on, it defaults to 128, or to sharedMemoryBudgetMB when that is smaller.
	// +kubebuilder:validation:Minimum=1
	// +optional
	SharedMemtableBudgetMB *int32 `json:"sharedMemtableBudgetMB,omitempty"`

	// pvcRetentionPolicy decides whether a scaled-away node's volumes are kept or deleted.
	// +kubebuilder:default=Retain
	// +optional
	PVCRetentionPolicy PVCRetentionPolicy `json:"pvcRetentionPolicy,omitempty"`
}

// CertManagerIssuerRef points at a cert-manager Issuer or ClusterIssuer.
type CertManagerIssuerRef struct {
	// name of the issuer.
	// +required
	Name string `json:"name"`

	// kind of the issuer.
	// +kubebuilder:default=Issuer
	// +kubebuilder:validation:Enum=Issuer;ClusterIssuer
	// +optional
	Kind string `json:"kind,omitempty"`

	// group of the issuer.
	// +kubebuilder:default="cert-manager.io"
	// +optional
	Group string `json:"group,omitempty"`
}

// CertManagerSpec asks the operator to provision the keystore via cert-manager. The generated
// Certificate enables a PKCS#12 keystore and carries SANs for every pod's stable peer DNS name.
type CertManagerSpec struct {
	// issuerRef selects the issuer that signs the certificate.
	// +required
	IssuerRef CertManagerIssuerRef `json:"issuerRef"`

	// duration of the issued certificate.
	// +optional
	Duration *metav1.Duration `json:"duration,omitempty"`

	// renewBefore is how long before expiry cert-manager renews.
	// +optional
	RenewBefore *metav1.Duration `json:"renewBefore,omitempty"`
}

// TLSSpec configures the PKCS#12 keystore Kahuna binds for HTTPS and for the Raft port.
//
// TLS is not optional for a cluster: the Raft port is an HTTPS Kestrel port and inter-node gRPC
// speaks https:// by default, so a keystore must be present. Supply exactly one of secretRef or
// certManager.
// +kubebuilder:validation:XValidation:rule="has(self.secretRef) != has(self.certManager)",message="exactly one of tls.secretRef or tls.certManager must be set"
type TLSSpec struct {
	// secretRef names an existing Secret holding a PKCS#12 keystore.
	// +optional
	SecretRef *corev1.LocalObjectReference `json:"secretRef,omitempty"`

	// keystoreKey is the Secret key holding the PKCS#12 blob.
	// +kubebuilder:default="certificate.pfx"
	// +optional
	KeystoreKey string `json:"keystoreKey,omitempty"`

	// passwordSecretRef points at the keystore password. Omit for an unprotected keystore.
	// +optional
	PasswordSecretRef *corev1.SecretKeySelector `json:"passwordSecretRef,omitempty"`

	// certManager provisions the keystore through cert-manager instead of using an existing Secret.
	// +optional
	CertManager *CertManagerSpec `json:"certManager,omitempty"`

	// insecureSkipVerify disables peer certificate validation on the Raft transport
	// (--raft-allow-insecure-certificate-validation). Defaults to true, which is what a
	// self-signed in-cluster keystore needs. Set false when the issuer's CA is trusted by
	// the container image.
	// +kubebuilder:default=true
	// +optional
	InsecureSkipVerify *bool `json:"insecureSkipVerify,omitempty"`
}

// PortsSpec overrides the container ports. The Raft port must be one of the HTTPS ports —
// inter-node gRPC rides the HTTPS listener — so the operator always binds https and raft together.
type PortsSpec struct {
	// http is the client REST/gRPC plaintext port (--http-ports).
	// +kubebuilder:default=2070
	// +optional
	HTTP int32 `json:"http,omitempty"`

	// https is the client TLS port (--https-ports).
	// +kubebuilder:default=2071
	// +optional
	HTTPS int32 `json:"https,omitempty"`

	// internalHTTP is the secondary plaintext port bound alongside the Raft listener.
	// +kubebuilder:default=8081
	// +optional
	InternalHTTP int32 `json:"internalHTTP,omitempty"`

	// raft is the inter-node Raft port. Bound as an HTTPS port and passed as --raft-port.
	// +kubebuilder:default=8082
	// +optional
	Raft int32 `json:"raft,omitempty"`
}

// RaftSpec exposes the consensus, catch-up and failure-detector knobs that operators actually
// tune. Everything else on the Raft surface is reachable through extraArgs.
type RaftSpec struct {
	// heartbeatIntervalMs is the leader heartbeat interval (--raft-heartbeat-interval).
	// +optional
	HeartbeatIntervalMs *int32 `json:"heartbeatIntervalMs,omitempty"`

	// votingTimeoutMs is how long a vote round waits (--raft-voting-timeout).
	// +optional
	VotingTimeoutMs *int32 `json:"votingTimeoutMs,omitempty"`

	// startElectionTimeoutMs is the minimum election timeout (--raft-start-election-timeout).
	// +optional
	StartElectionTimeoutMs *int32 `json:"startElectionTimeoutMs,omitempty"`

	// endElectionTimeoutMs is the maximum election timeout (--raft-end-election-timeout).
	// +optional
	EndElectionTimeoutMs *int32 `json:"endElectionTimeoutMs,omitempty"`

	// enableCheckQuorum makes a leader that has lost contact with a majority step down
	// (--raft-enable-check-quorum). The server turns it on by default. Kahuna 1.16.9 and later take
	// both true and false; an older server can only be told true, so false has no effect there.
	// +optional
	EnableCheckQuorum *bool `json:"enableCheckQuorum,omitempty"`

	// gossipIntervalMs between roster/health gossip rounds (--raft-gossip-interval).
	// +optional
	GossipIntervalMs *int32 `json:"gossipIntervalMs,omitempty"`

	// gossipFanout is how many peers each gossip round contacts (--raft-gossip-fanout).
	// +optional
	GossipFanout *int32 `json:"gossipFanout,omitempty"`

	// pingTimeoutMs to wait for a direct SWIM ping reply (--raft-ping-timeout).
	// +optional
	PingTimeoutMs *int32 `json:"pingTimeoutMs,omitempty"`

	// indirectPingFanout is how many peers are asked to ping a suspect (--raft-indirect-ping-fanout).
	// +optional
	IndirectPingFanout *int32 `json:"indirectPingFanout,omitempty"`

	// suspicionTimeoutMs a member stays suspect before being declared dead
	// (--raft-suspicion-timeout). A dead verdict is irreversible — prefer generous values on
	// networks with latency spikes or nodes that pause under load.
	// +optional
	SuspicionTimeoutMs *int32 `json:"suspicionTimeoutMs,omitempty"`

	// deadMemberEvictionGraceMs of cushion before a dead member's removal is committed
	// (--raft-dead-member-eviction-grace). The operator also waits out this window during
	// scale-down, so raising it slows scale-down proportionally.
	// +optional
	DeadMemberEvictionGraceMs *int32 `json:"deadMemberEvictionGraceMs,omitempty"`

	// backfillThreshold is how far behind a follower may fall before catch-up starts
	// (--raft-backfill-threshold).
	// +optional
	BackfillThreshold *int32 `json:"backfillThreshold,omitempty"`

	// maxBackfillEntriesPerRound shipped per catch-up round (--raft-max-backfill-entries-per-round).
	// +optional
	MaxBackfillEntriesPerRound *int32 `json:"maxBackfillEntriesPerRound,omitempty"`

	// learnerPromotionLag is how close a Learner must get before promotion
	// (--raft-learner-promotion-lag).
	// +optional
	LearnerPromotionLag *int32 `json:"learnerPromotionLag,omitempty"`

	// learnerPromotionStableWindowMs it must stay caught up before promotion
	// (--raft-learner-promotion-stable-window).
	// +optional
	LearnerPromotionStableWindowMs *int32 `json:"learnerPromotionStableWindowMs,omitempty"`
}

// TransactionsSpec exposes the transaction timeout and admission-control knobs.
type TransactionsSpec struct {
	// defaultTimeoutMs for a transaction (--default-transaction-timeout).
	// +optional
	DefaultTimeoutMs *int32 `json:"defaultTimeoutMs,omitempty"`

	// defaultAdmissionWaitMs a caller queues for an admission slot (--default-admission-wait).
	// +optional
	DefaultAdmissionWaitMs *int32 `json:"defaultAdmissionWaitMs,omitempty"`

	// maxAdmissionWaitMs is the hard upper bound on any admission wait (--max-admission-wait).
	// +optional
	MaxAdmissionWaitMs *int32 `json:"maxAdmissionWaitMs,omitempty"`

	// maxConcurrentTransactions before further script transactions queue
	// (--max-concurrent-transactions). 0 means no limit.
	// +optional
	MaxConcurrentTransactions *int32 `json:"maxConcurrentTransactions,omitempty"`

	// maxConcurrentSessions is the ceiling on open interactive transaction sessions
	// (--max-concurrent-sessions). 0 means no limit.
	// +optional
	MaxConcurrentSessions *int32 `json:"maxConcurrentSessions,omitempty"`
}

// WorkersSpec sizes the per-subsystem actor worker pools.
type WorkersSpec struct {
	// locks worker count (--locks-workers).
	// +optional
	Locks *int32 `json:"locks,omitempty"`

	// keyValue worker count (--keyvalue-workers).
	// +optional
	KeyValue *int32 `json:"keyValue,omitempty"`

	// sequencer worker count (--sequencer-workers).
	// +optional
	Sequencer *int32 `json:"sequencer,omitempty"`

	// backgroundWriter worker count (--background-writer-workers).
	// +optional
	BackgroundWriter *int32 `json:"backgroundWriter,omitempty"`
}

// ReplicationSpec caps how many nodes hold each data partition.
//
// Without it every node holds every partition, so each node added is one more copy of all the
// data and one more voter on every write — the cluster gets more expensive without getting more
// write capacity. With it each partition lives on `factor` nodes and the placement rebalancer
// spreads the partitions across the rest.
type ReplicationSpec struct {
	// factor is the number of voter replicas of each data partition (--raft-replication-factor).
	// The system partition always spans every node regardless.
	//
	// A partition created while the cluster has no more nodes than the factor starts fully
	// replicated, as does every partition of a cluster that ran without a factor. Kahuna 1.12.3 and
	// later convert such a partition to a placed one; older servers never do, so on them a cluster
	// created with 3 nodes and factor 3 stays fully replicated.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=3
	// +required
	Factor int32 `json:"factor"`
}

// AutoscalingSpec lets the operator choose the node count from traffic.
//
// The operator steps one node at a time, and only once the roster has converged on the previous
// step, so a scale never stacks a second membership change on top of one still in flight. A
// signal must stay past its target for the whole stabilization window before a step is taken.
// +kubebuilder:validation:XValidation:rule="self.maxReplicas >= self.minReplicas",message="autoscaling.maxReplicas must be >= autoscaling.minReplicas"
// +kubebuilder:validation:XValidation:rule="has(self.targetWritesPerSecond) || has(self.targetQueueDepth)",message="autoscaling needs at least one of targetWritesPerSecond or targetQueueDepth"
type AutoscalingSpec struct {
	// minReplicas is the floor. It must be at least 3: one node runs in standalone mode and cannot
	// grow, and two nodes tolerate no failures.
	// +kubebuilder:validation:Minimum=3
	// +required
	MinReplicas int32 `json:"minReplicas"`

	// maxReplicas is the ceiling.
	// +kubebuilder:validation:Minimum=3
	// +required
	MaxReplicas int32 `json:"maxReplicas"`

	// targetWritesPerSecond is the direct key/value write rate each node should carry on average
	// (kahuna.kv.write.admitted). Transactional writes are not counted by that metric; use
	// targetQueueDepth to cover them.
	// +kubebuilder:validation:Minimum=1
	// +optional
	TargetWritesPerSecond *int32 `json:"targetWritesPerSecond,omitempty"`

	// targetQueueDepth is the number of client proposals each node should have waiting on average
	// across its partition executors (raft.executor.client_queue_depth). It reflects pressure from
	// every kind of write.
	// +kubebuilder:validation:Minimum=1
	// +optional
	TargetQueueDepth *int32 `json:"targetQueueDepth,omitempty"`

	// scaleUpStabilizationSeconds is how long load must stay above target before a node is added.
	// +kubebuilder:default=60
	// +kubebuilder:validation:Minimum=0
	// +optional
	ScaleUpStabilizationSeconds *int32 `json:"scaleUpStabilizationSeconds,omitempty"`

	// scaleDownStabilizationSeconds is how long load must stay below target before a node is
	// removed. Longer than the scale-up window on purpose: a removal costs a drain and a later
	// re-add costs a catch-up, so flapping is expensive.
	// +kubebuilder:default=300
	// +kubebuilder:validation:Minimum=0
	// +optional
	ScaleDownStabilizationSeconds *int32 `json:"scaleDownStabilizationSeconds,omitempty"`

	// tolerancePercent is the dead band around the target inside which no step is recommended.
	// +kubebuilder:default=10
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=100
	// +optional
	TolerancePercent *int32 `json:"tolerancePercent,omitempty"`
}

// BackupVolumeSpec selects the volume that holds the backup catalog. Every node mounts the same
// volume, because the catalog is whatever is in the backup directory: a node finds an incremental's
// parent, and lists backups, only from there. A volume per node would give each node a partial
// catalog, and an incremental taken on a node that did not take its parent would fail.
// +kubebuilder:validation:XValidation:rule="has(self.claimName) != has(self.claim)",message="exactly one of backup.volume.claimName or backup.volume.claim must be set"
type BackupVolumeSpec struct {
	// claimName names an existing PersistentVolumeClaim in the cluster's namespace. It must be
	// ReadWriteMany when the cluster has more than one node.
	// +kubebuilder:validation:MinLength=1
	// +optional
	ClaimName *string `json:"claimName,omitempty"`

	// claim asks the operator to create a PersistentVolumeClaim named <cluster>-backup. Access
	// modes default to ReadWriteMany, or to ReadWriteOnce for a single-node cluster, so the
	// StorageClass must support ReadWriteMany when the cluster has more than one node. Until the
	// claim binds, the operator replaces it when this spec changes. After it binds, the operator
	// does not change it. Deleting the KahunaCluster, or removing spec.backup, does not delete the
	// claim.
	// +optional
	Claim *VolumeSpec `json:"claim,omitempty"`
}

// BackupGCSSpec keeps the backups in a Google Cloud Storage bucket instead of on a shared volume. The
// server loads the gcs backup target from the Kahuna.Storage.Gcs extension (kahunakv/kahuna-gcs), and
// every node reads the one catalog in the bucket, so no volume is shared between the nodes.
//
// The bucket must exist, and the nodes' identity must be allowed to use it. With the default bucket
// checks, the bucket must also have uniform bucket-level access and enforced public access prevention.
// A node whose bucket fails a check does not start: the operator stops the rollout at that node.
// Needs Kahuna 1.16.3 or later.
// +kubebuilder:validation:XValidation:rule="!has(self.options) || self.options.all(k, k.startsWith('gcs.') && !(k in ['gcs.bucket', 'gcs.prefix', 'gcs.credentials-path']))",message="backup.gcs.options keys must start with gcs. and must not be gcs.bucket, gcs.prefix or gcs.credentials-path, which have their own fields"
type BackupGCSSpec struct {
	// bucket holds the manifests and the backup artifacts (gcs.bucket). Neither Kahuna nor the
	// operator creates it.
	// +kubebuilder:validation:MinLength=3
	// +kubebuilder:validation:MaxLength=222
	// +required
	Bucket string `json:"bucket"`

	// prefix starts the name of every object that the cluster writes (gcs.prefix). Defaults to
	// "<namespace>/<name>/", so clusters can share a bucket. Each cluster needs a prefix of its own:
	// a cluster never sees the objects of another prefix. Set it explicitly to keep the prefix when
	// you restore the backups into a cluster with a different name. "" is the bucket root.
	// +kubebuilder:validation:MaxLength=512
	// +optional
	Prefix *string `json:"prefix,omitempty"`

	// credentialsSecretRef names a Secret key that holds a service-account key file
	// (gcs.credentials-path). Unset uses Application Default Credentials, which is the better choice
	// where it works: on GKE, workload identity through spec.serviceAccountName.
	// +optional
	CredentialsSecretRef *corev1.SecretKeySelector `json:"credentialsSecretRef,omitempty"`

	// extension says where each node gets the Kahuna.Storage.Gcs extension bundle. Defaults to
	// package 1.16.3 from nuget.org.
	// +kubebuilder:default={package: {version: "1.16.3", sha256: "f1a5d83977ffa6f71f2f6efb6dea4ec43bc17423fd1743888119f17c51388973"}}
	// +optional
	Extension *BackupExtensionSpec `json:"extension,omitempty"`

	// options are further settings of the gcs target, passed as --extension-option key=value, such
	// as gcs.deletion-policy-reaction: fail. See the configuration page of kahuna-gcs for the keys.
	// The server refuses to start on a gcs.* key it does not know.
	// +optional
	Options map[string]string `json:"options,omitempty"`
}

// BackupExtensionSpec says where the nodes get an extension bundle: from a package that an init
// container fetches, or from the Kahuna image itself.
// +kubebuilder:validation:XValidation:rule="has(self.package) != has(self.assemblyPath)",message="exactly one of extension.package or extension.assemblyPath must be set"
type BackupExtensionSpec struct {
	// package is fetched by an init container when a pod starts.
	// +optional
	Package *ExtensionPackageSpec `json:"package,omitempty"`

	// assemblyPath is the path of the extension DLL inside spec.image, for an image that already
	// carries the bundle (the DLL, its .deps.json and its dependencies, in one directory). Nothing is
	// fetched. Use it where the pods cannot reach a package source.
	// +kubebuilder:validation:Pattern=`^/.+\.dll$`
	// +optional
	AssemblyPath string `json:"assemblyPath,omitempty"`
}

// ExtensionPackageSpec is a NuGet package that carries an extension bundle under
// tools/kahuna-extension/.
//
// An init container downloads the package the first time a node starts with it, checks its SHA-256,
// and keeps it on the node's data volume. A later start of the node checks the copy and does not
// download again, so a node restarts without the package source. The bundle is unpacked into a
// volume that lives as long as the pod.
type ExtensionPackageSpec struct {
	// version of the Kahuna.Storage.Gcs package. Kahuna refuses a package built against a newer
	// Kahuna.Core than the server's, so keep it at or below the server version.
	// +kubebuilder:validation:Pattern=`^[0-9]+\.[0-9]+\.[0-9]+([-+][0-9A-Za-z.-]+)?$`
	// +required
	Version string `json:"version"`

	// sha256 is the digest of the .nupkg file, in lowercase hexadecimal. A package with another
	// digest is refused and the node does not start. The extension is fully trusted code: it runs in
	// the server process with the server's privileges.
	// +kubebuilder:validation:Pattern=`^[0-9a-f]{64}$`
	// +required
	SHA256 string `json:"sha256"`

	// url to download the package from. Defaults to the nuget.org flat container URL of version.
	// Set it to use a mirror.
	// +kubebuilder:validation:Pattern=`^https?://`
	// +optional
	URL string `json:"url,omitempty"`

	// image runs the download. It needs sh, wget, sha256sum and unzip.
	// +kubebuilder:default="alpine:3.24.4"
	// +optional
	Image string `json:"image,omitempty"`
}

// BackupRetentionSpec bounds how many backups the server keeps. The server deletes whole chains
// (a full backup and the incrementals on top of it), and always keeps the newest chain. A bound
// that is not set does not apply. With no bound set, the server keeps every backup.
type BackupRetentionSpec struct {
	// maxChains keeps at most this many of the newest chains (--backup-retention-max-chains).
	// +kubebuilder:validation:Minimum=1
	// +optional
	MaxChains *int32 `json:"maxChains,omitempty"`

	// maxAge deletes a chain when its newest backup is older than this
	// (--backup-retention-max-age). It is rounded down to whole seconds.
	// +optional
	MaxAge *metav1.Duration `json:"maxAge,omitempty"`

	// maxBytes keeps the newest chains whose combined size stays within this budget
	// (--backup-retention-max-bytes).
	// +optional
	MaxBytes *resource.Quantity `json:"maxBytes,omitempty"`
}

// BackupSpec turns on scheduled backups to a volume that every node shares, or to a Google Cloud
// Storage bucket.
//
// Full backups are coordinated: the server takes them at one cut time that is the same for every
// partition. Incremental backups add the log written since the latest backup. Under a replication
// factor no node needs to host every partition: Kahuna 1.12.5 and later compose the backup from
// each node's share of the partitions, so it covers every partition. An older server's backup
// holds only the partitions that the node taking it hosts, and restore and seeding refuse it, so
// the operator takes no backup when spec.image names a release before 1.12.5 and the cluster can
// have more nodes than the factor.
//
// Adding, removing or changing anything here except the schedules and suspend changes the server
// command line, which rolls the cluster one node at a time.
// +kubebuilder:validation:XValidation:rule="has(self.volume) != has(self.gcs)",message="exactly one of backup.volume or backup.gcs must be set"
type BackupSpec struct {
	// schedule is when to take a full backup, in cron format ("0 2 * * *", "@daily"). Times are UTC
	// unless the schedule starts with CRON_TZ=<zone>. The first full backup runs as soon as the
	// cluster is steady after backups are turned on.
	// +kubebuilder:validation:MinLength=1
	// +required
	Schedule string `json:"schedule"`

	// incrementalSchedule is when to take an incremental backup on top of the latest backup, in the
	// same format. Unset means full backups only. Each incremental must start within the server's
	// PITR window (--pitr-window, 1 hour by default) of its parent, or the server takes a full
	// backup in its place.
	// +optional
	IncrementalSchedule string `json:"incrementalSchedule,omitempty"`

	// suspend stops new scheduled backups. A backup already running continues.
	// +optional
	Suspend *bool `json:"suspend,omitempty"`

	// timeout bounds one backup request. When it expires the operator cancels the request, and the
	// server stops the backup without publishing it.
	// +kubebuilder:default="1h"
	// +optional
	Timeout *metav1.Duration `json:"timeout,omitempty"`

	// volume is the shared volume that holds the backups. The server writes them under a
	// directory named after the cluster, so two clusters can share one claim. Set this or gcs.
	// +optional
	Volume *BackupVolumeSpec `json:"volume,omitempty"`

	// gcs keeps the backups in a Google Cloud Storage bucket. Set this or volume.
	// +optional
	GCS *BackupGCSSpec `json:"gcs,omitempty"`

	// clusterID is stamped into every backup (--pitr-backup-cluster-id). A node seeded from a backup
	// refuses a backup with a different id. Defaults to <namespace>/<name>. Set it explicitly to
	// keep the id when you restore the backups into a cluster with a different name.
	// +kubebuilder:validation:MaxLength=253
	// +optional
	ClusterID string `json:"clusterID,omitempty"`

	// macKeySecretRef points at the key that signs every backup manifest
	// (--pitr-backup-mac-key-file). When unset, the operator generates a random key in a Secret
	// named <cluster>-backup-mac. That Secret is not deleted with the KahunaCluster: without the key
	// the server refuses to restore or seed from the backups it signed.
	// +optional
	MACKeySecretRef *corev1.SecretKeySelector `json:"macKeySecretRef,omitempty"`

	// retention bounds how many backups the server keeps.
	// +optional
	Retention *BackupRetentionSpec `json:"retention,omitempty"`
}

// KahunaClusterSpec defines the desired state of a Kahuna cluster.
type KahunaClusterSpec struct {
	// replicas is the number of Kahuna nodes. Raft needs an odd count for a clean majority;
	// 3 tolerates one failure, 5 tolerates two.
	//
	// 2 is rejected: a two-Voter cluster has a quorum of 2, so it tolerates no failures at all
	// while costing twice as much as a single node.
	//
	// 1 is a special case — a single node runs Kahuna in standalone mode, which uses a different
	// quorum model and a different on-disk identity. It is fine for development, but a
	// single-node cluster cannot later be grown into a real one, which is why growing away from
	// 1 is rejected below rather than silently corrupting the node's state.
	//
	// When autoscaling is set, replicas is only the starting size (clamped to the autoscaling
	// bounds); after that the autoscaler owns the node count and edits here are ignored.
	// +kubebuilder:default=3
	// +kubebuilder:validation:Minimum=1
	// +optional
	Replicas *int32 `json:"replicas,omitempty"`

	// replication caps how many nodes hold each data partition. Required for autoscaling.
	// +optional
	Replication *ReplicationSpec `json:"replication,omitempty"`

	// autoscaling lets the operator add and remove nodes with traffic.
	// +optional
	Autoscaling *AutoscalingSpec `json:"autoscaling,omitempty"`

	// backup turns on scheduled backups. Unset means no backups.
	// +optional
	Backup *BackupSpec `json:"backup,omitempty"`

	// image is the Kahuna server image. The operator overrides the image entrypoint with its own
	// generated startup script, so the stock single-node image works unmodified.
	//
	// The default is pinned to an exact version rather than to a floating tag. A cluster whose
	// image moves on its own re-rolls every node on a registry push, and the generated command
	// line is version-specific: a flag the new server no longer accepts stops the node at
	// startup. Raise this default deliberately, once the flags are checked against that release.
	// +kubebuilder:default="kahunakv/kahuna:1.17.3"
	// +optional
	Image string `json:"image,omitempty"`

	// imagePullPolicy for the Kahuna container.
	// +optional
	ImagePullPolicy corev1.PullPolicy `json:"imagePullPolicy,omitempty"`

	// imagePullSecrets for a private registry.
	// +optional
	ImagePullSecrets []corev1.LocalObjectReference `json:"imagePullSecrets,omitempty"`

	// partitions is the initial Raft partition count (--initial-cluster-partitions). Immutable:
	// it is fixed when the cluster is first bootstrapped and changing it later would orphan the
	// existing partition map.
	// +kubebuilder:default=3
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="partitions is immutable once the cluster is created"
	// +optional
	Partitions *int32 `json:"partitions,omitempty"`

	// storage configures persistence and the per-node volumes.
	// +required
	Storage StorageSpec `json:"storage"`

	// tls configures the PKCS#12 keystore used for HTTPS and the Raft transport.
	// +required
	TLS TLSSpec `json:"tls"`

	// ports overrides the container port assignments.
	// +optional
	Ports *PortsSpec `json:"ports,omitempty"`

	// raft tunes consensus, catch-up and failure detection.
	// +optional
	Raft *RaftSpec `json:"raft,omitempty"`

	// transactions tunes transaction timeouts and admission control.
	// +optional
	Transactions *TransactionsSpec `json:"transactions,omitempty"`

	// workers sizes the per-subsystem actor worker pools.
	// +optional
	Workers *WorkersSpec `json:"workers,omitempty"`

	// logLevel for the Kahuna and Kommander log categories.
	// +kubebuilder:default="Information"
	// +kubebuilder:validation:Enum=Trace;Debug;Information;Warning;Error;Critical;None
	// +optional
	LogLevel string `json:"logLevel,omitempty"`

	// extraArgs are appended verbatim to the server command line, after every flag the operator
	// generates. A flag given here replaces the operator's own value for it, since the server
	// rejects a repeated option. This is the escape hatch for the Kahuna options that have no typed
	// field here; nothing validates them, and a bad value fails the pod at startup.
	// +optional
	ExtraArgs []string `json:"extraArgs,omitempty"`

	// resources for the Kahuna container.
	// +optional
	Resources corev1.ResourceRequirements `json:"resources,omitempty"`

	// nodeSelector for the Kahuna pods.
	// +optional
	NodeSelector map[string]string `json:"nodeSelector,omitempty"`

	// tolerations for the Kahuna pods.
	// +optional
	Tolerations []corev1.Toleration `json:"tolerations,omitempty"`

	// affinity for the Kahuna pods. When unset the operator applies a soft anti-affinity that
	// prefers spreading nodes across hosts.
	// +optional
	Affinity *corev1.Affinity `json:"affinity,omitempty"`

	// topologySpreadConstraints for the Kahuna pods.
	// +optional
	TopologySpreadConstraints []corev1.TopologySpreadConstraint `json:"topologySpreadConstraints,omitempty"`

	// podAnnotations added to every Kahuna pod.
	// +optional
	PodAnnotations map[string]string `json:"podAnnotations,omitempty"`

	// podLabels added to every Kahuna pod.
	// +optional
	PodLabels map[string]string `json:"podLabels,omitempty"`

	// serviceAccountName for the Kahuna pods. The pods make no Kubernetes API calls; this exists
	// for image-pull and admission-policy purposes.
	// +optional
	ServiceAccountName string `json:"serviceAccountName,omitempty"`

	// podSecurityContext for the Kahuna pods.
	// +optional
	PodSecurityContext *corev1.PodSecurityContext `json:"podSecurityContext,omitempty"`

	// securityContext for the Kahuna container.
	// +optional
	SecurityContext *corev1.SecurityContext `json:"securityContext,omitempty"`

	// terminationGracePeriodSeconds for the Kahuna pods.
	// +optional
	TerminationGracePeriodSeconds *int64 `json:"terminationGracePeriodSeconds,omitempty"`

	// podDisruptionBudget creates a PDB allowing at most one unavailable node. Defaults to true
	// when replicas >= 3.
	// +optional
	PodDisruptionBudget *bool `json:"podDisruptionBudget,omitempty"`
}

// MemberStatus is one entry of the committed Raft roster, joined to the pod that serves it.
type MemberStatus struct {
	// podName serving this member, derived from the endpoint. Empty if the endpoint does not
	// map to a pod this cluster owns — which is how an orphaned roster entry shows up.
	// +optional
	PodName string `json:"podName,omitempty"`

	// endpoint is the member's Raft address as recorded in the roster.
	// +required
	Endpoint string `json:"endpoint"`

	// nodeID is the member's stable Raft node id.
	// +optional
	NodeID int32 `json:"nodeID,omitempty"`

	// role is Voter, Learner, Leaving or NotMember. Only Voters count toward quorum.
	// +optional
	Role string `json:"role,omitempty"`

	// joinedVersion is the membership version at which this member was admitted.
	// +optional
	JoinedVersion int64 `json:"joinedVersion,omitempty"`

	// ready reports whether the member's pod passes /v1/cluster/health.
	// +optional
	Ready bool `json:"ready,omitempty"`
}

// AutoscalingStatus is the autoscaler's memory between reconciles. It lives in status rather than in
// the operator's process so a restart of the operator does not reset a stabilization window or forget
// the size it chose.
type AutoscalingStatus struct {
	// desiredReplicas is the node count the autoscaler has chosen. It replaces spec.replicas as the
	// target while autoscaling is enabled.
	// +optional
	DesiredReplicas int32 `json:"desiredReplicas,omitempty"`

	// recommendedReplicas is what the latest signals ask for, before bounds, stabilization and the
	// one-node-at-a-time rule are applied.
	// +optional
	RecommendedReplicas int32 `json:"recommendedReplicas,omitempty"`

	// writesPerSecondPerNode is the latest measured average direct write rate per node.
	// +optional
	WritesPerSecondPerNode *int64 `json:"writesPerSecondPerNode,omitempty"`

	// queueDepthPerNode is the latest measured average client queue depth per node.
	// +optional
	QueueDepthPerNode *int64 `json:"queueDepthPerNode,omitempty"`

	// aboveTargetSince is when the recommendation first rose above desiredReplicas without
	// interruption. Cleared whenever it drops back or a step is taken.
	// +optional
	AboveTargetSince *metav1.Time `json:"aboveTargetSince,omitempty"`

	// belowTargetSince is when the recommendation first fell below desiredReplicas without
	// interruption. Cleared whenever it rises back or a step is taken.
	// +optional
	BelowTargetSince *metav1.Time `json:"belowTargetSince,omitempty"`

	// lastScaleTime is when the autoscaler last changed desiredReplicas.
	// +optional
	LastScaleTime *metav1.Time `json:"lastScaleTime,omitempty"`
}

// BackupStatus is the backup scheduler's memory between reconciles. A schedule time advances only
// when its backup succeeds, so a failed backup stays due and is retried with a backoff.
type BackupStatus struct {
	// lastFullScheduleTime is the scheduled time of the latest full backup that succeeded. The next
	// full backup is due at the first schedule time after it.
	// +optional
	LastFullScheduleTime *metav1.Time `json:"lastFullScheduleTime,omitempty"`

	// lastIncrementalScheduleTime is the scheduled time of the latest incremental backup that
	// succeeded, or the time of the latest full backup when that is later.
	// +optional
	LastIncrementalScheduleTime *metav1.Time `json:"lastIncrementalScheduleTime,omitempty"`

	// lastSuccessfulTime is when the latest backup of either type completed.
	// +optional
	LastSuccessfulTime *metav1.Time `json:"lastSuccessfulTime,omitempty"`

	// lastBackupID is the id of the latest backup. The next incremental uses it as its parent.
	// +optional
	LastBackupID string `json:"lastBackupID,omitempty"`

	// lastBackupType is Full or Incremental, as the server took it. The server takes a full backup
	// in place of an incremental one when the incremental cannot continue the chain.
	// +optional
	LastBackupType string `json:"lastBackupType,omitempty"`

	// consecutiveFailures counts the backups that failed since the latest success.
	// +optional
	ConsecutiveFailures int32 `json:"consecutiveFailures,omitempty"`

	// lastFailureTime is when the latest failed backup ended.
	// +optional
	LastFailureTime *metav1.Time `json:"lastFailureTime,omitempty"`

	// lastFailureMessage is why the latest failed backup failed.
	// +optional
	LastFailureMessage string `json:"lastFailureMessage,omitempty"`

	// unclaimedSince is when the first of the current run of unclaimed attempts ended. An attempt
	// is unclaimed when no node took it and every node refused with an outcome that clears on its
	// own: the meta partition has no settled leader yet, the topology moved during the backup, or
	// one node's share of the partitions could not be captured. The first is what a cluster looks
	// like right after bootstrap. An unclaimed attempt is retried soon and is not counted as a failure, until
	// the run lasts longer than a bound. Cleared by any other result.
	// +optional
	UnclaimedSince *metav1.Time `json:"unclaimedSince,omitempty"`

	// lastUnclaimedTime is when the latest unclaimed attempt ended. The next attempt waits a short
	// delay after it.
	// +optional
	LastUnclaimedTime *metav1.Time `json:"lastUnclaimedTime,omitempty"`
}

// KahunaClusterStatus defines the observed state of a Kahuna cluster.
type KahunaClusterStatus struct {
	// observedGeneration is the spec generation this status reflects.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// phase is a coarse summary of what the operator is doing. Conditions carry the detail.
	// +optional
	Phase ClusterPhase `json:"phase,omitempty"`

	// replicas is the number of pods the StatefulSet currently has.
	// +optional
	Replicas int32 `json:"replicas,omitempty"`

	// readyReplicas is the number of pods passing the readiness probe.
	// +optional
	ReadyReplicas int32 `json:"readyReplicas,omitempty"`

	// voters is the number of Voters in the committed roster. Quorum is a majority of this.
	// +optional
	Voters int32 `json:"voters,omitempty"`

	// learners is the number of members still catching up.
	// +optional
	Learners int32 `json:"learners,omitempty"`

	// membershipVersion is the committed roster version. It advances on every admitted change.
	// +optional
	MembershipVersion int64 `json:"membershipVersion,omitempty"`

	// members is the committed roster as last read from the cluster.
	// +optional
	// +listType=map
	// +listMapKey=endpoint
	Members []MemberStatus `json:"members,omitempty"`

	// bootstrapped records that the initial roster was seeded and every founding node was
	// admitted as a Voter.
	// +optional
	Bootstrapped bool `json:"bootstrapped,omitempty"`

	// bootstrapSize is the replica count the cluster was first created at. It is pinned when the
	// StatefulSet is created and never changes, because it is what tells a starting node whether
	// it is one of the founding members — which form the cluster through static discovery — or a
	// node added later, which must join the running cluster as a Learner instead.
	// +optional
	BootstrapSize int32 `json:"bootstrapSize,omitempty"`

	// currentImage is the image that every node runs. It changes to spec.image only when every
	// node runs that image and is ready. During an image rollout, and when a rollout is stuck,
	// it keeps the image that the cluster ran before.
	// +optional
	CurrentImage string `json:"currentImage,omitempty"`

	// labelSelector is the serialized pod selector, required by the scale subresource.
	// +optional
	LabelSelector string `json:"labelSelector,omitempty"`

	// updatePartition is the StatefulSet rolling-update partition the operator is currently
	// holding. Nodes at or above this ordinal have been updated.
	// +optional
	UpdatePartition *int32 `json:"updatePartition,omitempty"`

	// autoscaling is the autoscaler's state. Present only while spec.autoscaling is set.
	// +optional
	Autoscaling *AutoscalingStatus `json:"autoscaling,omitempty"`

	// backup is the backup scheduler's state. Present only while spec.backup is set.
	// +optional
	Backup *BackupStatus `json:"backup,omitempty"`

	// conditions represent the current state of the KahunaCluster resource.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:subresource:scale:specpath=.spec.replicas,statuspath=.status.replicas,selectorpath=.status.labelSelector
// +kubebuilder:validation:XValidation:rule="self.spec.replicas != 2",message="replicas must not be 2: a two-Voter Raft cluster has a quorum of 2 and therefore tolerates no failures; use 1 or 3"
// +kubebuilder:validation:XValidation:rule="(oldSelf.spec.replicas == 1) == (self.spec.replicas == 1)",message="a single-node (standalone) cluster cannot be scaled into a multi-node cluster, or vice versa: the two use different quorum models and on-disk identities. Create a new KahunaCluster and migrate the data."
// +kubebuilder:validation:XValidation:rule="!has(self.spec.autoscaling) || has(self.spec.replication)",message="autoscaling requires spec.replication: without a replication factor every node holds every partition, so adding nodes adds copies rather than capacity"
// +kubebuilder:resource:shortName=kahuna;kc
// +kubebuilder:printcolumn:name="Desired",type=integer,JSONPath=`.spec.replicas`
// +kubebuilder:printcolumn:name="Autoscaled",type=integer,JSONPath=`.status.autoscaling.desiredReplicas`
// +kubebuilder:printcolumn:name="Ready",type=integer,JSONPath=`.status.readyReplicas`
// +kubebuilder:printcolumn:name="Voters",type=integer,JSONPath=`.status.voters`
// +kubebuilder:printcolumn:name="Roster",type=integer,JSONPath=`.status.membershipVersion`,priority=1
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Last Backup",type=date,JSONPath=`.status.backup.lastSuccessfulTime`,priority=1
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// KahunaCluster is the Schema for the kahunaclusters API
type KahunaCluster struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is a standard object metadata
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// spec defines the desired state of KahunaCluster
	// +required
	Spec KahunaClusterSpec `json:"spec"`

	// status defines the observed state of KahunaCluster
	// +optional
	Status KahunaClusterStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// KahunaClusterList contains a list of KahunaCluster
type KahunaClusterList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []KahunaCluster `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &KahunaCluster{}, &KahunaClusterList{})
		return nil
	})
}
