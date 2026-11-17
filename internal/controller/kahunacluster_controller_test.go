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

package controller

import (
	"context"
	"fmt"
	"sync"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	kahunav1alpha1 "github.com/kahunakv/k8s-operator/api/v1alpha1"
	"github.com/kahunakv/k8s-operator/internal/kahuna"
)

// fakeKahuna serves a canned roster so reconciler behaviour can be exercised without a running
// Kahuna cluster. err models "no node was reachable", which the operator must treat as a reason
// to hold rather than as a reason to act.
type fakeKahuna struct {
	membership *kahuna.Membership
	err        error
	// leaveResult is what a decommission request returns; nil means a committed removal.
	leaveResult *kahuna.LeaveResult
	leaveErr    error
	// leaveCalls records which base URLs were asked to leave, so a test can assert the operator
	// asked before removing rather than just removing.
	leaveCalls []string
	// placement is the replica placement reported; nil derives a settled one from the roster,
	// which is what a cluster looks like once the rebalancer has finished with it.
	placement *kahuna.Placement
	// placementErr is returned instead, when set.
	placementErr error
	// metrics returns the dashboard metrics for a base URL; nil means the endpoint is absent.
	metrics func(baseURL string) *kahuna.Metrics
	// backup answers a backup request sent to a base URL; nil means every node takes it. Backups
	// run on the operator's background runner, so the calls are recorded under a lock.
	backup      func(baseURL string) (*kahuna.BackupInfo, error)
	backupMu    sync.Mutex
	backupCalls []string
}

func (f *fakeKahuna) takeBackup(baseURL string, typ string) (*kahuna.BackupInfo, error) {
	f.backupMu.Lock()
	f.backupCalls = append(f.backupCalls, baseURL)
	n := len(f.backupCalls)
	f.backupMu.Unlock()
	if f.backup != nil {
		return f.backup(baseURL)
	}
	return &kahuna.BackupInfo{BackupID: fmt.Sprintf("backup-%d", n), Type: typ}, nil
}

func (f *fakeKahuna) TakeCoordinatedBackup(_ context.Context, baseURL string) (*kahuna.BackupInfo, error) {
	return f.takeBackup(baseURL, kahuna.BackupTypeFull)
}

func (f *fakeKahuna) TakeIncrementalBackup(_ context.Context, baseURL, _ string) (*kahuna.BackupInfo, error) {
	return f.takeBackup(baseURL, kahuna.BackupTypeIncremental)
}

func (f *fakeKahuna) calls() []string {
	f.backupMu.Lock()
	defer f.backupMu.Unlock()
	return append([]string(nil), f.backupCalls...)
}

func (f *fakeKahuna) Placement(context.Context, string) (*kahuna.Placement, error) {
	if f.placementErr != nil {
		return nil, f.placementErr
	}
	if f.placement != nil {
		return f.placement, nil
	}
	// A settled placement for the roster being served: six data partitions, three Voter replicas
	// each, spread round-robin so every member carries a share — what a cluster looks like once
	// the rebalancer has finished with it.
	p := &kahuna.Placement{ReplicationFactor: 3, Initialized: true}
	if f.membership == nil || len(f.membership.Members) < 3 {
		return p, nil
	}
	n := len(f.membership.Members)
	for id := int32(1); id <= 6; id++ {
		part := kahuna.PartitionPlacement{PartitionID: id, State: kahuna.PartitionStateActive, EffectiveReplicationFactor: 3}
		for j := range 3 {
			part.Replicas = append(part.Replicas, kahuna.ReplicaPlacement{
				Endpoint: f.membership.Members[(int(id)+j)%n].Endpoint, Role: kahuna.RoleVoter,
			})
		}
		p.Partitions = append(p.Partitions, part)
	}
	return p, nil
}

func (f *fakeKahuna) Metrics(_ context.Context, baseURL string) (*kahuna.Metrics, error) {
	if f.metrics == nil {
		return nil, fmt.Errorf("metrics query returned HTTP 404")
	}
	return f.metrics(baseURL), nil
}

func (f *fakeKahuna) Membership(context.Context, string) (*kahuna.Membership, error) {
	if f.err != nil {
		return nil, f.err
	}
	return f.membership, nil
}

func (f *fakeKahuna) Health(context.Context, string) (*kahuna.Health, error) {
	return &kahuna.Health{Ready: true, Initialized: true, LocalRole: kahuna.RoleVoter}, nil
}

func (f *fakeKahuna) Leave(_ context.Context, baseURL string) (*kahuna.LeaveResult, error) {
	f.leaveCalls = append(f.leaveCalls, baseURL)
	if f.leaveErr != nil {
		return nil, f.leaveErr
	}
	if f.leaveResult != nil {
		return f.leaveResult, nil
	}
	return &kahuna.LeaveResult{Left: true, Outcome: kahuna.OutcomeCommitted}, nil
}

// staleCache stands in for an informer cache that has not yet seen the controller's own last
// status write: every Get of the KahunaCluster returns the snapshot it was given, while every
// other object is read live.
type staleCache struct {
	client.Client
	snapshot *kahunav1alpha1.KahunaCluster
}

func (c *staleCache) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if out, ok := obj.(*kahunav1alpha1.KahunaCluster); ok && key.Name == c.snapshot.Name {
		c.snapshot.DeepCopyInto(out)
		return nil
	}
	return c.Client.Get(ctx, key, obj, opts...)
}

// rosterOf builds a roster of Voters for ordinals 0..n-1 of the given cluster.
func rosterOf(cluster *kahunav1alpha1.KahunaCluster, n int32) *kahuna.Membership {
	m := &kahuna.Membership{MembershipVersion: int64(n), Initialized: true, LocalRole: kahuna.RoleVoter}
	for i := range n {
		m.Members = append(m.Members, kahuna.Member{
			Endpoint: raftEndpoint(cluster, i),
			NodeID:   nodeIDForOrdinal(i),
			Role:     kahuna.RoleVoter,
		})
	}
	return m
}

var _ = Describe("KahunaCluster Controller", func() {
	const namespace = "default"

	var (
		ctx        context.Context
		name       string
		nn         types.NamespacedName
		cluster    *kahunav1alpha1.KahunaCluster
		reconciler *KahunaClusterReconciler
		counter    int
	)

	newCluster := func(replicas int32) *kahunav1alpha1.KahunaCluster {
		return &kahunav1alpha1.KahunaCluster{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace},
			Spec: kahunav1alpha1.KahunaClusterSpec{
				Replicas:   ptr.To(replicas),
				Image:      testDevImage,
				Partitions: ptr.To(int32(3)),
				Storage: kahunav1alpha1.StorageSpec{
					Backend: kahunav1alpha1.StorageBackendRocksDB,
					Data:    kahunav1alpha1.VolumeSpec{Size: resource.MustParse("1Gi")},
				},
				TLS: kahunav1alpha1.TLSSpec{
					SecretRef: &corev1.LocalObjectReference{Name: testTLSSecret},
				},
			},
		}
	}

	// ensurePods stands in for the StatefulSet controller, which envtest does not run. The
	// reconciler reaches nodes by pod IP, so a roster is only observable when pods carrying one
	// exist.
	ensurePods := func(n int32) {
		for i := range n {
			pod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      podName(cluster, i),
					Namespace: namespace,
					Labels:    selectorLabels(cluster),
				},
				Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: containerName, Image: testDevImage}}},
			}
			if err := k8sClient.Create(ctx, pod); err != nil {
				Expect(apierrors.IsAlreadyExists(err)).To(BeTrue(), "%v", err)
				continue
			}
			pod.Status.PodIP = fmt.Sprintf("10.244.0.%d", i+1)
			pod.Status.Conditions = []corev1.PodCondition{{
				Type: corev1.PodReady, Status: corev1.ConditionTrue,
				LastTransitionTime: metav1.Now(),
			}}
			Expect(k8sClient.Status().Update(ctx, pod)).To(Succeed())
		}
	}

	// syncSTSStatus stands in for the StatefulSet controller, which envtest also does not run.
	// Pods count as ready only up to the roster size, mirroring reality: a node just added by a
	// scale is not ready until it has joined.
	syncSTSStatus := func(rosterSize int32) {
		sts := &appsv1.StatefulSet{}
		if err := k8sClient.Get(ctx, nn, sts); err != nil {
			return
		}
		want := *sts.Spec.Replicas
		ready := min(rosterSize, want)
		sts.Status.Replicas = want
		sts.Status.ReadyReplicas = ready
		sts.Status.CurrentReplicas = want
		Expect(k8sClient.Status().Update(ctx, sts)).To(Succeed())
	}

	// reconcile runs a pass with the given roster view and returns the fake, so a test can assert
	// on what the operator asked the cluster to do.
	reconcileUsing := func(fake *fakeKahuna) *fakeKahuna {
		n := int32(3)
		if fake.membership != nil {
			n = int32(len(fake.membership.Members))
		}
		ensurePods(n)
		syncSTSStatus(n)
		reconciler.Kahuna = fake
		_, rerr := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: nn})
		Expect(rerr).NotTo(HaveOccurred())
		return fake
	}

	reconcileWith := func(m *kahuna.Membership, err error) {
		reconcileUsing(&fakeKahuna{membership: m, err: err})
	}

	getSTS := func() *appsv1.StatefulSet {
		sts := &appsv1.StatefulSet{}
		Expect(k8sClient.Get(ctx, nn, sts)).To(Succeed())
		return sts
	}

	getCluster := func() *kahunav1alpha1.KahunaCluster {
		out := &kahunav1alpha1.KahunaCluster{}
		Expect(k8sClient.Get(ctx, nn, out)).To(Succeed())
		return out
	}

	BeforeEach(func() {
		ctx = context.Background()
		counter++
		name = fmt.Sprintf("kahuna-%d", counter)
		nn = types.NamespacedName{Name: name, Namespace: namespace}
		cluster = newCluster(3)
		Expect(k8sClient.Create(ctx, cluster)).To(Succeed())
		reconciler = &KahunaClusterReconciler{Client: k8sClient, Scheme: k8sClient.Scheme()}
	})

	AfterEach(func() {
		obj := &kahunav1alpha1.KahunaCluster{}
		if err := k8sClient.Get(ctx, nn, obj); err == nil {
			Expect(k8sClient.Delete(ctx, obj)).To(Succeed())
		}
	})

	It("creates the owned objects with a bootstrap-safe StatefulSet", func() {
		reconcileWith(nil, fmt.Errorf("no cluster yet"))

		sts := getSTS()
		// Parallel is required: under OrderedReady, pod-0 would have to become ready before
		// pod-1 is created, but it cannot become ready until its peers exist.
		Expect(sts.Spec.PodManagementPolicy).To(Equal(appsv1.ParallelPodManagement))
		Expect(*sts.Spec.Replicas).To(Equal(int32(3)))
		Expect(sts.Spec.ServiceName).To(Equal(peerServiceName(cluster)))

		peer := &corev1.Service{}
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: peerServiceName(cluster), Namespace: namespace}, peer)).To(Succeed())
		Expect(peer.Spec.ClusterIP).To(Equal(corev1.ClusterIPNone))
		// Without this, peers cannot resolve each other before they are ready, and readiness
		// requires a quorum — bootstrap would deadlock.
		Expect(peer.Spec.PublishNotReadyAddresses).To(BeTrue())

		client := &corev1.Service{}
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: clientServiceName(cluster), Namespace: namespace}, client)).To(Succeed())
		Expect(client.Spec.PublishNotReadyAddresses).To(BeFalse())

		cm := &corev1.ConfigMap{}
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: configMapName(cluster), Namespace: namespace}, cm)).To(Succeed())
		Expect(cm.Data).To(HaveKey(entrypointFileName))
		Expect(cm.Data).To(HaveKey(topologyFileName))

		pdb := &policyv1.PodDisruptionBudget{}
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: pdbName(cluster), Namespace: namespace}, pdb)).To(Succeed())
		Expect(pdb.Spec.MaxUnavailable.IntValue()).To(Equal(1))

		Expect(getCluster().Status.BootstrapSize).To(Equal(int32(3)))
	})

	It("marks the cluster bootstrapped only once the roster carries every node as a voter", func() {
		reconcileWith(nil, fmt.Errorf("unreachable"))
		Expect(getCluster().Status.Bootstrapped).To(BeFalse())

		// A seeded roster that is still short of the full voter set is not bootstrap complete.
		reconcileWith(rosterOf(cluster, 2), nil)
		Expect(getCluster().Status.Bootstrapped).To(BeFalse())

		reconcileWith(rosterOf(cluster, 3), nil)
		out := getCluster()
		Expect(out.Status.Bootstrapped).To(BeTrue())
		Expect(out.Status.Voters).To(Equal(int32(3)))
		Expect(out.Status.Phase).To(Equal(kahunav1alpha1.PhaseRunning))
	})

	It("scales up one node at a time and only from a converged roster", func() {
		reconcileWith(rosterOf(cluster, 3), nil)

		obj := getCluster()
		obj.Spec.Replicas = ptr.To(int32(5))
		Expect(k8sClient.Update(ctx, obj)).To(Succeed())

		// The roster still shows 3, so exactly one node may be added.
		reconcileWith(rosterOf(cluster, 3), nil)
		Expect(*getSTS().Spec.Replicas).To(Equal(int32(4)))

		// Until the new node is a committed Voter, no further step is taken.
		reconcileWith(rosterOf(cluster, 3), nil)
		Expect(*getSTS().Spec.Replicas).To(Equal(int32(4)))

		reconcileWith(rosterOf(cluster, 4), nil)
		Expect(*getSTS().Spec.Replicas).To(Equal(int32(5)))

		fake := reconcileUsing(&fakeKahuna{membership: rosterOf(cluster, 5)})
		Expect(*getSTS().Spec.Replicas).To(Equal(int32(5)))
		Expect(getCluster().Status.Phase).To(Equal(kahunav1alpha1.PhaseRunning))
		Expect(fake.leaveCalls).To(BeEmpty(), "growing the cluster asked a node to leave")
	})

	It("scales down one node at a time, waiting for the cluster to evict each one", func() {
		// Grow to 5 first: 3 cannot shrink anywhere legal (2 is rejected outright, and 1 is a
		// different quorum model the API refuses to transition into).
		reconcileWith(rosterOf(cluster, 3), nil)
		obj := getCluster()
		obj.Spec.Replicas = ptr.To(int32(5))
		Expect(k8sClient.Update(ctx, obj)).To(Succeed())
		reconcileWith(rosterOf(cluster, 3), nil)
		reconcileWith(rosterOf(cluster, 4), nil)
		reconcileWith(rosterOf(cluster, 5), nil)
		Expect(*getSTS().Spec.Replicas).To(Equal(int32(5)))

		obj = getCluster()
		obj.Spec.Replicas = ptr.To(int32(3))
		Expect(k8sClient.Update(ctx, obj)).To(Succeed())

		reconcileWith(rosterOf(cluster, 5), nil)
		Expect(*getSTS().Spec.Replicas).To(Equal(int32(4)))

		// The pod is gone but the roster still counts it: SWIM has not committed the eviction,
		// so removing another node now could cost quorum.
		reconcileWith(rosterOf(cluster, 5), nil)
		Expect(*getSTS().Spec.Replicas).To(Equal(int32(4)))

		reconcileWith(rosterOf(cluster, 4), nil)
		Expect(*getSTS().Spec.Replicas).To(Equal(int32(3)))
	})

	It("holds a manual scale-down while the last node's replicas are still being repaired", func() {
		reconcileWith(rosterOf(cluster, 3), nil)
		obj := getCluster()
		obj.Spec.Replicas = ptr.To(int32(5))
		Expect(k8sClient.Update(ctx, obj)).To(Succeed())
		reconcileWith(rosterOf(cluster, 3), nil)
		reconcileWith(rosterOf(cluster, 4), nil)
		reconcileWith(rosterOf(cluster, 5), nil)
		Expect(*getSTS().Spec.Replicas).To(Equal(int32(5)))

		obj = getCluster()
		obj.Spec.Replicas = ptr.To(int32(3))
		Expect(k8sClient.Update(ctx, obj)).To(Succeed())
		reconcileWith(rosterOf(cluster, 5), nil)
		Expect(*getSTS().Spec.Replicas).To(Equal(int32(4)))

		// The roster has let kahuna-4 go, but its replicas have not been repaired onto the
		// survivors yet: a partition still lists it. Taking kahuna-3 away now would remove a
		// second copy from partitions that have already lost one.
		stale, _ := (&fakeKahuna{membership: rosterOf(cluster, 5)}).Placement(ctx, "")
		fake := reconcileUsing(&fakeKahuna{membership: rosterOf(cluster, 4), placement: stale})
		Expect(*getSTS().Spec.Replicas).To(Equal(int32(4)), "scaled down while replicas were stranded on the departed node")
		Expect(fake.leaveCalls).To(BeEmpty(), "asked a node to leave while repairs were still running")

		// Repairs done: the placement names only members again, and the next step proceeds.
		reconcileWith(rosterOf(cluster, 4), nil)
		Expect(*getSTS().Spec.Replicas).To(Equal(int32(3)))
	})

	It("holds a manual scale-up while replicas are still moving onto the last node", func() {
		reconcileWith(rosterOf(cluster, 3), nil)
		obj := getCluster()
		obj.Spec.Replicas = ptr.To(int32(5))
		Expect(k8sClient.Update(ctx, obj)).To(Succeed())
		reconcileWith(rosterOf(cluster, 3), nil)
		Expect(*getSTS().Spec.Replicas).To(Equal(int32(4)))

		moving, _ := (&fakeKahuna{membership: rosterOf(cluster, 4)}).Placement(ctx, "")
		moving.Partitions[0].Replicas[0].Role = kahuna.RoleLearner
		reconcileUsing(&fakeKahuna{membership: rosterOf(cluster, 4), placement: moving})
		Expect(*getSTS().Spec.Replicas).To(Equal(int32(4)), "stacked a scale-up on replica moves still in flight")

		reconcileWith(rosterOf(cluster, 4), nil)
		Expect(*getSTS().Spec.Replicas).To(Equal(int32(5)))
	})

	It("scales a server without replica placement on the roster alone", func() {
		reconcileWith(rosterOf(cluster, 3), nil)
		obj := getCluster()
		obj.Spec.Replicas = ptr.To(int32(5))
		Expect(k8sClient.Update(ctx, obj)).To(Succeed())
		reconcileUsing(&fakeKahuna{membership: rosterOf(cluster, 3), placementErr: kahuna.ErrPlacementUnsupported})
		Expect(*getSTS().Spec.Replicas).To(Equal(int32(4)))
	})

	It("asks the departing node to leave before removing its pod", func() {
		reconcileWith(rosterOf(cluster, 3), nil)
		obj := getCluster()
		obj.Spec.Replicas = ptr.To(int32(5))
		Expect(k8sClient.Update(ctx, obj)).To(Succeed())
		reconcileWith(rosterOf(cluster, 3), nil)
		reconcileWith(rosterOf(cluster, 4), nil)
		reconcileWith(rosterOf(cluster, 5), nil)

		obj = getCluster()
		obj.Spec.Replicas = ptr.To(int32(3))
		Expect(k8sClient.Update(ctx, obj)).To(Succeed())

		fake := reconcileUsing(&fakeKahuna{membership: rosterOf(cluster, 5)})

		// The highest ordinal is the one the StatefulSet will delete, so it is the one that has to
		// be out of the roster first.
		Expect(fake.leaveCalls).To(HaveLen(1))
		Expect(fake.leaveCalls[0]).To(ContainSubstring("10.244.0.5"), "asked the wrong node to leave")
		Expect(*getSTS().Spec.Replicas).To(Equal(int32(4)),
			"the pod was not removed after the node left")
	})

	It("keeps the node when it cannot be asked to leave", func() {
		reconcileWith(rosterOf(cluster, 3), nil)
		obj := getCluster()
		obj.Spec.Replicas = ptr.To(int32(5))
		Expect(k8sClient.Update(ctx, obj)).To(Succeed())
		reconcileWith(rosterOf(cluster, 3), nil)
		reconcileWith(rosterOf(cluster, 4), nil)
		reconcileWith(rosterOf(cluster, 5), nil)

		obj = getCluster()
		obj.Spec.Replicas = ptr.To(int32(3))
		Expect(k8sClient.Update(ctx, obj)).To(Succeed())

		// Deleting a pod that is still a committed member is exactly what the leave call exists to
		// avoid, so an unreachable node must stall the scale rather than fall back to it.
		reconcileUsing(&fakeKahuna{
			membership: rosterOf(cluster, 5),
			leaveErr:   fmt.Errorf("connection refused"),
		})
		Expect(*getSTS().Spec.Replicas).To(Equal(int32(5)))

		// A permanent refusal holds too, and must not be retried into a loop of pod deletions.
		reconcileUsing(&fakeKahuna{
			membership: rosterOf(cluster, 5),
			leaveResult: &kahuna.LeaveResult{
				Outcome:   kahuna.OutcomeRefusedInsufficientVoters,
				Retryable: false,
				Reason:    "would leave the cluster without a voter",
			},
		})
		Expect(*getSTS().Spec.Replicas).To(Equal(int32(5)))
	})

	It("treats a node that already left as removable", func() {
		reconcileWith(rosterOf(cluster, 3), nil)
		obj := getCluster()
		obj.Spec.Replicas = ptr.To(int32(5))
		Expect(k8sClient.Update(ctx, obj)).To(Succeed())
		reconcileWith(rosterOf(cluster, 3), nil)
		reconcileWith(rosterOf(cluster, 4), nil)
		reconcileWith(rosterOf(cluster, 5), nil)

		obj = getCluster()
		obj.Spec.Replicas = ptr.To(int32(3))
		Expect(k8sClient.Update(ctx, obj)).To(Succeed())

		// Idempotency: a retried scale step must not stall because the node is already gone.
		reconcileUsing(&fakeKahuna{
			membership:  rosterOf(cluster, 5),
			leaveResult: &kahuna.LeaveResult{Outcome: kahuna.OutcomeNotAMember},
		})
		Expect(*getSTS().Spec.Replicas).To(Equal(int32(4)))
	})

	It("holds every node in place while the roster cannot be read", func() {
		reconcileWith(rosterOf(cluster, 3), nil)

		obj := getCluster()
		obj.Spec.Replicas = ptr.To(int32(5))
		Expect(k8sClient.Update(ctx, obj)).To(Succeed())

		reconcileWith(nil, fmt.Errorf("all nodes unreachable"))

		sts := getSTS()
		Expect(*sts.Spec.Replicas).To(Equal(int32(3)))
		// Freezing the rolling update matters as much as freezing the size: taking another node
		// down while the cluster's state is unknown can turn degraded into dead.
		Expect(*sts.Spec.UpdateStrategy.RollingUpdate.Partition).To(Equal(int32(3)))
	})

	It("keeps the pod template stable across a scale", func() {
		reconcileWith(rosterOf(cluster, 3), nil)
		before := getSTS().Spec.Template.Annotations[configHashAnnotation]

		obj := getCluster()
		obj.Spec.Replicas = ptr.To(int32(5))
		Expect(k8sClient.Update(ctx, obj)).To(Succeed())
		reconcileWith(rosterOf(cluster, 3), nil)

		Expect(getSTS().Spec.Template.Annotations[configHashAnnotation]).To(Equal(before),
			"scaling changed the pod template, which would restart every existing node")
	})

	It("rolls the cluster when the configuration actually changes", func() {
		reconcileWith(rosterOf(cluster, 3), nil)
		before := getSTS().Spec.Template.Annotations[configHashAnnotation]

		obj := getCluster()
		obj.Spec.ExtraArgs = []string{flagMaxSessions, "1"}
		Expect(k8sClient.Update(ctx, obj)).To(Succeed())
		reconcileWith(rosterOf(cluster, 3), nil)

		Expect(getSTS().Spec.Template.Annotations[configHashAnnotation]).NotTo(Equal(before))
	})

	It("reports the new image as current only once every node runs it and is ready", func() {
		reconcileWith(rosterOf(cluster, 3), nil)
		Expect(getCluster().Status.CurrentImage).To(Equal(testDevImage))

		obj := getCluster()
		obj.Spec.Image = testLatestImage
		Expect(k8sClient.Update(ctx, obj)).To(Succeed())

		// replacePod stands in for the StatefulSet controller replacing one pod on the new template.
		replacePod := func(ordinal int32, ready bool) {
			pod := &corev1.Pod{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: podName(cluster, ordinal), Namespace: namespace}, pod)).To(Succeed())
			pod.Spec.Containers[0].Image = testLatestImage
			Expect(k8sClient.Update(ctx, pod)).To(Succeed())
			status := corev1.ConditionFalse
			if ready {
				status = corev1.ConditionTrue
			}
			pod.Status.Conditions = []corev1.PodCondition{{
				Type: corev1.PodReady, Status: status, LastTransitionTime: metav1.Now(),
			}}
			Expect(k8sClient.Status().Update(ctx, pod)).To(Succeed())
		}
		expectRollingOut := func() {
			out := getCluster()
			Expect(out.Status.CurrentImage).To(Equal(testDevImage))
			Expect(out.Status.Phase).To(Equal(kahunav1alpha1.PhaseUpgrading))
			progressing := apimeta.FindStatusCondition(out.Status.Conditions, kahunav1alpha1.ConditionProgressing)
			Expect(progressing).NotTo(BeNil())
			Expect(progressing.Status).To(Equal(metav1.ConditionTrue))
			Expect(progressing.Message).To(ContainSubstring("rolling out image " + testLatestImage))
		}

		// No pod runs the new image yet.
		reconcileWith(rosterOf(cluster, 3), nil)
		expectRollingOut()

		// Between two pod restarts every node is ready, but one still runs the old image.
		replacePod(2, true)
		replacePod(1, true)
		reconcileWith(rosterOf(cluster, 3), nil)
		expectRollingOut()

		// The last node runs the new image but has not started: a stuck rollout.
		replacePod(0, false)
		reconcileWith(rosterOf(cluster, 3), nil)
		expectRollingOut()

		replacePod(0, true)
		reconcileWith(rosterOf(cluster, 3), nil)
		out := getCluster()
		Expect(out.Status.CurrentImage).To(Equal(testLatestImage))
		Expect(out.Status.Phase).To(Equal(kahunav1alpha1.PhaseRunning))
	})

	Context("with autoscaling", func() {
		// steadyLoad returns a metrics source where every node admits writesPerNode writes per
		// second. Each call advances the node's clock by 15 s, past the sampler's minimum interval.
		steadyLoad := func(writesPerNode float64) func(string) *kahuna.Metrics {
			clocks := map[string]int64{}
			return func(baseURL string) *kahuna.Metrics {
				clocks[baseURL] += 15_000
				total := writesPerNode * float64(clocks[baseURL]) / 1000
				return &kahuna.Metrics{MonotonicMs: clocks[baseURL], Rows: []kahuna.MetricRow{{
					Metric: metricWritesAdmitted, Kind: kahuna.MetricKindCounter, Total: ptr.To(total),
				}}}
			}
		}

		// autoscale turns the test's cluster into an autoscaled one founded at 4 nodes, which is the
		// smallest size at which a replication factor of 3 produces real placement.
		autoscale := func() {
			obj := getCluster()
			obj.Spec.Replicas = ptr.To(int32(4))
			obj.Spec.Replication = &kahunav1alpha1.ReplicationSpec{Factor: 3}
			obj.Spec.Autoscaling = &kahunav1alpha1.AutoscalingSpec{
				MinReplicas:                   3,
				MaxReplicas:                   6,
				TargetWritesPerSecond:         ptr.To(int32(1000)),
				ScaleUpStabilizationSeconds:   ptr.To(int32(0)),
				ScaleDownStabilizationSeconds: ptr.To(int32(0)),
			}
			Expect(k8sClient.Update(ctx, obj)).To(Succeed())
		}

		It("adds a node under load, one at a time", func() {
			autoscale()
			load := steadyLoad(5000)

			reconcileUsing(&fakeKahuna{membership: rosterOf(cluster, 4), metrics: load})
			// The first converged pass has no rate yet: one reading is not a rate.
			reconcileUsing(&fakeKahuna{membership: rosterOf(cluster, 4), metrics: load})
			Expect(*getSTS().Spec.Replicas).To(Equal(int32(4)))

			reconcileUsing(&fakeKahuna{membership: rosterOf(cluster, 4), metrics: load})
			out := getCluster()
			Expect(out.Status.Autoscaling.DesiredReplicas).To(Equal(int32(5)))
			Expect(out.Status.Autoscaling.RecommendedReplicas).To(Equal(int32(6)))
			Expect(*out.Status.Autoscaling.WritesPerSecondPerNode).To(Equal(int64(5000)))
			Expect(*getSTS().Spec.Replicas).To(Equal(int32(5)))

			// The new node has not joined: the autoscaler must not stack a second step on it.
			reconcileUsing(&fakeKahuna{membership: rosterOf(cluster, 4), metrics: load})
			Expect(getCluster().Status.Autoscaling.DesiredReplicas).To(Equal(int32(5)))
			Expect(*getSTS().Spec.Replicas).To(Equal(int32(5)))

			// spec.replicas is only the starting size; the autoscaler owns the count now.
			Expect(*getCluster().Spec.Replicas).To(Equal(int32(4)))
		})

		It("removes a node when idle, through the leave call, down to the minimum", func() {
			autoscale()
			idle := steadyLoad(0)

			reconcileUsing(&fakeKahuna{membership: rosterOf(cluster, 4), metrics: idle})
			reconcileUsing(&fakeKahuna{membership: rosterOf(cluster, 4), metrics: idle})
			fake := reconcileUsing(&fakeKahuna{membership: rosterOf(cluster, 4), metrics: idle})

			Expect(getCluster().Status.Autoscaling.DesiredReplicas).To(Equal(int32(3)))
			Expect(fake.leaveCalls).To(HaveLen(1))
			Expect(fake.leaveCalls[0]).To(ContainSubstring("10.244.0.4"))
			Expect(*getSTS().Spec.Replicas).To(Equal(int32(3)))

			reconcileUsing(&fakeKahuna{membership: rosterOf(cluster, 3), metrics: idle})
			reconcileUsing(&fakeKahuna{membership: rosterOf(cluster, 3), metrics: idle})
			Expect(getCluster().Status.Autoscaling.DesiredReplicas).To(Equal(int32(3)),
				"scaled below minReplicas")
		})

		It("waits for the data to follow a step before taking the next one", func() {
			autoscale()
			load := steadyLoad(5000)

			reconcileUsing(&fakeKahuna{membership: rosterOf(cluster, 4), metrics: load})
			reconcileUsing(&fakeKahuna{membership: rosterOf(cluster, 4), metrics: load})
			reconcileUsing(&fakeKahuna{membership: rosterOf(cluster, 4), metrics: load})
			Expect(getCluster().Status.Autoscaling.DesiredReplicas).To(Equal(int32(5)))

			// The fifth node is a committed Voter and its pod is ready, but the rebalancer is still
			// moving a replica onto it. The roster alone would call this converged.
			moving := rosterOf(cluster, 5)
			settled, _ := (&fakeKahuna{membership: moving}).Placement(ctx, "")
			settled.Partitions[0].Replicas[0].Role = kahuna.RoleLearner
			reconcileUsing(&fakeKahuna{membership: moving, metrics: load, placement: settled})
			reconcileUsing(&fakeKahuna{membership: moving, metrics: load, placement: settled})
			out := getCluster()
			Expect(out.Status.Autoscaling.DesiredReplicas).To(Equal(int32(5)), "stacked a step on one whose data is still moving")
			limited := apimeta.FindStatusCondition(out.Status.Conditions, kahunav1alpha1.ConditionAutoscalingLimited)
			Expect(limited).NotTo(BeNil())
			Expect(limited.Status).To(Equal(metav1.ConditionFalse), "a move in flight is not a limit")
			Expect(limited.Message).To(ContainSubstring("replica moves in flight"))

			// Once the move lands the step is complete and load may ask for the next node.
			reconcileUsing(&fakeKahuna{membership: moving, metrics: load})
			reconcileUsing(&fakeKahuna{membership: moving, metrics: load})
			Expect(getCluster().Status.Autoscaling.DesiredReplicas).To(Equal(int32(6)))
		})

		It("does not regrow the cluster from a cached status the previous pass already moved", func() {
			autoscale()
			idle := steadyLoad(0)

			reconcileUsing(&fakeKahuna{membership: rosterOf(cluster, 4), metrics: idle})
			reconcileUsing(&fakeKahuna{membership: rosterOf(cluster, 4), metrics: idle})
			before := getCluster()
			Expect(before.Status.Autoscaling.DesiredReplicas).To(Equal(int32(4)))

			// This pass decides 4 -> 3, asks kahuna-3 to leave and shrinks the StatefulSet.
			reconcileUsing(&fakeKahuna{membership: rosterOf(cluster, 4), metrics: idle})
			Expect(getCluster().Status.Autoscaling.DesiredReplicas).To(Equal(int32(3)))
			Expect(*getSTS().Spec.Replicas).To(Equal(int32(3)))

			// The next pass runs before the cache has caught up with that status write, while the
			// roster has already converged at 3. Through the cache the cluster still wants 4
			// nodes, and growing to it would recreate the node that was just decommissioned.
			reconciler = &KahunaClusterReconciler{
				Client: &staleCache{Client: k8sClient, snapshot: before},
				Reader: k8sClient,
				Scheme: k8sClient.Scheme(),
			}
			// Run the pass by hand: the StatefulSet is checked before the pass's own result,
			// because the regrowth is a write that lands before the status update fails.
			ensurePods(3)
			syncSTSStatus(3)
			fake := &fakeKahuna{membership: rosterOf(cluster, 3), metrics: idle}
			reconciler.Kahuna = fake
			_, rerr := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: nn})
			Expect(*getSTS().Spec.Replicas).To(Equal(int32(3)), "a stale cache regrew the StatefulSet")
			Expect(rerr).NotTo(HaveOccurred())
			Expect(fake.leaveCalls).To(BeEmpty(), "a converged cluster asked a node to leave")
			Expect(getCluster().Status.Autoscaling.DesiredReplicas).To(Equal(int32(3)))
		})

		It("holds a fully replicated cluster at the replication cap until the server converts it", func() {
			obj := getCluster()
			obj.Spec.Replication = &kahunav1alpha1.ReplicationSpec{Factor: 3}
			obj.Spec.Autoscaling = &kahunav1alpha1.AutoscalingSpec{
				MinReplicas: 3, MaxReplicas: 6,
				TargetWritesPerSecond:       ptr.To(int32(1000)),
				ScaleUpStabilizationSeconds: ptr.To(int32(0)),
			}
			Expect(k8sClient.Update(ctx, obj)).To(Succeed())

			// Founded at 3 nodes with factor 3: the server left every data partition without a
			// replica set, so each node added would be one more copy of everything.
			full := &kahuna.Placement{ReplicationFactor: 3, Initialized: true, Partitions: []kahuna.PartitionPlacement{
				{PartitionID: 1, State: kahuna.PartitionStateActive}, {PartitionID: 2, State: kahuna.PartitionStateActive},
			}}
			load := steadyLoad(5000)
			for range 4 {
				reconcileUsing(&fakeKahuna{membership: rosterOf(cluster, 3), metrics: load, placement: full})
			}

			out := getCluster()
			Expect(out.Status.Autoscaling.DesiredReplicas).To(Equal(int32(3)))
			Expect(*getSTS().Spec.Replicas).To(Equal(int32(3)))
			limited := apimeta.FindStatusCondition(out.Status.Conditions, kahunav1alpha1.ConditionAutoscalingLimited)
			Expect(limited).NotTo(BeNil())
			Expect(limited.Status).To(Equal(metav1.ConditionTrue))
			Expect(limited.Message).To(ContainSubstring("fully replicated"))

			// Kahuna 1.12.3 converts those partitions to replica sets on its own. Once placement
			// shows them placed, the same load grows the cluster with no change to the spec.
			for range 4 {
				reconcileUsing(&fakeKahuna{membership: rosterOf(cluster, 3), metrics: load})
			}
			Expect(getCluster().Status.Autoscaling.DesiredReplicas).To(Equal(int32(4)))
			Expect(*getSTS().Spec.Replicas).To(Equal(int32(4)))
		})

		It("holds and says why when the metrics endpoint is missing", func() {
			autoscale()
			for range 3 {
				reconcileUsing(&fakeKahuna{membership: rosterOf(cluster, 4)})
			}
			out := getCluster()
			Expect(out.Status.Autoscaling.DesiredReplicas).To(Equal(int32(4)))
			limited := apimeta.FindStatusCondition(out.Status.Conditions, kahunav1alpha1.ConditionAutoscalingLimited)
			Expect(limited).NotTo(BeNil())
			Expect(limited.Message).To(ContainSubstring("traffic metrics could not be read"))
		})

		It("rejects autoscaling without a replication factor", func() {
			obj := getCluster()
			obj.Spec.Autoscaling = &kahunav1alpha1.AutoscalingSpec{
				MinReplicas: 3, MaxReplicas: 6, TargetWritesPerSecond: ptr.To(int32(1000)),
			}
			err := k8sClient.Update(ctx, obj)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("autoscaling requires spec.replication"))
		})

		It("rejects a factor above 3 and a minimum below 3", func() {
			obj := getCluster()
			obj.Spec.Replication = &kahunav1alpha1.ReplicationSpec{Factor: 5}
			Expect(k8sClient.Update(ctx, obj)).NotTo(Succeed())

			obj = getCluster()
			obj.Spec.Replication = &kahunav1alpha1.ReplicationSpec{Factor: 3}
			obj.Spec.Autoscaling = &kahunav1alpha1.AutoscalingSpec{
				MinReplicas: 1, MaxReplicas: 6, TargetWritesPerSecond: ptr.To(int32(1000)),
			}
			Expect(k8sClient.Update(ctx, obj)).NotTo(Succeed())
		})
	})

	Context("backups", func() {
		enableBackups := func() {
			obj := getCluster()
			obj.Spec.Backup = &kahunav1alpha1.BackupSpec{
				Schedule: testBackupSchedule,
				Volume: &kahunav1alpha1.BackupVolumeSpec{
					Claim: &kahunav1alpha1.VolumeSpec{Size: resource.MustParse("5Gi")},
				},
			}
			Expect(k8sClient.Update(ctx, obj)).To(Succeed())
		}

		// rollOut stands in for the StatefulSet controller restarting every pod on the current
		// template: the backup scheduler waits for the pods to carry the template's config hash.
		rollOut := func() {
			hash := getSTS().Spec.Template.Annotations[configHashAnnotation]
			Expect(hash).NotTo(BeEmpty())
			for i := range int32(3) {
				pod := &corev1.Pod{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: podName(cluster, i), Namespace: namespace}, pod)).To(Succeed())
				pod.Annotations = map[string]string{configHashAnnotation: hash}
				Expect(k8sClient.Update(ctx, pod)).To(Succeed())
			}
		}

		backupClaimKey := func() types.NamespacedName {
			return types.NamespacedName{Name: name + "-backup", Namespace: namespace}
		}
		getBackupClaim := func() *corev1.PersistentVolumeClaim {
			pvc := &corev1.PersistentVolumeClaim{}
			Expect(k8sClient.Get(ctx, backupClaimKey(), pvc)).To(Succeed())
			return pvc
		}

		// bindBackupClaim stands in for the volume controller, which envtest does not run either.
		bindBackupClaim := func() {
			pvc := getBackupClaim()
			pvc.Status.Phase = corev1.ClaimBound
			pvc.Status.AccessModes = pvc.Spec.AccessModes
			pvc.Status.Capacity = pvc.Spec.Resources.Requests
			Expect(k8sClient.Status().Update(ctx, pvc)).To(Succeed())
		}

		volumeCondition := func() *metav1.Condition {
			return apimeta.FindStatusCondition(getCluster().Status.Conditions, kahunav1alpha1.ConditionBackupVolumeReady)
		}

		It("creates the shared claim and the signing key, and keeps both when the cluster is deleted", func() {
			enableBackups()
			reconcileWith(rosterOf(cluster, 3), nil)

			pvc := &corev1.PersistentVolumeClaim{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name + "-backup", Namespace: namespace}, pvc)).To(Succeed())
			Expect(pvc.Spec.AccessModes).To(ConsistOf(corev1.ReadWriteMany))
			Expect(pvc.OwnerReferences).To(BeEmpty())

			secret := &corev1.Secret{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name + "-backup-mac", Namespace: namespace}, secret)).To(Succeed())
			Expect(secret.Data[backupMACKey]).To(HaveLen(backupMACKeyBytes))
			Expect(secret.OwnerReferences).To(BeEmpty())

			// The key is never rewritten: a new key would orphan every backup signed with the old one.
			key := secret.Data[backupMACKey]
			reconcileWith(rosterOf(cluster, 3), nil)
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name + "-backup-mac", Namespace: namespace}, secret)).To(Succeed())
			Expect(secret.Data[backupMACKey]).To(Equal(key))

			templateVolumes := getSTS().Spec.Template.Spec.Volumes
			volumes := make([]string, 0, len(templateVolumes))
			for _, v := range templateVolumes {
				volumes = append(volumes, v.Name)
			}
			Expect(volumes).To(ContainElements(backupVolumeName, backupMACVolumeName))
		})

		It("waits for the rollout, then takes the first full backup and records it", func() {
			reconcileWith(rosterOf(cluster, 3), nil)
			enableBackups()

			// The pods still run the template from before backups were turned on.
			fake := reconcileUsing(&fakeKahuna{membership: rosterOf(cluster, 3)})
			Expect(fake.calls()).To(BeEmpty())
			failing := apimeta.FindStatusCondition(getCluster().Status.Conditions, kahunav1alpha1.ConditionBackupFailing)
			Expect(failing).NotTo(BeNil())
			Expect(failing.Status).To(Equal(metav1.ConditionFalse))
			Expect(failing.Reason).To(Equal("BackupWaiting"))

			rollOut()
			bindBackupClaim()
			fake = reconcileUsing(&fakeKahuna{membership: rosterOf(cluster, 3)})
			Eventually(fake.calls).Should(HaveLen(1))
			Expect(volumeCondition().Status).To(Equal(metav1.ConditionTrue))

			// The next pass collects the result from the background runner.
			Eventually(func() string {
				reconcileUsing(&fakeKahuna{membership: rosterOf(cluster, 3)})
				return getCluster().Status.Backup.LastBackupID
			}).Should(Equal("backup-1"))
			st := getCluster().Status.Backup
			Expect(st.LastBackupType).To(Equal(kahuna.BackupTypeFull))
			Expect(st.LastFullScheduleTime).NotTo(BeNil())
			Expect(st.ConsecutiveFailures).To(BeZero())

			// The next full backup is a day away, so nothing more is sent.
			fake = reconcileUsing(&fakeKahuna{membership: rosterOf(cluster, 3)})
			Consistently(fake.calls, "200ms").Should(BeEmpty())
		})

		It("records a failed backup and holds the retry", func() {
			reconcileWith(rosterOf(cluster, 3), nil)
			enableBackups()
			reconcileWith(rosterOf(cluster, 3), nil)
			rollOut()
			bindBackupClaim()

			refuse := &fakeKahuna{membership: rosterOf(cluster, 3), backup: func(string) (*kahuna.BackupInfo, error) {
				return nil, &kahuna.BackupError{StatusCode: 422, Outcome: "IoError", Detail: "disk full"}
			}}
			reconcileUsing(refuse)
			Eventually(refuse.calls).Should(HaveLen(1))
			Eventually(func() int32 {
				reconcileUsing(&fakeKahuna{membership: rosterOf(cluster, 3)})
				return getCluster().Status.Backup.ConsecutiveFailures
			}).Should(Equal(int32(1)))

			out := getCluster()
			Expect(out.Status.Backup.LastFailureMessage).To(ContainSubstring("disk full"))
			failing := apimeta.FindStatusCondition(out.Status.Conditions, kahunav1alpha1.ConditionBackupFailing)
			Expect(failing.Status).To(Equal(metav1.ConditionTrue))

			// Within the backoff nothing is sent.
			fake := reconcileUsing(&fakeKahuna{membership: rosterOf(cluster, 3)})
			Consistently(fake.calls, "200ms").Should(BeEmpty())
		})

		// The reported failure: the cluster is steady before any node leads the meta partition, so the
		// first backup was refused by every node and showed as BackupFailing for a minute.
		It("does not report a backup that no node takes for want of a meta-partition leader", func() {
			reconcileWith(rosterOf(cluster, 3), nil)
			enableBackups()
			reconcileWith(rosterOf(cluster, 3), nil)
			rollOut()
			bindBackupClaim()

			noLeader := &fakeKahuna{membership: rosterOf(cluster, 3), backup: func(string) (*kahuna.BackupInfo, error) {
				return nil, &kahuna.BackupError{StatusCode: 503, Outcome: kahuna.BackupOutcomeNotBackupCoordinator}
			}}
			reconcileUsing(noLeader)
			Eventually(noLeader.calls).Should(HaveLen(3))
			Eventually(func() *metav1.Time {
				reconcileUsing(&fakeKahuna{membership: rosterOf(cluster, 3)})
				return getCluster().Status.Backup.UnclaimedSince
			}).ShouldNot(BeNil())

			out := getCluster()
			Expect(out.Status.Backup.ConsecutiveFailures).To(BeZero())
			Expect(out.Status.Backup.LastFailureTime).To(BeNil())
			failing := apimeta.FindStatusCondition(out.Status.Conditions, kahunav1alpha1.ConditionBackupFailing)
			Expect(failing.Status).To(Equal(metav1.ConditionFalse))
			Expect(failing.Reason).To(Equal("BackupWaiting"))
			Expect(failing.Message).To(ContainSubstring("meta partition"))

			// The retry waits the short delay, not the failure backoff.
			fake := reconcileUsing(&fakeKahuna{membership: rosterOf(cluster, 3)})
			Consistently(fake.calls, "200ms").Should(BeEmpty())

			obj := getCluster()
			obj.Status.Backup.LastUnclaimedTime = ptr.To(metav1.NewTime(time.Now().Add(-unclaimedRetryDelay)))
			Expect(k8sClient.Status().Update(ctx, obj)).To(Succeed())
			fake = reconcileUsing(&fakeKahuna{membership: rosterOf(cluster, 3)})
			Eventually(fake.calls).Should(HaveLen(1))
			Eventually(func() string {
				reconcileUsing(&fakeKahuna{membership: rosterOf(cluster, 3)})
				return getCluster().Status.Backup.LastBackupID
			}).Should(Equal("backup-1"))
			st := getCluster().Status.Backup
			Expect(st.UnclaimedSince).To(BeNil())
			Expect(st.ConsecutiveFailures).To(BeZero())
		})

		It("drops the backup state when backups are turned off", func() {
			enableBackups()
			reconcileWith(rosterOf(cluster, 3), nil)
			Expect(getCluster().Status.Backup).NotTo(BeNil())

			obj := getCluster()
			obj.Spec.Backup = nil
			Expect(k8sClient.Update(ctx, obj)).To(Succeed())
			reconcileWith(rosterOf(cluster, 3), nil)

			out := getCluster()
			Expect(out.Status.Backup).To(BeNil())
			Expect(apimeta.FindStatusCondition(out.Status.Conditions, kahunav1alpha1.ConditionBackupFailing)).To(BeNil())
			Expect(apimeta.FindStatusCondition(out.Status.Conditions, kahunav1alpha1.ConditionBackupVolumeReady)).To(BeNil())
			// The claim stays: it holds the backups.
			pvc := &corev1.PersistentVolumeClaim{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name + "-backup", Namespace: namespace}, pvc)).To(Succeed())
		})

		// The reported failure: on a StorageClass without ReadWriteMany the claim never binds, every
		// pod waits on it, and the only visible state was a cluster stuck in bootstrap.
		It("names the cause when the backup claim cannot be provisioned, and replaces it when the spec changes", func() {
			enableBackups()
			reconcileWith(rosterOf(cluster, 3), nil)

			cond := volumeCondition()
			Expect(cond).NotTo(BeNil())
			Expect(cond.Status).To(Equal(metav1.ConditionFalse))
			Expect(cond.Reason).To(Equal("ClaimPending"))

			pvc := getBackupClaim()
			Expect(k8sClient.Create(ctx, &corev1.Event{
				ObjectMeta: metav1.ObjectMeta{Name: name + "-backup.provisioning", Namespace: namespace},
				InvolvedObject: corev1.ObjectReference{
					Kind: "PersistentVolumeClaim", APIVersion: "v1",
					Name: pvc.Name, Namespace: namespace, UID: pvc.UID,
				},
				Type:   corev1.EventTypeWarning,
				Reason: "ProvisioningFailed",
				Message: `failed to provision volume with StorageClass "standard": ` +
					`NodePath only supports ReadWriteOnce and ReadWriteOncePod (1.22+) access modes`,
				Source:         corev1.EventSource{Component: "rancher.io/local-path"},
				FirstTimestamp: metav1.Now(),
				LastTimestamp:  metav1.Now(),
				Count:          1,
			})).To(Succeed())
			reconcileWith(rosterOf(cluster, 3), nil)

			cond = volumeCondition()
			Expect(cond.Status).To(Equal(metav1.ConditionFalse))
			Expect(cond.Reason).To(Equal("ProvisioningFailed"))
			Expect(cond.Message).To(ContainSubstring("NodePath only supports ReadWriteOnce"))
			Expect(cond.Message).To(ContainSubstring("asks for ReadWriteMany"))
			failing := apimeta.FindStatusCondition(getCluster().Status.Conditions, kahunav1alpha1.ConditionBackupFailing)
			Expect(failing.Reason).To(Equal("BackupWaiting"))
			Expect(failing.Message).To(ContainSubstring(`PersistentVolumeClaim "` + name + `-backup" is not bound`))

			By("pointing the claim at a class that supports ReadWriteMany")
			obj := getCluster()
			obj.Spec.Backup.Volume.Claim.StorageClassName = ptr.To("nfs")
			Expect(k8sClient.Update(ctx, obj)).To(Succeed())
			reconcileWith(rosterOf(cluster, 3), nil)

			// The protection finalizer holds the delete until its controller, which envtest does not
			// run, removes it.
			old := &corev1.PersistentVolumeClaim{}
			if err := k8sClient.Get(ctx, backupClaimKey(), old); err == nil {
				Expect(old.UID).To(Equal(pvc.UID))
				Expect(old.DeletionTimestamp).NotTo(BeNil())
				old.Finalizers = nil
				Expect(k8sClient.Update(ctx, old)).To(Succeed())
			} else {
				Expect(apierrors.IsNotFound(err)).To(BeTrue(), "%v", err)
			}
			Eventually(func() error {
				return k8sClient.Get(ctx, backupClaimKey(), &corev1.PersistentVolumeClaim{})
			}).Should(Satisfy(apierrors.IsNotFound))

			reconcileWith(rosterOf(cluster, 3), nil)
			replaced := getBackupClaim()
			Expect(replaced.UID).NotTo(Equal(pvc.UID))
			Expect(replaced.Spec.StorageClassName).To(Equal(ptr.To("nfs")))
			// The new claim has no events yet, so the old failure is not reported against it.
			Expect(volumeCondition().Reason).To(Equal("ClaimPending"))

			bindBackupClaim()
			reconcileWith(rosterOf(cluster, 3), nil)
			cond = volumeCondition()
			Expect(cond.Status).To(Equal(metav1.ConditionTrue))
			Expect(cond.Reason).To(Equal("ClaimBound"))

			By("keeping a bound claim when the spec changes again")
			obj = getCluster()
			obj.Spec.Backup.Volume.Claim.Size = resource.MustParse("50Gi")
			Expect(k8sClient.Update(ctx, obj)).To(Succeed())
			reconcileWith(rosterOf(cluster, 3), nil)
			Expect(getBackupClaim().UID).To(Equal(replaced.UID))
		})

		It("reports a named backup claim that does not exist or cannot be shared", func() {
			obj := getCluster()
			obj.Spec.Backup = &kahunav1alpha1.BackupSpec{
				Schedule: testBackupSchedule,
				Volume:   &kahunav1alpha1.BackupVolumeSpec{ClaimName: ptr.To(name + "-shared")},
			}
			Expect(k8sClient.Update(ctx, obj)).To(Succeed())
			reconcileWith(rosterOf(cluster, 3), nil)
			Expect(volumeCondition().Reason).To(Equal("ClaimNotFound"))

			pvc := &corev1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{Name: name + "-shared", Namespace: namespace},
				Spec: corev1.PersistentVolumeClaimSpec{
					AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
					Resources: corev1.VolumeResourceRequirements{
						Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")},
					},
				},
			}
			Expect(k8sClient.Create(ctx, pvc)).To(Succeed())
			pvc.Status.Phase = corev1.ClaimBound
			pvc.Status.AccessModes = pvc.Spec.AccessModes
			Expect(k8sClient.Status().Update(ctx, pvc)).To(Succeed())
			reconcileWith(rosterOf(cluster, 3), nil)

			cond := volumeCondition()
			Expect(cond.Status).To(Equal(metav1.ConditionFalse))
			Expect(cond.Reason).To(Equal("NotReadWriteMany"))
		})

		// Kahuna 1.12.5 and later compose a backup that covers every partition from each node's share.
		It("accepts backups when the cluster can outgrow its replication factor", func() {
			obj := getCluster()
			obj.Spec.Replicas = ptr.To(int32(5))
			obj.Spec.Replication = &kahunav1alpha1.ReplicationSpec{Factor: 3}
			obj.Spec.Backup = &kahunav1alpha1.BackupSpec{
				Schedule: testBackupSchedule,
				Volume:   &kahunav1alpha1.BackupVolumeSpec{ClaimName: ptr.To("shared")},
			}
			Expect(k8sClient.Update(ctx, obj)).To(Succeed())
		})

		It("takes no backup when the image is too old to cover every partition under the factor", func() {
			obj := getCluster()
			obj.Spec.Image = testOldImage
			obj.Spec.Replication = &kahunav1alpha1.ReplicationSpec{Factor: 2}
			obj.Spec.Backup = &kahunav1alpha1.BackupSpec{
				Schedule: testBackupSchedule,
				Volume:   &kahunav1alpha1.BackupVolumeSpec{ClaimName: ptr.To("shared")},
			}
			Expect(k8sClient.Update(ctx, obj)).To(Succeed())

			fake := reconcileUsing(&fakeKahuna{membership: rosterOf(cluster, 3)})
			Expect(fake.calls()).To(BeEmpty())
			failing := apimeta.FindStatusCondition(getCluster().Status.Conditions, kahunav1alpha1.ConditionBackupFailing)
			Expect(failing).NotTo(BeNil())
			Expect(failing.Status).To(Equal(metav1.ConditionTrue))
			Expect(failing.Reason).To(Equal("UnsupportedImage"))
			Expect(failing.Message).To(ContainSubstring("Kahuna 1.12.5"))
		})

		Context("to a bucket", func() {
			enableGCSBackups := func() {
				obj := getCluster()
				obj.Spec.Backup = &kahunav1alpha1.BackupSpec{
					Schedule: testBackupSchedule,
					GCS:      &kahunav1alpha1.BackupGCSSpec{Bucket: testBucket},
				}
				Expect(k8sClient.Update(ctx, obj)).To(Succeed())
			}

			// The default is stored in the object, so a later operator release with a newer default
			// package does not roll a running cluster.
			It("stores the default extension package in the object", func() {
				enableGCSBackups()
				ext := getCluster().Spec.Backup.GCS.Extension
				Expect(ext).NotTo(BeNil())
				Expect(ext.Package).NotTo(BeNil())
				Expect(ext.Package.Version).To(Equal(defaultGCSPackageVersion))
				Expect(ext.Package.SHA256).To(Equal(defaultGCSPackageSHA256))
				Expect(ext.Package.Image).To(Equal(defaultExtensionFetchImage))
			})

			It("needs no claim, fetches the extension, and takes the first full backup", func() {
				reconcileWith(rosterOf(cluster, 3), nil)
				enableGCSBackups()
				reconcileWith(rosterOf(cluster, 3), nil)

				Expect(apierrors.IsNotFound(k8sClient.Get(ctx, backupClaimKey(), &corev1.PersistentVolumeClaim{}))).To(BeTrue())
				secret := &corev1.Secret{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name + "-backup-mac", Namespace: namespace}, secret)).To(Succeed())

				pod := getSTS().Spec.Template.Spec
				Expect(pod.InitContainers).To(HaveLen(1))
				Expect(pod.InitContainers[0].Name).To(Equal(fetchExtensionContainerName))
				volumes := make([]string, 0, len(pod.Volumes))
				for _, v := range pod.Volumes {
					volumes = append(volumes, v.Name)
				}
				Expect(volumes).To(ContainElements(backupMACVolumeName, extensionVolumeName))
				Expect(volumes).NotTo(ContainElement(backupVolumeName))

				rollOut()
				fake := reconcileUsing(&fakeKahuna{membership: rosterOf(cluster, 3)})
				Eventually(fake.calls).Should(HaveLen(1))
				Expect(volumeCondition()).To(BeNil())
				Eventually(func() string {
					reconcileUsing(&fakeKahuna{membership: rosterOf(cluster, 3)})
					return getCluster().Status.Backup.LastBackupID
				}).Should(Equal("backup-1"))
			})

			It("takes no backup when the image cannot load the gcs target", func() {
				enableGCSBackups()
				obj := getCluster()
				obj.Spec.Image = testPreGCSImage
				Expect(k8sClient.Update(ctx, obj)).To(Succeed())

				fake := reconcileUsing(&fakeKahuna{membership: rosterOf(cluster, 3)})
				Expect(fake.calls()).To(BeEmpty())
				failing := apimeta.FindStatusCondition(getCluster().Status.Conditions, kahunav1alpha1.ConditionBackupFailing)
				Expect(failing).NotTo(BeNil())
				Expect(failing.Status).To(Equal(metav1.ConditionTrue))
				Expect(failing.Reason).To(Equal("UnsupportedImage"))
				Expect(failing.Message).To(ContainSubstring("Kahuna 1.16.3"))
			})

			It("rejects a spec with both a volume and a bucket, or neither", func() {
				obj := getCluster()
				obj.Spec.Backup = &kahunav1alpha1.BackupSpec{
					Schedule: testBackupSchedule,
					Volume:   &kahunav1alpha1.BackupVolumeSpec{ClaimName: ptr.To("shared")},
					GCS:      &kahunav1alpha1.BackupGCSSpec{Bucket: testBucket},
				}
				err := k8sClient.Update(ctx, obj)
				Expect(err).To(HaveOccurred())
				Expect(err.Error()).To(ContainSubstring("exactly one of backup.volume or backup.gcs"))

				obj = getCluster()
				obj.Spec.Backup = &kahunav1alpha1.BackupSpec{Schedule: testBackupSchedule}
				Expect(k8sClient.Update(ctx, obj)).NotTo(Succeed())
			})

			It("rejects options that the typed fields own or that are not gcs settings", func() {
				for _, key := range []string{"gcs.bucket", "gcs.credentials-path", "solarium.environment"} {
					obj := getCluster()
					obj.Spec.Backup = &kahunav1alpha1.BackupSpec{
						Schedule: testBackupSchedule,
						GCS: &kahunav1alpha1.BackupGCSSpec{
							Bucket: testBucket, Options: map[string]string{key: "x"},
						},
					}
					err := k8sClient.Update(ctx, obj)
					Expect(err).To(HaveOccurred(), key)
					Expect(err.Error()).To(ContainSubstring("backup.gcs.options keys"))
				}
			})

			It("rejects an extension with both a package and an assembly path, or a bad digest", func() {
				obj := getCluster()
				obj.Spec.Backup = &kahunav1alpha1.BackupSpec{
					Schedule: testBackupSchedule,
					GCS: &kahunav1alpha1.BackupGCSSpec{
						Bucket: testBucket,
						Extension: &kahunav1alpha1.BackupExtensionSpec{
							Package:      &kahunav1alpha1.ExtensionPackageSpec{Version: "1.16.3", SHA256: defaultGCSPackageSHA256},
							AssemblyPath: testBundleDLL,
						},
					},
				}
				Expect(k8sClient.Update(ctx, obj)).NotTo(Succeed())

				obj = getCluster()
				obj.Spec.Backup = &kahunav1alpha1.BackupSpec{
					Schedule: testBackupSchedule,
					GCS: &kahunav1alpha1.BackupGCSSpec{
						Bucket: testBucket,
						Extension: &kahunav1alpha1.BackupExtensionSpec{
							Package: &kahunav1alpha1.ExtensionPackageSpec{Version: "1.16.3", SHA256: "F1A5"},
						},
					},
				}
				Expect(k8sClient.Update(ctx, obj)).NotTo(Succeed())
			})
		})

		It("rejects a backup volume that names both a claim and a template", func() {
			obj := getCluster()
			obj.Spec.Backup = &kahunav1alpha1.BackupSpec{
				Schedule: testBackupSchedule,
				Volume: &kahunav1alpha1.BackupVolumeSpec{
					ClaimName: ptr.To("shared"),
					Claim:     &kahunav1alpha1.VolumeSpec{Size: resource.MustParse("5Gi")},
				},
			}
			Expect(k8sClient.Update(ctx, obj)).NotTo(Succeed())
		})
	})

	It("pins the bootstrap size so a later scale does not change who founds the cluster", func() {
		reconcileWith(rosterOf(cluster, 3), nil)

		obj := getCluster()
		obj.Spec.Replicas = ptr.To(int32(5))
		Expect(k8sClient.Update(ctx, obj)).To(Succeed())
		reconcileWith(rosterOf(cluster, 3), nil)

		Expect(getCluster().Status.BootstrapSize).To(Equal(int32(3)))

		cm := &corev1.ConfigMap{}
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: configMapName(cluster), Namespace: namespace}, cm)).To(Succeed())
		Expect(cm.Data[topologyFileName]).To(ContainSubstring("BOOTSTRAP_SIZE=3"))
		Expect(cm.Data[topologyFileName]).To(ContainSubstring("REPLICAS=5"))
	})
})
