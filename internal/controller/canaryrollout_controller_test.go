package controller

import (
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"

	rolloutsv1alpha1 "github.com/david-cui-bruno/canary-operator/api/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// TestHappyPathPromotion drives a 2-step rollout to promotion:
// canary scales 20% -> 50%, stable shrinks to keep capacity constant,
// then stable flips to the new image and the canary is removed.
func TestHappyPathPromotion(t *testing.T) {
	dep := makeDeployment("web", 10)
	mustCreate(t, dep)
	markDeploymentReady(t, "web")

	ro := &rolloutsv1alpha1.CanaryRollout{
		ObjectMeta: metav1.ObjectMeta{Name: "web-v2", Namespace: ns},
		Spec: rolloutsv1alpha1.CanaryRolloutSpec{
			TargetRef: "web",
			Image:     "nginx:2.0",
			Steps: []rolloutsv1alpha1.CanaryStep{
				{Weight: 20, PauseSeconds: 1},
				{Weight: 50, PauseSeconds: 6},
			},
			HealthGate: rolloutsv1alpha1.HealthGate{ProgressDeadlineSeconds: 60},
		},
	}
	mustCreate(t, ro)

	canaryName := "web-canary-web-v2"

	// Step 0: canary at 20% of 10 = 2 replicas, stable at 8.
	eventually(t, 15*time.Second, func() error {
		return expectReplicas(canaryName, 2)
	})
	eventually(t, 15*time.Second, func() error {
		return expectReplicas("web", 8)
	})
	// capacity invariant at step 0
	assertCapacity(t, "web", canaryName, 10)
	markDeploymentReady(t, canaryName)
	keepReady(t, canaryName, 3*time.Second) // pass the 1s step-0 pause

	// Step 1: canary at 50% = 5, stable at 5. The 6s step-1 pause gives us a
	// window to observe the split before promotion.
	eventually(t, 20*time.Second, func() error {
		markDeploymentReadyOnce(canaryName)
		if err := expectReplicas(canaryName, 5); err != nil {
			return err
		}
		return expectReplicas("web", 5)
	})
	assertCapacity(t, "web", canaryName, 10)
	keepReady(t, canaryName, 8*time.Second) // pass the 6s step-1 pause

	// Promotion: stable image flips, replicas restored; keep simulating the
	// deployment controller while the operator waits for the new image rollout.
	eventually(t, 30*time.Second, func() error {
		markDeploymentReadyOnce(canaryName)
		markDeploymentReadyOnce("web")
		var d appsv1.Deployment
		if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: "web"}, &d); err != nil {
			return err
		}
		if img := d.Spec.Template.Spec.Containers[0].Image; img != "nginx:2.0" {
			return errf("stable image = %s, want nginx:2.0", img)
		}
		if *d.Spec.Replicas != 10 {
			return errf("stable replicas = %d, want 10", *d.Spec.Replicas)
		}
		return nil
	})

	// Canary deleted, rollout Succeeded.
	eventually(t, 30*time.Second, func() error {
		markDeploymentReadyOnce("web")
		var d appsv1.Deployment
		err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: canaryName}, &d)
		if err == nil {
			return errf("canary still exists")
		}
		ro := getRollout(t, "web-v2")
		if ro.Status.Phase != rolloutsv1alpha1.PhaseSucceeded {
			return errf("phase = %s, want Succeeded (reason %s)", ro.Status.Phase, ro.Status.Reason)
		}
		return nil
	})
}

// TestDeadlineRollback verifies that a canary that never becomes ready is
// rolled back: canary deleted, stable restored to the original replica count,
// phase Failed with a reason.
func TestDeadlineRollback(t *testing.T) {
	dep := makeDeployment("api", 4)
	mustCreate(t, dep)
	markDeploymentReady(t, "api")

	ro := &rolloutsv1alpha1.CanaryRollout{
		ObjectMeta: metav1.ObjectMeta{Name: "api-bad", Namespace: ns},
		Spec: rolloutsv1alpha1.CanaryRolloutSpec{
			TargetRef: "api",
			Image:     "nginx:borked",
			Steps:     []rolloutsv1alpha1.CanaryStep{{Weight: 25}},
			HealthGate: rolloutsv1alpha1.HealthGate{
				ProgressDeadlineSeconds: 2, // fail fast; canary never marked ready
			},
		},
	}
	mustCreate(t, ro)

	canaryName := "api-canary-api-bad"

	// Canary appears (1 replica = ceil(4*25%)), stable shrinks to 3...
	eventually(t, 15*time.Second, func() error {
		return expectReplicas(canaryName, 1)
	})
	// ...but never becomes ready. Deadline passes -> rollback.
	eventually(t, 30*time.Second, func() error {
		ro := getRollout(t, "api-bad")
		if ro.Status.Phase != rolloutsv1alpha1.PhaseFailed {
			return errf("phase = %s, want Failed", ro.Status.Phase)
		}
		return nil
	})
	// Stable restored, canary gone.
	eventually(t, 15*time.Second, func() error {
		if err := expectReplicas("api", 4); err != nil {
			return err
		}
		var d appsv1.Deployment
		if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: canaryName}, &d); err == nil {
			return errf("canary still exists after rollback")
		}
		return nil
	})
	// Stable image untouched.
	var d appsv1.Deployment
	if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: "api"}, &d); err != nil {
		t.Fatal(err)
	}
	if img := d.Spec.Template.Spec.Containers[0].Image; img != "nginx:1.0" {
		t.Fatalf("stable image mutated during failed rollout: %s", img)
	}
}

// TestDeletionCleanup verifies the finalizer path: deleting a mid-flight
// rollout removes the canary and restores the stable replica count.
func TestDeletionCleanup(t *testing.T) {
	dep := makeDeployment("worker", 6)
	mustCreate(t, dep)
	markDeploymentReady(t, "worker")

	ro := &rolloutsv1alpha1.CanaryRollout{
		ObjectMeta: metav1.ObjectMeta{Name: "worker-v2", Namespace: ns},
		Spec: rolloutsv1alpha1.CanaryRolloutSpec{
			TargetRef: "worker",
			Image:     "nginx:2.0",
			Steps:     []rolloutsv1alpha1.CanaryStep{{Weight: 50, PauseSeconds: 3600}}, // parked
			HealthGate: rolloutsv1alpha1.HealthGate{ProgressDeadlineSeconds: 600},
		},
	}
	mustCreate(t, ro)

	canaryName := "worker-canary-worker-v2"
	eventually(t, 15*time.Second, func() error {
		return expectReplicas(canaryName, 3)
	})
	markDeploymentReady(t, canaryName)

	// Delete mid-step.
	if err := k8sClient.Delete(ctx, getRollout(t, "worker-v2")); err != nil {
		t.Fatal(err)
	}
	eventually(t, 20*time.Second, func() error {
		var d appsv1.Deployment
		if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: canaryName}, &d); err == nil {
			return errf("canary still exists after rollout deletion")
		}
		return expectReplicas("worker", 6)
	})
}

// TestWeightMath checks canaryReplicasFor edge cases.
func TestWeightMath(t *testing.T) {
	cases := []struct{ total, weight, want int32 }{
		{10, 20, 2},
		{10, 25, 3},  // rounds up
		{4, 25, 1},
		{1, 1, 1},    // nonzero weight always >= 1 pod
		{3, 100, 3},  // never exceeds total
		{10, 100, 10},
	}
	for _, c := range cases {
		if got := canaryReplicasFor(c.total, c.weight); got != c.want {
			t.Errorf("canaryReplicasFor(%d,%d) = %d, want %d", c.total, c.weight, got, c.want)
		}
	}
}

// TestRestartBudgetRollback verifies the second health gate: pods restarting
// beyond the budget trigger rollback even while the deployment reads ready.
func TestRestartBudgetRollback(t *testing.T) {
	dep := makeDeployment("queue", 4)
	mustCreate(t, dep)
	markDeploymentReady(t, "queue")

	ro := &rolloutsv1alpha1.CanaryRollout{
		ObjectMeta: metav1.ObjectMeta{Name: "queue-v2", Namespace: ns},
		Spec: rolloutsv1alpha1.CanaryRolloutSpec{
			TargetRef:  "queue",
			Image:      "nginx:2.0",
			Steps:      []rolloutsv1alpha1.CanaryStep{{Weight: 50, PauseSeconds: 3600}},
			HealthGate: rolloutsv1alpha1.HealthGate{ProgressDeadlineSeconds: 600, MaxRestarts: 2},
		},
	}
	mustCreate(t, ro)

	canaryName := "queue-canary-queue-v2"
	eventually(t, 15*time.Second, func() error {
		return expectReplicas(canaryName, 2)
	})
	markDeploymentReady(t, canaryName)

	// Simulate a crash-looping canary pod: create a pod carrying the rollout
	// label with restartCount over budget. (envtest has no kubelet, so pods
	// are ours to fabricate, same as deployment status.)
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "queue-canary-crash", Namespace: ns,
			Labels: map[string]string{"app": "queue", "rollouts.dcui.dev/rollout": "queue-v2"},
		},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "app", Image: "nginx:2.0"}}},
	}
	mustCreate(t, pod)
	eventually(t, 10*time.Second, func() error {
		var p corev1.Pod
		if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: pod.Name}, &p); err != nil {
			return err
		}
		p.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "app", RestartCount: 3}}
		return k8sClient.Status().Update(ctx, &p)
	})

	eventually(t, 30*time.Second, func() error {
		ro := getRollout(t, "queue-v2")
		if ro.Status.Phase != rolloutsv1alpha1.PhaseFailed {
			return errf("phase = %s (reason %s), want Failed", ro.Status.Phase, ro.Status.Reason)
		}
		return nil
	})
	eventually(t, 15*time.Second, func() error {
		return expectReplicas("queue", 4) // stable restored
	})
}

// TestCrashResume simulates an operator restart mid-rollout: we stop nothing
// (the manager keeps running), but we verify the reconciler's state derivation
// by wiping non-persistent expectations: the canary Deployment already exists
// when a fresh reconcile adopts it (get-then-converge path) rather than
// erroring on create. We drive this by bumping the rollout generation
// (spec change) mid-step, which forces a full re-derivation pass.
func TestAdoptionIdempotency(t *testing.T) {
	dep := makeDeployment("cache", 6)
	mustCreate(t, dep)
	markDeploymentReady(t, "cache")

	ro := &rolloutsv1alpha1.CanaryRollout{
		ObjectMeta: metav1.ObjectMeta{Name: "cache-v2", Namespace: ns},
		Spec: rolloutsv1alpha1.CanaryRolloutSpec{
			TargetRef:  "cache",
			Image:      "nginx:2.0",
			Steps:      []rolloutsv1alpha1.CanaryStep{{Weight: 34, PauseSeconds: 3600}},
			HealthGate: rolloutsv1alpha1.HealthGate{ProgressDeadlineSeconds: 600},
		},
	}
	mustCreate(t, ro)

	canaryName := "cache-canary-cache-v2"
	eventually(t, 15*time.Second, func() error {
		return expectReplicas(canaryName, 3) // ceil(6*34%)=3 canary, 3 stable
	})

	// Mid-step spec change: new image. The reconciler must converge the
	// EXISTING canary deployment (adoption), not fail on AlreadyExists.
	roObj := getRollout(t, "cache-v2")
	roObj.Spec.Image = "nginx:2.1"
	if err := k8sClient.Update(ctx, roObj); err != nil {
		t.Fatal(err)
	}
	eventually(t, 15*time.Second, func() error {
		var d appsv1.Deployment
		if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: canaryName}, &d); err != nil {
			return err
		}
		if img := d.Spec.Template.Spec.Containers[0].Image; img != "nginx:2.1" {
			return errf("canary image = %s, want nginx:2.1 (adoption/convergence failed)", img)
		}
		return nil
	})
	// Capacity invariant still holds after convergence.
	assertCapacity(t, "cache", canaryName, 6)
}
