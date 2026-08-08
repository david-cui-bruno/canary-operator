// Package controller implements the CanaryRollout reconciler.
//
// Reconciliation model: the CRD status plus the cluster state IS the state
// machine. Every reconcile derives what to do from (spec, status, observed
// Deployments) alone, so the operator can crash at any point and resume
// correctly. No in-memory state survives between reconciles, and none is
// needed.
//
// Rollout lifecycle:
//
//	Progressing --(all steps healthy+paused)--> Promoting --> Succeeded
//	     |                                          |
//	     +--(deadline exceeded / restart budget)----+--> Failed (rolled back)
//
// Invariant maintained at every step: stable.replicas + canary.replicas ==
// originalReplicas, so total serving capacity never drops mid-rollout.
package controller

import (
	"context"
	"fmt"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/log"

	rolloutsv1alpha1 "github.com/david-cui-bruno/canary-operator/api/v1alpha1"
)

const (
	finalizerName = "rollouts.dcui.dev/cleanup"

	// Labels stamped on the canary Deployment for adoption after restarts.
	labelManagedBy = "rollouts.dcui.dev/managed-by"
	labelRollout   = "rollouts.dcui.dev/rollout"

	defaultProgressDeadline = 120 * time.Second

	condReady = "Ready"
)

// CanaryRolloutReconciler reconciles CanaryRollout objects.
type CanaryRolloutReconciler struct {
	client.Client
	Scheme *runtime.Scheme
	// Clock is swappable for tests.
	Now func() time.Time
}

// +kubebuilder:rbac:groups=rollouts.dcui.dev,resources=canaryrollouts,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=rollouts.dcui.dev,resources=canaryrollouts/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=rollouts.dcui.dev,resources=canaryrollouts/finalizers,verbs=update
// +kubebuilder:rbac:groups=apps,resources=deployments,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=core,resources=pods,verbs=get;list;watch

func (r *CanaryRolloutReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

func (r *CanaryRolloutReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx)

	var ro rolloutsv1alpha1.CanaryRollout
	if err := r.Get(ctx, req.NamespacedName, &ro); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	// --- deletion: clean up the canary, restore stable, drop finalizer ---
	if !ro.DeletionTimestamp.IsZero() {
		if controllerutil.ContainsFinalizer(&ro, finalizerName) {
			if err := r.cleanup(ctx, &ro); err != nil {
				return ctrl.Result{}, err
			}
			controllerutil.RemoveFinalizer(&ro, finalizerName)
			if err := r.Update(ctx, &ro); err != nil {
				return ctrl.Result{}, err
			}
		}
		return ctrl.Result{}, nil
	}

	if !controllerutil.ContainsFinalizer(&ro, finalizerName) {
		controllerutil.AddFinalizer(&ro, finalizerName)
		if err := r.Update(ctx, &ro); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{Requeue: true}, nil
	}

	// Terminal phases: nothing to do.
	if ro.Status.Phase == rolloutsv1alpha1.PhaseSucceeded ||
		ro.Status.Phase == rolloutsv1alpha1.PhaseFailed {
		return ctrl.Result{}, nil
	}

	// --- observe the world ---
	var stable appsv1.Deployment
	if err := r.Get(ctx, types.NamespacedName{Namespace: ro.Namespace, Name: ro.Spec.TargetRef}, &stable); err != nil {
		if apierrors.IsNotFound(err) {
			return r.fail(ctx, &ro, fmt.Sprintf("target Deployment %q not found", ro.Spec.TargetRef), false)
		}
		return ctrl.Result{}, err
	}

	// First reconcile: record the pre-rollout replica count.
	if ro.Status.OriginalReplicas == nil {
		replicas := int32(1)
		if stable.Spec.Replicas != nil {
			replicas = *stable.Spec.Replicas
		}
		ro.Status.OriginalReplicas = &replicas
		ro.Status.Phase = rolloutsv1alpha1.PhaseProgressing
		ro.Status.StepIndex = 0
		ro.Status.StepStartTime = &metav1.Time{Time: r.now()}
		ro.Status.ObservedGeneration = ro.Generation
		if err := r.Status().Update(ctx, &ro); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{Requeue: true}, nil
	}

	total := *ro.Status.OriginalReplicas

	// --- promotion phase: flip stable to the new image, remove canary ---
	if ro.Status.Phase == rolloutsv1alpha1.PhasePromoting {
		return r.promote(ctx, &ro, &stable, total)
	}

	// --- progressing: drive the current step ---
	stepIdx := int(ro.Status.StepIndex)
	if stepIdx >= len(ro.Spec.Steps) {
		// All steps done: enter promotion.
		ro.Status.Phase = rolloutsv1alpha1.PhasePromoting
		ro.Status.Reason = "AllStepsPassed"
		if err := r.Status().Update(ctx, &ro); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{Requeue: true}, nil
	}
	step := ro.Spec.Steps[stepIdx]

	canaryWant := canaryReplicasFor(total, step.Weight)
	stableWant := total - canaryWant

	// Ensure canary Deployment exists with the right image and size.
	canary, err := r.ensureCanary(ctx, &ro, &stable, canaryWant)
	if err != nil {
		return ctrl.Result{}, err
	}

	// Ensure stable is scaled down to its share.
	if stable.Spec.Replicas == nil || *stable.Spec.Replicas != stableWant {
		stable.Spec.Replicas = &stableWant
		if err := r.Update(ctx, &stable); err != nil {
			return ctrl.Result{}, err
		}
	}

	// --- health gate ---
	deadline := defaultProgressDeadline
	if ro.Spec.HealthGate.ProgressDeadlineSeconds > 0 {
		deadline = time.Duration(ro.Spec.HealthGate.ProgressDeadlineSeconds) * time.Second
	}

	restarts, err := r.canaryRestarts(ctx, &ro)
	if err != nil {
		return ctrl.Result{}, err
	}
	if restarts > ro.Spec.HealthGate.MaxRestarts {
		logger.Info("restart budget exceeded, rolling back",
			"restarts", restarts, "budget", ro.Spec.HealthGate.MaxRestarts)
		return r.fail(ctx, &ro,
			fmt.Sprintf("canary exceeded restart budget (%d > %d) at step %d",
				restarts, ro.Spec.HealthGate.MaxRestarts, stepIdx), true)
	}

	canaryReady := canary.Status.ReadyReplicas == canaryWant &&
		canary.Status.UpdatedReplicas == canaryWant &&
		canary.Generation == canary.Status.ObservedGeneration

	if !canaryReady {
		// Not ready yet: still inside the step deadline?
		if ro.Status.StepStartTime != nil &&
			r.now().Sub(ro.Status.StepStartTime.Time) > deadline {
			return r.fail(ctx, &ro,
				fmt.Sprintf("canary not ready within %s at step %d", deadline, stepIdx), true)
		}
		r.updateCounts(&ro, canary, &stable)
		if err := r.Status().Update(ctx, &ro); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: 2 * time.Second}, nil
	}

	// Canary is ready: anchor the pause window.
	if ro.Status.CanaryReadySince == nil {
		ro.Status.CanaryReadySince = &metav1.Time{Time: r.now()}
		r.updateCounts(&ro, canary, &stable)
		ro.Status.Reason = fmt.Sprintf("Step%dHealthy", stepIdx)
		if err := r.Status().Update(ctx, &ro); err != nil {
			return ctrl.Result{}, err
		}
	}

	pause := time.Duration(step.PauseSeconds) * time.Second
	held := r.now().Sub(ro.Status.CanaryReadySince.Time)
	if held < pause {
		// Requeue at most every 5s during the hold: the health gate (restart
		// budget) must keep firing while a canary is parked at a step. Pod
		// restarts don't bump the owned Deployment's generation, so nothing
		// else would wake us.
		wait := pause - held
		if wait > 5*time.Second {
			wait = 5 * time.Second
		}
		return ctrl.Result{RequeueAfter: wait}, nil
	}

	// Step passed: advance.
	ro.Status.StepIndex++
	ro.Status.StepStartTime = &metav1.Time{Time: r.now()}
	ro.Status.CanaryReadySince = nil
	ro.Status.Reason = fmt.Sprintf("Step%dPassed", stepIdx)
	if err := r.Status().Update(ctx, &ro); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{Requeue: true}, nil
}

// promote flips the stable Deployment to the canary image, restores its
// replica count, deletes the canary, and marks the rollout Succeeded.
func (r *CanaryRolloutReconciler) promote(ctx context.Context, ro *rolloutsv1alpha1.CanaryRollout, stable *appsv1.Deployment, total int32) (ctrl.Result, error) {
	idx := containerIndex(stable, ro.Spec.Container)
	if idx < 0 {
		return r.fail(ctx, ro, fmt.Sprintf("container %q not found in target", ro.Spec.Container), true)
	}
	changed := false
	if stable.Spec.Template.Spec.Containers[idx].Image != ro.Spec.Image {
		stable.Spec.Template.Spec.Containers[idx].Image = ro.Spec.Image
		changed = true
	}
	if stable.Spec.Replicas == nil || *stable.Spec.Replicas != total {
		stable.Spec.Replicas = &total
		changed = true
	}
	if changed {
		if err := r.Update(ctx, stable); err != nil {
			return ctrl.Result{}, err
		}
	}

	// Wait for the stable rollout of the new image to complete before
	// removing canary capacity (capacity invariant).
	if stable.Status.UpdatedReplicas != total || stable.Status.ReadyReplicas != total ||
		stable.Generation != stable.Status.ObservedGeneration {
		return ctrl.Result{RequeueAfter: 2 * time.Second}, nil
	}

	if err := r.deleteCanary(ctx, ro); err != nil {
		return ctrl.Result{}, err
	}

	ro.Status.Phase = rolloutsv1alpha1.PhaseSucceeded
	ro.Status.Reason = "Promoted"
	ro.Status.CanaryReplicas = 0
	ro.Status.StableReplicas = total
	meta.SetStatusCondition(&ro.Status.Conditions, metav1.Condition{
		Type: condReady, Status: metav1.ConditionTrue,
		Reason: "Promoted", Message: "rollout promoted to " + ro.Spec.Image,
		ObservedGeneration: ro.Generation,
	})
	return ctrl.Result{}, r.Status().Update(ctx, ro)
}

// fail rolls back (restore stable replicas, delete canary) and marks Failed.
// rollback=false is for cases where there is nothing to restore.
func (r *CanaryRolloutReconciler) fail(ctx context.Context, ro *rolloutsv1alpha1.CanaryRollout, reason string, rollback bool) (ctrl.Result, error) {
	if rollback {
		if err := r.cleanup(ctx, ro); err != nil {
			return ctrl.Result{}, err
		}
	}
	ro.Status.Phase = rolloutsv1alpha1.PhaseFailed
	ro.Status.Reason = reason
	ro.Status.CanaryReplicas = 0
	if ro.Status.OriginalReplicas != nil {
		ro.Status.StableReplicas = *ro.Status.OriginalReplicas
	}
	meta.SetStatusCondition(&ro.Status.Conditions, metav1.Condition{
		Type: condReady, Status: metav1.ConditionFalse,
		Reason: "RolledBack", Message: reason,
		ObservedGeneration: ro.Generation,
	})
	return ctrl.Result{}, r.Status().Update(ctx, ro)
}

// cleanup restores the stable Deployment to its original replica count and
// deletes the canary Deployment. Idempotent.
func (r *CanaryRolloutReconciler) cleanup(ctx context.Context, ro *rolloutsv1alpha1.CanaryRollout) error {
	if ro.Status.OriginalReplicas != nil {
		var stable appsv1.Deployment
		err := r.Get(ctx, types.NamespacedName{Namespace: ro.Namespace, Name: ro.Spec.TargetRef}, &stable)
		if err == nil {
			if stable.Spec.Replicas == nil || *stable.Spec.Replicas != *ro.Status.OriginalReplicas {
				stable.Spec.Replicas = ro.Status.OriginalReplicas
				if err := r.Update(ctx, &stable); err != nil {
					return err
				}
			}
		} else if !apierrors.IsNotFound(err) {
			return err
		}
	}
	return r.deleteCanary(ctx, ro)
}

func (r *CanaryRolloutReconciler) deleteCanary(ctx context.Context, ro *rolloutsv1alpha1.CanaryRollout) error {
	var canary appsv1.Deployment
	err := r.Get(ctx, types.NamespacedName{Namespace: ro.Namespace, Name: canaryName(ro)}, &canary)
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	return client.IgnoreNotFound(r.Delete(ctx, &canary))
}

// ensureCanary creates or adopts the canary Deployment and converges its
// image and replica count. Adoption (get-then-create-on-missing keyed by a
// deterministic name + labels) makes reconciliation resumable after crashes.
func (r *CanaryRolloutReconciler) ensureCanary(ctx context.Context, ro *rolloutsv1alpha1.CanaryRollout, stable *appsv1.Deployment, replicas int32) (*appsv1.Deployment, error) {
	name := canaryName(ro)
	var canary appsv1.Deployment
	err := r.Get(ctx, types.NamespacedName{Namespace: ro.Namespace, Name: name}, &canary)
	if apierrors.IsNotFound(err) {
		desired, buildErr := r.buildCanary(ro, stable, replicas)
		if buildErr != nil {
			return nil, buildErr
		}
		if err := r.Create(ctx, desired); err != nil {
			if apierrors.IsAlreadyExists(err) { // lost a race with ourselves
				return &canary, r.Get(ctx, types.NamespacedName{Namespace: ro.Namespace, Name: name}, &canary)
			}
			return nil, err
		}
		return desired, nil
	}
	if err != nil {
		return nil, err
	}

	// Converge mutable fields.
	idx := containerIndex(&canary, ro.Spec.Container)
	changed := false
	if idx >= 0 && canary.Spec.Template.Spec.Containers[idx].Image != ro.Spec.Image {
		canary.Spec.Template.Spec.Containers[idx].Image = ro.Spec.Image
		changed = true
	}
	if canary.Spec.Replicas == nil || *canary.Spec.Replicas != replicas {
		canary.Spec.Replicas = &replicas
		changed = true
	}
	if changed {
		if err := r.Update(ctx, &canary); err != nil {
			return nil, err
		}
	}
	return &canary, nil
}

// buildCanary derives the canary Deployment from the stable pod template with
// only the image swapped, plus selector/labels namespaced to this rollout so
// the two Deployments never fight over pods.
func (r *CanaryRolloutReconciler) buildCanary(ro *rolloutsv1alpha1.CanaryRollout, stable *appsv1.Deployment, replicas int32) (*appsv1.Deployment, error) {
	tpl := stable.Spec.Template.DeepCopy()
	idx := containerIndex(stable, ro.Spec.Container)
	if idx < 0 {
		return nil, fmt.Errorf("container %q not found in target", ro.Spec.Container)
	}
	tpl.Spec.Containers[idx].Image = ro.Spec.Image

	labels := map[string]string{}
	for k, v := range stable.Spec.Selector.MatchLabels {
		labels[k] = v
	}
	labels[labelRollout] = ro.Name // disjoint from stable's selector

	tpl.Labels = labels

	canary := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      canaryName(ro),
			Namespace: ro.Namespace,
			Labels: map[string]string{
				labelManagedBy: "canary-operator",
				labelRollout:   ro.Name,
			},
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{MatchLabels: labels},
			Template: *tpl,
		},
	}
	if err := controllerutil.SetControllerReference(ro, canary, r.Scheme); err != nil {
		return nil, err
	}
	return canary, nil
}

// canaryRestarts sums container restarts across the canary's pods.
func (r *CanaryRolloutReconciler) canaryRestarts(ctx context.Context, ro *rolloutsv1alpha1.CanaryRollout) (int32, error) {
	var pods corev1.PodList
	if err := r.List(ctx, &pods,
		client.InNamespace(ro.Namespace),
		client.MatchingLabels{labelRollout: ro.Name}); err != nil {
		return 0, err
	}
	var total int32
	for _, p := range pods.Items {
		for _, cs := range p.Status.ContainerStatuses {
			total += cs.RestartCount
		}
	}
	return total, nil
}

func (r *CanaryRolloutReconciler) updateCounts(ro *rolloutsv1alpha1.CanaryRollout, canary, stable *appsv1.Deployment) {
	ro.Status.CanaryReplicas = canary.Status.ReadyReplicas
	ro.Status.StableReplicas = stable.Status.ReadyReplicas
	ro.Status.ObservedGeneration = ro.Generation
}

// canaryReplicasFor rounds up so a nonzero weight always runs at least 1 pod.
func canaryReplicasFor(total, weight int32) int32 {
	n := (total*weight + 99) / 100
	if n < 1 {
		n = 1
	}
	if n > total {
		n = total
	}
	return n
}

func canaryName(ro *rolloutsv1alpha1.CanaryRollout) string {
	return ro.Spec.TargetRef + "-canary-" + ro.Name
}

func containerIndex(d *appsv1.Deployment, name string) int {
	cs := d.Spec.Template.Spec.Containers
	if len(cs) == 0 {
		return -1
	}
	if name == "" {
		return 0
	}
	for i, c := range cs {
		if c.Name == name {
			return i
		}
	}
	return -1
}

// SetupWithManager wires the reconciler: watch rollouts, plus owned canary
// Deployments so their status changes trigger reconciles.
func (r *CanaryRolloutReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&rolloutsv1alpha1.CanaryRollout{}).
		Owns(&appsv1.Deployment{}).
		Complete(r)
}
