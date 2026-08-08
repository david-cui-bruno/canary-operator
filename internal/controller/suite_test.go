// Integration tests against a real kube-apiserver + etcd (envtest).
//
// These are NOT mocks: the reconciler runs against the same API machinery a
// production cluster uses (optimistic concurrency, status subresource,
// finalizers, owner refs). What envtest does not run is kubelet and the
// built-in Deployment controller, so pod readiness is simulated by patching
// Deployment status the way those controllers would.
package controller

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	rolloutsv1alpha1 "github.com/david-cui-bruno/canary-operator/api/v1alpha1"
)

var (
	k8sClient client.Client
	testEnv   *envtest.Environment
	ctx       context.Context
	cancel    context.CancelFunc
)

const ns = "default"

func TestMain(m *testing.M) {
	logf.SetLogger(zap.New(zap.WriteTo(testWriter{}), zap.UseDevMode(true)))
	ctx, cancel = context.WithCancel(context.Background())

	testEnv = &envtest.Environment{
		CRDDirectoryPaths:     []string{filepath.Join("..", "..", "config", "crd")},
		ErrorIfCRDPathMissing: true,
	}
	cfg, err := testEnv.Start()
	if err != nil {
		panic(err)
	}

	scheme := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(rolloutsv1alpha1.AddToScheme(scheme))

	mgr, err := ctrl.NewManager(cfg, ctrl.Options{
		Scheme:  scheme,
		Metrics: metricsserver.Options{BindAddress: "0"},
	})
	if err != nil {
		panic(err)
	}
	k8sClient = mgr.GetClient()

	if err := (&CanaryRolloutReconciler{
		Client: mgr.GetClient(),
		Scheme: mgr.GetScheme(),
	}).SetupWithManager(mgr); err != nil {
		panic(err)
	}

	go func() {
		if err := mgr.Start(ctx); err != nil {
			panic(err)
		}
	}()
	// wait for cache sync
	if !mgr.GetCache().WaitForCacheSync(ctx) {
		panic("cache did not sync")
	}

	code := m.Run()
	cancel()
	_ = testEnv.Stop()
	if code != 0 {
		panic(fmt.Sprintf("tests failed: %d", code))
	}
}

type testWriter struct{}

func (testWriter) Write(p []byte) (int, error) { return len(p), nil } // quiet logs

// --- helpers ---

func makeDeployment(name string, replicas int32) *appsv1.Deployment {
	labels := map[string]string{"app": name}
	return &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{MatchLabels: labels},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: labels},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{
						Name:  "app",
						Image: "nginx:1.0",
					}},
				},
			},
		},
	}
}

// markDeploymentReady simulates what the Deployment controller + kubelet
// would do: report all replicas up-to-date and ready.
func markDeploymentReady(t *testing.T, name string) {
	t.Helper()
	eventually(t, 10*time.Second, func() error {
		var d appsv1.Deployment
		if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, &d); err != nil {
			return err
		}
		want := int32(0)
		if d.Spec.Replicas != nil {
			want = *d.Spec.Replicas
		}
		d.Status.Replicas = want
		d.Status.UpdatedReplicas = want
		d.Status.ReadyReplicas = want
		d.Status.AvailableReplicas = want
		d.Status.ObservedGeneration = d.Generation
		return k8sClient.Status().Update(ctx, &d)
	})
}

func eventually(t *testing.T, timeout time.Duration, f func() error) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var last error
	for time.Now().Before(deadline) {
		if last = f(); last == nil {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("condition not met within %s: %v", timeout, last)
}

func getRollout(t *testing.T, name string) *rolloutsv1alpha1.CanaryRollout {
	t.Helper()
	var ro rolloutsv1alpha1.CanaryRollout
	if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, &ro); err != nil {
		t.Fatal(err)
	}
	return &ro
}

func mustCreate(t *testing.T, obj client.Object) {
	t.Helper()
	if err := k8sClient.Create(ctx, obj); err != nil {
		t.Fatal(err)
	}
}

type errString string

func (e errString) Error() string { return string(e) }

func errf(format string, args ...any) error {
	return errString(fmt.Sprintf(format, args...))
}

func expectReplicas(name string, want int32) error {
	var d appsv1.Deployment
	if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, &d); err != nil {
		return err
	}
	if d.Spec.Replicas == nil || *d.Spec.Replicas != want {
		got := int32(-1)
		if d.Spec.Replicas != nil {
			got = *d.Spec.Replicas
		}
		return errf("%s spec.replicas = %d, want %d", name, got, want)
	}
	return nil
}

// markDeploymentReadyOnce is the non-fatal variant for use inside eventually.
func markDeploymentReadyOnce(name string) {
	var d appsv1.Deployment
	if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, &d); err != nil {
		return
	}
	want := int32(0)
	if d.Spec.Replicas != nil {
		want = *d.Spec.Replicas
	}
	if d.Status.ReadyReplicas == want && d.Status.UpdatedReplicas == want &&
		d.Status.ObservedGeneration == d.Generation {
		return
	}
	d.Status.Replicas = want
	d.Status.UpdatedReplicas = want
	d.Status.ReadyReplicas = want
	d.Status.AvailableReplicas = want
	d.Status.ObservedGeneration = d.Generation
	_ = k8sClient.Status().Update(ctx, &d)
}

// keepReady re-marks a deployment ready for `dur` so the operator sees a
// healthy canary across scale-ups (each replica change resets readiness).
func keepReady(t *testing.T, name string, dur time.Duration) {
	t.Helper()
	deadline := time.Now().Add(dur)
	for time.Now().Before(deadline) {
		markDeploymentReadyOnce(name)
		time.Sleep(100 * time.Millisecond)
	}
}

// assertCapacity checks the serving-capacity invariant:
// stable.spec.replicas + canary.spec.replicas == total.
func assertCapacity(t *testing.T, stableName, canaryName string, total int32) {
	t.Helper()
	var s, c appsv1.Deployment
	if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: stableName}, &s); err != nil {
		t.Fatal(err)
	}
	if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: canaryName}, &c); err != nil {
		t.Fatal(err)
	}
	sum := int32(0)
	if s.Spec.Replicas != nil {
		sum += *s.Spec.Replicas
	}
	if c.Spec.Replicas != nil {
		sum += *c.Spec.Replicas
	}
	if sum != total {
		t.Fatalf("capacity invariant violated: stable+canary = %d, want %d", sum, total)
	}
}
