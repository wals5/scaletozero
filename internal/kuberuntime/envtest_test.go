//go:build integration

package kuberuntime

import (
	"context"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/wals5/scaletozero/internal/endpoint"
	"github.com/wals5/scaletozero/internal/jobs"
	"github.com/wals5/scaletozero/internal/pool"
	"github.com/wals5/scaletozero/internal/runtime"
	"github.com/wals5/scaletozero/internal/scaling"
	"github.com/wals5/scaletozero/internal/workerclient"
	v1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
)

// This uses a local API server and etcd. No scheduler or kubelet runs.
func TestKubernetesAPI(t *testing.T) {
	env := &envtest.Environment{UseExistingCluster: new(bool)}
	rest, err := env.Start()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := env.Stop(); err != nil {
			t.Error(err)
		}
	})
	// Keep the local API client's rate limiter above the reconciliation
	// frequency so that a test probe never starves the controller.
	rest.QPS, rest.Burst = 50, 50
	core, err := typedcorev1.NewForConfig(rest)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	cfg := testConfig()
	ns := &v1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: cfg.Namespace}}
	if _, err := core.Namespaces().Create(ctx, ns, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	t.Run("WorkerIdentity", func(t *testing.T) {
		checkIdentity(t, ctx, newRuntime(t, core, cfg))
	})
	t.Run("WrapperAndRevision", func(t *testing.T) {
		cfg := wrappedConfig()
		r := newRuntime(t, core, cfg)
		w, err := r.Create(ctx, workerID+"-wrapped")
		if err != nil || w.UID == "" {
			t.Fatalf("API rejected wrapped worker: %+v %v", w, err)
		}
		pod, err := r.pods.Get(ctx, w.ID, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		checkWrappedPod(t, cfg, pod)
		checkRevisionMismatch(t, ctx, core, cfg, w.ID)
		if err := r.Delete(ctx, w); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("HTTPServiceWorker", func(t *testing.T) { checkServiceWorker(t, core) })
	t.Run("LaunchConfiguration", func(t *testing.T) {
		prior := serviceConfig()
		prior.Pool = "launch-config"
		prior.Args = append([]string{"--slots=1", "--work-timeout=30m0s"}, prior.Args...)
		id := workerID + "-launch"
		for field, change := range map[string]func(*Config){
			"--slots":        func(c *Config) { c.Args[0] = "--slots=2" },
			"--work-timeout": func(c *Config) { c.Args[1] = "--work-timeout=2m0s" },
			"cpu":            func(c *Config) { c.CPU = "500m" },
			"memory":         func(c *Config) { c.Memory = "512Mi" },
		} {
			t.Run(field, func(t *testing.T) {
				next := prior
				next.Args = slices.Clone(prior.Args)
				change(&next)
				checkMismatch(t, ctx, core, prior, next, id, "launch configuration ("+field)
			})
		}
		// Equivalent resource quantities survive Kubernetes normalization.
		prior.CPU, prior.Memory = "0.25", "268435456"
		rt := newRuntime(t, core, prior)
		got, err := rt.List(ctx)
		if err != nil || len(got) != 1 {
			t.Fatalf("same configuration refused: %v %v", got, err)
		}
		if err := rt.Delete(ctx, got[0]); err != nil {
			t.Fatal(err)
		}
		prior.Args[0] = "--slots=2"
		if got, err := newRuntime(t, core, prior).List(ctx); err != nil || len(got) != 0 {
			t.Fatalf("new settings refused after drain: %v %v", got, err)
		}
	})
	t.Run("CanceledHTTPWake", func(t *testing.T) {
		rt := newRuntime(t, core, serviceConfig())
		c, m := pendingController(t, rt)
		disconnect := requestWorker(t, m)
		awaitPool(t, c, func(s pool.Snapshot) bool { return s.Queued == 1 && s.Workers == 1 })
		disconnect()
		awaitRemoval(t, c, rt)
	})
	t.Run("PendingAfterRestart", func(t *testing.T) {
		cfg := serviceConfig()
		cfg.Pool = "restart"
		if _, err := newRuntime(t, core, cfg).Create(t.Context(), "stz-before-restart"); err != nil {
			t.Fatal(err)
		}
		rt := newRuntime(t, core, cfg)
		c, _ := pendingController(t, rt)
		awaitPool(t, c, func(s pool.Snapshot) bool { return s.Workers == 1 && s.Queued == 0 })
		awaitRemoval(t, c, rt)
	})
	t.Run("LostCreateReply", func(t *testing.T) {
		cfg := serviceConfig()
		cfg.Pool = "lost-reply"
		rt := &lostCreateReply{newRuntime(t, core, cfg), make(chan struct{}, 1), make(chan struct{})}
		c, m := pendingController(t, rt)
		disconnect := requestWorker(t, m)
		select {
		case <-rt.discovered:
		case <-time.After(5 * time.Second):
			t.Fatalf("missing inventory after lost reply: %+v", c.Snapshot())
		}
		// The API server sees the Pod but the controller has not received
		// that List yet. Losing the last waiter cannot prove zero workers.
		disconnect()
		if s := c.Snapshot(); s.Starting == 0 || s.LastLaunchError == "" || s.Queued != 0 {
			t.Fatalf("lost pending launch before inventory confirmation: %+v", s)
		}
		close(rt.resume)
		awaitPool(t, c, func(s pool.Snapshot) bool { return s.Workers == 1 })
		awaitRemoval(t, c, rt.Runtime)
	})
	t.Run("PendingAndFailedWorkers", func(t *testing.T) {
		cfg.Pool = "pending"
		checkReconciliation(t, newRuntime(t, core, cfg))
	})
}

func checkIdentity(t *testing.T, ctx context.Context, r *Runtime) {
	first, err := r.Create(ctx, workerID)
	if err != nil || first.UID == "" || first.URL != "" || first.Exited || first.Deleting {
		t.Fatalf("expected pending worker, got %v, %v", first, err)
	}
	if retry, err := r.Create(ctx, workerID); err != nil || retry != first {
		t.Fatalf("retry changed worker identity: %v, %v", retry, err)
	}
	pod, err := r.pods.Get(ctx, workerID, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	updated := pod.DeepCopy()
	updated.Labels["phase"] = "draining"
	if _, err := r.pods.Update(ctx, updated, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := r.pods.Update(ctx, pod, metav1.UpdateOptions{}); !apierrors.IsConflict(err) {
		t.Fatalf("expected stale resourceVersion conflict, got %v", err)
	}
	if err := r.Delete(ctx, first); err != nil {
		t.Fatal(err)
	}
	if err := r.Delete(ctx, first); err != nil {
		t.Fatalf("delete retry: %v", err)
	}
	second, err := r.Create(ctx, workerID)
	if err != nil || second.UID == first.UID {
		t.Fatalf("expected replacement, got %v, %v", second, err)
	}
	if err := r.Delete(ctx, first); !apierrors.IsConflict(err) {
		t.Fatalf("expected stale UID conflict, got %v", err)
	}
	if got, err := r.List(ctx); err != nil || len(got) != 1 || got[0] != second {
		t.Fatalf("replacement did not survive stale delete: %v, %v", got, err)
	}
}

// The real pool owns Pod count. Simulate scheduler and kubelet status,
// then submit an actual policy/v1 eviction to the API server.
func checkReconciliation(t *testing.T, r *Runtime) {
	store, err := jobs.Open(filepath.Join(t.TempDir(), "controller.db"), 3)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	for _, id := range []string{"first", "second", "overflow"} {
		if _, _, err := store.Submit(id, "inputs/data"); err != nil {
			t.Fatal(err)
		}
	}
	policy := scaling.Policy{MaxWorkers: 2, Slots: 1, IdleTimeout: time.Second}
	controller, err := pool.New(store, r, workerclient.New("test", time.Second), policy, 100*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	done := make(chan error, 1)
	go func() { done <- controller.Run(ctx) }()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	// Wait for consecutive observations with the same two UIDs. Every
	// observation must preserve the full queue and the configured ceiling.
	stablePair := func(exclude string) []runtime.Instance {
		t.Helper()
		var last map[string]bool
		for ctx.Err() == nil {
			list, err := r.List(ctx)
			if err != nil {
				t.Fatal(err)
			}
			counts, err := store.Counts()
			if err != nil || counts != (jobs.Counts{Queued: 3}) || len(list) > 2 {
				t.Fatalf("unexpected jobs or pod count: %+v, %v, %v", counts, list, err)
			}
			if len(list) == 2 && list[0].UID != exclude && list[1].UID != exclude {
				if last[list[0].UID] && last[list[1].UID] {
					return list
				}
				last = map[string]bool{list[0].UID: true, list[1].UID: true}
			}
			time.Sleep(250 * time.Millisecond)
		}
		t.Fatalf("pool did not converge: %+v", controller.Snapshot())
		return nil
	}
	before := stablePair("")
	p, err := r.pods.Get(ctx, before[0].ID, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	p.Status.Phase = v1.PodPending
	p.Status.Conditions = []v1.PodCondition{{
		Type: v1.PodScheduled, Status: v1.ConditionFalse, Reason: v1.PodReasonUnschedulable,
	}}
	p, err = r.pods.UpdateStatus(ctx, p, metav1.UpdateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if got := stablePair(""); !slices.Contains(got, before[0]) || !slices.Contains(got, before[1]) {
		t.Fatalf("unschedulable workers should retain their slots: %v -> %v", before, got)
	}
	p.Status.Phase = v1.PodFailed
	if _, err := r.pods.UpdateStatus(ctx, p, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	after := stablePair(before[0].UID)
	if !slices.Contains(after, before[1]) {
		t.Fatalf("unrelated pending worker replaced: %v -> %v", before, after)
	}
	survivor := after[0]
	if survivor == before[1] {
		survivor = after[1]
	}
	uid := types.UID(before[1].UID)
	eviction := &policyv1.Eviction{
		ObjectMeta:    metav1.ObjectMeta{Namespace: p.Namespace, Name: before[1].ID},
		DeleteOptions: &metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid}},
	}
	if err := r.pods.EvictV1(ctx, eviction); err != nil {
		t.Fatal(err)
	}
	if got := stablePair(before[1].UID); !slices.Contains(got, survivor) {
		t.Fatalf("eviction replaced an unrelated worker: %v -> %v", after, got)
	}
	if s := controller.Snapshot(); s.Target != 2 || s.Workers != 2 || s.Ready != 0 || s.Queued != 3 || s.Running != 0 {
		t.Fatal(s)
	}
}

// Only the reply is lost. Pause the next nonempty inventory after the API
// read so the test can cancel demand without racing reconciliation.
type lostCreateReply struct {
	*Runtime
	discovered, resume chan struct{}
}

func (r *lostCreateReply) Create(ctx context.Context, id string) (runtime.Instance, error) {
	if _, err := r.Runtime.Create(ctx, id); err != nil {
		return runtime.Instance{}, err
	}
	return runtime.Instance{}, context.DeadlineExceeded
}

func (r *lostCreateReply) List(ctx context.Context) ([]runtime.Instance, error) {
	list, err := r.Runtime.List(ctx)
	if len(list) > 0 {
		select {
		case r.discovered <- struct{}{}:
		default:
		}
		select {
		case <-r.resume:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return list, err
}

func pendingController(t *testing.T, r runtime.Runtime) (*pool.Controller, *endpoint.Manager) {
	t.Helper()
	m := endpoint.New(1, 10*time.Second)
	p := scaling.Policy{MaxWorkers: 1, Slots: 1, IdleTimeout: time.Second, StartupTimeout: 500 * time.Millisecond}
	c, err := pool.NewService(m, r, workerclient.New("test", time.Second), p, 100*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
	return c, m
}

func requestWorker(t *testing.T, m *endpoint.Manager) func() {
	t.Helper()
	req, disconnect := context.WithCancel(t.Context())
	t.Cleanup(disconnect)
	result := make(chan error, 1)
	go func() { _, err := m.Acquire(req); result <- err }()
	return func() {
		t.Helper()
		disconnect()
		if err := <-result; err != context.Canceled {
			t.Fatal("disconnect", err)
		}
	}
}

func awaitPool(t *testing.T, c *pool.Controller, ready func(pool.Snapshot) bool) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		if ready(c.Snapshot()) {
			return
		}
	}
	t.Fatalf("pending cancellation did not converge: %+v", c.Snapshot())
}

func awaitRemoval(t *testing.T, c *pool.Controller, r *Runtime) {
	t.Helper()
	awaitPool(t, c, func(s pool.Snapshot) bool {
		return s.InventoryError == "" && s.Workers == 0 && s.Starting == 0 && s.Target == 0 && s.Queued == 0 && s.Running == 0
	})
	if live, err := r.List(t.Context()); err != nil || len(live) != 0 {
		t.Fatal("leaked pending pod", live, err)
	}
}
