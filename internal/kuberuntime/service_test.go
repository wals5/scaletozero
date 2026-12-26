package kuberuntime

import (
	"slices"
	"testing"

	"github.com/wals5/scaletozero/internal/runtime"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"
)

func serviceConfig() Config {
	cfg := wrappedConfig()
	cfg.Pool = "service"
	cfg.Args = []string{"--listen=:9090", "--adapter=service", "--ready-path=/health", "--", "python3", "-S", "/app/query.py", "{port}"}
	return cfg
}

func checkServiceWorker(t *testing.T, core typedcorev1.CoreV1Interface) {
	t.Helper()
	ctx := t.Context()
	cfg := serviceConfig()
	rt := newRuntime(t, core, cfg)
	i, err := rt.Create(ctx, workerID+"-query")
	if err != nil {
		t.Fatal(err)
	}
	pod, err := rt.pods.Get(ctx, i.ID, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if len(pod.Spec.InitContainers) != 1 || pod.Spec.InitContainers[0].Image != cfg.WrapperImage {
		t.Fatal("missing installer")
	}
	worker := pod.Spec.Containers[0]
	if !slices.Equal(worker.Args, append([]string{"--id=" + i.ID}, cfg.Args...)) ||
		!slices.Equal(worker.Command, []string{"/stz/compute_ctl"}) ||
		len(worker.Ports) != 1 || worker.Ports[0].ContainerPort != Port ||
		worker.ReadinessProbe.HTTPGet.Path != "/readyz" || len(worker.EnvFrom) != 0 {
		t.Fatalf("unexpected wrapped service: %+v", worker)
	}
	// The fake client does not assign UIDs. Use the live API for deletion checks.
	if i.UID == "" {
		return
	}
	if err = rt.CancelPending(ctx, i); err != nil {
		t.Fatal(err)
	}
	if err = rt.CancelPending(ctx, i); err != nil {
		t.Fatal("cancellation retry:", err)
	}
	next, err := rt.Create(ctx, i.ID)
	if err != nil || next.UID == i.UID {
		t.Fatal("replacement", next, err)
	}
	if err = rt.CancelPending(ctx, i); err == nil {
		t.Fatal("stale cancellation accepted")
	}
	pod, err = rt.pods.Get(ctx, next.ID, metav1.GetOptions{})
	if err != nil {
		t.Fatal("lost replacement", err)
	}
	pod.Status.PodIP = "192.0.2.19"
	if _, err = rt.pods.UpdateStatus(ctx, pod, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err = rt.CancelPending(ctx, next); err == nil {
		t.Fatal("stale observation canceled an addressed Pod")
	}
	live, err := rt.List(ctx)
	if err != nil || len(live) != 1 || live[0].UID != next.UID || live[0].URL != "http://192.0.2.19:9090" {
		t.Fatal("service must route through the supervisor", live, err)
	}
	if err = rt.Delete(ctx, next); err != nil {
		t.Fatal(err)
	}
}

func TestServiceWorker(t *testing.T) {
	checkServiceWorker(t, fake.NewSimpleClientset().CoreV1())
}

func TestCancelPendingRequiresUnstartedWorker(t *testing.T) {
	for _, tt := range []struct {
		name    string
		state   v1.PodStatus
		allowed bool
	}{
		{"unscheduled", v1.PodStatus{Phase: v1.PodPending}, true},
		{"image", v1.PodStatus{Phase: v1.PodPending, ContainerStatuses: []v1.ContainerStatus{{State: v1.ContainerState{Waiting: &v1.ContainerStateWaiting{Reason: "ImagePullBackOff"}}}}}, true},
		{"started", v1.PodStatus{Phase: v1.PodPending, ContainerStatuses: []v1.ContainerStatus{{State: v1.ContainerState{Running: &v1.ContainerStateRunning{}}}}}, false},
		{"running", v1.PodStatus{Phase: v1.PodRunning}, false},
		{"addressed", v1.PodStatus{Phase: v1.PodPending, PodIP: "192.0.2.1"}, false},
		{"ips", v1.PodStatus{Phase: v1.PodPending, PodIPs: []v1.PodIP{{IP: "192.0.2.2"}}}, false},
		{"unknown", v1.PodStatus{Phase: v1.PodUnknown}, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cfg := testConfig()
			pod := &v1.Pod{ObjectMeta: metav1.ObjectMeta{Name: workerID, Namespace: cfg.Namespace, UID: "uid", ResourceVersion: "4", Labels: map[string]string{
				"app.kubernetes.io/managed-by": "scaletozero", "scaletozero.io/pool": cfg.Pool, workerLabel: workerID,
			}}, Status: tt.state}
			rt := newRuntime(t, fake.NewSimpleClientset(pod).CoreV1(), cfg)
			err := rt.CancelPending(t.Context(), runtime.Instance{ID: workerID, UID: "uid"})
			if (err == nil) != tt.allowed {
				t.Fatal("cancel", err)
			}
			list, err := rt.List(t.Context())
			if err != nil || (len(list) == 0) != tt.allowed {
				t.Fatal("unexpected inventory", list, err)
			}
		})
	}
}
