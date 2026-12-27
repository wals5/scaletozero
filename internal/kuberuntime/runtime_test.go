package kuberuntime

import (
	"slices"
	"testing"

	"github.com/wals5/scaletozero/internal/protocol"
	"github.com/wals5/scaletozero/internal/runtime"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"
)

const workerID = "stz-0123456789abcdef01234567"

func testConfig() Config {
	return Config{
		Namespace: "workers", Pool: "default", Image: "example.org/worker:v1",
		TokenSecret: "worker-token", CPU: "250m", Memory: "256Mi",
		Args: []string{"--listen=:9090", "--slots=1", "--", "/engine"},
	}
}

func newRuntime(t *testing.T, client typedcorev1.CoreV1Interface, cfg Config) *Runtime {
	t.Helper()
	r, err := New(client, cfg)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestPodContract(t *testing.T) {
	ctx := t.Context()
	cfg := testConfig()
	cfg.EngineSecret = "object-store"
	cfg.Args = append(cfg.Args, "$(STZ_WORKER_TOKEN)")
	r := newRuntime(t, fake.NewSimpleClientset().CoreV1(), cfg)
	if _, err := r.Create(ctx, workerID); err != nil {
		t.Fatal(err)
	}
	p, err := r.pods.Get(ctx, workerID, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	spec, c := p.Spec, p.Spec.Containers[0]
	args := []string{"--id=" + workerID, "--listen=:9090", "--slots=1", "--", "/engine", "$$(STZ_WORKER_TOKEN)"}
	if !slices.Equal(c.Command, []string{"/compute_ctl"}) || !slices.Equal(c.Args, args) || c.Image != cfg.Image {
		t.Fatalf("unexpected process %v %v", c.Command, c.Args)
	}
	if spec.RestartPolicy != v1.RestartPolicyNever || *spec.AutomountServiceAccountToken ||
		!*spec.SecurityContext.RunAsNonRoot || *c.SecurityContext.AllowPrivilegeEscalation ||
		!*c.SecurityContext.ReadOnlyRootFilesystem || !slices.Contains(c.SecurityContext.Capabilities.Drop, "ALL") {
		t.Fatal("worker isolation settings missing")
	}
	if probe := c.ReadinessProbe.HTTPGet; probe.Path != "/readyz" || probe.Port.IntVal != Port {
		t.Errorf("unexpected probe %v", probe)
	}
	token := c.Env[0]
	if token.Name != protocol.TokenEnv || token.Value != "" || token.ValueFrom.SecretKeyRef.Name != cfg.TokenSecret ||
		token.ValueFrom.SecretKeyRef.Key != "token" || c.EnvFrom[0].SecretRef.Name != cfg.EngineSecret {
		t.Error("expected secret references")
	}
	for _, size := range []v1.ResourceList{c.Resources.Requests, c.Resources.Limits} {
		if size.Cpu().MilliValue() != 250 || size.Memory().Value() != 256<<20 {
			t.Errorf("unexpected worker resources %v", size)
		}
	}
	tmp := spec.Volumes[0].EmptyDir
	if c.VolumeMounts[0].MountPath != "/tmp" || tmp.Medium != v1.StorageMediumMemory || tmp.SizeLimit.Value() != 256<<20 {
		t.Error("expected bounded memory scratch")
	}
}

func TestInvalidConfig(t *testing.T) {
	client := fake.NewSimpleClientset().CoreV1()
	for field, mutate := range map[string]func(*Config){
		"namespace": func(c *Config) { c.Namespace = "" },
		"pool":      func(c *Config) { c.Pool = "one,two" },
		"image":     func(c *Config) { c.Image = "" },
		"token":     func(c *Config) { c.TokenSecret = "" },
		"engine":    func(c *Config) { c.EngineSecret = "bad/name" },
		"cpu":       func(c *Config) { c.CPU = "0" },
		"memory":    func(c *Config) { c.Memory = "-1Gi" },
	} {
		cfg := testConfig()
		mutate(&cfg)
		if _, err := New(client, cfg); err == nil {
			t.Errorf("accepted invalid %s", field)
		}
	}
}

func TestPoolOwnership(t *testing.T) {
	ctx := t.Context()
	client := fake.NewSimpleClientset().CoreV1()
	cfg := testConfig()
	first := newRuntime(t, client, cfg)
	worker, err := first.Create(ctx, workerID)
	if err != nil {
		t.Fatal(err)
	}
	if err := first.Delete(ctx, worker); err == nil {
		t.Fatal("fake API provides no UID, so deletion must fail closed")
	}
	cfg.Pool = "other"
	other := newRuntime(t, client, cfg)
	if _, err := other.Create(ctx, workerID); err == nil {
		t.Fatal("adopted another pool's Pod")
	}
	if instances, err := other.List(ctx); err != nil || len(instances) != 0 {
		t.Fatalf("unexpected workers %v, err %v", instances, err)
	}
	worker.UID = "untrusted"
	if err := other.Delete(ctx, worker); err == nil {
		t.Fatal("deleted another pool's Pod")
	}
}

func TestPodLifecycle(t *testing.T) {
	cfg := testConfig()
	for _, tc := range []struct {
		phase            v1.PodPhase
		ip, url          string
		exited, deleting bool
	}{
		{v1.PodPending, "", "", false, false},
		{v1.PodPending, "10.0.0.2", "http://10.0.0.2:9090", false, false},
		{v1.PodRunning, "fd00::1", "http://[fd00::1]:9090", false, false},
		{v1.PodRunning, "10.0.0.2", "http://10.0.0.2:9090", false, true},
		{v1.PodSucceeded, "10.0.0.2", "", true, false},
		{v1.PodFailed, "", "", true, false},
	} {
		p := newRuntime(t, fake.NewSimpleClientset().CoreV1(), cfg).workerPod(workerID)
		p.Namespace, p.UID = cfg.Namespace, "uid"
		p.Status = v1.PodStatus{Phase: tc.phase, PodIP: tc.ip}
		if tc.deleting {
			now := metav1.Now()
			p.DeletionTimestamp = &now
		}
		r := newRuntime(t, fake.NewSimpleClientset(p).CoreV1(), cfg)
		got, err := r.List(t.Context())
		want := runtime.Instance{ID: workerID, UID: "uid", URL: tc.url, Exited: tc.exited, Deleting: tc.deleting}
		if err != nil || len(got) != 1 || got[0] != want {
			t.Errorf("%+v: got %v, %v", tc, got, err)
		}
	}
}

func TestWorkerLaunchFields(t *testing.T) {
	cfg := testConfig()
	r := newRuntime(t, fake.NewSimpleClientset().CoreV1(), cfg)
	for name, mutate := range map[string]func(*v1.Pod){
		"missing": func(p *v1.Pod) { p.Spec.Containers = nil },
		"image":   func(p *v1.Pod) { p.Spec.Containers[0].Image = "other:image" },
		"command": func(p *v1.Pod) { p.Spec.Containers[0].Command = nil },
		"id":      func(p *v1.Pod) { p.Spec.Containers[0].Args[0] = "--id=other" },
		"args":    func(p *v1.Pod) { p.Spec.Containers[0].Args = nil },
		"request": func(p *v1.Pod) { delete(p.Spec.Containers[0].Resources.Requests, v1.ResourceCPU) },
		"limit":   func(p *v1.Pod) { delete(p.Spec.Containers[0].Resources.Limits, v1.ResourceMemory) },
	} {
		p := r.workerPod(workerID)
		mutate(p)
		if _, err := r.instance(p); err == nil {
			t.Errorf("accepted incompatible worker %s", name)
		}
	}
}
