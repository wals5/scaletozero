package kuberuntime

import (
	"context"
	"slices"
	"strings"
	"testing"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"
)

func wrappedConfig() Config {
	cfg := testConfig()
	cfg.Pool = "wrapped"
	cfg.Image = "example.org/python:v1"
	cfg.WrapperImage = "example.org/controller:v1"
	cfg.Revision = strings.Repeat("a", 40)
	cfg.Args = []string{"--listen=:9090", "--adapter=command", "--", "python3", "/app/run.py", "$(literal)"}
	return cfg
}

func checkWrappedPod(t *testing.T, cfg Config, pod *v1.Pod) {
	t.Helper()
	spec := pod.Spec
	if pod.Labels[revisionLabel] != cfg.Revision || len(spec.InitContainers) != 1 || len(spec.Containers) != 1 {
		t.Fatalf("unexpected revision or container counts for %q", pod.Name)
	}
	init, worker := spec.InitContainers[0], spec.Containers[0]
	if init.Name != "install-wrapper" || init.Image != cfg.WrapperImage ||
		!slices.Equal(init.Command, []string{"/compute_ctl"}) || !slices.Equal(init.Args, []string{"--install-dir=/stz"}) {
		t.Fatalf("incorrect installer %s %v %v", init.Image, init.Command, init.Args)
	}
	want := []string{"--id=" + pod.Name, "--listen=:9090", "--adapter=command", "--", "python3", "/app/run.py", "$$(literal)"}
	if worker.Image != cfg.Image || !slices.Equal(worker.Command, []string{"/stz/compute_ctl"}) || !slices.Equal(worker.Args, want) {
		t.Fatalf("incorrect worker %s %v %v", worker.Image, worker.Command, worker.Args)
	}
	if len(spec.Volumes) != 2 || len(init.VolumeMounts) != 1 || len(worker.VolumeMounts) != 2 {
		t.Fatal("expected a shared installer volume and separate worker scratch")
	}
	mount := init.VolumeMounts[0]
	if mount.MountPath != "/stz" || mount.ReadOnly ||
		!slices.ContainsFunc(spec.Volumes, func(v v1.Volume) bool { return v.Name == mount.Name && v.EmptyDir != nil }) ||
		!slices.ContainsFunc(worker.VolumeMounts, func(m v1.VolumeMount) bool {
			return m.Name == mount.Name && m.MountPath == mount.MountPath && m.ReadOnly
		}) ||
		!slices.ContainsFunc(worker.VolumeMounts, func(m v1.VolumeMount) bool { return m.Name != mount.Name && m.MountPath == "/tmp" && !m.ReadOnly }) {
		t.Fatal("installer and worker mount paths do not match")
	}
	for _, resources := range []v1.ResourceList{init.Resources.Requests, init.Resources.Limits, worker.Resources.Requests, worker.Resources.Limits} {
		if resources.Cpu().MilliValue() != 250 || resources.Memory().Value() != 256<<20 {
			t.Fatalf("unexpected resource policy: %v", resources)
		}
	}
}

func TestWrapperInjection(t *testing.T) {
	client := fake.NewSimpleClientset().CoreV1()
	cfg := wrappedConfig()
	r := newRuntime(t, client, cfg)
	for _, id := range []string{workerID, workerID + "-next"} {
		if _, err := r.Create(t.Context(), id); err != nil {
			t.Fatal(err)
		}
		pod, err := r.pods.Get(t.Context(), id, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		checkWrappedPod(t, cfg, pod)
	}
	cfg.WrapperImage = "  "
	if _, err := New(client, cfg); err == nil {
		t.Fatal("accepted a blank wrapper image")
	}
	cfg.WrapperImage = ""
	r = newRuntime(t, client, cfg)
	if len(r.spec.InitContainers) != 0 || len(r.spec.Volumes) != 1 || !slices.Equal(r.spec.Containers[0].Command, []string{"/compute_ctl"}) {
		t.Fatal("worker with a bundled supervisor unexpectedly needs an installer")
	}
}

func TestRevisionMismatch(t *testing.T) {
	for _, old := range []string{"", strings.Repeat("b", 40)} {
		cfg := wrappedConfig()
		cfg.Revision = old
		core := fake.NewSimpleClientset().CoreV1()
		r := newRuntime(t, core, cfg)
		if _, err := r.Create(t.Context(), workerID); err != nil {
			t.Fatal(err)
		}
		// The fake tracker does not assign UIDs. Supply one so Delete
		// must actually check the revision instead of rejecting an empty UID.
		pod, err := r.pods.Get(t.Context(), workerID, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		pod.UID = "prior-uid"
		if _, err := r.pods.Update(t.Context(), pod, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		checkRevisionMismatch(t, t.Context(), core, cfg, workerID)
	}
}

func checkRevisionMismatch(t *testing.T, ctx context.Context, core typedcorev1.CoreV1Interface, prior Config, id string) {
	t.Helper()
	next := prior
	next.Revision = strings.Repeat("c", 40)
	checkMismatch(t, ctx, core, prior, next, id, "revision")
}

// Exercise the AlreadyExists recovery path, pool discovery and cleanup
// against the exact same name, namespace, pool and UID.
func checkMismatch(t *testing.T, ctx context.Context, core typedcorev1.CoreV1Interface, prior, next Config, id, reason string) {
	t.Helper()
	owner := newRuntime(t, core, prior)
	original, err := owner.Create(ctx, id)
	if err != nil || original.UID == "" {
		t.Fatalf("prior worker: %+v %v", original, err)
	}
	current := newRuntime(t, core, next)
	conflict := func(op string, err error) {
		t.Helper()
		if err == nil || !strings.Contains(err.Error(), reason) {
			t.Fatalf("%s: expected %s mismatch, got %v", op, reason, err)
		}
	}
	_, err = current.Create(ctx, id)
	conflict("create retry", err)
	_, err = current.List(ctx)
	conflict("inventory", err)
	conflict("delete", current.Delete(ctx, original))
	conflict("withdraw pending", current.CancelPending(ctx, original))
	if got, err := owner.List(ctx); err != nil || len(got) != 1 || got[0] != original {
		t.Fatalf("lost prior worker: %+v %v", got, err)
	}
}
