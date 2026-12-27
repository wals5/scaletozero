// Package kuberuntime provisions a single-use Pod for each managed worker.
package kuberuntime

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"strconv"
	"strings"

	"github.com/wals5/scaletozero/internal/protocol"
	"github.com/wals5/scaletozero/internal/runtime"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/apimachinery/pkg/util/validation"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/utils/ptr"
)

const (
	Port        = 9090
	workerLabel = "scaletozero.io/worker-id"
)

type Config struct {
	WrapperImage, Revision    string
	Namespace, Pool, Image    string
	TokenSecret, EngineSecret string
	CPU, Memory               string
	Args                      []string // compute_ctl flags followed by -- and the engine argv
}

type Runtime struct {
	revision string
	pods     typedcorev1.PodInterface
	owner    labels.Set
	spec     v1.PodSpec
}

var _ runtime.Runtime = (*Runtime)(nil)

func New(client typedcorev1.CoreV1Interface, cfg Config) (*Runtime, error) {
	if len(validation.IsDNS1123Label(cfg.Namespace)) > 0 || cfg.Pool == "" || len(validation.IsValidLabelValue(cfg.Pool)) > 0 {
		return nil, errors.New("invalid worker namespace or pool")
	}
	if strings.TrimSpace(cfg.Image) == "" {
		return nil, errors.New("worker image required")
	}
	if len(validation.IsDNS1123Subdomain(cfg.TokenSecret)) > 0 || (cfg.EngineSecret != "" && len(validation.IsDNS1123Subdomain(cfg.EngineSecret)) > 0) {
		return nil, errors.New("invalid worker secret name")
	}
	cpu, err := resource.ParseQuantity(cfg.CPU)
	if err != nil || cpu.Sign() <= 0 {
		return nil, errors.New("worker CPU must be a positive quantity")
	}
	mem, err := resource.ParseQuantity(cfg.Memory)
	if err != nil || mem.Sign() <= 0 {
		return nil, errors.New("worker memory must be a positive quantity")
	}
	resources := v1.ResourceList{v1.ResourceCPU: cpu, v1.ResourceMemory: mem}
	owner := labels.Set{"app.kubernetes.io/managed-by": "scaletozero", "scaletozero.io/pool": cfg.Pool}
	spec := workerSpec(cfg, resources)
	if cfg.WrapperImage != "" {
		if strings.TrimSpace(cfg.WrapperImage) == "" {
			return nil, errors.New("empty wrapper image")
		}
		injectWrapper(&spec, cfg.WrapperImage)
	}
	return &Runtime{pods: client.Pods(cfg.Namespace), owner: owner, spec: spec, revision: cfg.Revision}, nil
}

func workerSpec(cfg Config, resources v1.ResourceList) v1.PodSpec {
	container := v1.Container{
		Name: "worker", Image: cfg.Image, Command: []string{"/compute_ctl"},
		Ports:     []v1.ContainerPort{{Name: "management", ContainerPort: Port}},
		Resources: v1.ResourceRequirements{Requests: resources, Limits: resources.DeepCopy()},
		SecurityContext: &v1.SecurityContext{
			AllowPrivilegeEscalation: ptr.To(false),
			ReadOnlyRootFilesystem:   ptr.To(true),
			Capabilities:             &v1.Capabilities{Drop: []v1.Capability{"ALL"}},
		},
		ReadinessProbe: &v1.Probe{
			ProbeHandler:  v1.ProbeHandler{HTTPGet: &v1.HTTPGetAction{Path: "/readyz", Port: intstr.FromInt32(Port)}},
			PeriodSeconds: 2, FailureThreshold: 1,
		},
		Env: []v1.EnvVar{{Name: protocol.TokenEnv, ValueFrom: &v1.EnvVarSource{
			SecretKeyRef: &v1.SecretKeySelector{LocalObjectReference: v1.LocalObjectReference{Name: cfg.TokenSecret}, Key: "token"},
		}}},
		VolumeMounts: []v1.VolumeMount{{Name: "scratch", MountPath: "/tmp"}},
	}
	if cfg.EngineSecret != "" {
		container.EnvFrom = []v1.EnvFromSource{{SecretRef: &v1.SecretEnvSource{
			LocalObjectReference: v1.LocalObjectReference{Name: cfg.EngineSecret},
		}}}
	}
	// Preserve literal arguments through kubelet's $(VAR) expansion.
	for _, arg := range cfg.Args {
		container.Args = append(container.Args, strings.ReplaceAll(arg, "$", "$$"))
	}
	return v1.PodSpec{
		RestartPolicy:                v1.RestartPolicyNever,
		AutomountServiceAccountToken: ptr.To(false),
		EnableServiceLinks:           ptr.To(false),
		SecurityContext: &v1.PodSecurityContext{
			RunAsNonRoot: ptr.To(true), RunAsUser: ptr.To[int64](65532), RunAsGroup: ptr.To[int64](65532),
			SeccompProfile: &v1.SeccompProfile{Type: v1.SeccompProfileTypeRuntimeDefault},
		},
		Containers: []v1.Container{container},
		Volumes: []v1.Volume{{Name: "scratch", VolumeSource: v1.VolumeSource{EmptyDir: &v1.EmptyDirVolumeSource{
			Medium: v1.StorageMediumMemory, SizeLimit: resources.Memory(),
		}}}},
	}
}

func (r *Runtime) workerPod(id string) *v1.Pod {
	pod := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: id, Labels: labels.Merge(r.owner, labels.Set{workerLabel: id})},
		Spec:       *r.spec.DeepCopy(),
	}
	if r.revision != "" {
		pod.Labels[revisionLabel] = r.revision
	}
	c := &pod.Spec.Containers[0]
	c.Args = append([]string{"--id=" + id}, c.Args...)
	return pod
}

// A worker ID names one allocation for its entire lifetime. Retries can
// recover an ambiguous Create response but must never adopt a namesake.
func (r *Runtime) Create(ctx context.Context, id string) (runtime.Instance, error) {
	if len(validation.IsDNS1123Label(id)) > 0 {
		return runtime.Instance{}, errors.New("invalid worker ID")
	}
	current, err := r.pods.Create(ctx, r.workerPod(id), metav1.CreateOptions{})
	if apierrors.IsAlreadyExists(err) {
		current, err = r.pods.Get(ctx, id, metav1.GetOptions{})
	}
	if err != nil {
		return runtime.Instance{}, err
	}
	return r.instance(current)
}

func (r *Runtime) List(ctx context.Context) ([]runtime.Instance, error) {
	pods, err := r.pods.List(ctx, metav1.ListOptions{LabelSelector: r.owner.String()})
	if err != nil {
		return nil, err
	}
	result := make([]runtime.Instance, 0, len(pods.Items))
	for i := range pods.Items {
		instance, err := r.instance(&pods.Items[i])
		if err != nil {
			return nil, err
		}
		result = append(result, instance)
	}
	return result, nil
}

func (r *Runtime) instance(p *v1.Pod) (runtime.Instance, error) {
	if !r.owner.AsSelectorPreValidated().Matches(labels.Set(p.Labels)) || p.Labels[workerLabel] != p.Name || metav1.GetControllerOfNoCopy(p) != nil {
		return runtime.Instance{}, fmt.Errorf("pod %q does not match worker identity", p.Name)
	}
	if r.revision != "" && p.Labels[revisionLabel] != r.revision {
		return runtime.Instance{}, fmt.Errorf("pod %q belongs to a different engine revision. Drain the previous pool or select another --pool", p.Name)
	}
	if field := r.launchMismatch(p); field != "" {
		return runtime.Instance{}, fmt.Errorf("pod %q has incompatible worker launch configuration (%s). Restore the previous settings and drain the pool or select another --pool", p.Name, field)
	}
	instance := runtime.Instance{
		ID: p.Name, UID: string(p.UID), Deleting: p.DeletionTimestamp != nil,
		Exited: p.Status.Phase == v1.PodSucceeded || p.Status.Phase == v1.PodFailed,
	}
	// Management stays reachable while unready, including during drain.
	if ip := net.ParseIP(p.Status.PodIP); ip != nil && !instance.Exited {
		instance.URL = "http://" + net.JoinHostPort(ip.String(), strconv.Itoa(Port))
	}
	return instance, nil
}

// Worker settings can change between launches of the same engine revision.
// Compare the actual launch fields, ignoring API server defaults.
func (r *Runtime) launchMismatch(p *v1.Pod) string {
	want := &r.spec.Containers[0]
	for i := range p.Spec.Containers {
		got := &p.Spec.Containers[i]
		if got.Name != want.Name {
			continue
		}
		if got.Image != want.Image || !slices.Equal(got.Command, want.Command) {
			return "worker image or command"
		}
		if len(got.Args) != len(want.Args)+1 || got.Args[0] != "--id="+p.Name {
			return "worker arguments"
		}
		for j, arg := range want.Args {
			if got.Args[j+1] != arg {
				if name, _, _ := strings.Cut(arg, "="); name == "--slots" || name == "--work-timeout" {
					return name
				}
				return "worker arguments"
			}
		}
		for _, name := range []v1.ResourceName{v1.ResourceCPU, v1.ResourceMemory} {
			if !got.Resources.Requests[name].Equal(want.Resources.Requests[name]) || !got.Resources.Limits[name].Equal(want.Resources.Limits[name]) {
				return string(name) + " requests or limits"
			}
		}
		return ""
	}
	return "missing worker container"
}

func (r *Runtime) Delete(ctx context.Context, instance runtime.Instance) error {
	return r.delete(ctx, instance, false)
}

// CancelPending withdraws an allocation that could not start. A failed
// health check on a running Pod is never grounds to bypass drain.
func (r *Runtime) CancelPending(ctx context.Context, instance runtime.Instance) error {
	if instance.URL != "" {
		return errors.New("cannot withdraw an addressed Pod")
	}
	return r.delete(ctx, instance, true)
}

func (r *Runtime) delete(ctx context.Context, instance runtime.Instance, pendingOnly bool) error {
	if instance.UID == "" || len(validation.IsDNS1123Label(instance.ID)) > 0 {
		return errors.New("worker deletion requires ID and UID")
	}
	// Recheck ownership, then fence against replacement or relabeling after Get.
	pod, err := r.pods.Get(ctx, instance.ID, metav1.GetOptions{})
	if err == nil {
		if _, err := r.instance(pod); err != nil {
			return err
		}
		if pendingOnly {
			if string(pod.UID) != instance.UID || pod.ResourceVersion == "" ||
				pod.Status.Phase != v1.PodPending || pod.Status.PodIP != "" || len(pod.Status.PodIPs) > 0 {
				return fmt.Errorf("pod %s is no longer an unaddressed pending allocation", instance.ID)
			}
			for _, c := range pod.Status.ContainerStatuses {
				if c.State.Waiting == nil || c.ContainerID != "" || c.RestartCount != 0 {
					return fmt.Errorf("pod %s may have started its worker", instance.ID)
				}
			}
		}
		err = r.pods.Delete(ctx, instance.ID, metav1.DeleteOptions{
			Preconditions: &metav1.Preconditions{UID: ptr.To(types.UID(instance.UID)), ResourceVersion: &pod.ResourceVersion},
		})
	}
	if apierrors.IsNotFound(err) {
		return nil
	}
	return err
}
