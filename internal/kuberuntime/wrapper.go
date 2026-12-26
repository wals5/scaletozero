package kuberuntime

import v1 "k8s.io/api/core/v1"

const revisionLabel = "scaletozero.io/engine-revision"

// Mount the controller's static wrapper into an ordinary engine image.
// Only the init container needs a copy of compute_ctl in its own filesystem.
func injectWrapper(spec *v1.PodSpec, image string) {
	c := &spec.Containers[0]
	mount := v1.VolumeMount{Name: "wrapper", MountPath: "/stz"}
	spec.Volumes = append(spec.Volumes, v1.Volume{Name: mount.Name, VolumeSource: v1.VolumeSource{EmptyDir: &v1.EmptyDirVolumeSource{}}})
	spec.InitContainers = []v1.Container{{
		Name: "install-wrapper", Image: image, Command: []string{"/compute_ctl"}, Args: []string{"--install-dir=/stz"},
		VolumeMounts: []v1.VolumeMount{mount}, Resources: *c.Resources.DeepCopy(), SecurityContext: c.SecurityContext.DeepCopy(),
	}}
	mount.ReadOnly = true
	c.VolumeMounts = append(c.VolumeMounts, mount)
	c.Command = []string{"/stz/compute_ctl"}
}
