// SPDX-License-Identifier: Apache-2.0

package controlplane

import (
	"encoding/json"

	gardener "github.com/gardener/gardener/pkg/utils/gardener"
	apps "k8s.io/api/apps/v1"
	core "k8s.io/api/core/v1"
	rbac "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	"github.com/christianhuening/gardener-extension-provider-ectobase/pkg/apis"
	"github.com/christianhuening/gardener-extension-provider-ectobase/pkg/credentials"
)

func shootRBAC(sa string) (map[string][]byte, error) {
	const roleName = "gardener.cloud:ectobase:cloud-node"
	role, err := json.Marshal(&rbac.ClusterRole{
		TypeMeta: metav1.TypeMeta{APIVersion: rbac.SchemeGroupVersion.String(), Kind: "ClusterRole"}, ObjectMeta: metav1.ObjectMeta{Name: roleName},
		Rules: []rbac.PolicyRule{
			{APIGroups: []string{""}, Resources: []string{"nodes"}, Verbs: []string{"get", "list", "watch", "patch", "update"}},
			{APIGroups: []string{""}, Resources: []string{"nodes/status"}, Verbs: []string{"patch", "update"}},
			{APIGroups: []string{""}, Resources: []string{"events"}, Verbs: []string{"create", "patch", "update"}},
		},
	})
	if err != nil {
		return nil, err
	}
	binding, err := json.Marshal(&rbac.ClusterRoleBinding{
		TypeMeta: metav1.TypeMeta{APIVersion: rbac.SchemeGroupVersion.String(), Kind: "ClusterRoleBinding"}, ObjectMeta: metav1.ObjectMeta{Name: roleName},
		RoleRef:  rbac.RoleRef{APIGroup: rbac.GroupName, Kind: "ClusterRole", Name: roleName},
		Subjects: []rbac.Subject{{Kind: "ServiceAccount", Name: sa, Namespace: metav1.NamespaceSystem}},
	})
	return map[string][]byte{"role.json": role, "binding.json": binding}, err
}

func (a *Actuator) deployment(secret *core.Secret, n apis.InfrastructureStatus, uid string) *apps.Deployment {
	selector := map[string]string{"app": "kubernetes", "role": name}
	labels := map[string]string{
		"app": "kubernetes", "role": name, "gardener.cloud/role": "controlplane",
		"networking.gardener.cloud/to-dns":                              "allowed",
		"networking.gardener.cloud/to-public-networks":                  "allowed",
		"networking.resources.gardener.cloud/to-kube-apiserver-tcp-443": "allowed",
	}
	if a.PrivateNetworks {
		labels["networking.gardener.cloud/to-private-networks"] = "allowed"
	}
	central := credentials.NodeVolume(secret.Name)
	controller := core.Container{
		Name: name, Image: a.Image, Args: []string{"--mode=nodes", "--shoot-uid=" + uid, "--kubeconfig=" + gardener.PathGenericKubeconfig,
			"--network=" + n.Network, "--network-uid=" + n.NetworkUID, "--network-class=" + n.NetworkClass, "--tenant=" + n.Namespace},
		VolumeMounts: []core.VolumeMount{{Name: central.Name, MountPath: credentials.NodeMount, ReadOnly: true}},
		Resources:    core.ResourceRequirements{Requests: core.ResourceList{core.ResourceCPU: resource.MustParse("50m"), core.ResourceMemory: resource.MustParse("64Mi")}},
		SecurityContext: &core.SecurityContext{AllowPrivilegeEscalation: ptr.To(false), ReadOnlyRootFilesystem: ptr.To(true), RunAsNonRoot: ptr.To(true),
			SeccompProfile: &core.SeccompProfile{Type: core.SeccompProfileTypeRuntimeDefault}, Capabilities: &core.Capabilities{Drop: []core.Capability{"ALL"}}},
	}
	return &apps.Deployment{TypeMeta: metav1.TypeMeta{APIVersion: apps.SchemeGroupVersion.String(), Kind: "Deployment"},
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: secret.Namespace, Labels: selector},
		Spec: apps.DeploymentSpec{Replicas: ptr.To[int32](1), Selector: &metav1.LabelSelector{MatchLabels: selector},
			Template: core.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: labels, Annotations: map[string]string{"ectobase.dev/credentials-version": secret.ResourceVersion}},
				Spec: core.PodSpec{AutomountServiceAccountToken: ptr.To(false), Containers: []core.Container{controller}, Volumes: []core.Volume{central}}},
		}}
}

// During hibernation and restore Gardener scales MCM. Its recovery path can
// restart a stuck MCM pod. Grant both operations only in this Shoot namespace.
func recoveryRBAC(namespace, installation string) (map[string][]byte, error) {
	const roleName = "ectobase-mcm-recovery"
	meta := metav1.ObjectMeta{Name: roleName, Namespace: namespace}
	role, err := json.Marshal(&rbac.Role{
		TypeMeta: metav1.TypeMeta{APIVersion: rbac.SchemeGroupVersion.String(), Kind: "Role"}, ObjectMeta: meta,
		Rules: []rbac.PolicyRule{
			{APIGroups: []string{"apps"}, Resources: []string{"deployments/scale"}, Verbs: []string{"patch"}, ResourceNames: []string{"machine-controller-manager"}},
			{APIGroups: []string{""}, Resources: []string{"pods"}, Verbs: []string{"delete"}},
		},
	})
	if err != nil {
		return nil, err
	}
	binding, err := json.Marshal(&rbac.RoleBinding{
		TypeMeta: metav1.TypeMeta{APIVersion: rbac.SchemeGroupVersion.String(), Kind: "RoleBinding"}, ObjectMeta: meta,
		RoleRef:  rbac.RoleRef{APIGroup: rbac.GroupName, Kind: "Role", Name: roleName},
		Subjects: []rbac.Subject{{Kind: "ServiceAccount", Name: "gardener-extension-provider-ectobase", Namespace: installation}},
	})
	return map[string][]byte{"role.json": role, "binding.json": binding}, err
}
