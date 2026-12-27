// SPDX-License-Identifier: Apache-2.0

// Package webhook adds the Ectobase driver to gardenlet's MCM and enables external node initialization.
package webhook

import (
	"context"
	"fmt"

	"github.com/Masterminds/semver/v3"
	"github.com/coreos/go-systemd/v22/unit"
	wh "github.com/gardener/gardener/extensions/pkg/webhook"
	gardencontext "github.com/gardener/gardener/extensions/pkg/webhook/context"
	"github.com/gardener/gardener/extensions/pkg/webhook/controlplane/genericmutator"
	constants "github.com/gardener/gardener/pkg/apis/core/v1beta1/constants"
	mcm "github.com/gardener/gardener/pkg/component/nodemanagement/machinecontrollermanager"
	apps "k8s.io/api/apps/v1"
	core "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	vpa "k8s.io/autoscaler/vertical-pod-autoscaler/pkg/apis/autoscaling.k8s.io/v1"
	"k8s.io/utils/ptr"

	"github.com/christianhuening/machine-controller-manager-provider-ectobase/pkg/provider"
)

const Name = "provider-" + provider.Type

type Ensurer struct {
	genericmutator.NoopEnsurer
	Image           string
	PrivateNetworks bool
}

func (e Ensurer) EnsureMachineControllerManagerDeployment(ctx context.Context, gctx gardencontext.GardenContext, dep, _ *apps.Deployment) error {
	cluster, err := gctx.GetCluster(ctx)
	if err != nil {
		return err
	}
	if cluster.Shoot == nil || cluster.Shoot.Spec.Provider.Type != provider.Type {
		return fmt.Errorf("expected an Ectobase Shoot")
	}
	// The driver stages the config drive here, never on a node's filesystem.
	volume := core.Volume{Name: "ectobase-bootstrap", VolumeSource: core.VolumeSource{EmptyDir: &core.EmptyDirVolumeSource{
		Medium: core.StorageMediumMemory, SizeLimit: new(resource.MustParse("128Mi")),
	}}}
	sidecar := mcm.ProviderSidecarContainer(cluster.Shoot, dep.Namespace, Name, e.Image)
	sidecar.VolumeMounts = append(sidecar.VolumeMounts, core.VolumeMount{Name: volume.Name, MountPath: "/tmp"})
	sidecar.SecurityContext.ReadOnlyRootFilesystem = ptr.To(true)
	sidecar.SecurityContext.RunAsNonRoot = ptr.To(true)
	sidecar.SecurityContext.Capabilities = &core.Capabilities{Drop: []core.Capability{"ALL"}}
	sidecar.Resources.Requests[core.ResourceMemory] = resource.MustParse("96Mi")
	pod := &dep.Spec.Template
	pod.Spec.Containers = wh.EnsureContainerWithName(pod.Spec.Containers, sidecar)
	pod.Spec.Volumes = wh.EnsureVolumeWithName(pod.Spec.Volumes, volume)
	metav1.SetMetaDataLabel(&pod.ObjectMeta, constants.LabelNetworkPolicyToPublicNetworks, constants.LabelNetworkPolicyAllowed)
	// Gardenlet sets the private network label on MCM by default.
	delete(pod.Labels, constants.LabelNetworkPolicyToPrivateNetworks)
	if e.PrivateNetworks {
		metav1.SetMetaDataLabel(&pod.ObjectMeta, constants.LabelNetworkPolicyToPrivateNetworks, constants.LabelNetworkPolicyAllowed)
	}
	return nil
}

func (Ensurer) EnsureMachineControllerManagerVPA(_ context.Context, _ gardencontext.GardenContext, obj, _ *vpa.VerticalPodAutoscaler) error {
	if obj.Spec.ResourcePolicy == nil {
		obj.Spec.ResourcePolicy = &vpa.PodResourcePolicy{}
	}
	policies := obj.Spec.ResourcePolicy
	policies.ContainerPolicies = wh.EnsureVPAContainerResourcePolicyWithName(policies.ContainerPolicies, mcm.ProviderSidecarVPAContainerPolicy(Name))
	return nil
}

func (Ensurer) EnsureKubeletServiceUnitOptions(_ context.Context, _ gardencontext.GardenContext, _ *semver.Version, opts, _ []*unit.UnitOption) ([]*unit.UnitOption, error) {
	if startup := wh.UnitOptionWithSectionAndName(opts, "Service", "ExecStart"); startup != nil {
		args := wh.EnsureStringWithPrefix(wh.DeserializeCommandLine(startup.Value), "--cloud-provider=", "external")
		startup.Value = wh.SerializeCommandLine(args, 0, " \\\n    ")
	}
	return opts, nil
}
