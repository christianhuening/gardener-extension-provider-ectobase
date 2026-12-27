// SPDX-License-Identifier: Apache-2.0

// Package worker translates Gardener worker pools into per-zone MachineDeployments.
package worker

import (
	"context"
	"fmt"
	"maps"
	"slices"

	"github.com/gardener/gardener/extensions/pkg/controller"
	"github.com/gardener/gardener/extensions/pkg/controller/worker"
	"github.com/gardener/gardener/extensions/pkg/controller/worker/genericactuator"
	gardenhelper "github.com/gardener/gardener/pkg/api/core/v1beta1/helper"
	exthelper "github.com/gardener/gardener/pkg/api/extensions/v1alpha1/helper"
	garden "github.com/gardener/gardener/pkg/apis/core/v1beta1"
	constants "github.com/gardener/gardener/pkg/apis/core/v1beta1/constants"
	ext "github.com/gardener/gardener/pkg/apis/extensions/v1alpha1"
	machine "github.com/gardener/machine-controller-manager/pkg/apis/machine/v1alpha1"
	core "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	"github.com/christianhuening/gardener-extension-provider-ectobase/pkg/apis"
	"github.com/christianhuening/machine-controller-manager-provider-ectobase/pkg/provider"
)

type Factory struct{ Seed client.Client }

type delegate struct {
	seed    client.Client
	worker  *ext.Worker
	cluster *controller.Cluster
	plan    *plan
}

type plan struct {
	deployments worker.MachineDeployments
	classes     []*machine.MachineClass
	secrets     []*core.Secret
	images      []apis.Image
}

// Resolve images and credentials lazily so removing a pool or profile never blocks deletion.
func (f Factory) WorkerDelegate(_ context.Context, w *ext.Worker, c *controller.Cluster) (genericactuator.WorkerDelegate, error) {
	return &delegate{seed: f.Seed, worker: w, cluster: c}, nil
}

func (d *delegate) GenerateMachineDeployments(ctx context.Context) (worker.MachineDeployments, error) {
	if err := d.prepare(ctx); err != nil {
		return nil, err
	}
	return d.plan.deployments, nil
}

func (d *delegate) prepare(ctx context.Context) error {
	if d.plan != nil {
		return nil
	}
	if d.cluster == nil || d.cluster.Shoot == nil || d.cluster.CloudProfile == nil || d.cluster.Shoot.Status.TechnicalID == "" {
		return fmt.Errorf("missing Shoot identity or CloudProfile")
	}
	var cfg apis.CloudProfileConfig
	if err := apis.Decode(d.cluster.CloudProfile.Spec.ProviderConfig, "CloudProfileConfig", &cfg); err != nil {
		return err
	}
	var infra apis.InfrastructureStatus
	if err := apis.Decode(d.worker.Spec.InfrastructureProviderStatus, "InfrastructureStatus", &infra); err != nil {
		return err
	}
	if err := d.validateCredentials(ctx, infra); err != nil {
		return err
	}
	p := &plan{}
	for _, pool := range d.worker.Spec.Pools {
		if err := d.addPool(ctx, p, pool, cfg, infra); err != nil {
			return fmt.Errorf("pool %q: %w", pool.Name, err)
		}
	}
	d.plan = p
	return nil
}

func (d *delegate) addPool(ctx context.Context, p *plan, pool ext.WorkerPool, cfg apis.CloudProfileConfig, infra apis.InfrastructureStatus) error {
	if err := validatePool(pool); err != nil {
		return err
	}
	zones, err := d.zones(pool)
	if err != nil {
		return err
	}
	pool.Zones = zones
	mt := gardenhelper.FindMachineTypeByName(d.cluster.CloudProfile.Spec.MachineTypes, pool.MachineType)
	if mt == nil {
		return fmt.Errorf("unknown machine type %q", pool.MachineType)
	}
	arch := ptr.Deref(pool.Architecture, ptr.Deref(mt.Architecture, constants.ArchitectureAMD64))
	if mt.Architecture != nil && *mt.Architecture != arch {
		return fmt.Errorf("architecture does not match machine type")
	}
	img, err := d.resolveImage(cfg.Images, pool.MachineImage, arch)
	if err != nil {
		return err
	}
	if !slices.Contains(p.images, img) {
		p.images = append(p.images, img)
	}
	size, err := resource.ParseQuantity(pool.Volume.Size)
	if err != nil {
		return fmt.Errorf("invalid root volume size")
	}
	data, err := worker.FetchUserData(ctx, d.seed, d.worker.Namespace, pool)
	if err != nil {
		return err
	}
	for i, zone := range pool.Zones {
		region := d.worker.Spec.Region
		z := slices.IndexFunc(cfg.Zones, func(z apis.Zone) bool { return z.Name == zone && z.Region == region })
		if z < 0 || len(cfg.Zones[z].CellSelector) == 0 {
			return fmt.Errorf("no cell selector for zone %q", zone)
		}
		spec := provider.Spec{
			ClusterID: string(d.cluster.Shoot.UID), MachineClass: pool.MachineType, VolumeClass: ptr.Deref(pool.Volume.Type, ""), RootSize: size,
			Image: img.Reference, ImagePullSecret: img.PullSecret, Network: infra.Network, NetworkClass: infra.NetworkClass,
			Region: region, Zone: zone, CellSelector: cfg.Zones[z].CellSelector,
		}
		if err := spec.Validate(); err != nil {
			return err
		}
		raw, err := apis.Encode(spec)
		if err != nil {
			return err
		}
		hash, err := worker.WorkerPoolHash(pool, d.cluster, []string{string(raw.Raw), infra.NetworkUID}, nil)
		if err != nil {
			return err
		}
		name := fmt.Sprintf("%s-%s-z%d", d.cluster.Shoot.Status.TechnicalID, pool.Name, i+1)
		className := name + "-" + hash
		p.secrets = append(p.secrets, &core.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: className, Namespace: d.worker.Namespace, Labels: map[string]string{constants.GardenerPurpose: constants.GardenPurposeMachineClass}},
			Type:       core.SecretTypeOpaque, Data: map[string][]byte{"userData": data},
		})
		p.classes = append(p.classes, &machine.MachineClass{
			ObjectMeta: metav1.ObjectMeta{Name: className, Namespace: d.worker.Namespace},
			Provider:   provider.Type, ProviderSpec: *raw, NodeTemplate: nodeTemplate(pool, mt, spec, arch),
			SecretRef: &core.SecretReference{Name: className, Namespace: d.worker.Namespace}, CredentialsSecretRef: &d.worker.Spec.SecretRef,
		})
		p.deployments = append(p.deployments, deployment(pool, name, className, int32(i)))
	}
	return nil
}

func nodeTemplate(pool ext.WorkerPool, mt *garden.MachineType, spec provider.Spec, arch string) *machine.NodeTemplate {
	t := &machine.NodeTemplate{Region: spec.Region, Zone: spec.Zone, InstanceType: mt.Name, Architecture: &arch,
		Capacity: core.ResourceList{core.ResourceCPU: mt.CPU, core.ResourceMemory: mt.Memory, "gpu": mt.GPU}}
	if pool.NodeTemplate != nil {
		maps.Copy(t.Capacity, pool.NodeTemplate.Capacity)
		t.VirtualCapacity = pool.NodeTemplate.VirtualCapacity
	}
	return t
}

func deployment(pool ext.WorkerPool, name, className string, index int32) worker.MachineDeployment {
	zones := int32(len(pool.Zones))
	counts := machine.UpdateConfiguration{
		MaxSurge:       new(worker.DistributePositiveIntOrPercent(index, pool.MaxSurge, zones, pool.Maximum)),
		MaxUnavailable: new(worker.DistributePositiveIntOrPercent(index, pool.MaxUnavailable, zones, pool.Minimum)),
	}
	// A deployment with both limits at zero cannot roll. Prefer surge to taking
	// existing replicas out of service, unless the pool forbids surge.
	surge, _ := intstr.GetScaledValueFromIntOrPercent(counts.MaxSurge, 100, true)
	unavailable, _ := intstr.GetScaledValueFromIntOrPercent(counts.MaxUnavailable, 100, true)
	if surge == 0 && unavailable == 0 {
		if n, _ := intstr.GetScaledValueFromIntOrPercent(&pool.MaxSurge, 100, true); n > 0 {
			counts.MaxSurge = new(intstr.FromInt32(1))
		} else {
			counts.MaxUnavailable = new(intstr.FromInt32(1))
		}
	}
	var preserve int32
	if settings := pool.MachineControllerManagerSettings; settings != nil {
		preserve = worker.DistributeOverZones(index, ptr.Deref(settings.AutoPreserveFailedMachineMax, 0), zones)
	}
	return worker.MachineDeployment{
		Name: name, ClassName: className, SecretName: className, PoolName: pool.Name,
		Minimum: worker.DistributeOverZones(index, pool.Minimum, zones), Maximum: worker.DistributeOverZones(index, pool.Maximum, zones),
		Priority: pool.Priority, Labels: pool.Labels, Annotations: pool.Annotations, Taints: pool.Taints,
		Strategy:                     machine.MachineDeploymentStrategy{Type: machine.RollingUpdateMachineDeploymentStrategyType, RollingUpdate: &machine.RollingUpdateMachineDeployment{UpdateConfiguration: counts}},
		MachineConfiguration:         genericactuator.ReadMachineConfiguration(pool),
		ClusterAutoscalerAnnotations: exthelper.GetMachineDeploymentClusterAutoscalerAnnotations(pool.ClusterAutoscaler),
		AutoPreserveFailedMachineMax: preserve,
	}
}

func (d *delegate) DeployMachineClasses(ctx context.Context) error {
	if err := d.prepare(ctx); err != nil {
		return err
	}
	for _, desired := range d.plan.secrets {
		secret := desired.DeepCopy()
		if _, err := controllerutil.CreateOrPatch(ctx, d.seed, secret, func() error {
			if secret.ResourceVersion != "" && secret.Labels[constants.GardenerPurpose] != constants.GardenPurposeMachineClass {
				return fmt.Errorf("foreign Secret %s", secret.Name)
			}
			secret.Labels = desired.Labels
			secret.Type = desired.Type
			secret.Data = desired.Data
			return nil
		}); err != nil {
			return err
		}
	}
	for _, desired := range d.plan.classes {
		class := desired.DeepCopy()
		if _, err := controllerutil.CreateOrPatch(ctx, d.seed, class, func() error {
			if class.ResourceVersion != "" && class.Provider != provider.Type {
				return fmt.Errorf("foreign MachineClass %s", class.Name)
			}
			class.Provider = desired.Provider
			class.ProviderSpec = desired.ProviderSpec
			class.NodeTemplate = desired.NodeTemplate
			class.SecretRef = desired.SecretRef
			class.CredentialsSecretRef = desired.CredentialsSecretRef
			return nil
		}); err != nil {
			return err
		}
	}
	return nil
}

func (d *delegate) resolveImage(images []apis.Image, requested ext.MachineImage, arch string) (apis.Image, error) {
	matches := func(img apis.Image) bool {
		return img.Name == requested.Name && img.Version == requested.Version && img.Architecture == arch
	}
	if i := slices.IndexFunc(images, matches); i >= 0 {
		if slices.ContainsFunc(images[i+1:], matches) {
			return apis.Image{}, fmt.Errorf("ambiguous disk image mapping for %s", requested.Name)
		}
		return images[i], nil
	}
	if raw := d.worker.Status.ProviderStatus; raw != nil {
		var status apis.WorkerStatus
		if err := apis.Decode(raw, "WorkerStatus", &status); err != nil {
			return apis.Image{}, err
		}
		if i := slices.IndexFunc(status.Images, matches); i >= 0 {
			return status.Images[i], nil
		}
	}
	return apis.Image{}, worker.ErrorMachineImageNotFound(requested.Name, requested.Version, arch)
}

func (d *delegate) UpdateMachineImagesStatus(ctx context.Context) error {
	if err := d.prepare(ctx); err != nil {
		return err
	}
	raw, err := apis.Encode(apis.WorkerStatus{TypeMeta: metav1.TypeMeta{APIVersion: apis.Version, Kind: "WorkerStatus"}, Images: d.plan.images})
	if err != nil {
		return err
	}
	patch := client.MergeFrom(d.worker.DeepCopy())
	d.worker.Status.ProviderStatus = raw
	return d.seed.Status().Patch(ctx, d.worker, patch)
}
func (*delegate) PreReconcileHook(context.Context) error  { return nil }
func (*delegate) PostReconcileHook(context.Context) error { return nil }
func (*delegate) PreDeleteHook(context.Context) error     { return nil }
func (*delegate) PostDeleteHook(context.Context) error    { return nil }
