// SPDX-License-Identifier: Apache-2.0

// Package worker translates Gardener worker pools into per-zone MachineDeployments.
package worker

import (
	"context"
	"encoding/json"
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
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	"github.com/christianhuening/gardener-extension-provider-ectobase/pkg/apis"
	"github.com/christianhuening/machine-controller-manager-provider-ectobase/pkg/provider"
)

type Factory struct {
	Seed   client.Client
	Reader client.Reader
}

type delegate struct {
	deleting bool
	seed     client.Client
	reader   client.Reader
	worker   *ext.Worker
	cluster  *controller.Cluster
	plan     *plan
}

type plan struct {
	deployments worker.MachineDeployments
	classes     map[string]binding
	images      []apis.Image
}

// Resolve images and credentials lazily so removing a pool or profile never blocks deletion.
func (f Factory) WorkerDelegate(_ context.Context, w *ext.Worker, c *controller.Cluster) (genericactuator.WorkerDelegate, error) {
	if f.Reader == nil {
		f.Reader = f.Seed
	}
	return &delegate{seed: f.Seed, reader: f.Reader, worker: w, cluster: c}, nil
}

func (d *delegate) GenerateMachineDeployments(ctx context.Context) (worker.MachineDeployments, error) {
	if err := d.prepare(ctx); err != nil {
		return nil, err
	}
	if last := d.worker.Status.LastOperation; last != nil && last.Type == garden.LastOperationTypeRestore && d.worker.Status.State != nil {
		if err := d.checkRestoredDeployments(); err != nil {
			return nil, err
		}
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
	p := &plan{classes: make(map[string]binding)}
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
	img, err := d.resolveImage(ctx, cfg.Images, pool.MachineImage, arch)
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
		matches := func(z apis.Zone) bool { return z.Name == zone && z.Region == region }
		z := slices.IndexFunc(cfg.Zones, matches)
		if z >= 0 && slices.ContainsFunc(cfg.Zones[z+1:], matches) {
			return fmt.Errorf("ambiguous cell selector for zone %q", zone)
		}
		if z < 0 || len(cfg.Zones[z].CellSelector) == 0 {
			return fmt.Errorf("no cell selector for zone %q", zone)
		}
		spec := provider.Spec{
			ClusterID: string(d.cluster.Shoot.UID), MachineClass: pool.MachineType, VolumeClass: ptr.Deref(pool.Volume.Type, ""), RootSize: size,
			Image: img.Reference, ImagePullSecret: img.PullSecret, Network: infra.Network, NetworkUID: infra.NetworkUID, NetworkClass: infra.NetworkClass,
			Region: region, Zone: zone, CellSelector: cfg.Zones[z].CellSelector,
		}
		if err := spec.Validate(); err != nil {
			return err
		}
		raw, err := apis.Encode(spec)
		if err != nil {
			return err
		}
		hash, err := worker.WorkerPoolHash(pool, d.cluster, []string{string(raw.Raw)}, nil)
		if err != nil {
			return err
		}
		name := fmt.Sprintf("%s-%s-z%d", d.cluster.Shoot.Status.TechnicalID, pool.Name, i+1)
		className := name + "-" + hash
		p.classes[className] = binding{
			definition: classDefinition{Spec: spec, Template: nodeTemplate(pool, mt, spec, arch)},
			userData:   data,
		}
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
	if d.deleting {
		return d.refreshCredentials(ctx)
	}
	if err := d.prepare(ctx); err != nil {
		return err
	}
	return d.deployClasses(ctx, nil)
}

// A rollout may need to stage only a subset. Always preflight the full plan.
func (d *delegate) deployClasses(ctx context.Context, only sets.Set[string]) error {
	classes, err := d.classesForDeployment(ctx)
	if err != nil {
		return err
	}
	// Check the uncached target before creating any OS Secrets. A collision
	// can otherwise make the payload available under a foreign class name.
	existing := &machine.MachineClassList{}
	if err := d.reader.List(ctx, existing, client.InNamespace(d.worker.Namespace)); err != nil {
		return err
	}
	for i := range existing.Items {
		class := &existing.Items[i]
		if b, ok := classes[class.Name]; ok && !b.matches(class) {
			return fmt.Errorf("incompatible MachineClass %s", class.Name)
		}
	}
	for name, binding := range classes {
		if only != nil && !only.Has(name) {
			continue
		}
		if err := d.deployClass(ctx, name, binding); err != nil {
			return err
		}
	}
	return nil
}

func (b binding) matches(class *machine.MachineClass) bool {
	var existing provider.Spec
	return class.DeletionTimestamp == nil && class.Provider == provider.Type && json.Unmarshal(class.ProviderSpec.Raw, &existing) == nil && equality.Semantic.DeepEqual(existing, b.definition.Spec)
}

func (b binding) owns(secret *core.Secret) bool {
	return secret.DeletionTimestamp == nil && secret.Labels[constants.GardenerPurpose] == constants.GardenPurposeMachineClass && secret.Labels[provider.ClusterLabel] == b.definition.Spec.ClusterID
}

func (d *delegate) deployClass(ctx context.Context, name string, b binding) error {
	meta := metav1.ObjectMeta{Name: name, Namespace: d.worker.Namespace}
	secret := &core.Secret{ObjectMeta: meta}
	spec := b.definition.Spec
	if _, err := controllerutil.CreateOrPatch(ctx, d.seed, secret, func() error {
		if secret.ResourceVersion != "" && !b.owns(secret) {
			return fmt.Errorf("foreign Secret %s", name)
		}
		metav1.SetMetaDataLabel(&secret.ObjectMeta, constants.GardenerPurpose, constants.GardenPurposeMachineClass)
		metav1.SetMetaDataLabel(&secret.ObjectMeta, provider.ClusterLabel, spec.ClusterID)
		secret.Type = core.SecretTypeOpaque
		secret.Data = map[string][]byte{"userData": b.userData}
		return nil
	}); err != nil {
		return err
	}
	raw, err := apis.Encode(spec)
	if err != nil {
		return err
	}
	class := &machine.MachineClass{ObjectMeta: meta}
	_, err = controllerutil.CreateOrPatch(ctx, d.seed, class, func() error {
		if class.ResourceVersion != "" && !b.matches(class) {
			return fmt.Errorf("incompatible MachineClass %s", name)
		}
		class.Provider = provider.Type
		class.ProviderSpec = *raw
		class.NodeTemplate = b.definition.Template
		class.SecretRef = &core.SecretReference{Name: name, Namespace: d.worker.Namespace}
		class.CredentialsSecretRef = &d.worker.Spec.SecretRef
		return nil
	})
	return err
}

func (*delegate) PostReconcileHook(context.Context) error { return nil }
