// SPDX-License-Identifier: Apache-2.0

// Package cloud provides Ectobase metadata for Kubernetes' cloud node controller.
package cloud

import (
	"context"
	"fmt"
	"net/netip"
	"slices"
	"time"

	evpn "github.com/ectobase/ectobase-provider-evpn/api/v1alpha1"
	compute "github.com/ectobase/ectobase/api/compute/v1alpha1"
	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	cloudprovider "k8s.io/cloud-provider"
	"k8s.io/cloud-provider/controllers/node"
	metrics "k8s.io/component-base/metrics/prometheus/controllers"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/ectobase/gardener-extension-provider-ectobase/pkg/apis"
	"github.com/ectobase/machine-controller-manager-provider-ectobase/pkg/provider"
)

const centralUIDLabel = "gardener.ectobase.dev/central-machine-uid"

type Cloud struct {
	central   client.Reader
	clusterID string
	network   apis.InfrastructureStatus
}

func New(central client.Reader, clusterID string, network apis.InfrastructureStatus) *Cloud {
	return &Cloud{central: central, clusterID: clusterID, network: network}
}

// Run starts only the cloud-node controller. MCM manages worker lifecycles.
func (c *Cloud) Run(ctx context.Context, shoot kubernetes.Interface) error {
	factory := informers.NewSharedInformerFactory(shoot, 0)
	controller, err := node.NewCloudNodeController(factory.Core().V1().Nodes(), shoot, c, 5*time.Minute, 2, 2)
	if err != nil {
		return err
	}
	factory.Start(ctx.Done())
	defer factory.Shutdown()
	controller.RunWithContext(ctx, metrics.NewControllerManagerMetrics("ectobase"))
	return nil
}

func (*Cloud) Initialize(cloudprovider.ControllerClientBuilder, <-chan struct{}) {}
func (*Cloud) ProviderName() string                                              { return provider.Type }
func (c *Cloud) HasClusterID() bool                                              { return c.clusterID != "" }
func (c *Cloud) InstancesV2() (cloudprovider.InstancesV2, bool)                  { return c, true }
func (*Cloud) Instances() (cloudprovider.Instances, bool)                        { return nil, false }
func (*Cloud) LoadBalancer() (cloudprovider.LoadBalancer, bool)                  { return nil, false }
func (*Cloud) Zones() (cloudprovider.Zones, bool)                                { return nil, false }
func (*Cloud) Routes() (cloudprovider.Routes, bool)                              { return nil, false }
func (*Cloud) Clusters() (cloudprovider.Clusters, bool)                          { return nil, false }

// Keep Central response bodies out of Shoot events and controller logs.
func readError(err error, resource, machine string) error {
	switch {
	case apierrors.IsUnauthorized(err):
		return fmt.Errorf("unauthorized reading %s for %s", resource, machine)
	case apierrors.IsForbidden(err):
		return fmt.Errorf("forbidden to read %s for %s", resource, machine)
	default:
		return fmt.Errorf("cannot read %s for %s", resource, machine)
	}
}

func (c *Cloud) machine(ctx context.Context, n *core.Node) (*compute.Machine, error) {
	vm := &compute.Machine{}
	if err := c.central.Get(ctx, client.ObjectKey{Namespace: c.network.Namespace, Name: n.Name}, vm); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, cloudprovider.InstanceNotFound
		}
		return nil, readError(err, "central Machine", n.Name)
	}
	uid := vm.Labels[provider.UIDLabel]
	if !c.HasClusterID() || vm.Labels[provider.ClusterLabel] != c.clusterID || vm.Labels[provider.MachineLabel] != n.Name || uid == "" || vm.UID == "" {
		return nil, fmt.Errorf("unverified Machine %s", n.Name)
	}
	if n.Spec.ProviderID != "" && n.Spec.ProviderID != provider.ID(vm.Namespace, vm.Name, uid) {
		return nil, fmt.Errorf("Machine %s has a conflicting provider ID", n.Name)
	}
	return vm, nil
}

func (c *Cloud) InstanceExists(ctx context.Context, n *core.Node) (bool, error) {
	_, err := c.machine(ctx, n)
	if err == cloudprovider.InstanceNotFound {
		return false, nil
	}
	return err == nil, err
}

func (c *Cloud) InstanceShutdown(ctx context.Context, n *core.Node) (bool, error) {
	vm, err := c.machine(ctx, n)
	if err != nil {
		return false, err
	}
	return vm.Status.State == compute.MachineStateStopped, nil
}

func (c *Cloud) InstanceMetadata(ctx context.Context, n *core.Node) (*cloudprovider.InstanceMetadata, error) {
	vm, err := c.machine(ctx, n)
	if err != nil {
		return nil, err
	}
	if vm.DeletionTimestamp != nil || vm.Labels[provider.RegionLabel] == "" || vm.Labels[provider.ZoneLabel] == "" || vm.Spec.MachineClassRef.Name == "" {
		return nil, fmt.Errorf("Machine %s is deleting or missing topology", vm.Name)
	}
	attached := slices.ContainsFunc(vm.Spec.Interfaces, func(nic compute.MachineInterface) bool {
		ref := nic.Attachment.Ref
		return nic.Name == "net0" && nic.Attachment.ClassName == c.network.NetworkClass && ref != nil && ref.APIGroup == evpn.GroupVersion.Group && ref.Kind == "Network" && ref.Name == c.network.Network
	})
	if !attached {
		return nil, fmt.Errorf("Machine %s is not on the Shoot network", vm.Name)
	}
	lease := &evpn.NetworkLease{}
	if err := c.central.Get(ctx, client.ObjectKey{Namespace: vm.Namespace, Name: string(vm.UID) + ".net0." + c.network.Network}, lease); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, fmt.Errorf("waiting for EVPN lease for Machine %s", vm.Name)
		}
		return nil, readError(err, "EVPN lease", vm.Name)
	}
	owner := slices.ContainsFunc(lease.OwnerReferences, func(ref metav1.OwnerReference) bool {
		return ref.APIVersion == evpn.GroupVersion.String() && ref.Kind == "Network" && ref.Name == c.network.Network && string(ref.UID) == c.network.NetworkUID && ref.UID != ""
	})
	ip, err := netip.ParseAddr(lease.Spec.IP)
	if err != nil || !ip.Is4() || !ip.IsGlobalUnicast() || !owner || lease.DeletionTimestamp != nil || lease.Spec.MachineID != string(vm.UID) ||
		(lease.Spec.Machine != "" && lease.Spec.Machine != vm.Name) || lease.Spec.Interface != "net0" || lease.Spec.Network != c.network.Network {
		return nil, fmt.Errorf("unverified EVPN lease for Machine %s", vm.Name)
	}
	c.reportDrain(ctx, n, vm)
	return &cloudprovider.InstanceMetadata{
		ProviderID: provider.ID(vm.Namespace, vm.Name, vm.Labels[provider.UIDLabel]), InstanceType: vm.Spec.MachineClassRef.Name,
		Zone: vm.Labels[provider.ZoneLabel], Region: vm.Labels[provider.RegionLabel],
		AdditionalLabels: map[string]string{centralUIDLabel: string(vm.UID)},
		NodeAddresses:    []core.NodeAddress{{Type: core.NodeInternalIP, Address: lease.Spec.IP}, {Type: core.NodeHostName, Address: vm.Name}},
	}, nil
}
