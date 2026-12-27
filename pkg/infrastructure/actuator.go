// SPDX-License-Identifier: Apache-2.0

// Package infrastructure reconciles the tenant network selected by a Shoot.
package infrastructure

import (
	"context"
	"fmt"

	evpn "github.com/ectobase/ectobase-provider-evpn/api/v1alpha1"
	"github.com/gardener/gardener/extensions/pkg/controller"
	ext "github.com/gardener/gardener/pkg/apis/extensions/v1alpha1"
	"github.com/go-logr/logr"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/christianhuening/gardener-extension-provider-ectobase/pkg/apis"
	"github.com/christianhuening/gardener-extension-provider-ectobase/pkg/credentials"
	"github.com/christianhuening/machine-controller-manager-provider-ectobase/pkg/provider"
)

type Actuator struct {
	Seed    client.Client
	Central func(*rest.Config) (client.Client, error)
}

func (a *Actuator) connect(ctx context.Context, i *ext.Infrastructure) (client.Client, string, error) {
	conn, err := credentials.Lookup(ctx, a.Seed, i.Namespace, i.Spec.SecretRef)
	if err != nil {
		return nil, "", err
	}
	c, err := a.Central(conn.Config)
	return c, conn.Tenant, err
}

func (a *Actuator) Reconcile(ctx context.Context, _ logr.Logger, i *ext.Infrastructure, cluster *controller.Cluster) error {
	if cluster == nil {
		return fmt.Errorf("missing Shoot identity")
	}
	cfg, err := apis.Infrastructure(i.Spec.ProviderConfig, cluster.Shoot)
	if err != nil {
		return err
	}
	c, ns, err := a.connect(ctx, i)
	if err != nil {
		return err
	}
	previous, err := recorded(i)
	if err != nil {
		return err
	}
	if previous.Network != "" && (previous.Namespace != ns || previous.Network != cfg.Name || previous.NetworkClass != cfg.Class || previous.Managed != cfg.Managed) {
		return fmt.Errorf("tenant, network and ownership are immutable")
	}
	current := apis.InfrastructureStatus{TypeMeta: metav1.TypeMeta{APIVersion: apis.Version, Kind: "InfrastructureStatus"}, Namespace: ns, Network: cfg.Name, NetworkClass: cfg.Class, Managed: cfg.Managed}
	net := &evpn.Network{}
	key := client.ObjectKey{Namespace: ns, Name: cfg.Name}
	err = c.Get(ctx, key, net)
	if apierrors.IsNotFound(err) && cfg.Managed && previous.NetworkUID == "" {
		// Persist the intended identity before the first write to central. A
		// lost Create response must not strand the network during deletion.
		if previous.Network == "" {
			intent, err := apis.Encode(current)
			if err != nil {
				return err
			}
			patch := client.MergeFromWithOptions(i.DeepCopy(), client.MergeFromWithOptimisticLock{})
			i.Status.State = intent
			if err := a.Seed.Status().Patch(ctx, i, patch); err != nil {
				return err
			}
		}
		net = &evpn.Network{ObjectMeta: metav1.ObjectMeta{Name: cfg.Name, Namespace: ns, Labels: map[string]string{provider.ClusterLabel: string(cluster.Shoot.UID)}},
			Spec: evpn.NetworkSpec{CIDR: cfg.CIDR, MTU: cfg.MTU}}
		err = c.Create(ctx, net)
	}
	if err != nil {
		return fmt.Errorf("cannot read or provision EVPN Network %s", cfg.Name)
	}
	if previous.NetworkUID != "" && string(net.UID) != previous.NetworkUID {
		return fmt.Errorf("Network %s was replaced", net.Name)
	}
	if cfg.Managed && (net.Labels[provider.ClusterLabel] != string(cluster.Shoot.UID) || net.Spec.CIDR != cfg.CIDR || net.Spec.MTU != cfg.MTU) {
		return fmt.Errorf("ownership or spec mismatch on managed Network %s", net.Name)
	}
	if nodes := cluster.Shoot.Spec.Networking.Nodes; nodes != nil && *nodes != net.Spec.CIDR {
		return fmt.Errorf("Shoot node CIDR does not match Network %s", net.Name)
	}
	current.NetworkUID = string(net.UID)
	current.MTU = net.Status.MTU
	raw, err := apis.Encode(current)
	if err != nil {
		return err
	}
	patch := client.MergeFrom(i.DeepCopy())
	i.Status.ProviderStatus = raw
	// The gardenlet only carries state and referenced resources to a new seed.
	i.Status.State = raw.DeepCopy()
	if !provider.NetworkReady(net) {
		if err := a.Seed.Status().Patch(ctx, i, patch); err != nil {
			return err
		}
		return fmt.Errorf("waiting for EVPN Network %s to become Ready", net.Name)
	}
	i.Status.NodesCIDR = &net.Spec.CIDR
	i.Status.Networking = &ext.InfrastructureStatusNetworking{Nodes: []string{net.Spec.CIDR}}
	return a.Seed.Status().Patch(ctx, i, patch)
}

func (a *Actuator) Delete(ctx context.Context, _ logr.Logger, i *ext.Infrastructure, cluster *controller.Cluster) error {
	// A rejected edit must not change the deletion target. No recorded
	// intent means reconciliation never created a tenant resource.
	previous, err := recorded(i)
	if err != nil || !previous.Managed {
		return err
	}
	c, ns, err := a.connect(ctx, i)
	if err != nil {
		return err
	}
	if ns != previous.Namespace || previous.Network == "" || cluster == nil || cluster.Shoot == nil || cluster.Shoot.UID == "" {
		return fmt.Errorf("cannot verify original tenant and Shoot identity")
	}
	key := client.ObjectKey{Namespace: ns, Name: previous.Network}
	net := &evpn.Network{}
	err = c.Get(ctx, key, net)
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("cannot check Network %s before deletion", previous.Network)
	}
	if net.Labels[provider.ClusterLabel] != string(cluster.Shoot.UID) || (previous.NetworkUID != "" && previous.NetworkUID != string(net.UID)) {
		return fmt.Errorf("refusing to delete foreign Network %s", net.Name)
	}
	if net.DeletionTimestamp == nil {
		if err := c.Delete(ctx, net, client.Preconditions{UID: &net.UID, ResourceVersion: &net.ResourceVersion}); err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("cannot delete Network %s", previous.Network)
		}
		if err := c.Get(ctx, key, &evpn.Network{}); apierrors.IsNotFound(err) {
			return nil
		}
	}
	return fmt.Errorf("waiting for Network %s and its leases to be released", previous.Network)
}

// Migration keeps the tenant resources in central.
func (*Actuator) Migrate(context.Context, logr.Logger, *ext.Infrastructure, *controller.Cluster) error {
	return nil
}

func (a *Actuator) Restore(ctx context.Context, log logr.Logger, i *ext.Infrastructure, c *controller.Cluster) error {
	return a.Reconcile(ctx, log, i, c)
}

func (a *Actuator) ForceDelete(ctx context.Context, log logr.Logger, i *ext.Infrastructure, c *controller.Cluster) error {
	if err := a.Delete(ctx, log, i, c); err != nil {
		log.Info("Network may require manual cleanup after force deletion", "reason", err.Error())
	}
	return nil
}

// Once provisioned, the network identity also protects against a renamed
// reference or a replacement created under the old name.
func recorded(i *ext.Infrastructure) (apis.InfrastructureStatus, error) {
	var old apis.InfrastructureStatus
	saved := i.Status.State
	if saved == nil {
		saved = i.Status.ProviderStatus
	}
	if saved != nil {
		if err := apis.Decode(saved, "InfrastructureStatus", &old); err != nil {
			return old, err
		}
	}
	return old, nil
}
