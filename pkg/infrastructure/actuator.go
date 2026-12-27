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
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/christianhuening/gardener-extension-provider-ectobase/pkg/apis"
	"github.com/christianhuening/machine-controller-manager-provider-ectobase/pkg/provider"
)

type Actuator struct {
	Seed    client.Client
	Central func(*rest.Config) (client.Client, error)
}

func (a *Actuator) connect(ctx context.Context, i *ext.Infrastructure) (client.Client, string, error) {
	if i.Spec.SecretRef.Namespace != i.Namespace {
		return nil, "", fmt.Errorf("credentials must belong to the Shoot namespace")
	}
	secret, err := controller.GetSecretByReference(ctx, a.Seed, &i.Spec.SecretRef)
	if err != nil {
		return nil, "", err
	}
	config, ns, err := provider.Central(secret)
	if err != nil {
		return nil, "", err
	}
	c, err := a.Central(config)
	return c, ns, err
}

func (a *Actuator) Reconcile(ctx context.Context, _ logr.Logger, i *ext.Infrastructure, cluster *controller.Cluster) error {
	cfg, err := apis.Infrastructure(i.Spec.ProviderConfig, cluster.Shoot)
	if err != nil {
		return err
	}
	c, ns, err := a.connect(ctx, i)
	if err != nil {
		return err
	}
	previous, err := recorded(i, ns, cfg)
	if err != nil {
		return err
	}
	net := &evpn.Network{}
	key := client.ObjectKey{Namespace: ns, Name: cfg.Name}
	err = c.Get(ctx, key, net)
	if apierrors.IsNotFound(err) && cfg.Managed && previous.NetworkUID == "" {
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
	raw, err := apis.Encode(apis.InfrastructureStatus{
		TypeMeta: metav1.TypeMeta{APIVersion: apis.Version, Kind: "InfrastructureStatus"},
		Managed:  cfg.Managed, Network: net.Name, NetworkUID: string(net.UID), NetworkClass: cfg.Class, Namespace: ns, MTU: net.Status.MTU,
	})
	if err != nil {
		return err
	}
	patch := client.MergeFrom(i.DeepCopy())
	i.Status.ProviderStatus = raw
	if net.DeletionTimestamp != nil || !meta.IsStatusConditionTrue(net.Status.Conditions, evpn.ConditionReady) {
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
	cfg, err := apis.Infrastructure(i.Spec.ProviderConfig, cluster.Shoot)
	if err != nil {
		return err
	}
	if i.Status.ProviderStatus == nil && !cfg.Managed {
		return nil
	}
	c, ns, err := a.connect(ctx, i)
	if err != nil {
		return err
	}
	previous, err := recorded(i, ns, cfg)
	if err != nil {
		return err
	}
	if !cfg.Managed {
		return nil
	}
	key := client.ObjectKey{Namespace: ns, Name: cfg.Name}
	net := &evpn.Network{}
	err = c.Get(ctx, key, net)
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("cannot check Network %s before deletion", cfg.Name)
	}
	if net.Labels[provider.ClusterLabel] != string(cluster.Shoot.UID) || (previous.NetworkUID != "" && previous.NetworkUID != string(net.UID)) {
		return fmt.Errorf("refusing to delete foreign Network %s", net.Name)
	}
	if net.DeletionTimestamp == nil {
		if err := c.Delete(ctx, net, client.Preconditions{UID: &net.UID, ResourceVersion: &net.ResourceVersion}); err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("cannot delete Network %s", cfg.Name)
		}
		if err := c.Get(ctx, key, &evpn.Network{}); apierrors.IsNotFound(err) {
			return nil
		}
	}
	return fmt.Errorf("waiting for Network %s and its leases to be released", cfg.Name)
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
func recorded(i *ext.Infrastructure, ns string, cfg apis.Network) (apis.InfrastructureStatus, error) {
	var old apis.InfrastructureStatus
	if i.Status.ProviderStatus != nil {
		if err := apis.Decode(i.Status.ProviderStatus, "InfrastructureStatus", &old); err != nil {
			return old, err
		}
		if old.Namespace != ns || old.Network != cfg.Name || old.NetworkClass != cfg.Class || old.Managed != cfg.Managed {
			return old, fmt.Errorf("tenant, network and ownership are immutable")
		}
	}
	return old, nil
}
