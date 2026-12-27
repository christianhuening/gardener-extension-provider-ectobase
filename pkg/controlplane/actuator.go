// SPDX-License-Identifier: Apache-2.0

// Package controlplane reconciles the hosted cloud node controller and its Shoot RBAC.
package controlplane

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/gardener/gardener/extensions/pkg/controller"
	garden "github.com/gardener/gardener/pkg/apis/core/v1beta1"
	ext "github.com/gardener/gardener/pkg/apis/extensions/v1alpha1"
	gardener "github.com/gardener/gardener/pkg/utils/gardener"
	mr "github.com/gardener/gardener/pkg/utils/managedresources"
	"github.com/go-logr/logr"
	apps "k8s.io/api/apps/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/christianhuening/gardener-extension-provider-ectobase/pkg/apis"
	"github.com/christianhuening/gardener-extension-provider-ectobase/pkg/credentials"
)

const (
	name          = "cloud-controller-manager"
	seedResource  = "extension-controlplane-seed"
	shootResource = "extension-controlplane-shoot"
)

type Actuator struct {
	InstallationNamespace string
	Seed                  client.Client
	Image                 string
	PrivateNetworks       bool
}

func (a *Actuator) Reconcile(ctx context.Context, _ logr.Logger, cp *ext.ControlPlane, c *controller.Cluster) (bool, error) {
	if cp.Spec.ProviderConfig != nil {
		return false, fmt.Errorf("controlPlaneConfig is unsupported")
	}
	if c == nil || c.Shoot == nil || c.Shoot.UID == "" {
		return false, fmt.Errorf("missing Shoot identity")
	}
	var network apis.InfrastructureStatus
	if err := apis.Decode(cp.Spec.InfrastructureProviderStatus, "InfrastructureStatus", &network); err != nil {
		return false, err
	}
	conn, err := credentials.Lookup(ctx, a.Seed, cp.Namespace, cp.Spec.SecretRef)
	if err != nil {
		return false, err
	}
	secret := conn.Secret
	if conn.Tenant != network.Namespace || network.NetworkUID == "" || network.NetworkClass == "" || network.Network == "" {
		return false, fmt.Errorf("missing tenant infrastructure or unexpected namespace")
	}
	if strings.TrimSpace(string(secret.Data["nodeToken"])) == "" {
		return false, fmt.Errorf("missing read-only nodeToken for central")
	}
	access := gardener.NewShootAccessSecret(name, cp.Namespace)
	if err := access.Reconcile(ctx, a.Seed); err != nil {
		return false, err
	}
	rbac, err := shootRBAC(access.ServiceAccountName)
	if err != nil {
		return false, err
	}
	if err = mr.CreateForShoot(ctx, a.Seed, cp.Namespace, shootResource, "provider-ectobase", false, rbac); err != nil {
		return false, err
	}
	dep := a.deployment(secret, network, string(c.Shoot.UID))
	if err = gardener.InjectGenericKubeconfig(dep, controller.GenericTokenKubeconfigSecretNameFromCluster(c), access.Secret.Name); err != nil {
		return false, err
	}
	requeue := false
	last := c.Shoot.Status.LastOperation
	if controller.IsHibernationEnabled(c) && c.Shoot.DeletionTimestamp == nil && (last == nil || last.Type != garden.LastOperationTypeMigrate) {
		// Let the apiserver finish hibernation before scaling down the node controller.
		api := &apps.Deployment{}
		if err := a.Seed.Get(ctx, client.ObjectKey{Namespace: cp.Namespace, Name: "kube-apiserver"}, api); client.IgnoreNotFound(err) != nil {
			return false, err
		}
		requeue = ptr.Deref(api.Spec.Replicas, 0) > 0
		if !requeue {
			dep.Spec.Replicas = ptr.To[int32](0)
		}
	}
	data, err := json.Marshal(dep)
	if err != nil {
		return false, err
	}
	workload, err := recoveryRBAC(cp.Namespace, a.InstallationNamespace)
	if err != nil {
		return false, err
	}
	workload["deployment.json"] = data
	return requeue, mr.CreateForSeed(ctx, a.Seed, cp.Namespace, seedResource, false, workload)
}

func (a *Actuator) Restore(ctx context.Context, log logr.Logger, cp *ext.ControlPlane, c *controller.Cluster) (bool, error) {
	return a.Reconcile(ctx, log, cp, c)
}

func (a *Actuator) Migrate(ctx context.Context, _ logr.Logger, cp *ext.ControlPlane, _ *controller.Cluster) error {
	if err := mr.SetKeepObjects(ctx, a.Seed, cp.Namespace, shootResource, true); err != nil {
		return err
	}
	return a.remove(ctx, cp.Namespace, false)
}

func (a *Actuator) Delete(ctx context.Context, _ logr.Logger, cp *ext.ControlPlane, _ *controller.Cluster) error {
	return a.remove(ctx, cp.Namespace, false)
}

func (a *Actuator) ForceDelete(ctx context.Context, _ logr.Logger, cp *ext.ControlPlane, _ *controller.Cluster) error {
	return a.remove(ctx, cp.Namespace, true)
}

func (a *Actuator) remove(ctx context.Context, namespace string, force bool) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	for _, resource := range []string{seedResource, shootResource} {
		if err := mr.Delete(ctx, a.Seed, namespace, resource, true); err != nil {
			return err
		}
		if !force {
			if err := mr.WaitUntilDeleted(ctx, a.Seed, namespace, resource); err != nil {
				return err
			}
		}
	}
	return client.IgnoreNotFound(a.Seed.Delete(ctx, gardener.NewShootAccessSecret(name, namespace).Secret))
}
