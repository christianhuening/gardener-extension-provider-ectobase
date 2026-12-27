// SPDX-License-Identifier: Apache-2.0

package worker

import (
	"context"
	"fmt"
	"slices"

	garden "github.com/gardener/gardener/pkg/apis/core/v1beta1"
	ext "github.com/gardener/gardener/pkg/apis/extensions/v1alpha1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/utils/ptr"

	"github.com/christianhuening/gardener-extension-provider-ectobase/pkg/apis"
	"github.com/christianhuening/gardener-extension-provider-ectobase/pkg/credentials"
	"github.com/christianhuening/machine-controller-manager-provider-ectobase/pkg/provider"
)

func (d *delegate) validateCredentials(ctx context.Context, infra apis.InfrastructureStatus) error {
	conn, err := credentials.Lookup(ctx, d.seed, d.worker.Namespace, d.worker.Spec.SecretRef)
	if err != nil {
		return err
	}
	secret := conn.Secret
	if conn.Tenant != infra.Namespace || infra.NetworkUID == "" {
		return fmt.Errorf("require a provisioned network in the selected tenant")
	}
	if _, ok := secret.Data["userData"]; ok {
		return fmt.Errorf("reserved userData key in credentials")
	}
	_, err = provider.Bootstrap(secret)
	return err
}

func (d *delegate) zones(pool ext.WorkerPool) ([]string, error) {
	var allowed []string
	for _, region := range d.cluster.CloudProfile.Spec.Regions {
		if region.Name == d.worker.Spec.Region {
			for _, zone := range region.Zones {
				if slices.Contains(zone.UnavailableMachineTypes, pool.MachineType) ||
					slices.Contains(zone.UnavailableVolumeTypes, ptr.Deref(pool.Volume.Type, "")) {
					continue
				}
				allowed = append(allowed, zone.Name)
			}
		}
	}
	if len(allowed) == 0 {
		return nil, fmt.Errorf("no compatible zones in region %q", d.worker.Spec.Region)
	}
	if len(pool.Zones) == 0 {
		return allowed, nil
	}
	seen := sets.New[string]()
	for _, zone := range pool.Zones {
		if !slices.Contains(allowed, zone) || seen.Has(zone) {
			return nil, fmt.Errorf("unknown, unavailable or duplicate zone %q", zone)
		}
		seen.Insert(zone)
	}
	return pool.Zones, nil
}

func validatePool(pool ext.WorkerPool) error {
	if pool.ProviderConfig != nil {
		return fmt.Errorf("worker providerConfig is unsupported")
	}
	if pool.Volume == nil || ptr.Deref(pool.Volume.Encrypted, false) || len(pool.DataVolumes) > 0 || pool.KubeletDataVolumeName != nil {
		return fmt.Errorf("require exactly one root volume without an encryption request")
	}
	if ptr.Deref(pool.UpdateStrategy, garden.AutoRollingUpdate) != garden.AutoRollingUpdate {
		return fmt.Errorf("only rolling updates are supported")
	}
	if pool.Minimum < 0 || pool.Maximum < pool.Minimum {
		return fmt.Errorf("invalid replica limits")
	}
	var positive bool
	for _, limit := range []intstr.IntOrString{pool.MaxSurge, pool.MaxUnavailable} {
		n, err := intstr.GetScaledValueFromIntOrPercent(&limit, 100, true)
		if err != nil || n < 0 {
			return fmt.Errorf("invalid rollout limit")
		}
		positive = positive || n > 0
	}
	if !positive {
		return fmt.Errorf("either maxSurge or maxUnavailable must allow updates")
	}
	return nil
}
