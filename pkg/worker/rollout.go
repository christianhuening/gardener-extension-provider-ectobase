// SPDX-License-Identifier: Apache-2.0

package worker

import (
	"context"
	"fmt"
	"time"

	"github.com/gardener/gardener/extensions/pkg/controller"
	machine "github.com/gardener/machine-controller-manager/pkg/apis/machine/v1alpha1"
	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/apimachinery/pkg/util/wait"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// PreReconcileHook stages missing classes for existing deployments. Gardener
// v1.156.1 snapshots class names before DeployMachineClasses. For classes
// absent at that point, it requires two MachineSets on every poll, but
// revisionHistoryLimit=0 lets MCM prune the old set before the next poll.
// Gardener still checks for a set with the desired class, failures and health.
func (d *delegate) PreReconcileHook(ctx context.Context) error {
	wanted, err := d.GenerateMachineDeployments(ctx)
	if err != nil {
		return err
	}
	if controller.IsHibernationEnabled(d.cluster) {
		return nil
	}
	existing := &machine.MachineDeploymentList{}
	if err := d.reader.List(ctx, existing, client.InNamespace(d.worker.Namespace)); err != nil {
		return err
	}
	staged := sets.New[string]()
	for _, dep := range existing.Items {
		target := wanted.FindByName(dep.Name)
		if target == nil {
			continue
		}
		key := client.ObjectKey{Namespace: d.worker.Namespace, Name: target.ClassName}
		if err := d.seed.Get(ctx, key, &machine.MachineClass{}); apierrors.IsNotFound(err) {
			staged.Insert(target.ClassName)
		} else if err != nil {
			return err
		}
	}
	if staged.Len() == 0 {
		return nil
	}
	if err := d.deployClasses(ctx, staged); err != nil {
		return err
	}
	return d.waitForClasses(ctx, staged)
}

func (d *delegate) waitForClasses(ctx context.Context, staged sets.Set[string]) error {
	// Read through the same client as Gardener's snapshot and subsequent
	// CreateOrPatch calls. Both writes can take time to appear in the cache.
	err := wait.PollUntilContextTimeout(ctx, 100*time.Millisecond, 10*time.Second, true, func(ctx context.Context) (bool, error) {
		for name := range staged {
			key := client.ObjectKey{Namespace: d.worker.Namespace, Name: name}
			class, secret := &machine.MachineClass{}, &core.Secret{}
			if err := d.seed.Get(ctx, key, class); err != nil {
				return false, client.IgnoreNotFound(err)
			}
			if err := d.seed.Get(ctx, key, secret); err != nil {
				return false, client.IgnoreNotFound(err)
			}
			b := d.plan.classes[name]
			if !b.matches(class) || !b.owns(secret) {
				return false, fmt.Errorf("incompatible MachineClass or Secret %s", name)
			}
		}
		return true, nil
	})
	if err != nil {
		return fmt.Errorf("waiting for rollout classes and OS Secrets in the seed cache: %w", err)
	}
	return nil
}
