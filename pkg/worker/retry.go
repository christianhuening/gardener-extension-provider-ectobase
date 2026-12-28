// SPDX-License-Identifier: Apache-2.0

package worker

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"time"

	"github.com/gardener/gardener/extensions/pkg/controller"
	"github.com/gardener/gardener/extensions/pkg/controller/worker/genericactuator"
	constants "github.com/gardener/gardener/pkg/apis/core/v1beta1/constants"
	ext "github.com/gardener/gardener/pkg/apis/extensions/v1alpha1"
	"github.com/gardener/gardener/pkg/utils/gardener/shootstate"
	kubeutils "github.com/gardener/gardener/pkg/utils/kubernetes"
	machine "github.com/gardener/machine-controller-manager/pkg/apis/machine/v1alpha1"
	"github.com/go-logr/logr"
	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	restoredSnapshot = "ectobase.provider.extensions.gardener.cloud/restored-snapshot"
	adoptingSnapshot = "ectobase.provider.extensions.gardener.cloud/adopting-snapshot"
)

// Restore imports a snapshot once per target Worker. Replaying a completed
// import can resurrect Machines that MCM has already retired in a rollout.
// Gardenlet clears status.state after success, so it remains intact here.
func (a Actuator) Restore(ctx context.Context, log logr.Logger, w *ext.Worker, c *controller.Cluster) error {
	if c == nil || c.Shoot == nil || c.CloudProfile == nil {
		return fmt.Errorf("missing Shoot or CloudProfile during restore")
	}
	live, err := a.currentWorker(ctx, w)
	if err != nil {
		return err
	}
	*w = *live
	if w.Status.State == nil || len(w.Status.State.Raw) == 0 {
		if w.Annotations[restoredSnapshot] != "" {
			return a.Actuator.Reconcile(ctx, log, w, c)
		}
		// Older gardenlets rely on the generic actuator's garden reader.
		return a.Actuator.Restore(ctx, log, w, c)
	}
	id := fmt.Sprintf("%s/%x", w.UID, sha256.Sum256(w.Status.State.Raw))
	state, err := shootstate.UnmarshalMachineState(w.Status.State.Raw)
	if err != nil {
		return fmt.Errorf("invalid Worker machine state: %w", err)
	}
	replay := w.Annotations[restoredSnapshot] == id
	if !replay {
		cl := importClient{Client: a.Seed, reader: a.Reader, state: state, id: id}
		factory := Factory{Seed: a.Seed, Reader: a.Reader}
		if err := genericactuator.RestoreWithoutReconcile(ctx, log, nil, cl, factory, w, c); err != nil {
			return err
		}
		if err := a.recordImport(ctx, w, id); err != nil {
			return fmt.Errorf("recording restored Worker snapshot: %w", err)
		}
	} else if !controller.IsHibernated(c) {
		// Gardenlet may have reinstalled MCM at zero since the import.
		key := client.ObjectKey{Namespace: w.Namespace, Name: constants.DeploymentNameMachineControllerManager}
		if err := client.IgnoreNotFound(kubeutils.ScaleDeployment(ctx, a.Seed, key, 1)); err != nil {
			return fmt.Errorf("starting MCM after snapshot import: %w", err)
		}
	}
	target, err := a.resumeRollouts(ctx, w, c, state, id, replay)
	if err != nil {
		return err
	}
	if err := a.confirmImport(ctx, w, target, id); err != nil {
		return err
	}
	return a.Actuator.Reconcile(ctx, log, w, target)
}

func (a Actuator) currentWorker(ctx context.Context, w *ext.Worker) (*ext.Worker, error) {
	live := &ext.Worker{}
	if err := a.Reader.Get(ctx, client.ObjectKeyFromObject(w), live); err != nil {
		return nil, err
	}
	if live.UID != w.UID || live.Generation != w.Generation || live.DeletionTimestamp != nil {
		return nil, fmt.Errorf("Worker changed during restore")
	}
	if live.Annotations[constants.GardenerOperation] != w.Annotations[constants.GardenerOperation] ||
		(live.Status.State == nil) != (w.Status.State == nil) ||
		(live.Status.State != nil && !bytes.Equal(live.Status.State.Raw, w.Status.State.Raw)) {
		return nil, fmt.Errorf("Worker snapshot or operation changed during restore")
	}
	return live, nil
}

// Gardenlet may update the CloudProfile independently of the Worker.
// Read the latest mapping for this operation. A replacement of any of
// the objects or a new operation must be handled by a new reconciliation.
func (a Actuator) currentImport(ctx context.Context, w *ext.Worker, c *controller.Cluster, id string) (*controller.Cluster, error) {
	cluster, err := controller.GetCluster(ctx, a.Reader, w.Namespace)
	if err != nil {
		return nil, err
	}
	if cluster.ObjectMeta.UID != c.ObjectMeta.UID || cluster.ObjectMeta.DeletionTimestamp != nil ||
		cluster.Shoot == nil || cluster.Shoot.UID != c.Shoot.UID ||
		controller.IsHibernationEnabled(cluster) != controller.IsHibernationEnabled(c) ||
		controller.IsHibernated(cluster) != controller.IsHibernated(c) {
		return nil, fmt.Errorf("Shoot changed during restore")
	}
	if cluster.CloudProfile == nil || cluster.CloudProfile.Name != c.CloudProfile.Name || cluster.CloudProfile.UID != c.CloudProfile.UID {
		return nil, fmt.Errorf("CloudProfile replaced during restore")
	}
	live, err := a.currentWorker(ctx, w)
	if err != nil {
		return nil, err
	}
	if live.Annotations[restoredSnapshot] != id {
		return nil, fmt.Errorf("Worker import changed during adoption")
	}
	*w = *live
	target := *c
	target.CloudProfile = cluster.CloudProfile
	return &target, nil
}

// After staging, both the unpause and normal reconciliation must use
// exactly the profile for which the new classes were prepared.
func (a Actuator) confirmImport(ctx context.Context, w *ext.Worker, target *controller.Cluster, id string) error {
	current, err := a.currentImport(ctx, w, target, id)
	if err != nil {
		return err
	}
	if !equality.Semantic.DeepEqual(current.CloudProfile.Spec, target.CloudProfile.Spec) {
		return fmt.Errorf("CloudProfile changed while staging rollout")
	}
	return nil
}

// A health update may race the import. Retry against fresh status, but
// never acknowledge a new snapshot or operation on behalf of the old one.
func (a Actuator) recordImport(ctx context.Context, w *ext.Worker, id string) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		live, err := a.currentWorker(ctx, w)
		if err != nil {
			return err
		}
		patch := client.MergeFromWithOptions(live.DeepCopy(), client.MergeFromWithOptimisticLock{})
		metav1.SetMetaDataAnnotation(&live.ObjectMeta, restoredSnapshot, id)
		if err := a.Seed.Patch(ctx, live, patch); err != nil {
			return err
		}
		*w = *live
		return nil
	})
}

func (a Actuator) resumeRollouts(ctx context.Context, w *ext.Worker, c *controller.Cluster, state *shootstate.MachineState, id string, replay bool) (*controller.Cluster, error) {
	deps := &machine.MachineDeploymentList{}
	if err := a.Reader.List(ctx, deps, client.InNamespace(w.Namespace)); err != nil {
		return nil, err
	}
	var paused []*machine.MachineDeployment
	expected := map[string]string{}
	for i := range deps.Items {
		dep := &deps.Items[i]
		saved := state.MachineDeployments[dep.Name]
		if dep.Annotations[adoptingSnapshot] == id {
			if saved == nil {
				return nil, fmt.Errorf("no snapshot for paused deployment %s", dep.Name)
			}
			paused = append(paused, dep)
		} else if dep.Spec.Paused || saved == nil {
			continue
		}
		if dep.Spec.Replicas == 0 || controller.IsHibernated(c) {
			continue
		}
		for _, m := range saved.Machines {
			if m.Spec.ProviderID != "" {
				expected[m.Name] = m.Spec.ProviderID
			}
		}
	}
	target, err := a.currentImport(ctx, w, c, id)
	if err != nil {
		return nil, err
	}
	// Another pool can also need an updated image by the time adoption
	// finishes. Wait for all active pools before applying a changed profile.
	changed := !equality.Semantic.DeepEqual(target.CloudProfile.Spec, c.CloudProfile.Spec)
	if len(expected) > 0 && (replay || changed || len(paused) > 0) {
		if err := a.waitForAdoption(ctx, w.Namespace, expected); err != nil {
			return nil, err
		}
		target, err = a.currentImport(ctx, w, c, id)
		if err != nil {
			return nil, err
		}
	}
	if len(paused) == 0 {
		return target, nil
	}
	classes, err := a.stageRollouts(ctx, w, target, paused)
	if err != nil {
		return nil, err
	}
	for _, dep := range paused {
		if err := a.resume(ctx, w, target, dep, id, classes[dep.Name]); err != nil {
			return nil, fmt.Errorf("resuming rollout of %s: %w", dep.Name, err)
		}
	}
	return target, nil
}

// The checkpoint describes the source snapshot. The target CloudProfile
// can change between attempts, even if the Worker generation stays the same.
// Stage and verify the current classes before releasing any deployment.
func (a Actuator) stageRollouts(ctx context.Context, w *ext.Worker, c *controller.Cluster, paused []*machine.MachineDeployment) (map[string]string, error) {
	d := &delegate{seed: a.Seed, reader: a.Reader, worker: w, cluster: c}
	desired, err := d.GenerateMachineDeployments(ctx)
	if err != nil {
		return nil, err
	}
	targets := make(map[string]string, len(paused))
	classes := sets.New[string]()
	for _, dep := range paused {
		target := desired.FindByName(dep.Name)
		if target == nil {
			return nil, fmt.Errorf("no current target for paused deployment %s", dep.Name)
		}
		targets[dep.Name] = target.ClassName
		classes.Insert(target.ClassName)
	}
	if err := d.deployClasses(ctx, classes); err != nil {
		return nil, err
	}
	if err := d.waitForClasses(ctx, classes); err != nil {
		return nil, err
	}
	return targets, nil
}

func (a Actuator) resume(ctx context.Context, w *ext.Worker, c *controller.Cluster, paused *machine.MachineDeployment, id, className string) error {
	// MCM updates the deployment's status during adoption. Never clear a
	// different pause or patch a same-name replacement.
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		live := &machine.MachineDeployment{}
		if err := a.Reader.Get(ctx, client.ObjectKeyFromObject(paused), live); err != nil {
			return err
		}
		if live.UID != paused.UID || live.Generation != paused.Generation || live.DeletionTimestamp != nil {
			return fmt.Errorf("MachineDeployment changed during adoption")
		}
		if live.Annotations[adoptingSnapshot] != id {
			return nil
		}
		if err := a.confirmImport(ctx, w, c, id); err != nil {
			return err
		}
		patch := client.MergeFromWithOptions(live.DeepCopy(), client.MergeFromWithOptimisticLock{})
		live.Spec.Template.Spec.Class.Name = className
		live.Spec.Paused = false
		delete(live.Annotations, adoptingSnapshot)
		return a.Seed.Patch(ctx, live, patch)
	})
}

// MCM imports Machines without status. It issues a bootstrap token before
// looking up the existing VM, then attempts revocation when it reaches Running.
// Starting a replacement while the old Machine is Pending can bypass this.
func (a Actuator) waitForAdoption(ctx context.Context, namespace string, expected map[string]string) error {
	err := wait.PollUntilContextTimeout(ctx, time.Second, 2*time.Minute, true, func(ctx context.Context) (bool, error) {
		live := &machine.MachineList{}
		if err := a.Reader.List(ctx, live, client.InNamespace(namespace)); err != nil {
			return false, err
		}
		for _, m := range live.Items {
			id := expected[m.Name]
			if id == "" || m.DeletionTimestamp != nil {
				continue
			}
			if m.Spec.ProviderID != id {
				return false, fmt.Errorf("unexpected provider ID on restored Machine %s", m.Name)
			}
			if m.Status.CurrentStatus.Phase != machine.MachineRunning && m.Status.CurrentStatus.Phase != machine.MachineFailed {
				return false, nil
			}
		}
		return true, nil
	})
	if err != nil {
		return fmt.Errorf("waiting for MCM to adopt restored Machines: %w", err)
	}
	return nil
}
