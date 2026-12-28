// SPDX-License-Identifier: Apache-2.0

package worker

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"slices"
	"time"

	"github.com/gardener/gardener/extensions/pkg/controller"
	"github.com/gardener/gardener/extensions/pkg/controller/worker/genericactuator"
	constants "github.com/gardener/gardener/pkg/apis/core/v1beta1/constants"
	ext "github.com/gardener/gardener/pkg/apis/extensions/v1alpha1"
	"github.com/gardener/gardener/pkg/utils/gardener/shootstate"
	kubeutils "github.com/gardener/gardener/pkg/utils/kubernetes"
	machine "github.com/gardener/machine-controller-manager/pkg/apis/machine/v1alpha1"
	"github.com/go-logr/logr"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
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
	if w.Annotations[restoredSnapshot] != id {
		cl := importClient{Client: a.Seed, state: state, id: id}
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
	if err := a.resumeRollouts(ctx, w, state, id); err != nil {
		return err
	}
	return a.Actuator.Reconcile(ctx, log, w, c)
}

func (a Actuator) currentWorker(ctx context.Context, w *ext.Worker) (*ext.Worker, error) {
	live := &ext.Worker{}
	if err := a.Reader.Get(ctx, client.ObjectKeyFromObject(w), live); err != nil {
		return nil, err
	}
	if live.UID != w.UID || live.Generation != w.Generation || live.DeletionTimestamp != nil {
		return nil, fmt.Errorf("Worker changed during restore")
	}
	return live, nil
}

// A health update may race the import. Retry against fresh status, but
// never acknowledge a new snapshot or operation on behalf of the old one.
func (a Actuator) recordImport(ctx context.Context, w *ext.Worker, id string) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		live, err := a.currentWorker(ctx, w)
		if err != nil {
			return err
		}
		if live.Status.State == nil || !bytes.Equal(live.Status.State.Raw, w.Status.State.Raw) || live.Annotations[constants.GardenerOperation] != w.Annotations[constants.GardenerOperation] {
			return fmt.Errorf("Worker snapshot or operation changed during import")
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

// A paused MachineDeployment is matched with its restored MachineSets by
// MCM, but cannot begin a new rollout. Apply the pause on creation, before
// Gardener scales MCM up, and never take over an operator's pause.
type importClient struct {
	client.Client
	state *shootstate.MachineState
	id    string
}

func (s importClient) Create(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
	if dep, ok := obj.(*machine.MachineDeployment); ok && s.needsAdoption(dep) {
		dep.Spec.Paused = true
		metav1.SetMetaDataAnnotation(&dep.ObjectMeta, adoptingSnapshot, s.id)
	}
	return s.Client.Create(ctx, obj, opts...)
}

func (s importClient) needsAdoption(dep *machine.MachineDeployment) bool {
	saved := s.state.MachineDeployments[dep.Name]
	if saved == nil || dep.Spec.Replicas == 0 || dep.Spec.Paused {
		return false
	}
	return slices.ContainsFunc(saved.Machines, func(m machine.Machine) bool {
		return m.Spec.ProviderID != "" && m.Spec.Class.Name != dep.Spec.Template.Spec.Class.Name
	})
}

func (a Actuator) resumeRollouts(ctx context.Context, w *ext.Worker, state *shootstate.MachineState, id string) error {
	deps := &machine.MachineDeploymentList{}
	if err := a.Reader.List(ctx, deps, client.InNamespace(w.Namespace)); err != nil {
		return err
	}
	var paused []*machine.MachineDeployment
	expected := map[string]string{}
	for i := range deps.Items {
		dep := &deps.Items[i]
		if dep.Annotations[adoptingSnapshot] != id {
			continue
		}
		saved := state.MachineDeployments[dep.Name]
		if saved == nil {
			return fmt.Errorf("no snapshot for paused deployment %s", dep.Name)
		}
		paused = append(paused, dep)
		for _, m := range saved.Machines {
			if m.Spec.ProviderID != "" {
				expected[m.Name] = m.Spec.ProviderID
			}
		}
	}
	if len(paused) == 0 {
		return nil
	}
	if err := a.waitForAdoption(ctx, w.Namespace, expected); err != nil {
		return err
	}
	for _, dep := range paused {
		if err := a.resume(ctx, dep, id); err != nil {
			return fmt.Errorf("resuming rollout of %s: %w", dep.Name, err)
		}
	}
	return nil
}

func (a Actuator) resume(ctx context.Context, paused *machine.MachineDeployment, id string) error {
	// MCM updates the deployment's status during adoption. Never clear a
	// different pause or patch a same-name replacement.
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		live := &machine.MachineDeployment{}
		if err := a.Reader.Get(ctx, client.ObjectKeyFromObject(paused), live); err != nil {
			return err
		}
		if live.UID != paused.UID || live.DeletionTimestamp != nil {
			return fmt.Errorf("MachineDeployment changed during adoption")
		}
		if live.Annotations[adoptingSnapshot] != id {
			return nil
		}
		patch := client.MergeFromWithOptions(live.DeepCopy(), client.MergeFromWithOptimisticLock{})
		live.Spec.Paused = false
		delete(live.Annotations, adoptingSnapshot)
		return a.Seed.Patch(ctx, live, patch)
	})
}

// MCM imports Machines without status. It issues a bootstrap token before
// looking up the existing VM, then revokes it on the transition to Running.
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
