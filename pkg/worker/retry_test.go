// SPDX-License-Identifier: Apache-2.0

package worker_test

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"github.com/gardener/gardener/extensions/pkg/controller"
	workers "github.com/gardener/gardener/extensions/pkg/controller/worker"
	"github.com/gardener/gardener/extensions/pkg/controller/worker/genericactuator"
	garden "github.com/gardener/gardener/pkg/apis/core/v1beta1"
	constants "github.com/gardener/gardener/pkg/apis/core/v1beta1/constants"
	ext "github.com/gardener/gardener/pkg/apis/extensions/v1alpha1"
	"github.com/gardener/gardener/pkg/utils/gardener/shootstate"
	machine "github.com/gardener/machine-controller-manager/pkg/apis/machine/v1alpha1"
	"github.com/go-logr/logr"
	apps "k8s.io/api/apps/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/wait"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/christianhuening/gardener-extension-provider-ectobase/pkg/worker"
)

// Run Gardener's snapshot import. Stop at normal reconciliation so we can
// model a controller restart after MCM has removed the old Machine.
type rollout struct {
	workers.Actuator
	seed   client.Client
	result error
}

func (r rollout) Restore(ctx context.Context, log logr.Logger, w *ext.Worker, c *controller.Cluster) error {
	if err := genericactuator.RestoreWithoutReconcile(ctx, log, nil, r.seed, worker.Factory{Seed: r.seed}, w, c); err != nil {
		return err
	}
	return r.Reconcile(ctx, log, w, c)
}

func (r rollout) Reconcile(context.Context, logr.Logger, *ext.Worker, *controller.Cluster) error {
	return r.result
}

func restoreFixture(t *testing.T) (client.Client, *ext.Worker, *controller.Cluster, *machine.Machine) {
	t.Helper()
	seed, w, c := fixture(t)
	ctx := t.Context()
	if err := seed.Get(ctx, client.ObjectKeyFromObject(w), w); err != nil {
		t.Fatal(err)
	}
	w.UID = "target-worker"
	metav1.SetMetaDataAnnotation(&w.ObjectMeta, constants.GardenerOperation, constants.GardenerOperationRestore)
	if err := seed.Update(ctx, w); err != nil {
		t.Fatal(err)
	}
	d, err := (worker.Factory{Seed: seed}).WorkerDelegate(ctx, w, c)
	if err != nil {
		t.Fatal(err)
	}
	deps, err := d.GenerateMachineDeployments(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := d.UpdateMachineImagesStatus(ctx); err != nil {
		t.Fatal(err)
	}
	vm, state := runningSnapshot(t, deps[0])
	w.Status.State = &runtime.RawExtension{Raw: state}
	w.Status.LastOperation = &garden.LastOperation{Type: garden.LastOperationTypeRestore, State: garden.LastOperationStateProcessing}
	if err := seed.Status().Update(ctx, w); err != nil {
		t.Fatal(err)
	}
	return seed, w, c, vm
}

func stoppedMCM() *apps.Deployment {
	return &apps.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: constants.DeploymentNameMachineControllerManager, Namespace: namespace},
		Spec:       apps.DeploymentSpec{Replicas: new(int32(0))},
	}
}

func TestRestoreRetryAfterHandoff(t *testing.T) {
	seed, w, c, vm := restoreFixture(t)
	ctx := t.Context()
	stale := w.DeepCopy()
	interrupted := errors.New("interrupted during rollout")
	restore := func(w *ext.Worker, result error) error {
		a := worker.Actuator{Seed: seed, Reader: seed, Actuator: rollout{seed: seed, result: result}}
		return a.Restore(ctx, logr.Discard(), w, c)
	}
	if err := restore(w, interrupted); !errors.Is(err, interrupted) {
		t.Fatalf("expected handoff to normal reconciliation: %v", err)
	}
	for _, obj := range []client.Object{vm, &machine.MachineSet{ObjectMeta: metav1.ObjectMeta{Name: "pool-set", Namespace: namespace}}} {
		if err := seed.Delete(ctx, obj); err != nil {
			t.Fatal(err)
		}
	}
	// Even a repeat restore must start a newly installed MCM.
	mcm := stoppedMCM()
	if err := seed.Create(ctx, mcm); err != nil {
		t.Fatal(err)
	}
	if err := restore(stale, nil); err != nil {
		t.Fatal(err)
	}
	if err := seed.Get(ctx, client.ObjectKeyFromObject(mcm), mcm); err != nil || mcm.Spec.Replicas == nil || *mcm.Spec.Replicas != 1 {
		t.Fatalf("expected MCM to restart on retry: %v", err)
	}
	if err := seed.Get(ctx, client.ObjectKeyFromObject(vm), &machine.Machine{}); !apierrors.IsNotFound(err) {
		t.Fatalf("replayed a retired Machine after handoff: %v", err)
	}
	if err := seed.Get(ctx, client.ObjectKey{Namespace: namespace, Name: "pool-set"}, &machine.MachineSet{}); !apierrors.IsNotFound(err) {
		t.Fatalf("replayed a retired MachineSet after handoff: %v", err)
	}
}

func TestRestoreRetryDuringAdoption(t *testing.T) {
	seed, w, c, vm := restoreFixture(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	raw := c.CloudProfile.Spec.ProviderConfig.Raw
	c.CloudProfile.Spec.ProviderConfig.Raw = bytes.ReplaceAll(raw, []byte("linux:1.0"), []byte("linux:next"))
	attempt := func(ctx context.Context, w *ext.Worker) error {
		a := worker.Actuator{Seed: seed, Reader: seed, Actuator: rollout{seed: seed}}
		return a.Restore(ctx, logr.Discard(), w, c)
	}
	first, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	stale := w.DeepCopy()
	go func() { done <- attempt(first, w) }()
	var dep machine.MachineDeployment
	err := wait.PollUntilContextCancel(ctx, 10*time.Millisecond, true, func(ctx context.Context) (bool, error) {
		deps := &machine.MachineDeploymentList{}
		if err := seed.List(ctx, deps, client.InNamespace(namespace)); err != nil {
			return false, err
		}
		if len(deps.Items) == 0 {
			return false, nil
		}
		dep = deps.Items[0]
		return true, nil
	})
	stop()
	stopped := <-done
	if err != nil {
		t.Fatal(err)
	}
	if !dep.Spec.Paused || dep.Spec.Template.Spec.Class.Name == vm.Spec.Class.Name || !errors.Is(stopped, context.Canceled) {
		t.Fatalf("expected changed deployment to wait for adoption, paused=%v, restore=%v", dep.Spec.Paused, stopped)
	}
	live := &machine.Machine{}
	if err := seed.Get(ctx, client.ObjectKeyFromObject(vm), live); err != nil {
		t.Fatal(err)
	}
	live.Status.CurrentStatus.Phase = machine.MachineRunning
	if err := seed.Update(ctx, live); err != nil {
		t.Fatal(err)
	}
	seed = &busySeed{Client: seed, dep: client.ObjectKeyFromObject(&dep)}
	if err := attempt(ctx, stale); err != nil {
		t.Fatal(err)
	}
	if err := seed.Get(ctx, client.ObjectKeyFromObject(&dep), &dep); err != nil {
		t.Fatal(err)
	}
	if dep.Spec.Paused || dep.Status.Replicas != 1 {
		t.Fatal("expected rollout to resume and keep the concurrent status update")
	}
}

// MCM updates Deployment status while a restored Machine becomes Running.
type busySeed struct {
	client.Client
	dep     client.ObjectKey
	changed bool
}

func (s *busySeed) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if _, ok := list.(*machine.MachineList); ok && !s.changed {
		dep := &machine.MachineDeployment{}
		if err := s.Get(ctx, s.dep, dep); err != nil {
			return err
		}
		dep.Status.Replicas = 1
		if err := s.Update(ctx, dep); err != nil {
			return err
		}
		s.changed = true
	}
	return s.Client.List(ctx, list, opts...)
}

// A failed import must not suppress a later attempt. A newer snapshot
// delivered to the same Worker must also be processed.
func TestRestoreRetryIncompleteImport(t *testing.T) {
	seed, w, c, vm := restoreFixture(t)
	ctx := t.Context()
	a := worker.Actuator{Seed: seed, Reader: seed, Actuator: rollout{seed: seed}}
	// A conflicting class blocks import before any Machines are created.
	key := client.ObjectKey{Namespace: namespace, Name: vm.Spec.Class.Name}
	foreign := &machine.MachineClass{ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace}, Provider: "other"}
	if err := seed.Create(ctx, foreign); err != nil {
		t.Fatal(err)
	}
	if err := a.Restore(ctx, logr.Discard(), w, c); err == nil {
		t.Fatal("expected foreign class to stop import")
	}
	if err := seed.Get(ctx, client.ObjectKeyFromObject(vm), &machine.Machine{}); !apierrors.IsNotFound(err) {
		t.Fatalf("imported a Machine before a valid class: %v", err)
	}
	if err := seed.Delete(ctx, foreign); err != nil {
		t.Fatal(err)
	}
	if err := a.Restore(ctx, logr.Discard(), w, c); err != nil {
		t.Fatal(err)
	}
	if err := seed.Get(ctx, client.ObjectKeyFromObject(vm), &machine.Machine{}); err != nil {
		t.Fatalf("incomplete import was not retried: %v", err)
	}
	state, err := shootstate.UnmarshalMachineState(w.Status.State.Raw)
	if err != nil {
		t.Fatal(err)
	}
	for _, dep := range state.MachineDeployments {
		dep.Machines[0].Name = "new-worker"
		dep.Machines[0].Spec.ProviderID = "ectobase://tenant/new-worker/new-id"
	}
	w.Status.State.Raw, err = shootstate.MarshalMachineState(state)
	if err != nil {
		t.Fatal(err)
	}
	if err := seed.Status().Update(ctx, w); err != nil {
		t.Fatal(err)
	}
	if err := a.Restore(ctx, logr.Discard(), w, c); err != nil {
		t.Fatal(err)
	}
	if err := seed.Get(ctx, client.ObjectKey{Namespace: namespace, Name: "new-worker"}, &machine.Machine{}); err != nil {
		t.Fatalf("new snapshot ignored: %v", err)
	}
}

func TestRestoreGuards(t *testing.T) {
	for _, tc := range []string{"different-worker", "mismatched-id", "operator-pause", "hibernated"} {
		t.Run(tc, func(t *testing.T) {
			seed, w, c, vm := restoreFixture(t)
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			a := worker.Actuator{Seed: seed, Reader: seed, Actuator: rollout{seed: seed}}
			raw := c.CloudProfile.Spec.ProviderConfig.Raw
			c.CloudProfile.Spec.ProviderConfig.Raw = bytes.ReplaceAll(raw, []byte("linux:1.0"), []byte("linux:next"))
			name := vm.Labels[workers.LabelKeyMachineDeploymentName]
			key := client.ObjectKey{Namespace: namespace, Name: name}
			switch tc {
			case "different-worker":
				w.UID = "old-worker"
			case "mismatched-id":
				vm.Spec.ProviderID = "ectobase://tenant/live-worker/different"
				if err := seed.Create(ctx, vm); err != nil {
					t.Fatal(err)
				}
			case "operator-pause":
				existing := liveDeployment(name, vm.Spec.Class.Name)
				existing.Spec.Paused = true
				if err := seed.Create(ctx, existing); err != nil {
					t.Fatal(err)
				}
			case "hibernated":
				c.Shoot.Spec.Hibernation = &garden.Hibernation{Enabled: new(true)}
				c.Shoot.Status.IsHibernated = true
				mcm := stoppedMCM()
				if err := seed.Create(ctx, mcm); err != nil {
					t.Fatal(err)
				}
			}
			err := a.Restore(ctx, logr.Discard(), w, c)
			if tc == "different-worker" || tc == "mismatched-id" {
				if err == nil || errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("expected identity error: %v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if err := a.Restore(ctx, logr.Discard(), w, c); err != nil {
				t.Fatal(err)
			}
			dep := &machine.MachineDeployment{}
			if err := seed.Get(ctx, key, dep); err != nil {
				t.Fatal(err)
			}
			if tc == "operator-pause" && !dep.Spec.Paused {
				t.Fatal("removed an operator's pause")
			}
			if tc == "hibernated" {
				mcm := &apps.Deployment{}
				if err := seed.Get(ctx, client.ObjectKey{Namespace: namespace, Name: constants.DeploymentNameMachineControllerManager}, mcm); err != nil {
					t.Fatal(err)
				}
				if mcm.Spec.Replicas == nil || *mcm.Spec.Replicas != 0 || dep.Spec.Paused || dep.Spec.Replicas != 0 {
					t.Fatal("hibernated pool must stay at zero without a pending rollout")
				}
			}
		})
	}
}

// Write status between importing the snapshot and recording the handoff.
type workerStatusWriter struct {
	client.Client
	changeState bool
	written     bool
}

func (s *workerStatusWriter) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	if _, ok := obj.(*ext.Worker); ok && !s.written {
		live := &ext.Worker{}
		if err := s.Get(ctx, client.ObjectKeyFromObject(obj), live); err != nil {
			return err
		}
		live.Status.LastOperation.Progress = 10
		if s.changeState {
			live.Status.State = nil
		}
		if err := s.Status().Update(ctx, live); err != nil {
			return err
		}
		s.written = true
	}
	return s.Client.Patch(ctx, obj, patch, opts...)
}

func TestRestoreRetryConcurrentWorkerUpdate(t *testing.T) {
	for _, tc := range []string{"progress", "snapshot"} {
		t.Run(tc, func(t *testing.T) {
			seed, w, c, _ := restoreFixture(t)
			busy := &workerStatusWriter{Client: seed, changeState: tc == "snapshot"}
			a := worker.Actuator{Seed: busy, Reader: seed, Actuator: rollout{seed: seed}}
			err := a.Restore(t.Context(), logr.Discard(), w, c)
			if !busy.written {
				t.Fatal("did not exercise a status update")
			}
			if busy.changeState {
				if err == nil {
					t.Fatal("resumed an outdated snapshot")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if w.Status.LastOperation.Progress != 10 {
				t.Fatal("lost the concurrent status update")
			}
		})
	}
}
