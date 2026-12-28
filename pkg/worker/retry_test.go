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
	"github.com/gardener/gardener/pkg/extensions"
	"github.com/gardener/gardener/pkg/utils/gardener/shootstate"
	machine "github.com/gardener/machine-controller-manager/pkg/apis/machine/v1alpha1"
	"github.com/go-logr/logr"
	apps "k8s.io/api/apps/v1"
	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/christianhuening/gardener-extension-provider-ectobase/pkg/worker"
)

// Run Gardener's snapshot import. Stop at normal reconciliation so we can
// model a controller restart after MCM has removed the old Machine.
type rollout struct {
	workers.Actuator
	seed     client.Client
	result   error
	received **garden.CloudProfile
}

func (r rollout) Restore(ctx context.Context, log logr.Logger, w *ext.Worker, c *controller.Cluster) error {
	if err := genericactuator.RestoreWithoutReconcile(ctx, log, nil, r.seed, worker.Factory{Seed: r.seed}, w, c); err != nil {
		return err
	}
	return r.Reconcile(ctx, log, w, c)
}

func (r rollout) Reconcile(_ context.Context, _ logr.Logger, _ *ext.Worker, c *controller.Cluster) error {
	if r.received != nil {
		*r.received = c.CloudProfile
	}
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
	syncProfile(t, seed, c)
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
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	changeProfile(t, seed, c)
	stale := w.DeepCopy()
	a := worker.Actuator{Seed: seed, Reader: duringAdoption(seed, func() error { return context.Canceled }), Actuator: rollout{seed: seed}}
	if err := a.Restore(ctx, logr.Discard(), w, c); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected interruption during adoption: %v", err)
	}
	key := client.ObjectKey{Namespace: namespace, Name: vm.Labels[workers.LabelKeyMachineDeploymentName]}
	dep := &machine.MachineDeployment{}
	if err := seed.Get(ctx, key, dep); err != nil {
		t.Fatal(err)
	}
	if !dep.Spec.Paused || dep.Spec.Template.Spec.Class.Name == vm.Spec.Class.Name {
		t.Fatal("expected changed deployment to wait for adoption")
	}
	markRunning(t, seed, vm)

	// MCM updates status between the final read and the unpause patch.
	a.Reader = seed
	updated := false
	a.Seed = interceptor.NewClient(seed.(client.WithWatch), interceptor.Funcs{
		Patch: func(ctx context.Context, cl client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			if _, ok := obj.(*machine.MachineDeployment); ok && !updated {
				dep.Status.Replicas = 1
				if err := cl.Update(ctx, dep); err != nil {
					return err
				}
				updated = true
			}
			return cl.Patch(ctx, obj, patch, opts...)
		},
	})
	if err := a.Restore(ctx, logr.Discard(), stale, c); err != nil {
		t.Fatal(err)
	}
	if err := seed.Get(ctx, key, dep); err != nil {
		t.Fatal(err)
	}
	if !updated || dep.Spec.Paused || dep.Status.Replicas != 1 {
		t.Fatal("expected rollout to resume and keep the concurrent status update")
	}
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
	for _, tc := range []string{"different-worker", "missing-profile", "operator-pause", "hibernated"} {
		t.Run(tc, func(t *testing.T) {
			seed, w, c, vm := restoreFixture(t)
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			a := worker.Actuator{Seed: seed, Reader: seed, Actuator: rollout{seed: seed}}
			changeProfile(t, seed, c)
			name := vm.Labels[workers.LabelKeyMachineDeploymentName]
			key := client.ObjectKey{Namespace: namespace, Name: name}
			switch tc {
			case "missing-profile":
				c.CloudProfile = nil
			case "different-worker":
				w.UID = "old-worker"
			case "operator-pause":
				existing := liveDeployment(name, vm.Spec.Class.Name)
				existing.Spec.Paused = true
				if err := seed.Create(ctx, existing); err != nil {
					t.Fatal(err)
				}
			case "hibernated":
				c.Shoot.Spec.Hibernation = &garden.Hibernation{Enabled: new(true)}
				c.Shoot.Status.IsHibernated = true
				syncProfile(t, seed, c)
				mcm := stoppedMCM()
				if err := seed.Create(ctx, mcm); err != nil {
					t.Fatal(err)
				}
			}
			err := a.Restore(ctx, logr.Discard(), w, c)
			if tc == "different-worker" || tc == "missing-profile" {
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

func syncProfile(t *testing.T, seed client.Client, c *controller.Cluster) {
	t.Helper()
	if err := extensions.SyncClusterResourceToSeed(t.Context(), seed, namespace, c.Shoot, c.CloudProfile, nil); err != nil {
		t.Fatal(err)
	}
	live, err := controller.GetCluster(t.Context(), seed, namespace)
	if err != nil {
		t.Fatal(err)
	}
	*c = *live
}

func changeProfile(t *testing.T, seed client.Client, c *controller.Cluster) {
	raw := c.CloudProfile.Spec.ProviderConfig.Raw
	c.CloudProfile.Spec.ProviderConfig.Raw = bytes.ReplaceAll(raw, []byte("linux:1.0"), []byte("linux:next"))
	syncProfile(t, seed, c)
}

// A name collision is not proof of a previous import. Recover on the same
// Worker after the operator removes the conflicting seed resource.
func TestRestoreRetryCollision(t *testing.T) {
	for _, tc := range []string{"provider-id", "changed-profile", "class", "deployment", "set-class", "set-selector"} {
		t.Run(tc, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			seed, w, c, vm := restoreFixture(t)
			a := worker.Actuator{Seed: seed, Reader: seed, Actuator: rollout{seed: seed}}
			before := c.CloudProfile.DeepCopy()
			other := vm.DeepCopy()
			var foreign client.Object = other
			switch tc {
			case "provider-id", "changed-profile":
				if tc == "changed-profile" {
					changeProfile(t, seed, c)
				}
				other.Spec.ProviderID = "ectobase://tenant/live-worker/different"
			case "class":
				other.Spec.Class.Name = "other"
			case "deployment":
				other.Labels[workers.LabelKeyMachineDeploymentName] = "other"
			case "set-class", "set-selector":
				set := &machine.MachineSet{ObjectMeta: metav1.ObjectMeta{Name: "pool-set", Namespace: namespace}}
				set.Spec.Template.Spec.Class = vm.Spec.Class
				if tc == "set-class" {
					set.Spec.Template.Spec.Class.Name = "other"
				} else {
					set.Spec.Selector = &metav1.LabelSelector{MatchLabels: map[string]string{"pool": "other"}}
				}
				foreign = set
			}
			mcm := stoppedMCM()
			for _, obj := range []client.Object{foreign, mcm} {
				if err := seed.Create(ctx, obj); err != nil {
					t.Fatal(err)
				}
			}
			if err := a.Restore(ctx, logr.Discard(), w, c); err == nil || errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("expected immediate collision error, got %v", err)
			}
			if err := seed.Get(ctx, client.ObjectKeyFromObject(mcm), mcm); err != nil || mcm.Spec.Replicas == nil || *mcm.Spec.Replicas != 0 {
				t.Errorf("collision must stop import before MCM starts: %v", err)
			}
			if err := seed.Delete(ctx, foreign); err != nil {
				t.Fatal(err)
			}
			c.CloudProfile = before
			syncProfile(t, seed, c)
			if err := a.Restore(ctx, logr.Discard(), w, c); err != nil {
				t.Fatal(err)
			}
			live := &machine.Machine{}
			if err := seed.Get(ctx, client.ObjectKeyFromObject(vm), live); err != nil || live.Spec.ProviderID != vm.Spec.ProviderID {
				t.Fatalf("retry failed to restore the original worker: %v", err)
			}
			set := &machine.MachineSet{}
			if err := seed.Get(ctx, client.ObjectKey{Namespace: namespace, Name: "pool-set"}, set); err != nil || set.Spec.Template.Spec.Class != vm.Spec.Class {
				t.Fatalf("retry failed to restore the original set: %v", err)
			}
		})
	}
}

// Stop at the first adoption poll, or simulate a concurrent change just
// before MCM reports the original Machine as Running.
func duringAdoption(seed client.Client, onPoll func() error) client.Reader {
	return interceptor.NewClient(seed.(client.WithWatch), interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if _, ok := list.(*machine.MachineList); ok {
				if err := onPoll(); err != nil {
					return err
				}
			}
			return c.List(ctx, list, opts...)
		},
	})
}

func markRunning(t *testing.T, seed client.Client, vm *machine.Machine) {
	t.Helper()
	live := &machine.Machine{}
	if err := seed.Get(t.Context(), client.ObjectKeyFromObject(vm), live); err != nil {
		t.Fatal(err)
	}
	live.Status.CurrentStatus.Phase = machine.MachineRunning
	if err := seed.Update(t.Context(), live); err != nil {
		t.Fatal(err)
	}
}

func TestRestoreRetryChangedProfile(t *testing.T) {
	for _, tc := range []string{"before-checkpoint", "after-checkpoint", "superseded-snapshot"} {
		t.Run(tc, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			seed, w, c, vm := restoreFixture(t)
			interrupted := errors.New("stopped before rollout")
			a := worker.Actuator{Seed: seed, Reader: seed, Actuator: rollout{seed: seed, result: interrupted}}
			switch tc {
			case "before-checkpoint":
				a.Seed = interceptor.NewClient(seed.(client.WithWatch), interceptor.Funcs{
					SubResourcePatch: func(ctx context.Context, cl client.Client, name string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
						if name == "scale" {
							return interrupted
						}
						return cl.SubResource(name).Patch(ctx, obj, patch, opts...)
					},
				})
			case "superseded-snapshot":
				changeProfile(t, seed, c)
				a.Reader = duringAdoption(seed, func() error { return interrupted })
			}
			if err := a.Restore(ctx, logr.Discard(), w, c); !errors.Is(err, interrupted) {
				t.Fatalf("first import did not stop as expected: %v", err)
			}
			if tc == "superseded-snapshot" {
				state, err := shootstate.UnmarshalMachineState(w.Status.State.Raw)
				if err != nil {
					t.Fatal(err)
				}
				for _, saved := range state.MachineDeployments {
					saved.MachineSets[0].Annotations = map[string]string{"revision": "next"}
				}
				w.Status.State.Raw, err = shootstate.MarshalMachineState(state)
				if err != nil {
					t.Fatal(err)
				}
				if err := seed.Status().Update(ctx, w); err != nil {
					t.Fatal(err)
				}
			} else {
				changeProfile(t, seed, c)
			}
			a = worker.Actuator{Seed: seed, Reader: duringAdoption(seed, func() error { return context.Canceled }), Actuator: rollout{seed: seed}}
			if err := a.Restore(ctx, logr.Discard(), w, c); !errors.Is(err, context.Canceled) {
				t.Fatalf("reached rollout before adopting restored machine: %v", err)
			}
			key := client.ObjectKey{Name: vm.Labels[workers.LabelKeyMachineDeploymentName], Namespace: namespace}
			dep := &machine.MachineDeployment{}
			if err := seed.Get(ctx, key, dep); err != nil {
				t.Fatal(err)
			}
			if !dep.Spec.Paused && dep.Spec.Template.Spec.Class.Name != vm.Spec.Class.Name {
				t.Fatal("existing deployment received a new class without a pause")
			}
			markRunning(t, seed, vm)
			a.Reader = seed
			if err := a.Restore(ctx, logr.Discard(), w, c); err != nil {
				t.Fatal(err)
			}
			if err := seed.Get(ctx, key, dep); err != nil || dep.Spec.Paused {
				t.Fatalf("left a provider-owned pause after adoption: %v", err)
			}
		})
	}
}

func TestRestoreRetryStaleOperation(t *testing.T) {
	for _, tc := range []string{"before-import", "operation", "snapshot", "generation", "deletion", "before-handoff", "different-profile-owner"} {
		t.Run(tc, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			seed, w, c, vm := restoreFixture(t)
			a := worker.Actuator{Seed: seed, Reader: seed, Actuator: rollout{seed: seed}}
			original := c.CloudProfile.DeepCopy()
			change := func() error {
				current := &ext.Worker{}
				if err := seed.Get(ctx, client.ObjectKeyFromObject(w), current); err != nil {
					return err
				}
				switch tc {
				case "different-profile-owner":
					original.UID = "replaced"
					return extensions.SyncClusterResourceToSeed(ctx, seed, namespace, c.Shoot, original, nil)
				case "generation":
					current.Generation++
				case "deletion":
					current.Finalizers = []string{"example.org/hold"}
					if err := seed.Update(ctx, current); err != nil {
						return err
					}
					return seed.Delete(ctx, current)
				case "snapshot":
					current.Status.State = nil
					return seed.Status().Update(ctx, current)
				default:
					current.Annotations[constants.GardenerOperation] = constants.GardenerOperationMigrate
				}
				return seed.Update(ctx, current)
			}
			if tc == "before-import" {
				if err := change(); err != nil {
					t.Fatal(err)
				}
			} else {
				if tc == "before-handoff" {
					if err := a.Restore(ctx, logr.Discard(), w, c); err != nil {
						t.Fatal(err)
					}
				}
				changeProfile(t, seed, c)
				a.Reader = duringAdoption(seed, func() error { markRunning(t, seed, vm); return change() })
			}
			err := a.Restore(ctx, logr.Discard(), w, c)
			if err == nil || errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("expected a stale restore to stop before reconciliation: %v", err)
			}
			key := client.ObjectKey{Name: vm.Labels[workers.LabelKeyMachineDeploymentName], Namespace: namespace}
			dep := &machine.MachineDeployment{}
			err = seed.Get(ctx, key, dep)
			if tc == "before-import" {
				if !apierrors.IsNotFound(err) {
					t.Fatalf("imported a deployment for an obsolete operation: %v", err)
				}
			} else if tc != "before-handoff" && (err != nil || !dep.Spec.Paused) {
				t.Fatalf("stale restore released the deployment pause: %v", err)
			}
		})
	}
}

// The same source snapshot may be retried under a new CloudProfile.
// The first unpaused template is observable by MCM even
// when normal reconciliation fails immediately afterwards.
func TestRestoreRetryPausedProfile(t *testing.T) {
	for _, tc := range []string{"rollback", "third-image", "invalid-profile", "foreign-class", "foreign-secret"} {
		t.Run(tc, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			seed, w, c, vm := restoreFixture(t)
			original := c.CloudProfile.DeepCopy()
			changeProfile(t, seed, c)
			a := worker.Actuator{Seed: seed, Reader: duringAdoption(seed, func() error { return context.Canceled }), Actuator: rollout{seed: seed}}
			if err := a.Restore(ctx, logr.Discard(), w, c); !errors.Is(err, context.Canceled) {
				t.Fatalf("expected interruption: %v", err)
			}
			markRunning(t, seed, vm)
			key := client.ObjectKey{Namespace: namespace, Name: vm.Labels[workers.LabelKeyMachineDeploymentName]}
			paused := &machine.MachineDeployment{}
			if err := seed.Get(ctx, key, paused); err != nil || !paused.Spec.Paused || paused.Spec.Template.Spec.Class.Name == vm.Spec.Class.Name {
				t.Fatalf("no paused image change: %v", err)
			}
			c.CloudProfile = original
			desired := vm.Spec.Class.Name
			if tc == "invalid-profile" {
				c.CloudProfile.Spec.ProviderConfig = nil
			} else if tc != "rollback" {
				cfg := c.CloudProfile.Spec.ProviderConfig
				cfg.Raw = bytes.ReplaceAll(cfg.Raw, []byte("linux:1.0"), []byte("linux:third"))
				d, err := (worker.Factory{Seed: seed}).WorkerDelegate(ctx, w, c)
				if err != nil {
					t.Fatal(err)
				}
				deps, err := d.GenerateMachineDeployments(ctx)
				if err != nil {
					t.Fatal(err)
				}
				desired = deps.FindByName(key.Name).ClassName
				meta := metav1.ObjectMeta{Name: desired, Namespace: namespace}
				if tc == "foreign-class" {
					if err := seed.Create(ctx, &machine.MachineClass{ObjectMeta: meta, Provider: "other"}); err != nil {
						t.Fatal(err)
					}
				}
				if tc == "foreign-secret" {
					if err := seed.Create(ctx, &core.Secret{ObjectMeta: meta}); err != nil {
						t.Fatal(err)
					}
				}
			}
			syncProfile(t, seed, c)
			interrupted := errors.New("normal reconciliation failed")
			released := false
			watched := interceptor.NewClient(seed.(client.WithWatch), interceptor.Funcs{
				Patch: func(ctx context.Context, cl client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
					if dep, ok := obj.(*machine.MachineDeployment); ok && !dep.Spec.Paused {
						released = true
						if dep.Spec.Template.Spec.Class.Name != desired {
							t.Errorf("unpaused superseded template %s", dep.Spec.Template.Spec.Class.Name)
						}
						for _, resource := range []client.Object{&machine.MachineClass{}, &core.Secret{}} {
							if err := seed.Get(ctx, client.ObjectKey{Namespace: namespace, Name: desired}, resource); err != nil {
								t.Errorf("target class and OS data must exist before rollout: %v", err)
							}
						}
					}
					return cl.Patch(ctx, obj, patch, opts...)
				},
			})
			a = worker.Actuator{Seed: watched, Reader: seed, Actuator: rollout{seed: seed, result: interrupted}}
			err := a.Restore(ctx, logr.Discard(), w, c)
			live := &machine.MachineDeployment{}
			if e := seed.Get(ctx, key, live); e != nil {
				t.Fatal(e)
			}
			if tc != "rollback" && tc != "third-image" {
				if released || err == nil || errors.Is(err, interrupted) || !live.Spec.Paused {
					t.Fatalf("unpaused an invalid target: %v", err)
				}
				return
			}
			if !released || !errors.Is(err, interrupted) || live.Spec.Paused || live.Spec.Template.Spec.Class.Name != desired {
				t.Fatalf("released obsolete class %s, expected %s at handoff: %v", live.Spec.Template.Spec.Class.Name, desired, err)
			}
		})
	}
}

// A changed image can be processed in this restore without failing the
// Worker. A second change while staging must leave the deployment paused.
func TestRestoreRetryLiveProfile(t *testing.T) {
	for _, tc := range []string{"during-adoption", "during-staging"} {
		t.Run(tc, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			seed, w, c, vm := restoreFixture(t)
			changeProfile(t, seed, c)
			fresh := *c
			fresh.CloudProfile = c.CloudProfile.DeepCopy()
			cfg := fresh.CloudProfile.Spec.ProviderConfig
			cfg.Raw = bytes.ReplaceAll(cfg.Raw, []byte("linux:next"), []byte("linux:current"))
			d, err := (worker.Factory{Seed: seed}).WorkerDelegate(ctx, w, &fresh)
			if err != nil {
				t.Fatal(err)
			}
			deployments, err := d.GenerateMachineDeployments(ctx)
			if err != nil {
				t.Fatal(err)
			}
			key := client.ObjectKey{Namespace: namespace, Name: vm.Labels[workers.LabelKeyMachineDeploymentName]}
			target := deployments.FindByName(key.Name).ClassName
			reader := duringAdoption(seed, func() error {
				markRunning(t, seed, vm)
				return extensions.SyncClusterResourceToSeed(ctx, seed, namespace, c.Shoot, fresh.CloudProfile, nil)
			})
			var received *garden.CloudProfile
			changed := false
			writer := interceptor.NewClient(seed.(client.WithWatch), interceptor.Funcs{
				Create: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
					if err := cl.Create(ctx, obj, opts...); err != nil {
						return err
					}
					if class, ok := obj.(*machine.MachineClass); ok && class.Name == target && tc == "during-staging" {
						changed = true
						return extensions.SyncClusterResourceToSeed(ctx, seed, namespace, c.Shoot, c.CloudProfile, nil)
					}
					return nil
				},
			})
			a := worker.Actuator{Seed: writer, Reader: reader, Actuator: rollout{seed: seed, received: &received}}
			err = a.Restore(ctx, logr.Discard(), w, c)
			live := &machine.MachineDeployment{}
			if e := seed.Get(ctx, key, live); e != nil {
				t.Fatal(e)
			}
			if tc == "during-staging" {
				if !changed || err == nil || !live.Spec.Paused || received != nil {
					t.Fatalf("expected a stale staged profile to block rollout: %v", err)
				}
				return
			}
			if err != nil || live.Spec.Paused || live.Spec.Template.Spec.Class.Name != target || received == nil || !bytes.Equal(received.Spec.ProviderConfig.Raw, cfg.Raw) {
				t.Fatalf("expected adoption and handoff with the current profile: %v", err)
			}
		})
	}
}
