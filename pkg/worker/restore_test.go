// SPDX-License-Identifier: Apache-2.0

package worker_test

import (
	"bytes"
	"strings"
	"testing"

	workers "github.com/gardener/gardener/extensions/pkg/controller/worker"
	"github.com/gardener/gardener/extensions/pkg/controller/worker/genericactuator"
	garden "github.com/gardener/gardener/pkg/apis/core/v1beta1"
	constants "github.com/gardener/gardener/pkg/apis/core/v1beta1/constants"
	"github.com/gardener/gardener/pkg/extensions"
	"github.com/gardener/gardener/pkg/utils/gardener/shootstate"
	machine "github.com/gardener/machine-controller-manager/pkg/apis/machine/v1alpha1"
	"github.com/go-logr/logr"
	core "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/christianhuening/gardener-extension-provider-ectobase/pkg/worker"
)

func runningSnapshot(t *testing.T, dep workers.MachineDeployment) (*machine.Machine, []byte) {
	t.Helper()
	ref := machine.ClassSpec{Kind: "MachineClass", Name: dep.ClassName}
	vm := machine.Machine{
		ObjectMeta: metav1.ObjectMeta{Name: "live-worker", Namespace: namespace, Labels: map[string]string{workers.LabelKeyMachineDeploymentName: dep.Name}},
		Spec:       machine.MachineSpec{Class: ref, ProviderID: "ectobase://tenant/live-worker/previous-uid"},
	}
	set := machine.MachineSet{
		ObjectMeta: metav1.ObjectMeta{Name: "pool-set", Namespace: namespace},
		Spec:       machine.MachineSetSpec{Replicas: 1, Template: machine.MachineTemplateSpec{Spec: machine.MachineSpec{Class: ref}}},
	}
	state, err := shootstate.MarshalMachineState(&shootstate.MachineState{
		MachineDeployments: map[string]*shootstate.MachineDeploymentState{
			dep.Name: {Replicas: 1, MachineSets: []machine.MachineSet{set}, Machines: []machine.Machine{vm}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	return &vm, state
}

func TestRestoreAfterProfileChange(t *testing.T) {
	ctx := t.Context()
	source, w, c := fixture(t)
	d, err := (worker.Factory{Seed: source}).WorkerDelegate(ctx, w, c)
	if err != nil {
		t.Fatal(err)
	}
	deps, err := d.GenerateMachineDeployments(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := d.DeployMachineClasses(ctx); err != nil {
		t.Fatal(err)
	}
	if err := d.UpdateMachineImagesStatus(ctx); err != nil {
		t.Fatal(err)
	}
	dep := deps[0]
	key := client.ObjectKey{Namespace: namespace, Name: dep.ClassName}
	original := &machine.MachineClass{}
	if err := source.Get(ctx, key, original); err != nil {
		t.Fatal(err)
	}
	snapshot := workerSnapshot(t, source, w)
	raw := snapshot.Spec.Resources[0].Data.Raw
	if bytes.Contains(raw, []byte("sensitive")) || bytes.Contains(raw, []byte("#cloud-config")) || bytes.Contains(raw, []byte("bootstrapPassword")) {
		t.Fatal("worker snapshot contains Secret data")
	}
	vm, state := runningSnapshot(t, dep)
	snapshot.Spec.Gardener = []garden.GardenerResourceData{{Name: constants.DataTypeMachineState, Type: constants.DataTypeMachineState, Data: runtime.RawExtension{Raw: state}}}

	for _, scenario := range []string{"new-image", "new-selector", "missing", "different-uid", "different-shoot", "missing-deployment", "foreign-class"} {
		t.Run(scenario, func(t *testing.T) {
			target, fresh, cluster := fixture(t)
			captured := snapshot.DeepCopy()
			cfg := cluster.CloudProfile.Spec.ProviderConfig
			if scenario == "new-selector" {
				cfg.Raw = bytes.ReplaceAll(cfg.Raw, []byte(`"cell":"a"`), []byte(`"cell":"c"`))
			} else {
				cfg.Raw = bytes.ReplaceAll(cfg.Raw, []byte("linux:1.0"), []byte("linux:next"))
			}
			switch scenario {
			case "foreign-class":
				foreign := original.DeepCopy()
				foreign.ResourceVersion = ""
				foreign.ProviderSpec.Raw = bytes.ReplaceAll(foreign.ProviderSpec.Raw, []byte("shoot-a"), []byte("foreign"))
				if err := target.Create(ctx, foreign); err != nil {
					t.Fatal(err)
				}
			case "missing-deployment":
				if err := target.Get(ctx, client.ObjectKeyFromObject(fresh), fresh); err != nil {
					t.Fatal(err)
				}
				fresh.Spec.Pools[0].Name = "renamed"
				if err := target.Update(ctx, fresh); err != nil {
					t.Fatal(err)
				}
			case "missing":
				captured.Spec.Resources = nil
			case "different-uid":
				if err := target.Get(ctx, client.ObjectKeyFromObject(fresh), fresh); err != nil {
					t.Fatal(err)
				}
				infra := fresh.Spec.InfrastructureProviderStatus
				infra.Raw = bytes.ReplaceAll(infra.Raw, []byte("net-uid"), []byte("new-uid"))
				if err := target.Update(ctx, fresh); err != nil {
					t.Fatal(err)
				}
			case "different-shoot":
				cluster.Shoot.UID = "another"
			}
			if err := extensions.RestoreExtensionObjectState(ctx, target, captured, fresh, "Worker"); err != nil {
				t.Fatal(err)
			}
			fresh.Status.LastOperation = &garden.LastOperation{Type: garden.LastOperationTypeRestore, State: garden.LastOperationStateProcessing}
			err := genericactuator.RestoreWithoutReconcile(ctx, logr.Discard(), nil, target, worker.Factory{Seed: target}, fresh, cluster)
			if !strings.HasPrefix(scenario, "new-") {
				if err == nil {
					t.Error("restore accepted an unsafe or missing class")
				}
				if scenario == "foreign-class" {
					if err := target.Get(ctx, key, &core.Secret{}); !apierrors.IsNotFound(err) {
						t.Error("exposed OS data under a foreign class name")
					}
				}
				for _, list := range []client.ObjectList{&machine.MachineList{}, &machine.MachineSetList{}} {
					if err := target.List(ctx, list); err != nil {
						t.Fatal(err)
					}
					if meta.LenList(list) != 0 {
						t.Fatal("started restoring machines before verifying class definitions")
					}
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			current := &machine.MachineDeployment{}
			if err := target.Get(ctx, client.ObjectKey{Namespace: namespace, Name: dep.Name}, current); err != nil {
				t.Fatal(err)
			}
			if current.Spec.Template.Spec.Class.Name == dep.ClassName {
				t.Error("profile change was ignored")
			}
			restored := &machine.Machine{}
			if err := target.Get(ctx, client.ObjectKeyFromObject(vm), restored); err != nil {
				t.Fatal(err)
			}
			if restored.Spec.ProviderID != vm.Spec.ProviderID || restored.Spec.Class != vm.Spec.Class {
				t.Fatal("restored a different Machine identity")
			}
			old := &machine.MachineClass{}
			if err := target.Get(ctx, key, old); err != nil {
				t.Fatalf("restored Machine has no original class: %v", err)
			}
			if !equality.Semantic.DeepEqual(old.ProviderSpec, original.ProviderSpec) || !equality.Semantic.DeepEqual(old.NodeTemplate, original.NodeTemplate) || old.CredentialsSecretRef == nil || *old.CredentialsSecretRef != fresh.Spec.SecretRef || old.SecretRef == nil || old.SecretRef.Name != dep.ClassName {
				t.Fatal("wrong original class or secret references")
			}
			secret := &core.Secret{}
			if err := target.Get(ctx, key, secret); err != nil || len(secret.Data["userData"]) == 0 {
				t.Fatal("original class missing OS data")
			}
		})
	}
}

func TestMigrationIncludesLiveRolloutClassesOnly(t *testing.T) {
	ctx := t.Context()
	seed, w, c := fixture(t)
	reconcile := func() string {
		t.Helper()
		d, err := (worker.Factory{Seed: seed}).WorkerDelegate(ctx, w, c)
		if err != nil {
			t.Fatal(err)
		}
		deps, err := d.GenerateMachineDeployments(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if err := d.DeployMachineClasses(ctx); err != nil {
			t.Fatal(err)
		}
		if err := d.UpdateMachineImagesStatus(ctx); err != nil {
			t.Fatal(err)
		}
		return deps[0].ClassName
	}
	before := reconcile()
	profile := c.CloudProfile.Spec.ProviderConfig
	profile.Raw = bytes.ReplaceAll(profile.Raw, []byte("linux:1.0"), []byte("linux:next"))
	after := reconcile()
	raw := workerSnapshot(t, seed, w).Spec.Resources[0].Data.Raw
	if before == after || !bytes.Contains(raw, []byte(before)) || !bytes.Contains(raw, []byte(after)) {
		t.Fatal("failed to preserve both active class generations")
	}
	if err := seed.Delete(ctx, &machine.MachineClass{ObjectMeta: metav1.ObjectMeta{Name: before, Namespace: namespace}}); err != nil {
		t.Fatal(err)
	}
	reconcile()
	raw = workerSnapshot(t, seed, w).Spec.Resources[0].Data.Raw
	if bytes.Contains(raw, []byte(before)) || !bytes.Contains(raw, []byte(after)) {
		t.Fatal("finalized class still in snapshot")
	}
}
