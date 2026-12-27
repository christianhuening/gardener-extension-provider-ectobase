// SPDX-License-Identifier: Apache-2.0

package integration_test

import (
	"bytes"
	"testing"

	"github.com/gardener/gardener/extensions/pkg/controller"
	"github.com/gardener/gardener/extensions/pkg/controller/worker/genericactuator"
	garden "github.com/gardener/gardener/pkg/apis/core/v1beta1"
	ext "github.com/gardener/gardener/pkg/apis/extensions/v1alpha1"
	gardenclient "github.com/gardener/gardener/pkg/client/kubernetes"
	"github.com/gardener/gardener/pkg/extensions"
	"github.com/gardener/gardener/pkg/utils/gardener/shootstate"
	machine "github.com/gardener/machine-controller-manager/pkg/apis/machine/v1alpha1"
	"github.com/go-logr/logr"
	apps "k8s.io/api/apps/v1"
	core "k8s.io/api/core/v1"
	rbac "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/christianhuening/gardener-extension-provider-ectobase/pkg/worker"
)

// Use separate namespaces on the disposable API server to stand in for
// two seeds. Only the garden-side ShootState store is in memory.
func testMigration(t *testing.T, seed client.Client, restricted *rest.Config, shoot *garden.Shoot, profile *garden.CloudProfile, w *ext.Worker, dep *machine.MachineDeployment, credentials *core.Secret) {
	t.Helper()
	ctx := t.Context()
	create := func(obj client.Object) {
		t.Helper()
		if err := seed.Create(ctx, obj); err != nil {
			t.Fatalf("creating %T: %v", obj, err)
		}
	}
	// Supply the set and Machine that a live MCM would own on the source.
	set := &machine.MachineSet{ObjectMeta: metav1.ObjectMeta{Name: "source-set", Namespace: shootNS, OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(dep, machine.SchemeGroupVersion.WithKind("MachineDeployment"))}},
		Spec: machine.MachineSetSpec{Replicas: 1, Selector: dep.Spec.Selector, Template: dep.Spec.Template}}
	create(set)
	vm := &machine.Machine{ObjectMeta: metav1.ObjectMeta{Name: "source-machine", Namespace: shootNS, OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(set, machine.SchemeGroupVersion.WithKind("MachineSet"))}}, Spec: dep.Spec.Template.Spec}
	vm.Spec.ProviderID = "ectobase://tenant/source-machine/source-uid"
	create(vm)
	store := fake.NewClientBuilder().WithScheme(gardenclient.GardenScheme).Build()
	if err := shootstate.Deploy(ctx, clock.RealClock{}, store, seed, shoot, shootNS, true); err != nil {
		t.Fatal(err)
	}
	state := &garden.ShootState{}
	if err := store.Get(ctx, client.ObjectKeyFromObject(shoot), state); err != nil {
		t.Fatal(err)
	}
	for _, obj := range []client.Object{vm, set} {
		if err := seed.Delete(ctx, obj); err != nil {
			t.Fatal(err)
		}
	}

	const ns = "target-seed"
	meta := func(name string) metav1.ObjectMeta { return metav1.ObjectMeta{Namespace: ns, Name: name} }
	create(&core.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}})
	fresh := &ext.Worker{ObjectMeta: meta(w.Name), Spec: *w.Spec.DeepCopy()}
	fresh.Spec.SecretRef.Namespace = ns
	create(fresh)
	create(&core.Secret{ObjectMeta: meta(credentials.Name), Data: credentials.Data})
	osRef := w.Spec.Pools[0].UserDataSecretRef
	create(&core.Secret{ObjectMeta: meta(osRef.Name), Data: map[string][]byte{osRef.Key: []byte("target data")}})
	// The target control plane installs the same narrow MCM recovery permissions.
	for _, obj := range []client.Object{&rbac.Role{}, &rbac.RoleBinding{}, &apps.Deployment{}} {
		name := "ectobase-mcm-recovery"
		if _, ok := obj.(*apps.Deployment); ok {
			name = "machine-controller-manager"
		}
		if err := seed.Get(ctx, client.ObjectKey{Namespace: shootNS, Name: name}, obj); err != nil {
			t.Fatal(err)
		}
		obj.SetResourceVersion("")
		obj.SetUID("")
		obj.SetManagedFields(nil)
		obj.SetNamespace(ns)
		create(obj)
	}
	if err := extensions.RestoreExtensionObjectState(ctx, seed, state, fresh, "Worker"); err != nil {
		t.Fatal(err)
	}
	if fresh.Status.State == nil || len(fresh.Status.Resources) != 1 {
		t.Fatal("missing state from the source seed")
	}
	target, err := client.New(restricted, client.Options{Scheme: seed.Scheme()})
	if err != nil {
		t.Fatal(err)
	}
	cluster := &controller.Cluster{Shoot: shoot.DeepCopy(), CloudProfile: profile.DeepCopy()}
	cluster.Shoot.Spec.Hibernation = nil
	cfg := cluster.CloudProfile.Spec.ProviderConfig
	cfg.Raw = bytes.ReplaceAll(cfg.Raw, []byte("gardenlinux:1.0.0"), []byte("gardenlinux:next"))
	if err := genericactuator.RestoreWithoutReconcile(ctx, logr.Discard(), nil, target, worker.Factory{Seed: target}, fresh, cluster); err != nil {
		t.Fatal(err)
	}
	get := func(obj client.Object, name string) {
		t.Helper()
		if err := target.Get(ctx, client.ObjectKey{Namespace: ns, Name: name}, obj); err != nil {
			t.Fatalf("getting %T: %v", obj, err)
		}
	}
	restored := &machine.Machine{}
	get(restored, vm.Name)
	old := &machine.MachineClass{}
	get(old, vm.Spec.Class.Name)
	current := &machine.MachineDeployment{}
	get(current, dep.Name)
	mcm := &apps.Deployment{}
	get(mcm, "machine-controller-manager")
	if restored.Spec.ProviderID != vm.Spec.ProviderID || restored.Spec.Class.Name != old.Name || current.Spec.Template.Spec.Class.Name == old.Name || *mcm.Spec.Replicas != 1 {
		t.Fatal("restore lost machine identity, missed the profile change or left MCM stopped")
	}
	if old.CredentialsSecretRef == nil || *old.CredentialsSecretRef != fresh.Spec.SecretRef || old.SecretRef == nil || old.SecretRef.Namespace != ns {
		t.Fatal("class points at source seed credentials")
	}
	osData := &core.Secret{}
	get(osData, old.SecretRef.Name)
	if string(osData.Data["userData"]) != "target data" {
		t.Fatal("class did not bind target OS data")
	}
}
