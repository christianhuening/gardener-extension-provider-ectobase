// SPDX-License-Identifier: Apache-2.0

package worker_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	garden "github.com/gardener/gardener/pkg/apis/core/v1beta1"
	machine "github.com/gardener/machine-controller-manager/pkg/apis/machine/v1alpha1"
	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/christianhuening/gardener-extension-provider-ectobase/pkg/worker"
)

// Gardener snapshots the visible classes between PreReconcileHook and
// DeployMachineClasses. MCM may prune the previous set before the next poll.
func TestRolloutClassVisibleBeforeGardenerSnapshot(t *testing.T) {
	ctx := t.Context()
	seed, w, c := fixture(t)
	factory := worker.Factory{Seed: seed}
	original, err := factory.WorkerDelegate(ctx, w, c)
	if err != nil {
		t.Fatal(err)
	}
	if err := original.PreReconcileHook(ctx); err != nil {
		t.Fatal(err)
	}
	before, err := original.GenerateMachineDeployments(ctx)
	if err != nil {
		t.Fatal(err)
	}
	current := before[0]
	key := func(name string) client.ObjectKey { return client.ObjectKey{Namespace: namespace, Name: name} }
	if err := seed.Get(ctx, key(current.ClassName), &machine.MachineClass{}); !apierrors.IsNotFound(err) {
		t.Fatal("initial class should be created during normal deployment")
	}
	if err := original.DeployMachineClasses(ctx); err != nil {
		t.Fatal(err)
	}
	dep := &machine.MachineDeployment{ObjectMeta: metav1.ObjectMeta{Name: current.Name, Namespace: namespace}}
	dep.Spec.Replicas = 1
	dep.Spec.Template.Spec.Class.Name = current.ClassName
	if err := seed.Create(ctx, dep); err != nil {
		t.Fatal(err)
	}

	raw := c.CloudProfile.Spec.ProviderConfig.Raw
	c.CloudProfile.Spec.ProviderConfig.Raw = []byte(strings.Replace(string(raw), "linux:1.0", "linux:updated", 1))
	revised, err := factory.WorkerDelegate(ctx, w, c)
	if err != nil {
		t.Fatal(err)
	}
	if err := revised.PreReconcileHook(ctx); err != nil {
		t.Fatal(err)
	}
	after, err := revised.GenerateMachineDeployments(ctx)
	if err != nil {
		t.Fatal(err)
	}
	next := after[0]
	if next.ClassName == current.ClassName || next.Name != current.Name {
		t.Fatal("image change must roll the existing deployment")
	}
	for _, name := range []string{current.ClassName, next.ClassName} {
		class := &machine.MachineClass{}
		if err := seed.Get(ctx, key(name), class); err != nil {
			t.Fatalf("expected class %s before the snapshot: %v", name, err)
		}
		if class.SecretRef == nil || class.SecretRef.Name != name {
			t.Fatal("missing class Secret reference")
		}
		if err := seed.Get(ctx, key(class.SecretRef.Name), &core.Secret{}); err != nil {
			t.Fatal(err)
		}
	}
	if err := seed.Get(ctx, key(dep.Name), dep); err != nil || dep.Spec.Template.Spec.Class.Name != current.ClassName || dep.Spec.Replicas != 1 {
		t.Fatal("only Gardener should drive the MachineDeployment")
	}
	if err := seed.Get(ctx, key(after[1].ClassName), &machine.MachineClass{}); !apierrors.IsNotFound(err) {
		t.Fatal("a new zone should wait for the normal class deployment phase")
	}
	if err := revised.DeployMachineClasses(ctx); err != nil {
		t.Fatal(err)
	}
}

// A write to the API can succeed before the manager cache sees the object.
type delayedCache struct {
	client.Client
	name   string
	reads  map[string]int
	onMiss func()
}

func (c *delayedCache) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if err := c.Client.Get(ctx, key, obj, opts...); err != nil {
		return err
	}
	if key.Name != c.name {
		return nil
	}
	var resource schema.GroupResource
	switch obj.(type) {
	case *machine.MachineClass:
		resource = machine.SchemeGroupVersion.WithResource("machineclasses").GroupResource()
	case *core.Secret:
		resource = core.SchemeGroupVersion.WithResource("secrets").GroupResource()
	default:
		return nil
	}
	c.reads[resource.Resource]++
	if c.reads[resource.Resource] == 1 {
		if c.onMiss != nil {
			c.onMiss()
		}
		return apierrors.NewNotFound(resource, c.name)
	}
	return nil
}

func TestRolloutWaitsForManagerCache(t *testing.T) {
	for _, cancelOnRead := range []bool{false, true} {
		name := "catch up"
		if cancelOnRead {
			name = "cancelled"
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			seed, w, c := fixture(t)
			cache := &delayedCache{Client: seed, reads: map[string]int{}}
			d, err := (worker.Factory{Seed: cache, Reader: seed}).WorkerDelegate(ctx, w, c)
			if err != nil {
				t.Fatal(err)
			}
			wanted, err := d.GenerateMachineDeployments(ctx)
			if err != nil {
				t.Fatal(err)
			}
			cache.name = wanted[0].ClassName
			if cancelOnRead {
				cache.onMiss = cancel
			}
			dep := &machine.MachineDeployment{ObjectMeta: metav1.ObjectMeta{Name: wanted[0].Name, Namespace: namespace}}
			dep.Spec.Template.Spec.Class.Name = "old"
			if err := seed.Create(ctx, dep); err != nil {
				t.Fatal(err)
			}
			err = d.PreReconcileHook(ctx)
			if cancelOnRead {
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("expected cache wait to honor cancellation, got %v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if cache.reads["machineclasses"] < 2 || cache.reads["secrets"] < 2 {
				t.Fatal("hook returned before the manager could see the new class and OS data")
			}
			if err := d.DeployMachineClasses(ctx); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestRolloutPreflight(t *testing.T) {
	ctx := t.Context()
	const (
		hibernating   = "hibernating"
		foreignClass  = "class collision"
		foreignSecret = "secret collision"
		retired       = "unrelated deployment"
		missing       = "existing deployment missing its class"
	)
	for _, scenario := range []string{hibernating, foreignClass, foreignSecret, retired, missing} {
		t.Run(scenario, func(t *testing.T) {
			seed, w, c := fixture(t)
			d, err := (worker.Factory{Seed: seed}).WorkerDelegate(ctx, w, c)
			if err != nil {
				t.Fatal(err)
			}
			wanted, err := d.GenerateMachineDeployments(ctx)
			if err != nil {
				t.Fatal(err)
			}
			current, other := wanted[0], wanted[1]
			dep := &machine.MachineDeployment{ObjectMeta: metav1.ObjectMeta{Name: current.Name, Namespace: namespace}}
			dep.Spec.Template.Spec.Class.Name = "old"
			create := func(obj client.Object) {
				t.Helper()
				if err := seed.Create(ctx, obj); err != nil {
					t.Fatal(err)
				}
			}
			key := client.ObjectKey{Namespace: namespace, Name: current.ClassName}
			switch scenario {
			case hibernating:
				c.Shoot.Spec.Hibernation = &garden.Hibernation{Enabled: new(true)}
			case foreignClass:
				// Check every planned class before publishing even one new OS Secret.
				create(&machine.MachineClass{ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: other.ClassName}, Provider: "other"})
			case foreignSecret:
				create(&core.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: key.Name}, Data: map[string][]byte{"marker": []byte("foreign")}})
			case retired:
				dep.Name = "retired"
			case missing:
				dep.Spec.Template.Spec.Class.Name = current.ClassName
			}
			create(dep)
			err = d.PreReconcileHook(ctx)
			expectError := scenario == foreignClass || scenario == foreignSecret
			if (err != nil) != expectError {
				t.Fatalf("expected failure=%t, got %v", expectError, err)
			}
			secret := &core.Secret{}
			secretErr := seed.Get(ctx, key, secret)
			classErr := seed.Get(ctx, key, &machine.MachineClass{})
			if scenario == missing {
				if secretErr != nil || classErr != nil {
					t.Fatalf("expected missing rollout class to be restored: %v %v", secretErr, classErr)
				}
				return
			}
			if !apierrors.IsNotFound(classErr) {
				t.Fatal("unexpected class before the normal deploy phase")
			}
			if scenario == foreignSecret {
				if secretErr != nil || string(secret.Data["marker"]) != "foreign" || len(secret.Data) != 1 {
					t.Fatal("modified a foreign Secret")
				}
			} else if !apierrors.IsNotFound(secretErr) {
				t.Fatal("unexpected OS data before the normal deploy phase")
			}
		})
	}
}
