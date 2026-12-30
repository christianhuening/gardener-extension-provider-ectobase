// SPDX-License-Identifier: Apache-2.0

package cloud_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	evpn "github.com/ectobase/ectobase-provider-evpn/api/v1alpha1"
	compute "github.com/ectobase/ectobase/api/compute/v1alpha1"
	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/kubernetes/fake"
	"sigs.k8s.io/controller-runtime/pkg/client"
	seedfake "sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/ectobase/gardener-extension-provider-ectobase/pkg/apis"
	"github.com/ectobase/gardener-extension-provider-ectobase/pkg/cloud"
	"github.com/ectobase/machine-controller-manager-provider-ectobase/pkg/provider"
)

func tenant(t *testing.T) (client.Client, *compute.Machine, *evpn.NetworkLease) {
	t.Helper()
	scheme := runtime.NewScheme()
	for _, register := range []func(*runtime.Scheme) error{compute.AddToScheme, evpn.AddToScheme} {
		if err := register(scheme); err != nil {
			t.Fatal(err)
		}
	}
	vm := &compute.Machine{ObjectMeta: metav1.ObjectMeta{Name: "worker-1", Namespace: "tenant", UID: "central-uid", Labels: map[string]string{
		provider.UIDLabel: "seed-uid", provider.MachineLabel: "worker-1", provider.ClusterLabel: "shoot-a", provider.RegionLabel: "lab", provider.ZoneLabel: "lab-b"}},
		Spec: compute.MachineSpec{MachineClassRef: compute.LocalObjectReference{Name: "small"}, Interfaces: []compute.MachineInterface{{Name: "net0", Attachment: compute.NetworkAttachmentSource{ClassName: "evpn", Ref: &compute.TypedObjectReference{APIGroup: "evpn.ectobase.dev", Kind: "Network", Name: "blue"}}}}}}
	lease := &evpn.NetworkLease{ObjectMeta: metav1.ObjectMeta{Name: "central-uid.net0.blue", Namespace: "tenant", OwnerReferences: []metav1.OwnerReference{{APIVersion: "evpn.ectobase.dev/v1alpha1", Kind: "Network", Name: "blue", UID: "net-uid"}}}, Spec: evpn.NetworkLeaseSpec{IP: "10.40.0.7", Machine: "worker-1", MachineID: "central-uid", Network: "blue", Interface: "net0"}}
	return seedfake.NewClientBuilder().WithScheme(scheme).WithObjects(vm, lease).Build(), vm, lease
}

var network = apis.InfrastructureStatus{Namespace: "tenant", Network: "blue", NetworkUID: "net-uid", NetworkClass: "evpn"}

func TestCloudNodeControllerInitializesWorker(t *testing.T) {
	central, vm, _ := tenant(t)
	node := &core.Node{ObjectMeta: metav1.ObjectMeta{Name: vm.Name}, Spec: core.NodeSpec{Taints: []core.Taint{
		{Key: "node.cloudprovider.kubernetes.io/uninitialized", Value: "true", Effect: core.TaintEffectNoSchedule}, {Key: "dedicated", Effect: core.TaintEffectNoSchedule}}}}
	shoot := fake.NewSimpleClientset(node)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- cloud.New(central, "shoot-a", network).Run(ctx, shoot) }()
	var updated *core.Node
	err := wait.PollUntilContextTimeout(ctx, 10*time.Millisecond, 5*time.Second, true, func(ctx context.Context) (bool, error) {
		var err error
		updated, err = shoot.CoreV1().Nodes().Get(ctx, node.Name, metav1.GetOptions{})
		return err == nil && len(updated.Status.Addresses) == 2, err
	})
	cancel()
	if runErr := <-done; runErr != nil {
		t.Fatal(runErr)
	}
	if err != nil {
		t.Fatal(err)
	}
	if updated.Spec.ProviderID != "ectobase://tenant/worker-1/seed-uid" || updated.Labels[core.LabelTopologyZone] != "lab-b" || updated.Labels[core.LabelTopologyRegion] != "lab" || updated.Labels[core.LabelInstanceTypeStable] != "small" {
		t.Fatalf("missing node identity: %v %v", updated.Spec.ProviderID, updated.Labels)
	}
	if got := updated.Labels["gardener.ectobase.dev/central-machine-uid"]; got != "central-uid" {
		t.Errorf("Node identifies Central Machine %q, want central-uid", got)
	}
	if len(updated.Spec.Taints) != 1 || updated.Spec.Taints[0].Key != "dedicated" {
		t.Errorf("unexpected taints: %v", updated.Spec.Taints)
	}
	for _, a := range updated.Status.Addresses {
		if !(a.Type == core.NodeInternalIP && a.Address == "10.40.0.7" || a.Type == core.NodeHostName && a.Address == node.Name) {
			t.Errorf("invalid address %v", a)
		}
	}
}

func TestNoMetadataForUnverifiedMachineOrLease(t *testing.T) {
	for _, key := range []string{"unknown-id", "foreign-shoot", "wrong-machine", "wrong-net", "missing-topology", "no-lease", "stale-lease", "wrong-subject", "bad-ip", "replaced-network"} {
		t.Run(key, func(t *testing.T) {
			central, vm, lease := tenant(t)
			ctx := t.Context()
			n := &core.Node{ObjectMeta: metav1.ObjectMeta{Name: vm.Name}}
			switch key {
			case "unknown-id":
				n.Spec.ProviderID = "ectobase://tenant/worker-1/former-owner"
			case "foreign-shoot":
				vm.Labels[provider.ClusterLabel] = "other"
			case "wrong-machine":
				vm.Labels[provider.MachineLabel] = "other"
			case "wrong-net":
				vm.Spec.Interfaces[0].Attachment.Ref.Name = "other"
			case "missing-topology":
				delete(vm.Labels, provider.RegionLabel)
			case "stale-lease":
				lease.Spec.MachineID = "old-uid"
			case "wrong-subject":
				lease.Spec.Machine = "other"
			case "bad-ip":
				lease.Spec.IP = "not-an-ip"
			case "replaced-network":
				lease.OwnerReferences[0].UID = "other-uid"
			}
			if err := central.Update(ctx, vm); err != nil {
				t.Fatal(err)
			}
			if err := central.Update(ctx, lease); err != nil {
				t.Fatal(err)
			}
			if key == "no-lease" {
				if err := central.Delete(ctx, lease); err != nil {
					t.Fatal(err)
				}
			}
			metadata, err := cloud.New(central, "shoot-a", network).InstanceMetadata(ctx, n)
			if err == nil || metadata != nil {
				t.Fatal("unverified node was initialized")
			}
		})
	}
}
func TestInstanceLifecycleDistinguishesAbsenceFromForeign(t *testing.T) {
	central, vm, _ := tenant(t)
	c := cloud.New(central, "shoot-a", network)
	ctx := t.Context()
	n := &core.Node{ObjectMeta: metav1.ObjectMeta{Name: vm.Name}}
	vm.Status.State = compute.MachineStateStopped
	if err := central.Update(ctx, vm); err != nil {
		t.Fatal(err)
	}
	if down, err := c.InstanceShutdown(ctx, n); err != nil || !down {
		t.Fatalf("expected shutdown: %v", err)
	}
	n.Spec.ProviderID = "ectobase://tenant/worker-1/old"
	if _, err := c.InstanceExists(ctx, n); err == nil {
		t.Errorf("identity conflict should fail")
	}
	if err := central.Delete(ctx, vm); err != nil {
		t.Fatal(err)
	}
	if exists, err := c.InstanceExists(ctx, n); err != nil || exists {
		t.Fatal("expected confirmed absence")
	}
}

type failingReader struct {
	client.Reader
	resource string
	err      error
}

func (r failingReader) Get(ctx context.Context, key client.ObjectKey, object client.Object, opts ...client.GetOption) error {
	_, lease := object.(*evpn.NetworkLease)
	if lease == (r.resource == "lease") {
		return r.err
	}
	return r.Reader.Get(ctx, key, object, opts...)
}

func TestNodeLookupSeparatesAccessFailuresFromPendingLeases(t *testing.T) {
	central, vm, _ := tenant(t)
	node := &core.Node{ObjectMeta: metav1.ObjectMeta{Name: vm.Name}}
	gr := evpn.GroupVersion.WithResource("networkleases").GroupResource()
	for _, tc := range []struct {
		resource, want string
		err            error
	}{
		{"lease", "waiting", apierrors.NewNotFound(gr, "sensitive")},
		{"lease", "unauthorized", apierrors.NewUnauthorized("sensitive")},
		{"machine", "unauthorized", apierrors.NewUnauthorized("sensitive")},
		{"lease", "forbidden", apierrors.NewForbidden(gr, "lease", errors.New("sensitive"))},
		{"machine", "forbidden", apierrors.NewForbidden(gr, "machine", errors.New("sensitive"))},
		{"lease", "cannot read", errors.New("sensitive")},
	} {
		t.Run(tc.resource+" "+tc.want, func(t *testing.T) {
			reader := failingReader{Reader: central, resource: tc.resource, err: tc.err}
			meta, err := cloud.New(reader, "shoot-a", network).InstanceMetadata(t.Context(), node)
			if meta != nil || err == nil || !strings.Contains(err.Error(), tc.want) || strings.Contains(err.Error(), "sensitive") {
				t.Fatalf("want safe %q diagnostic, got %v", tc.want, err)
			}
		})
	}
}
