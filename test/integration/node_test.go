// SPDX-License-Identifier: Apache-2.0

package integration_test

import (
	"bytes"
	"context"
	"io"
	"os"
	"slices"
	"testing"
	"time"

	evpn "github.com/ectobase/ectobase-provider-evpn/api/v1alpha1"
	evpncontroller "github.com/ectobase/ectobase-provider-evpn/pkg/controller"
	compute "github.com/ectobase/ectobase/api/compute/v1alpha1"
	ext "github.com/gardener/gardener/pkg/apis/extensions/v1alpha1"
	auth "k8s.io/api/authentication/v1"
	core "k8s.io/api/core/v1"
	apiext "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/ectobase/gardener-extension-provider-ectobase/pkg/apis"
	"github.com/ectobase/gardener-extension-provider-ectobase/pkg/cloud"
	"github.com/ectobase/gardener-extension-provider-ectobase/pkg/manager"
	"github.com/ectobase/machine-controller-manager-provider-ectobase/pkg/provider"
)

// Central serves Machines natively. This read-only fixture exercises discovery
// and RBAC. The provider repository tests actual admission with ectoctl-sim.
func machineFixture() *apiext.CustomResourceDefinition {
	return &apiext.CustomResourceDefinition{ObjectMeta: metav1.ObjectMeta{Name: "machines.compute.ectobase.dev"},
		Spec: apiext.CustomResourceDefinitionSpec{Group: "compute.ectobase.dev", Scope: apiext.NamespaceScoped, Names: apiext.CustomResourceDefinitionNames{Kind: "Machine", Plural: "machines", Singular: "machine"},
			Versions: []apiext.CustomResourceDefinitionVersion{{Name: "v1alpha1", Served: true, Storage: true, Schema: &apiext.CustomResourceValidation{OpenAPIV3Schema: &apiext.JSONSchemaProps{Type: "object", XPreserveUnknownFields: new(true)}}}},
		}}
}

func accountConfig(t *testing.T, admin *rest.Config, namespace, name string) *rest.Config {
	t.Helper()
	cs, err := kubernetes.NewForConfig(admin)
	if err != nil {
		t.Fatal(err)
	}
	token, err := cs.CoreV1().ServiceAccounts(namespace).CreateToken(t.Context(), name, &auth.TokenRequest{}, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	cfg := rest.AnonymousClientConfig(admin)
	cfg.BearerToken = token.Status.Token
	return cfg
}

func testCloudNode(t *testing.T, seed client.Client, admin *rest.Config, n *evpn.Network, infra *ext.Infrastructure) {
	t.Helper()
	ctx := t.Context()
	create := func(obj client.Object) {
		t.Helper()
		if err := seed.Create(ctx, obj); err != nil {
			t.Fatal(err)
		}
	}
	applyManagedResource(t, seed, seed, "extension-controlplane-shoot")
	create(&core.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Namespace: metav1.NamespaceSystem, Name: "cloud-controller-manager"}})
	installTenantRole(t, seed, "../../example/central-rbac.yaml", n.Namespace)
	central, err := manager.CentralClient(accountConfig(t, admin, n.Namespace, "gardener-nodes"))
	if err != nil {
		t.Fatal(err)
	}
	shoot, err := kubernetes.NewForConfig(accountConfig(t, admin, metav1.NamespaceSystem, "cloud-controller-manager"))
	if err != nil {
		t.Fatal(err)
	}
	vm := &compute.Machine{ObjectMeta: metav1.ObjectMeta{Name: "worker-1", Namespace: n.Namespace, Labels: map[string]string{
		provider.UIDLabel: "original-uid", provider.MachineLabel: "worker-1", provider.RegionLabel: "lab", provider.ZoneLabel: "lab-a", provider.ClusterLabel: "shoot-a"}},
		Spec: compute.MachineSpec{MachineClassRef: compute.LocalObjectReference{Name: "small"}, Interfaces: []compute.MachineInterface{{Name: "net0", Attachment: compute.NetworkAttachmentSource{ClassName: "evpn", Ref: &compute.TypedObjectReference{APIGroup: evpn.GroupVersion.Group, Kind: "Network", Name: n.Name}}}}}}
	create(vm)
	// The seed-only test has no Central network controller.
	create(&evpn.NetworkLease{ObjectMeta: metav1.ObjectMeta{Namespace: n.Namespace, Name: evpncontroller.LeaseName(string(vm.UID), "net0", n.Name), OwnerReferences: []metav1.OwnerReference{{APIVersion: evpn.GroupVersion.String(), Kind: "Network", Name: n.Name, UID: n.UID}}},
		Spec: evpn.NetworkLeaseSpec{IP: "10.12.0.9", MAC: "02:11:33:44:55:66", Machine: vm.Name, MachineID: string(vm.UID), Network: n.Name, Interface: "net0"}})
	initializeNode(t, seed, shoot, central, n, vm, infra)
}

type registeredNode struct {
	node  *core.Node
	lease *evpn.NetworkLease
}

func initializeNode(t *testing.T, target client.Client, shoot kubernetes.Interface, central client.Client, n *evpn.Network, vm *compute.Machine, infra *ext.Infrastructure) registeredNode {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	lease := &evpn.NetworkLease{}
	must(t, central.Get(ctx, client.ObjectKey{Namespace: n.Namespace, Name: evpncontroller.LeaseName(string(vm.UID), "net0", n.Name)}, lease))
	if err := central.Delete(ctx, lease); !apierrors.IsForbidden(err) {
		t.Fatalf("expected a read-only lease reader, got %v", err)
	}
	if _, err := shoot.CoreV1().Secrets(shootNS).Get(ctx, "cloudprovider", metav1.GetOptions{}); !apierrors.IsForbidden(err) {
		t.Fatalf("unexpected read permission on Shoot Secrets: %v", err)
	}
	var status apis.InfrastructureStatus
	if err := apis.Decode(infra.Status.ProviderStatus, "InfrastructureStatus", &status); err != nil {
		t.Fatal(err)
	}
	cloudProvider := cloud.New(central, "shoot-a", status)
	node := &core.Node{ObjectMeta: metav1.ObjectMeta{Name: vm.Name}, Spec: core.NodeSpec{Taints: []core.Taint{{Key: "node.cloudprovider.kubernetes.io/uninitialized", Value: "true", Effect: core.TaintEffectNoSchedule}}}}
	must(t, target.Create(ctx, node))
	if _, err := cloudProvider.InstanceMetadata(ctx, node); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- cloudProvider.Run(ctx, shoot) }()
	err := wait.PollUntilContextTimeout(ctx, 150*time.Millisecond, 12*time.Second, true, func(ctx context.Context) (bool, error) {
		if err := target.Get(ctx, client.ObjectKeyFromObject(node), node); err != nil {
			return false, err
		}
		return node.Spec.ProviderID == provider.ID(n.Namespace, vm.Name, vm.Labels[provider.UIDLabel]) && node.Labels[core.LabelTopologyZone] == "lab-a" &&
			slices.Contains(node.Status.Addresses, core.NodeAddress{Type: core.NodeInternalIP, Address: lease.Spec.IP}) &&
			!slices.ContainsFunc(node.Spec.Taints, func(taint core.Taint) bool { return taint.Key == "node.cloudprovider.kubernetes.io/uninitialized" }), nil
	})
	cancel()
	if runErr := <-done; runErr != nil {
		t.Fatal(runErr)
	}
	if err != nil {
		t.Fatalf("node initialization failed: %v, id %q, addresses %v, taints %v", err, node.Spec.ProviderID, node.Status.Addresses, node.Spec.Taints)
	}
	if got := node.Labels["gardener.ectobase.dev/central-machine-uid"]; got != string(vm.UID) {
		t.Fatalf("initialized Node identifies Central Machine %q, want %q", got, vm.UID)
	}
	return registeredNode{node: node, lease: lease}
}

func installTenantRole(t *testing.T, api client.Client, filename, namespace string) {
	t.Helper()
	raw, err := os.ReadFile(filename)
	if err != nil {
		t.Fatal(err)
	}
	for _, obj := range rbacObjects(t, bytes.ReplaceAll(raw, []byte("tenant-a"), []byte(namespace))) {
		must(t, api.Create(t.Context(), obj))
	}
}

func rbacObjects(t *testing.T, raw []byte) []*unstructured.Unstructured {
	t.Helper()
	decoder := yaml.NewYAMLOrJSONDecoder(bytes.NewReader(raw), 1024)
	var objects []*unstructured.Unstructured
	for {
		obj := &unstructured.Unstructured{}
		if err := decoder.Decode(obj); err == io.EOF {
			return objects
		} else if err != nil {
			t.Fatal(err)
		}
		if len(obj.Object) > 0 {
			objects = append(objects, obj)
		}
	}
}
