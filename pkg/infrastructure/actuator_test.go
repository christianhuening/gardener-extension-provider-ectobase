// SPDX-License-Identifier: Apache-2.0

package infrastructure_test

import (
	"encoding/json"
	"strings"
	"testing"

	evpn "github.com/ectobase/ectobase-provider-evpn/api/v1alpha1"
	"github.com/gardener/gardener/extensions/pkg/controller"
	garden "github.com/gardener/gardener/pkg/apis/core/v1beta1"
	ext "github.com/gardener/gardener/pkg/apis/extensions/v1alpha1"
	"github.com/go-logr/logr"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/christianhuening/gardener-extension-provider-ectobase/pkg/infrastructure"
)

const config = `{"apiVersion":"ectobase.provider.extensions.gardener.cloud/v1alpha1","kind":"InfrastructureConfig","network":{"name":"blue","class":"evpn"}}`

func setup(t *testing.T, raw string, objects ...client.Object) (*infrastructure.Actuator, *ext.Infrastructure, *controller.Cluster, client.Client, client.Client) {
	t.Helper()
	scheme := runtime.NewScheme()
	for _, register := range []func(*runtime.Scheme) error{v1.AddToScheme, ext.AddToScheme, evpn.AddToScheme} {
		if err := register(scheme); err != nil {
			t.Fatal(err)
		}
	}
	infra := &ext.Infrastructure{ObjectMeta: metav1.ObjectMeta{Name: "test", Namespace: "shoot--foo--bar"}, Spec: ext.InfrastructureSpec{
		DefaultSpec: ext.DefaultSpec{Type: "ectobase", ProviderConfig: &runtime.RawExtension{Raw: []byte(raw)}},
		SecretRef:   v1.SecretReference{Name: "cloudprovider", Namespace: "shoot--foo--bar"},
	}}
	secret := &v1.Secret{ObjectMeta: metav1.ObjectMeta{Name: infra.Spec.SecretRef.Name, Namespace: infra.Namespace}, Data: map[string][]byte{
		"endpoint": []byte("https://central.example.org"), "namespace": []byte("tenant"), "token": []byte("test-token"),
	}}
	seed := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(infra).WithObjects(infra, secret).Build()
	central := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&evpn.Network{}).WithObjects(objects...).Build()
	cluster := &controller.Cluster{Shoot: &garden.Shoot{ObjectMeta: metav1.ObjectMeta{UID: "shoot-a"}, Spec: garden.ShootSpec{Networking: &garden.Networking{Nodes: ptr.To("10.10.0.0/24")}}}}
	return &infrastructure.Actuator{Seed: seed, Central: func(c *rest.Config) (client.Client, error) {
		if c.Host != "https://central.example.org" || c.BearerToken != "test-token" {
			t.Fatal("wrong central credentials")
		}
		return central, nil
	}}, infra, cluster, seed, central
}

func network() *evpn.Network {
	return &evpn.Network{
		ObjectMeta: metav1.ObjectMeta{Name: "blue", Namespace: "tenant", UID: "net-uid"},
		Spec:       evpn.NetworkSpec{CIDR: "10.10.0.0/24"},
		Status:     evpn.NetworkStatus{VNI: 1, MTU: 1450, Conditions: []metav1.Condition{{Type: "Ready", Status: "True"}}},
	}
}

func TestExistingNetworkIsReportedAndPreserved(t *testing.T) {
	ctx := t.Context()
	a, infra, cluster, seed, central := setup(t, config, network())
	if err := a.Reconcile(ctx, logr.Discard(), infra, cluster); err != nil {
		t.Fatal(err)
	}
	if err := seed.Get(ctx, client.ObjectKeyFromObject(infra), infra); err != nil {
		t.Fatal(err)
	}
	if ptr.Deref(infra.Status.NodesCIDR, "") != "10.10.0.0/24" || infra.Status.ProviderStatus == nil {
		t.Fatalf("missing node CIDR or provider status %+v", infra.Status)
	}
	var status struct {
		Network, NetworkClass, NetworkUID, Namespace string
		Managed                                      bool
		MTU                                          int
	}
	if err := json.Unmarshal(infra.Status.ProviderStatus.Raw, &status); err != nil {
		t.Fatal(err)
	}
	if status.Network != "blue" || status.NetworkUID != "net-uid" || status.NetworkClass != "evpn" || status.Namespace != "tenant" || status.Managed || status.MTU != 1450 {
		t.Errorf("status %+v", status)
	}
	if err := a.Delete(ctx, logr.Discard(), infra, cluster); err != nil {
		t.Fatal(err)
	}
	if err := central.Get(ctx, client.ObjectKeyFromObject(network()), &evpn.Network{}); err != nil {
		t.Fatal("deleted an existing network")
	}
}

func TestInfrastructureRejectsUnusableNetworks(t *testing.T) {
	for _, test := range []struct {
		name   string
		change func(*evpn.Network, *controller.Cluster, *ext.Infrastructure)
	}{
		{"missing VNI", func(n *evpn.Network, _ *controller.Cluster, _ *ext.Infrastructure) { n.Status.VNI = 0 }},
		{"not ready", func(n *evpn.Network, _ *controller.Cluster, _ *ext.Infrastructure) { n.Status.Conditions = nil }},
		{"wrong CIDR", func(n *evpn.Network, _ *controller.Cluster, _ *ext.Infrastructure) { n.Spec.CIDR = "10.11.0.0/24" }},
		{"dual stack", func(_ *evpn.Network, c *controller.Cluster, _ *ext.Infrastructure) {
			c.Shoot.Spec.Networking.IPFamilies = []garden.IPFamily{garden.IPFamilyIPv4, garden.IPFamilyIPv6}
		}},
		{"unknown field", func(_ *evpn.Network, _ *controller.Cluster, i *ext.Infrastructure) {
			i.Spec.ProviderConfig.Raw = []byte(strings.Replace(config, `"class"`, `"typo":1,"class"`, 1))
		}},
		{"unknown version", func(_ *evpn.Network, _ *controller.Cluster, i *ext.Infrastructure) {
			i.Spec.ProviderConfig.Raw = []byte(strings.Replace(config, "v1alpha1", "v5", 1))
		}},
		{"foreign credentials", func(_ *evpn.Network, _ *controller.Cluster, i *ext.Infrastructure) {
			i.Spec.SecretRef.Namespace = "different"
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			n := network()
			a, i, c, _, central := setup(t, config)
			test.change(n, c, i)
			if err := central.Create(t.Context(), n); err != nil {
				t.Fatal(err)
			}
			if err := a.Reconcile(t.Context(), logr.Discard(), i, c); err == nil {
				t.Error("accepted incompatible network")
			}
		})
	}
}

const managed = `{"apiVersion":"ectobase.provider.extensions.gardener.cloud/v1alpha1","kind":"InfrastructureConfig","network":{"name":"blue","class":"evpn","managed":true,"cidr":"10.10.0.0/24","mtu":1400}}`

func TestManagedNetworkLifecycleAcrossMigration(t *testing.T) {
	a, i, cluster, seed, central := setup(t, managed)
	ctx := t.Context()
	log := logr.Discard()
	if err := a.Reconcile(ctx, log, i, cluster); err == nil {
		t.Fatal("should wait for EVPN to allocate a VNI")
	}
	n := &evpn.Network{}
	key := client.ObjectKeyFromObject(network())
	if err := central.Get(ctx, key, n); err != nil {
		t.Fatal(err)
	}
	if n.Labels["gardener.ectobase.dev/cluster"] != "shoot-a" || n.Spec.CIDR != "10.10.0.0/24" || n.Spec.MTU != 1400 {
		t.Fatalf("wrong network %+v", n)
	}
	n.Status = network().Status
	n.Status.MTU = 1400
	if err := central.Status().Update(ctx, n); err != nil {
		t.Fatal(err)
	}
	if err := a.Reconcile(ctx, log, i, cluster); err != nil {
		t.Fatal(err)
	}
	if err := seed.Get(ctx, client.ObjectKeyFromObject(i), i); err != nil {
		t.Fatal(err)
	}
	if err := a.Migrate(ctx, log, i, cluster); err != nil {
		t.Fatal(err)
	}
	if err := central.Get(ctx, key, n); err != nil {
		t.Fatal("migration removed the network")
	}
	if err := a.Restore(ctx, log, i, cluster); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := a.Delete(ctx, log, i, cluster); err != nil {
			t.Fatal(err)
		}
	}
	if err := central.Get(ctx, key, n); !apierrors.IsNotFound(err) {
		t.Fatal("managed network survived deletion")
	}
}

func TestManagedNetworkCannotBeRetargetedOrReplaced(t *testing.T) {
	ctx := t.Context()
	log := logr.Discard()
	n := network()
	n.Spec.MTU = 1400
	n.Labels = map[string]string{"gardener.ectobase.dev/cluster": "shoot-a"}
	a, i, cluster, _, central := setup(t, managed, n)
	if err := a.Reconcile(ctx, log, i, cluster); err != nil {
		t.Fatal(err)
	}
	var status struct{ Managed bool }
	if err := json.Unmarshal(i.Status.ProviderStatus.Raw, &status); err != nil || !status.Managed {
		t.Error("ownership not recorded")
	}
	i.Spec.ProviderConfig.Raw = []byte(strings.Replace(managed, "blue", "red", 1))
	if err := a.Reconcile(ctx, log, i, cluster); err == nil {
		t.Error("retargeted a live network")
	}
	if err := central.Get(ctx, client.ObjectKey{Namespace: "tenant", Name: "red"}, &evpn.Network{}); !apierrors.IsNotFound(err) {
		t.Error("created second network")
	}
	i.Spec.ProviderConfig.Raw = []byte(managed)
	if err := central.Delete(ctx, n); err != nil {
		t.Fatal(err)
	}
	n.UID = "replacement"
	n.ResourceVersion = ""
	if err := central.Create(ctx, n); err != nil {
		t.Fatal(err)
	}
	if err := a.ForceDelete(ctx, log, i, cluster); err != nil {
		t.Fatal(err)
	}
	if err := central.Get(ctx, client.ObjectKeyFromObject(n), n); err != nil {
		t.Error("deleted replacement")
	}
}

func TestFreshSeedRefusesReplacementEvenIfItCarriesShootLabels(t *testing.T) {
	ctx := t.Context()
	n := network()
	n.Spec.MTU = 1400
	n.Labels = map[string]string{"gardener.ectobase.dev/cluster": "shoot-a"}
	source, old, cluster, _, _ := setup(t, managed, n)
	if err := source.Reconcile(ctx, logr.Discard(), old, cluster); err != nil {
		t.Fatal(err)
	}
	replacement := n.DeepCopy()
	replacement.UID = "successor"
	target, fresh, _, _, central := setup(t, managed, replacement)
	// The gardenlet restores status.state and .resources only, never providerStatus.
	fresh.Status.State = old.Status.State
	if err := target.Restore(ctx, logr.Discard(), fresh, cluster); err == nil {
		t.Error("accepted replacement network during restore")
	}
	if err := target.Delete(ctx, logr.Discard(), fresh, cluster); err == nil {
		t.Error("accepted replacement for deletion")
	}
	if err := central.Get(ctx, client.ObjectKeyFromObject(replacement), &evpn.Network{}); err != nil {
		t.Error("removed replacement")
	}
}

func TestDeletionUsesOnlyRecordedIntent(t *testing.T) {
	ctx := t.Context()
	log := logr.Discard()
	wrong := strings.Replace(managed, "managed", "managd", 1)
	a, i, c, _, _ := setup(t, wrong)
	if err := a.Reconcile(ctx, log, i, c); err == nil {
		t.Fatal("expected typo to fail")
	}
	if err := a.Delete(ctx, log, i, c); err != nil {
		t.Fatalf("unprovisioned infrastructure cannot be cleared: %v", err)
	}
	a, i, c, _, central := setup(t, managed)
	if err := a.Reconcile(ctx, log, i, c); err == nil {
		t.Fatal("expected waiting for EVPN")
	}
	i.Spec.ProviderConfig.Raw = []byte(wrong)
	if err := a.Delete(ctx, log, i, c); err != nil {
		t.Fatalf("cleanup blocked by invalid spec: %v", err)
	}
	if err := central.Get(ctx, client.ObjectKeyFromObject(network()), &evpn.Network{}); !apierrors.IsNotFound(err) {
		t.Fatal("network left behind")
	}
}
