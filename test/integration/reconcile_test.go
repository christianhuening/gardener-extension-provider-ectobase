// SPDX-License-Identifier: Apache-2.0

package integration_test

import (
	"context"
	"testing"
	"time"

	evpn "github.com/ectobase/ectobase-provider-evpn/api/v1alpha1"
	garden "github.com/gardener/gardener/pkg/apis/core/v1beta1"
	ext "github.com/gardener/gardener/pkg/apis/extensions/v1alpha1"
	core "k8s.io/api/core/v1"
	rbac "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const shootNS = "shoot--demo--test"

func testReconciliation(t *testing.T, c client.Client, config, restricted *rest.Config) {
	t.Helper()
	ctx := t.Context()
	create := func(obj client.Object) {
		t.Helper()
		if err := c.Create(ctx, obj); err != nil {
			t.Fatal(err)
		}
	}
	create(&core.Namespace{ObjectMeta: metav1.ObjectMeta{Name: shootNS}})
	create(&core.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "tenant"}})
	shoot, profile := exampleCluster(t)
	create(clusterResource(t, shoot, profile))
	// Use a dedicated namespace and a real, read-only service account token to
	// stand in for Central. No write permission on EVPN Networks is granted.
	meta := metav1.ObjectMeta{Name: "tenant-reader", Namespace: "tenant"}
	create(&core.ServiceAccount{ObjectMeta: meta})
	create(&rbac.Role{ObjectMeta: meta, Rules: []rbac.PolicyRule{{APIGroups: []string{"evpn.ectobase.dev"}, Resources: []string{"networks"}, Verbs: []string{"get"}}}})
	create(&rbac.RoleBinding{ObjectMeta: meta, RoleRef: rbac.RoleRef{APIGroup: rbac.GroupName, Kind: "Role", Name: meta.Name}, Subjects: []rbac.Subject{{Kind: "ServiceAccount", Name: meta.Name, Namespace: meta.Namespace}}})
	central := accountConfig(t, config, meta.Namespace, meta.Name)
	create(&core.Secret{ObjectMeta: metav1.ObjectMeta{Name: "cloudprovider", Namespace: shootNS}, Data: map[string][]byte{
		"bootstrapRepository": []byte("registry.example.org/config"), "bootstrapUsername": []byte("writer"), "bootstrapPassword": []byte("password"), "bootstrapPullSecret": []byte("reader"),
		"nodeToken": []byte("restricted"), "token": []byte(central.BearerToken), "endpoint": []byte(config.Host), "namespace": []byte(meta.Namespace), "caBundle": config.CAData,
	}})
	n := &evpn.Network{ObjectMeta: metav1.ObjectMeta{Name: "blue", Namespace: meta.Namespace}, Spec: evpn.NetworkSpec{CIDR: "10.12.0.0/24"}}
	create(n)
	n.Status = evpn.NetworkStatus{VNI: 1, MTU: 1450, Conditions: []metav1.Condition{{Type: "Ready", Status: "True", LastTransitionTime: metav1.Now(), Reason: "Allocated"}}}
	if err := c.Status().Update(ctx, n); err != nil {
		t.Fatal(err)
	}
	i := reconcileControlPlane(t, c, shoot, n)
	testMCMPermissions(t, c, restricted)
	testWorker(t, c, restricted, shoot, profile, i)
	testCloudNode(t, c, config, n, i)
	if err := c.Delete(ctx, i); err != nil {
		t.Fatal(err)
	}
	if err := wait.PollUntilContextTimeout(ctx, 150*time.Millisecond, 10*time.Second, true, func(ctx context.Context) (bool, error) {
		err := c.Get(ctx, client.ObjectKeyFromObject(i), i)
		return err != nil, client.IgnoreNotFound(err)
	}); err != nil {
		t.Fatalf("infrastructure deletion: %v, %+v", err, i.Status.LastOperation)
	}
	if err := c.Get(ctx, client.ObjectKeyFromObject(n), n); err != nil {
		t.Fatal("lost pre-existing network")
	}
}

func reconcileControlPlane(t *testing.T, c client.Client, shoot *garden.Shoot, n *evpn.Network) *ext.Infrastructure {
	t.Helper()
	ctx := t.Context()
	i := &ext.Infrastructure{ObjectMeta: metav1.ObjectMeta{Name: "test", Namespace: shootNS, Annotations: map[string]string{"gardener.cloud/operation": "reconcile"}}, Spec: ext.InfrastructureSpec{
		DefaultSpec: ext.DefaultSpec{Type: "ectobase", ProviderConfig: shoot.Spec.Provider.InfrastructureConfig}, Region: "lab", SecretRef: core.SecretReference{Name: "cloudprovider", Namespace: shootNS}}}
	must(t, c.Create(ctx, i))
	if err := wait.PollUntilContextTimeout(ctx, 150*time.Millisecond, 15*time.Second, true, func(ctx context.Context) (bool, error) {
		if err := c.Get(ctx, client.ObjectKeyFromObject(i), i); err != nil {
			return false, err
		}
		return i.Status.LastOperation != nil && i.Status.LastOperation.State == garden.LastOperationStateSucceeded, nil
	}); err != nil {
		t.Fatalf("infrastructure not reconciled: %v, operation %+v, error %+v", err, i.Status.LastOperation, i.Status.LastError)
	}
	if i.Status.NodesCIDR == nil || *i.Status.NodesCIDR != n.Spec.CIDR || i.Status.ProviderStatus == nil {
		t.Fatal("missing infrastructure status")
	}
	cp := &ext.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "test", Namespace: shootNS, Annotations: map[string]string{"gardener.cloud/operation": "reconcile"}}, Spec: ext.ControlPlaneSpec{DefaultSpec: ext.DefaultSpec{Type: "ectobase"}, Region: i.Spec.Region, SecretRef: i.Spec.SecretRef, InfrastructureProviderStatus: i.Status.ProviderStatus}}
	must(t, c.Create(ctx, cp))
	if err := wait.PollUntilContextTimeout(ctx, 150*time.Millisecond, 15*time.Second, true, func(ctx context.Context) (bool, error) {
		if err := c.Get(ctx, client.ObjectKeyFromObject(cp), cp); err != nil {
			return false, err
		}
		return cp.Status.LastOperation != nil && cp.Status.LastOperation.State == garden.LastOperationStateSucceeded, nil
	}); err != nil {
		t.Fatalf("control plane not reconciled: %v, operation %+v, error %+v", err, cp.Status.LastOperation, cp.Status.LastError)
	}
	return i
}
