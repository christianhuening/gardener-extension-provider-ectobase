// SPDX-License-Identifier: Apache-2.0

package integration_test

import (
	"context"
	"slices"
	"testing"
	"time"

	evpn "github.com/ectobase/ectobase-provider-evpn/api/v1alpha1"
	gardeninfra "github.com/gardener/gardener/pkg/component/extensions/infrastructure"
	"github.com/go-logr/logr"
	auth "k8s.io/api/authentication/v1"
	core "k8s.io/api/core/v1"
	rbac "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/christianhuening/gardener-extension-provider-ectobase/pkg/apis"
	"github.com/christianhuening/gardener-extension-provider-ectobase/pkg/manager"
	"github.com/christianhuening/machine-controller-manager-provider-ectobase/pkg/provider"
)

// Give a separate identity only the optional network permissions. Neither the
// machine provider nor the cloud node controller gets write access to Networks.
func (c tenant) networkCredentials(ctx context.Context, t *testing.T, tenantNS, seedNS string) *core.Secret {
	t.Helper()
	must(t, c.api.Create(ctx, &core.Namespace{ObjectMeta: metav1.ObjectMeta{Name: tenantNS}}))
	meta := metav1.ObjectMeta{Name: "network-manager", Namespace: tenantNS}
	account := &core.ServiceAccount{ObjectMeta: meta}
	must(t, c.api.Create(ctx, account))
	must(t, c.api.Create(ctx, &rbac.Role{ObjectMeta: meta, Rules: []rbac.PolicyRule{{APIGroups: []string{evpn.Group}, Resources: []string{"networks"}, Verbs: []string{"get", "create", "delete"}}}}))
	must(t, c.api.Create(ctx, &rbac.RoleBinding{ObjectMeta: meta, RoleRef: rbac.RoleRef{APIGroup: rbac.GroupName, Kind: "Role", Name: meta.Name}, Subjects: []rbac.Subject{{Kind: "ServiceAccount", Name: meta.Name, Namespace: meta.Namespace}}}))
	token := &auth.TokenRequest{}
	must(t, c.api.SubResource("token").Create(ctx, account, token))
	return &core.Secret{ObjectMeta: metav1.ObjectMeta{Name: "cloudprovider", Namespace: seedNS}, Data: map[string][]byte{
		"namespace": []byte(meta.Namespace), "endpoint": c.secret.Data["endpoint"], "caBundle": c.secret.Data["caBundle"], "token": []byte(token.Status.Token),
	}}
}

func (c tenant) checkManagedNetwork(ctx context.Context, t *testing.T, seed client.Client) {
	t.Helper()
	shoot, profile := exampleCluster(t)
	shoot.Name, shoot.UID, shoot.Status.TechnicalID = "managed", "shoot-managed", "shoot--demo--managed"
	const tenantNS = "tenant-managed"
	ns := shoot.Status.TechnicalID
	must(t, seed.Create(ctx, &core.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}))
	must(t, seed.Create(ctx, c.networkCredentials(ctx, t, tenantNS, ns)))
	network := apis.Network{Name: "green", Class: "evpn", Managed: true, CIDR: *shoot.Spec.Networking.Nodes, MTU: 1350}
	cfg, _, err := provider.Central(c.secret)
	must(t, err)
	machines, err := manager.CentralClient(cfg)
	must(t, err)
	if err := machines.Create(ctx, &evpn.Network{ObjectMeta: metav1.ObjectMeta{Namespace: c.network.Namespace, Name: network.Name}, Spec: evpn.NetworkSpec{CIDR: network.CIDR}}); !apierrors.IsForbidden(err) {
		t.Fatalf("expected the machine role to deny network creation, got %v", err)
	}
	raw, err := apis.Encode(apis.InfrastructureConfig{TypeMeta: metav1.TypeMeta{APIVersion: apis.Version, Kind: "InfrastructureConfig"}, Network: network})
	must(t, err)
	shoot.Spec.Provider.InfrastructureConfig = raw
	must(t, seed.Create(ctx, clusterResource(t, shoot, profile)))
	infra := gardeninfra.New(logr.Discard(), seed, &gardeninfra.Values{Namespace: ns, Name: shoot.Name, Type: shoot.Spec.Provider.Type,
		ProviderConfig: raw, Region: shoot.Spec.Region, AnnotateOperation: true}, 250*time.Millisecond, time.Second, 90*time.Second)
	must(t, infra.Deploy(ctx))
	must(t, infra.Wait(ctx))
	var status apis.InfrastructureStatus
	must(t, apis.Decode(infra.ProviderStatus(), "InfrastructureStatus", &status))
	key := client.ObjectKey{Namespace: tenantNS, Name: network.Name}
	n := &evpn.Network{}
	must(t, c.api.Get(ctx, key, n))
	if !status.Managed || status.Namespace != tenantNS || status.NetworkUID != string(n.UID) ||
		n.Status.VNI == 0 || n.Status.VNI == c.network.Status.VNI || n.Status.MTU != network.MTU || status.MTU != network.MTU ||
		!slices.Equal(infra.NodesCIDRs(), []string{network.CIDR}) || n.Labels[provider.ClusterLabel] != string(shoot.UID) {
		t.Fatal("managed Network, VNI, MTU and Gardener status mismatch")
	}
	claim := &evpn.NetworkVNIClaim{}
	must(t, c.api.Get(ctx, client.ObjectKey{Name: evpn.VNIClaimName(n.Status.VNI)}, claim))
	if !claim.Holds(n) {
		t.Fatal("managed Network does not own its VNI")
	}
	must(t, infra.Destroy(ctx))
	must(t, infra.WaitCleanup(ctx))
	requireAbsent(ctx, t, c.api, key, &evpn.Network{})
	requireAbsent(ctx, t, c.api, client.ObjectKeyFromObject(claim), &evpn.NetworkVNIClaim{})
	t.Log("Verified opt-in managed Network creation and VNI release")
}
