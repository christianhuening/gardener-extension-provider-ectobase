// SPDX-License-Identifier: Apache-2.0

package integration_test

import (
	"context"
	"testing"
	"time"

	evpn "github.com/ectobase/ectobase-provider-evpn/api/v1alpha1"
	"github.com/ectobase/ectobase-provider-evpn/pkg/evpncontext"
	compute "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimeapi "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/util/wait"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// Inspect the provider-only resources through the test administrator. The
// cloud-node reader has no access to grants or claims.
func (c tenant) checkAllocation(ctx context.Context, t *testing.T, vm *compute.Machine, lease *evpn.NetworkLease) {
	t.Helper()
	n := c.network
	if len(lease.Spec.Grants) != 1 || lease.Spec.MachineID != string(vm.UID) || lease.Spec.Machine != vm.Name || lease.Spec.Network != n.Name || lease.Spec.Interface != "net0" {
		t.Fatal("EVPN lease must belong to this VM and reference the Central attachment grant")
	}
	grants, err := c.grants(ctx, lease)
	must(t, err)
	if len(grants.Items) != 1 {
		t.Fatalf("expected one network attachment, got %d", len(grants.Items))
	}
	grant := &grants.Items[0]
	if grant.DeletionTimestamp != nil || string(grant.UID) != lease.Spec.Grants[0] || grant.Spec.PluginName() != evpn.Group || grant.Spec.Interface != "net0" ||
		grant.Status.Phase != runtimeapi.GrantPhaseReady || !meta.IsStatusConditionTrue(grant.Status.Conditions, runtimeapi.ConditionDelegated) {
		t.Fatal("lease does not match an active EVPN grant")
	}
	resolved, err := evpncontext.Decode(grant.Status.Context)
	must(t, err)
	subnet, err := resolved.Prefix()
	must(t, err)
	if resolved.Network != string(n.UID) || resolved.VNI != uint32(n.Status.VNI) || resolved.MTU != 1400 || resolved.MTU != uint32(n.Status.MTU) ||
		subnet.Masked().String() != n.Spec.CIDR || resolved.MAC != lease.Spec.MAC || resolved.IP != lease.Spec.IP {
		t.Fatal("delegated network context does not match the ready Network and its lease")
	}
	for _, key := range addressClaims(lease) {
		claim := &evpn.NetworkAddressClaim{}
		must(t, c.api.Get(ctx, key, claim))
		if claim.DeletionTimestamp != nil || !claim.Holds(string(vm.UID), "net0") || claim.Annotations[evpn.AnnotationLease] != string(lease.UID) {
			t.Fatal("address claim missing the allocated lease identity")
		}
	}
}

// The previous allocation must survive until the replacement is healthy.
// The new allocation must then survive cleanup of the previous Machine.
func (c tenant) checkRetainedAllocation(ctx context.Context, t *testing.T, worker activeWorker) {
	t.Helper()
	lease := &evpn.NetworkLease{}
	must(t, c.api.Get(ctx, client.ObjectKeyFromObject(worker.lease), lease))
	if lease.UID != worker.lease.UID || lease.DeletionTimestamp != nil || lease.Spec.IP != worker.lease.Spec.IP || lease.Spec.MAC != worker.lease.Spec.MAC {
		t.Fatal("live worker lost its EVPN lease or addresses")
	}
	c.checkAllocation(ctx, t, worker.vm, lease)
}

func (c tenant) grants(ctx context.Context, lease *evpn.NetworkLease) (*runtimeapi.NetworkAttachmentList, error) {
	list := &runtimeapi.NetworkAttachmentList{}
	err := c.api.List(ctx, list, client.InNamespace(lease.Namespace), client.MatchingLabels{runtimeapi.LabelMachineUID: lease.Spec.MachineID})
	return list, err
}

func addressClaims(lease *evpn.NetworkLease) []client.ObjectKey {
	key := func(kind evpn.AddressKind, addr string) client.ObjectKey {
		return client.ObjectKey{Namespace: lease.Namespace, Name: evpn.ClaimName(lease.Spec.Network, kind, addr)}
	}
	return []client.ObjectKey{key(evpn.AddressIP, lease.Spec.IP), key(evpn.AddressMAC, lease.Spec.MAC)}
}

func (c tenant) checkAllocationReleased(ctx context.Context, t *testing.T, lease *evpn.NetworkLease) {
	t.Helper()
	// Grant and address release are asynchronous. Fail immediately on API
	// errors and require all four objects to disappear before continuing.
	err := wait.PollUntilContextTimeout(ctx, 250*time.Millisecond, 30*time.Second, true, func(ctx context.Context) (bool, error) {
		if err := c.api.Get(ctx, client.ObjectKeyFromObject(lease), &evpn.NetworkLease{}); !apierrors.IsNotFound(err) {
			return false, err
		}
		for _, key := range addressClaims(lease) {
			if err := c.api.Get(ctx, key, &evpn.NetworkAddressClaim{}); !apierrors.IsNotFound(err) {
				return false, err
			}
		}
		grants, err := c.grants(ctx, lease)
		if err != nil {
			return false, err
		}
		return len(grants.Items) == 0, nil
	})
	if err != nil {
		t.Fatalf("waiting for EVPN lease, claims and grant release for %s: %v", lease.Name, err)
	}
	c.checkVNI(ctx, t, c.network)
}

func (c tenant) checkVNI(ctx context.Context, t *testing.T, n *evpn.Network) *evpn.NetworkVNIClaim {
	t.Helper()
	vni := &evpn.NetworkVNIClaim{}
	must(t, c.api.Get(ctx, client.ObjectKey{Name: evpn.VNIClaimName(n.Status.VNI)}, vni))
	if !vni.Holds(n) || vni.DeletionTimestamp != nil || vni.Spec.VNI != n.Status.VNI || vni.Spec.Network.Name != n.Name || vni.Spec.Network.Namespace != n.Namespace {
		t.Fatalf("Network %s lost its VNI", n.Name)
	}
	return vni
}
