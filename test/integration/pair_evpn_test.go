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
	grants := &runtimeapi.NetworkAttachmentList{}
	must(t, c.api.List(ctx, grants, client.InNamespace(n.Namespace), client.MatchingLabels{runtimeapi.LabelMachineUID: string(vm.UID)}))
	if len(grants.Items) != 1 {
		t.Fatalf("expected one network attachment, got %d", len(grants.Items))
	}
	grant := &grants.Items[0]
	if string(grant.UID) != lease.Spec.Grants[0] || grant.Spec.PluginName() != evpn.Group || grant.Spec.Interface != "net0" ||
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
	for kind, address := range addresses(lease) {
		claim := &evpn.NetworkAddressClaim{}
		must(t, c.api.Get(ctx, client.ObjectKey{Namespace: n.Namespace, Name: evpn.ClaimName(n.Name, kind, address)}, claim))
		if !claim.Holds(string(vm.UID), "net0") || claim.Annotations[evpn.AnnotationLease] != string(lease.UID) {
			t.Fatal("address claim missing the allocated lease identity")
		}
	}
}

// Read both allocations before marking the new Node Ready. MCM may start
// deleting the previous Machine as soon as the replacement is healthy.
func (c tenant) checkSurge(ctx context.Context, t *testing.T, previous activeWorker, next *evpn.NetworkLease) {
	t.Helper()
	old := &evpn.NetworkLease{}
	must(t, c.api.Get(ctx, client.ObjectKeyFromObject(previous.lease), old))
	if old.UID != previous.lease.UID || old.DeletionTimestamp != nil || old.Spec.IP == next.Spec.IP || old.Spec.MAC == next.Spec.MAC {
		t.Fatal("expected two distinct live leases throughout the surge")
	}
	c.checkAllocation(ctx, t, previous.vm, old)
}

func addresses(lease *evpn.NetworkLease) map[evpn.AddressKind]string {
	return map[evpn.AddressKind]string{evpn.AddressIP: lease.Spec.IP, evpn.AddressMAC: lease.Spec.MAC}
}

func (c tenant) checkAllocationReleased(ctx context.Context, t *testing.T, lease *evpn.NetworkLease) {
	t.Helper()
	// Grant and address release are asynchronous. Fail immediately on API
	// errors and require all four objects to disappear before continuing.
	err := wait.PollUntilContextTimeout(ctx, 250*time.Millisecond, 30*time.Second, true, func(ctx context.Context) (bool, error) {
		if err := c.api.Get(ctx, client.ObjectKeyFromObject(lease), &evpn.NetworkLease{}); !apierrors.IsNotFound(err) {
			return false, err
		}
		for kind, address := range addresses(lease) {
			key := client.ObjectKey{Namespace: lease.Namespace, Name: evpn.ClaimName(lease.Spec.Network, kind, address)}
			if err := c.api.Get(ctx, key, &evpn.NetworkAddressClaim{}); !apierrors.IsNotFound(err) {
				return false, err
			}
		}
		grants := &runtimeapi.NetworkAttachmentList{}
		if err := c.api.List(ctx, grants, client.InNamespace(lease.Namespace), client.MatchingLabels{runtimeapi.LabelMachineUID: lease.Spec.MachineID}); err != nil {
			return false, err
		}
		return len(grants.Items) == 0, nil
	})
	if err != nil {
		t.Fatalf("waiting for EVPN lease, claims and grant release for %s: %v", lease.Name, err)
	}
	vni := &evpn.NetworkVNIClaim{}
	must(t, c.api.Get(ctx, client.ObjectKey{Name: evpn.VNIClaimName(c.network.Status.VNI)}, vni))
	if !vni.Holds(c.network) || vni.DeletionTimestamp != nil {
		t.Fatal("tenant Network lost its VNI")
	}
}
