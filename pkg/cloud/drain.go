// SPDX-License-Identifier: Apache-2.0

package cloud

import (
	"context"
	"slices"
	"time"

	compute "github.com/ectobase/ectobase/api/compute/v1alpha1"
	"github.com/gardener/machine-controller-manager/pkg/util/provider/machineutils"
	core "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	cloudproviderapi "k8s.io/cloud-provider/api"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/ectobase/machine-controller-manager-provider-ectobase/pkg/provider"
)

func drainReason(vm *compute.Machine) string {
	if vm.Spec.EvictionStrategy != compute.EvictionStrategyExternal || vm.Generation <= 0 {
		return ""
	}
	request := meta.FindStatusCondition(vm.Status.Conditions, compute.ConditionEvictionRequested)
	if request == nil || request.Status != metav1.ConditionTrue || request.ObservedGeneration != vm.Generation {
		return ""
	}
	switch request.Reason {
	case compute.ReasonHostDrain, compute.ReasonCellDrain:
		return request.Reason
	}
	return ""
}

// The provider ID is checked by machine. Node labels help correlate the
// observation with a joined worker, but cannot authorize a replacement.
func joinedWorker(node *core.Node, vm *compute.Machine) bool {
	if node.UID == "" || node.DeletionTimestamp != nil || node.Spec.ProviderID == "" ||
		node.Labels[machineutils.MachineLabelKey] != vm.Name || node.Labels[centralUIDLabel] != string(vm.UID) {
		return false
	}
	if _, unmanaged := node.Annotations[machineutils.NotManagedByMCM]; unmanaged {
		return false
	}
	if slices.ContainsFunc(node.Spec.Taints, func(t core.Taint) bool { return t.Key == cloudproviderapi.TaintExternalCloudProvider }) {
		return false
	}
	return !slices.ContainsFunc(node.Status.Conditions, func(c core.NodeCondition) bool {
		return c.Type == machineutils.NodeTerminationCondition && c.Status == core.ConditionTrue
	})
}

func (c *Cloud) reportDrain(ctx context.Context, node *core.Node, vm *compute.Machine) {
	if drainReason(vm) == "" || !joinedWorker(node, vm) {
		return
	}
	// A request can change or disappear during address lookup. Only
	// outstanding requests need a second read. Keep metadata available
	// even if this optional check fails.
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	current, err := c.machine(ctx, node)
	if err != nil || current.UID != vm.UID || current.DeletionTimestamp != nil || current.Generation != vm.Generation ||
		current.Labels[provider.ZoneLabel] != vm.Labels[provider.ZoneLabel] || current.Labels[provider.RegionLabel] != vm.Labels[provider.RegionLabel] ||
		!equality.Semantic.DeepEqual(current.Spec.Interfaces, vm.Spec.Interfaces) {
		return
	}
	reason := drainReason(current)
	if reason == "" {
		return
	}
	log.FromContext(ctx).Info("Central is waiting for worker replacement",
		"node", node.Name, "nodeUID", node.UID, "providerID", node.Spec.ProviderID,
		"centralMachineUID", vm.UID, "reason", reason)
}
