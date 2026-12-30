// SPDX-License-Identifier: Apache-2.0

package cloud_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	compute "github.com/ectobase/ectobase/api/compute/v1alpha1"
	"github.com/go-logr/logr/funcr"
	core "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/ectobase/gardener-extension-provider-ectobase/pkg/cloud"
	"github.com/ectobase/machine-controller-manager-provider-ectobase/pkg/provider"
)

func drainingWorker(t *testing.T) (client.Client, *compute.Machine, *core.Node) {
	t.Helper()
	central, vm, _ := tenant(t)
	vm.Generation = 4
	vm.Spec.EvictionStrategy = compute.EvictionStrategyExternal
	vm.Status.Conditions = []metav1.Condition{{
		Type: compute.ConditionEvictionRequested, Status: metav1.ConditionTrue, ObservedGeneration: 4,
		Reason: compute.ReasonHostDrain, Message: "sensitive condition details",
	}}
	if err := central.Update(t.Context(), vm); err != nil {
		t.Fatal(err)
	}
	node := &core.Node{ObjectMeta: metav1.ObjectMeta{Name: vm.Name, UID: "node-uid", Labels: map[string]string{
		"node.gardener.cloud/machine-name":          vm.Name,
		"gardener.ectobase.dev/central-machine-uid": "central-uid",
	}}, Spec: core.NodeSpec{ProviderID: "ectobase://tenant/worker-1/seed-uid"}}
	return central, vm, node
}

func checkDrainIdentity(t *testing.T, line, reason string) {
	t.Helper()
	var record map[string]any
	if err := json.Unmarshal([]byte(line), &record); err != nil {
		t.Fatal(err)
	}
	if record["node"] != "worker-1" || record["nodeUID"] != "node-uid" || record["providerID"] != "ectobase://tenant/worker-1/seed-uid" ||
		record["centralMachineUID"] != "central-uid" || record["reason"] != reason || strings.Contains(line, "sensitive") {
		t.Errorf("expected a pending %s with both machine identities and no condition message", reason)
	}
}

// A restarted cloud controller refreshes initialized Nodes on its first status sweep.
func TestCloudNodeControllerReportsPendingDrain(t *testing.T) {
	central, _, node := drainingWorker(t)
	shoot := fake.NewSimpleClientset(node)
	reports := make(chan string, 1)
	logger := funcr.NewJSON(func(line string) {
		if strings.Contains(line, "HostDrain") {
			select {
			case reports <- line:
			default:
			}
		}
	}, funcr.Options{})
	ctx, cancel := context.WithCancel(log.IntoContext(t.Context(), logger))
	done := make(chan error, 1)
	go func() { done <- cloud.New(central, "shoot-a", network).Run(ctx, shoot) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
	select {
	case line := <-reports:
		checkDrainIdentity(t, line, "HostDrain")
	case <-time.After(5 * time.Second):
		t.Error("initialized Node refresh did not report the outstanding HostDrain")
	}
}

// Diagnostic output is best effort. A valid metadata lookup still succeeds.
func checkDrainReport(t *testing.T, central client.Reader, node *core.Node, want string) {
	t.Helper()
	var records []string
	logger := funcr.NewJSON(func(line string) { records = append(records, line) }, funcr.Options{})
	ctx := log.IntoContext(t.Context(), logger)
	metadata, err := cloud.New(central, "shoot-a", network).InstanceMetadata(ctx, node)
	if err != nil || metadata == nil || metadata.ProviderID != "ectobase://tenant/worker-1/seed-uid" {
		t.Fatalf("valid metadata lookup failed: %v", err)
	}
	if want == "" {
		if len(records) != 0 {
			t.Errorf("got %d diagnostic records, want none", len(records))
		}
		return
	}
	if len(records) != 1 {
		t.Fatalf("expected one %s diagnostic, got %d records", want, len(records))
	}
	checkDrainIdentity(t, records[0], want)
}

func TestReportOnlyCurrentExternalDrains(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*compute.Machine)
		want   string
	}{
		{"cell", func(m *compute.Machine) { m.Status.Conditions[0].Reason = compute.ReasonCellDrain }, "CellDrain"},
		{"withdrawn", func(m *compute.Machine) { m.Status.Conditions = nil }, ""},
		{"false", func(m *compute.Machine) { m.Status.Conditions[0].Status = metav1.ConditionFalse }, ""},
		{"stale", func(m *compute.Machine) { m.Generation++ }, ""},
		{"unobserved", func(m *compute.Machine) { m.Generation = 0; m.Status.Conditions[0].ObservedGeneration = 0 }, ""},
		{"ordinary", func(m *compute.Machine) { m.Spec.EvictionStrategy = "" }, ""},
		{"unrecognized", func(m *compute.Machine) { m.Status.Conditions[0].Reason = "LostHost" }, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			central, vm, node := drainingWorker(t)
			tc.change(vm)
			if err := central.Update(t.Context(), vm); err != nil {
				t.Fatal(err)
			}
			checkDrainReport(t, central, node, tc.want)
		})
	}
}

func TestDrainRequiresAnInitializedWorker(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*core.Node)
	}{
		{"no Central UID", func(n *core.Node) { delete(n.Labels, "gardener.ectobase.dev/central-machine-uid") }},
		{"same name and provider ID, different VM", func(n *core.Node) { n.Labels["gardener.ectobase.dev/central-machine-uid"] = "previous-vm" }},
		{"wrong backlink", func(n *core.Node) { n.Labels["node.gardener.cloud/machine-name"] = "elsewhere" }},
		{"no provider ID", func(n *core.Node) { n.Spec.ProviderID = "" }},
		{"no Node UID", func(n *core.Node) { n.UID = "" }},
		{"deleting", func(n *core.Node) { now := metav1.Now(); n.DeletionTimestamp = &now }},
		{"uninitialized", func(n *core.Node) {
			n.Spec.Taints = []core.Taint{{Key: "node.cloudprovider.kubernetes.io/uninitialized", Effect: core.TaintEffectNoSchedule}}
		}},
		{"unmanaged", func(n *core.Node) {
			n.Annotations = map[string]string{"node.machine.sapcloud.io/not-managed-by-mcm": ""}
		}},
		{"terminating", func(n *core.Node) {
			n.Status.Conditions = []core.NodeCondition{{Type: "Terminating", Status: core.ConditionTrue}}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			central, _, node := drainingWorker(t)
			tc.change(node)
			checkDrainReport(t, central, node, "")
		})
	}
}

// Central can change its answer while the node controller resolves the address.
type changingMachine struct {
	client.Reader
	afterAddress bool
	change       func(*compute.Machine)
}

func (r *changingMachine) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if err := r.Reader.Get(ctx, key, obj, opts...); err != nil {
		return err
	}
	vm, machine := obj.(*compute.Machine)
	if !machine {
		r.afterAddress = true
	} else if r.afterAddress {
		if r.change == nil {
			return errors.New("sensitive API response")
		}
		r.change(vm)
	}
	return nil
}

func TestDrainDuringAddressLookup(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*compute.Machine)
		want   string
	}{
		{"withdrawn", func(m *compute.Machine) { m.Status.Conditions = nil }, ""},
		{"replaced", func(m *compute.Machine) { m.UID = "new-uid" }, ""},
		{"deleting", func(m *compute.Machine) { now := metav1.Now(); m.DeletionTimestamp = &now }, ""},
		{"owner changed", func(m *compute.Machine) { m.Labels[provider.ClusterLabel] = "other-shoot" }, ""},
		{"topology changed", func(m *compute.Machine) { m.Labels[provider.ZoneLabel] = "other-zone" }, ""},
		{"network changed", func(m *compute.Machine) { m.Spec.Interfaces = nil }, ""},
		{"generation changed", func(m *compute.Machine) {
			m.Generation++
			m.Status.Conditions[0].ObservedGeneration++
		}, ""},
		{"read failed", nil, ""},
		{"now a cell drain", func(m *compute.Machine) { m.Status.Conditions[0].Reason = compute.ReasonCellDrain }, "CellDrain"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			central, _, node := drainingWorker(t)
			changing := &changingMachine{Reader: central, change: tc.change}
			checkDrainReport(t, changing, node, tc.want)
		})
	}
}

func TestDrainRequiresVerifiedMetadata(t *testing.T) {
	for _, failure := range []string{"foreign Shoot", "wrong provider ID", "address lookup"} {
		t.Run(failure, func(t *testing.T) {
			central, _, node := drainingWorker(t)
			var reader client.Reader = central
			shoot := "shoot-a"
			switch failure {
			case "foreign Shoot":
				shoot = "other"
			case "wrong provider ID":
				node.Spec.ProviderID = "ectobase://tenant/worker-1/different"
			case "address lookup":
				reader = failingReader{Reader: central, resource: "lease", err: errors.New("sensitive API response")}
			}
			reported := false
			logger := funcr.NewJSON(func(string) { reported = true }, funcr.Options{})
			ctx := log.IntoContext(t.Context(), logger)
			metadata, err := cloud.New(reader, shoot, network).InstanceMetadata(ctx, node)
			if err == nil || metadata != nil || reported || strings.Contains(err.Error(), "sensitive") {
				t.Fatal("unverified worker should return a safe error without a drain report")
			}
		})
	}
}
