// SPDX-License-Identifier: Apache-2.0

package integration_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	evpn "github.com/ectobase/ectobase-provider-evpn/api/v1alpha1"
	evpncontroller "github.com/ectobase/ectobase-provider-evpn/pkg/controller"
	compute "github.com/ectobase/ectobase/api/compute/v1alpha1"
	networking "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimeapi "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/fake"
	"github.com/ectobase/ectobase/pkg/networkprovider"
	"github.com/ectobase/ectobase/pkg/providercell"
	"github.com/ectobase/ectobase/pkg/sim"
	core "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
)

const evpnAccount = "ectobase-evpn-controller"

func evpnPlugin() sim.Network {
	return sim.Network{Plugin: evpncontroller.DefaultPlugin, ServiceAccount: evpnAccount, SimulatedHostPlugin: true,
		Capabilities: map[string]string{evpn.LabelFabric: evpncontroller.DefaultFabric}}
}

func installEVPN(ctx context.Context, t *testing.T, api client.Client, cellName string) {
	t.Helper()
	must(t, api.Create(ctx, &core.Namespace{ObjectMeta: metav1.ObjectMeta{Name: evpncontroller.DefaultNamespace}}))
	raw, err := os.ReadFile(filepath.Join(os.Getenv("EVPN_DIR"), "deploy", "rbac", "ectobase-evpn-controller.yaml"))
	must(t, err)
	for _, obj := range rbacObjects(t, raw) {
		// The simulator registers this identity and limits it to its plugin.
		if obj.GetKind() == "ServiceAccount" && obj.GetName() == evpnAccount && obj.GetNamespace() == runtimeapi.ProviderNamespace {
			continue
		}
		must(t, api.Create(ctx, obj))
	}
	cell := &compute.ComputeCell{}
	must(t, api.Get(ctx, client.ObjectKey{Name: cellName}, cell))
	patch := client.MergeFrom(cell.DeepCopy())
	metav1.SetMetaDataLabel(&cell.ObjectMeta, evpn.LabelFabric, evpncontroller.DefaultFabric)
	must(t, api.Patch(ctx, cell, patch))
	must(t, api.Create(ctx, &networking.NetworkAttachmentClass{ObjectMeta: metav1.ObjectMeta{Name: "evpn"},
		Spec: networking.NetworkAttachmentClassSpec{Plugin: evpncontroller.DefaultPlugin}}))
}

// Run the real Network reconciler and grant hooks with the provider's RBAC.
// Keep host operations in memory. This test never starts a BGP speaker.
func startEVPN(ctx context.Context, t *testing.T, env *sim.Env, api client.Client, n *evpn.Network) {
	t.Helper()
	installEVPN(ctx, t, api, env.Cells()[0].Name())
	provider := env.Provider(evpncontroller.DefaultPlugin)
	cfg, err := provider.Config()
	must(t, err)
	mgr, err := ctrl.NewManager(cfg, ctrl.Options{Scheme: evpncontroller.Scheme(), Metrics: metricsserver.Options{BindAddress: "0"}})
	must(t, err)
	direct, err := client.New(cfg, client.Options{Scheme: mgr.GetScheme()})
	must(t, err)
	hooks := &evpncontroller.Hooks{Client: direct, Reader: direct, Fabric: evpncontroller.DefaultFabric, Machines: evpncontroller.MachineReader{Reader: direct}}
	reconciler := &evpncontroller.NetworkReconciler{Client: mgr.GetClient(), Reader: direct, Hooks: hooks,
		VNIs: evpncontroller.VNIRange{First: 10000, Last: 10099}, FabricMTU: 1450, CollectInterval: time.Second}
	must(t, reconciler.SetupWithManager(mgr))
	runtime := fake.NewNetworkRuntime()
	service, err := networkprovider.New(networkprovider.Options{
		Plugin: evpncontroller.DefaultPlugin, Hooks: hooks, Config: cfg, Cells: providercell.New(provider.Cells()),
		NetworkRuntime: fake.Serve(t, runtime.Register), ResyncInterval: time.Second, DisableLeaderElection: true,
	})
	must(t, err)
	must(t, mgr.Add(service))
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- mgr.Start(runCtx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("EVPN controller failed: %v", err)
			}
		case <-time.After(15 * time.Second):
			t.Error("EVPN controller failed to stop")
		}
	})
	must(t, api.Create(ctx, n))
	err = wait.PollUntilContextTimeout(ctx, 250*time.Millisecond, 30*time.Second, true, func(ctx context.Context) (bool, error) {
		if err := api.Get(ctx, client.ObjectKeyFromObject(n), n); err != nil {
			return false, err
		}
		return n.Status.VNI != 0 && meta.IsStatusConditionTrue(n.Status.Conditions, evpn.ConditionReady), nil
	})
	if err != nil {
		t.Fatalf("EVPN Network did not receive a VNI: %v", err)
	}
}
