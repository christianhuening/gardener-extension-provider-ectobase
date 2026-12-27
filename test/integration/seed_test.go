// SPDX-License-Identifier: Apache-2.0

package integration_test

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	evpn "github.com/ectobase/ectobase-provider-evpn/api/v1alpha1"
	compute "github.com/ectobase/ectobase/api/compute/v1alpha1"
	"github.com/gardener/gardener/extensions/pkg/controller"
	"github.com/gardener/gardener/pkg/extensions"
	machine "github.com/gardener/machine-controller-manager/pkg/apis/machine/v1alpha1"
	admission "k8s.io/api/admissionregistration/v1"
	coordination "k8s.io/api/coordination/v1"
	core "k8s.io/api/core/v1"
	apiext "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/wait"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	"github.com/christianhuening/gardener-extension-provider-ectobase/pkg/manager"
)

func TestSeed(t *testing.T) {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("use make integration with setup-envtest")
	}
	dir := filepath.Join(os.Getenv("GARDENER_DIR"), "example", "seed-crds")
	paths := []string{filepath.Join(os.Getenv("EVPN_DIR"), "config", "crd", "bases", "evpn.ectobase.dev_networks.yaml"), filepath.Join(os.Getenv("EVPN_DIR"), "config", "crd", "bases", "evpn.ectobase.dev_networkleases.yaml")}
	// ShootState captures references from all seed extension kinds.
	for _, crd := range []string{
		"extensions.gardener.cloud_clusters", "extensions.gardener.cloud_infrastructures", "extensions.gardener.cloud_controlplanes",
		"extensions.gardener.cloud_workers", "extensions.gardener.cloud_operatingsystemconfigs", "extensions.gardener.cloud_backupentries",
		"extensions.gardener.cloud_containerruntimes", "extensions.gardener.cloud_dnsrecords", "extensions.gardener.cloud_extensions",
		"extensions.gardener.cloud_networks", "extensions.gardener.cloud_selfhostedshootexposures", "resources.gardener.cloud_managedresources",
		"machine.sapcloud.io_machineclasses", "machine.sapcloud.io_machines", "machine.sapcloud.io_machinesets",
		"machine.sapcloud.io_machinedeployments", "autoscaling.k8s.io_verticalpodautoscalers",
	} {
		paths = append(paths, filepath.Join(dir, "10-crd-"+crd+".yaml"))
	}
	testEnv := &envtest.Environment{CRDs: []*apiext.CustomResourceDefinition{machineFixture()}, CRDDirectoryPaths: paths, ErrorIfCRDPathMissing: true}
	config, err := testEnv.Start()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := testEnv.Stop(); err != nil {
			t.Error(err)
		}
	})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{controller.AddToScheme, evpn.AddToScheme, compute.AddToScheme, machine.AddToScheme} {
		if err := add(scheme); err != nil {
			t.Fatal(err)
		}
	}
	metav1.AddToGroupVersion(scheme, machine.SchemeGroupVersion)
	seed, err := client.New(config, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatal(err)
	}
	const ns = "extension-provider-ectobase"
	if err := seed.Create(ctx, &core.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}); err != nil {
		t.Fatal(err)
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := l.Addr().(*net.TCPAddr).Port
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	opts := manager.Options{Image: "registry.example.org/extension:v1", MCMImage: "registry.example.org/mcm:v1", Namespace: ns, HealthAddress: "0", WebhookHost: "127.0.0.1", WebhookPort: port, CertDir: t.TempDir()}
	restricted := installChart(t, seed, config, ns)
	go func() { done <- opts.Run(ctx, restricted) }()
	defer func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("manager returned %v", err)
			}
		case <-time.After(10 * time.Second):
			t.Error("manager failed to stop")
		}
	}()
	var webhook admission.MutatingWebhook
	if err := wait.PollUntilContextTimeout(ctx, 250*time.Millisecond, 30*time.Second, true, func(ctx context.Context) (bool, error) {
		select {
		case err := <-done:
			done <- err
			return false, err
		default:
		}
		lease := &coordination.Lease{}
		if err := seed.Get(ctx, client.ObjectKey{Namespace: ns, Name: extensions.HeartBeatResourceName}, lease); err != nil {
			return false, client.IgnoreNotFound(err)
		}
		hooks := &admission.MutatingWebhookConfigurationList{}
		if err := seed.List(ctx, hooks); err != nil {
			return false, err
		}
		for _, config := range hooks.Items {
			for _, hook := range config.Webhooks {
				service := hook.ClientConfig.Service
				owner := metav1.GetControllerOf(&config)
				if owner != nil && owner.Kind == "Namespace" && owner.Name == ns && owner.UID != "" && service != nil && service.Namespace == ns && service.Name == "gardener-extension-provider-ectobase" && len(hook.ClientConfig.CABundle) > 0 && hook.NamespaceSelector != nil && hook.ObjectSelector != nil {
					webhook = hook
					return true, nil
				}
			}
		}
		return false, nil
	}); err != nil {
		t.Fatalf("expected heartbeat and CA-backed seed webhook: %v", err)
	}

	t.Run("registration", func(t *testing.T) {
		if webhook.ClientConfig.Service.Port == nil || *webhook.ClientConfig.Service.Port != 443 {
			t.Fatal("unexpected webhook service port")
		}
	})
	t.Run("controllers", func(t *testing.T) {
		testReconciliation(t, seed, config, restricted)
		testAdmission(t, port, webhook)
	})
}
