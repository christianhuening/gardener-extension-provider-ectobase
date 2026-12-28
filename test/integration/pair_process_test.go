// SPDX-License-Identifier: Apache-2.0

package integration_test

import (
	"context"
	"encoding/json"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"

	mcm "github.com/gardener/gardener/pkg/component/nodemanagement/machinecontrollermanager"
	fakesecrets "github.com/gardener/gardener/pkg/utils/secrets/manager/fake"
	admission "k8s.io/api/admissionregistration/v1"
	apps "k8s.io/api/apps/v1"
	core "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/client-go/tools/clientcmd/api"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
)

func startShoot(t *testing.T) (client.Client, *rest.Config) {
	t.Helper()
	cfg, err := startAPI(t, &envtest.Environment{})
	must(t, err)
	c, err := client.New(cfg, client.Options{})
	must(t, err)
	return c, cfg
}

func startController(t *testing.T, binary string, control, target *rest.Config, args []string) func() {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	must(t, err)
	port := listener.Addr().(*net.TCPAddr).Port
	must(t, listener.Close())
	// Substitute the mounted kubeconfigs and bind the metrics port to loopback.
	local := map[string]string{
		"--control-kubeconfig": kubeconfig(t, control),
		"--target-kubeconfig":  kubeconfig(t, target),
		"--port":               strconv.Itoa(port),
	}
	for i, arg := range args {
		key, _, _ := strings.Cut(arg, "=")
		if value, ok := local[key]; ok {
			args[i] = key + "=" + value
			delete(local, key)
		}
	}
	if len(local) > 0 {
		t.Fatal("MCM must specify both kubeconfigs and its metrics port")
	}
	args = append(args, "--address=127.0.0.1")
	ctx, cancel := context.WithCancel(t.Context())
	cmd := exec.CommandContext(ctx, binary, args...)
	cmd.Env = []string{"HOME=" + t.TempDir(), "TMPDIR=" + t.TempDir()}
	if err := cmd.Start(); err != nil {
		cancel()
		t.Fatal(err)
	}
	stop := sync.OnceFunc(func() {
		cancel()
		if err := cmd.Wait(); err == nil || cmd.ProcessState == nil || cmd.ProcessState.Exited() {
			t.Errorf("%s exited unexpectedly: %v", filepath.Base(binary), err)
		}
	})
	t.Cleanup(stop)
	return stop
}

func kubeconfig(t *testing.T, c *rest.Config) string {
	t.Helper()
	cfg := api.NewConfig()
	cfg.CurrentContext = "test"
	cfg.Contexts["test"] = &api.Context{AuthInfo: "test", Cluster: "test"}
	cfg.Clusters["test"] = &api.Cluster{Server: c.Host, CertificateAuthorityData: c.CAData}
	cfg.AuthInfos["test"] = &api.AuthInfo{Token: c.BearerToken}
	data, err := clientcmd.Write(*cfg)
	must(t, err)
	path := filepath.Join(t.TempDir(), "kubeconfig")
	must(t, os.WriteFile(path, data, 0600))
	return path
}

const mcmName = "machine-controller-manager"

func mcmKey() client.ObjectKey {
	return client.ObjectKey{Namespace: shootNS, Name: mcmName}
}

func mcmDeployment(t *testing.T, seed client.Client, replicas int32) *apps.Deployment {
	t.Helper()
	dep := &apps.Deployment{}
	must(t, seed.Get(t.Context(), mcmKey(), dep))
	if dep.Spec.Replicas == nil || *dep.Spec.Replicas != replicas {
		t.Fatalf("expected %d desired MCM replicas", replicas)
	}
	return dep
}

// Reuse the Shoot's MCM role and ServiceAccount when restoring on a new seed.
func installShootMCM(t *testing.T, seed, target client.Client) {
	t.Helper()
	ctx := t.Context()
	applyManagedResource(t, seed, target, "shoot-core-machine-controller-manager")
	must(t, target.Create(ctx, &core.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: mcmName, Namespace: metav1.NamespaceSystem}}))
}

// Submit gardenlet's Deployment to the extension's TLS webhook.
func installMCM(t *testing.T, seed client.Client, port int, hook admission.MutatingWebhook, replicas int32) {
	t.Helper()
	ctx := t.Context()

	must(t, seed.Create(ctx, &core.Secret{ObjectMeta: metav1.ObjectMeta{Name: "generic-token-kubeconfig", Namespace: shootNS}}))
	deployer := mcm.New(seed, shootNS, fakesecrets.New(seed, shootNS), mcm.Values{Image: "registry.example.org/mcm:v1", Replicas: replicas})
	must(t, deployer.Deploy(ctx))
	dep := mcmDeployment(t, seed, replicas)
	dep.APIVersion = apps.SchemeGroupVersion.String()
	dep.Kind = "Deployment"
	raw, err := json.Marshal(dep)
	must(t, err)
	patch := admitDeployment(t, port, hook, raw)
	must(t, seed.Patch(ctx, dep, client.RawPatch(types.JSONPatchType, patch)))
}

// Envtest has no kubelet. Start fresh processes from the live Deployment
// when gardenlet requests one replica and stop them once it reaches zero.
func startMCM(t *testing.T, seed client.Client, seedConfig, targetConfig *rest.Config) func() {
	t.Helper()
	dep := mcmDeployment(t, seed, 1)
	control := accountConfig(t, seedConfig, shootNS, mcmName)
	shoot := accountConfig(t, targetConfig, metav1.NamespaceSystem, mcmName)
	if len(dep.Spec.Template.Spec.Containers) != 2 {
		t.Fatal("expected MCM and the provider")
	}
	var stopParent, stopProvider func()
	for _, container := range dep.Spec.Template.Spec.Containers {
		switch container.Name {
		case mcmName:
			stopParent = startController(t, os.Getenv("ECTOBASE_TEST_MCM"), control, shoot, container.Command[1:])
		case "machine-controller-manager-provider-ectobase":
			stopProvider = startController(t, os.Getenv("ECTOBASE_TEST_DRIVER"), control, shoot, container.Args)
		default:
			t.Fatalf("unexpected MCM container %s", container.Name)
		}
	}

	if stopParent == nil || stopProvider == nil {
		t.Fatal("missing parent MCM or provider")
	}
	return func() {
		stopProvider()
		stopParent()
	}
}
