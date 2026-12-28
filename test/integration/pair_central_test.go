// SPDX-License-Identifier: Apache-2.0

package integration_test

import (
	"context"
	"encoding/json"
	"encoding/pem"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	evpn "github.com/ectobase/ectobase-provider-evpn/api/v1alpha1"
	evpncontroller "github.com/ectobase/ectobase-provider-evpn/pkg/controller"
	runtimeapi "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storage "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/pkg/sim"
	registryserver "github.com/google/go-containerregistry/pkg/registry"
	auth "k8s.io/api/authentication/v1"
	core "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
)

type tenant struct {
	registry *httptest.Server
	api      client.Client
	network  *evpn.Network
	cell     string
	secret   *core.Secret
}

func startCentral(ctx context.Context, t *testing.T) tenant {
	t.Helper()
	dir := os.Getenv("ECTOBASE_TEST_DIR")
	if dir == "" {
		dir = filepath.Join(t.TempDir(), "sim")
	} else {
		// Short paths keep the simulator's UNIX sockets within platform limits.
		// Never reuse or remove a pre-existing directory.
		must(t, os.Mkdir(dir, 0700))
		t.Cleanup(func() {
			if err := os.RemoveAll(dir); err != nil {
				t.Error(err)
			}
		})
	}
	env, err := sim.Start(ctx, sim.Options{Cells: 1, HostsPerCell: 1, Dir: dir, Networks: []sim.Network{evpnPlugin()}})
	must(t, err)
	t.Cleanup(func() {
		if err := env.Stop(); err != nil {
			t.Error(err)
		}
	})
	cfg := env.Central().Config()
	_, err = envtest.InstallCRDs(cfg, envtest.CRDInstallOptions{Paths: evpnCRDs("networkvniclaims", "networkaddressclaims"), ErrorIfPathMissing: true})
	must(t, err)
	scheme := evpncontroller.Scheme()
	must(t, storage.AddToScheme(scheme))
	must(t, runtimeapi.AddToScheme(scheme))
	api, err := client.New(cfg, client.Options{Scheme: scheme})
	must(t, err)
	const ns = "tenant-a"
	must(t, api.Create(ctx, &core.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}))
	installTenantRole(t, api, filepath.Join(os.Getenv("MCM_PROVIDER_DIR"), "example", "central-rbac.yaml"), ns)
	installTenantRole(t, api, "../../example/central-rbac.yaml", ns)
	machines := accountConfig(t, cfg, ns, "gardener-machines")
	nodes := accountConfig(t, cfg, ns, "gardener-nodes")

	n := &evpn.Network{ObjectMeta: metav1.ObjectMeta{Name: "blue", Namespace: ns}, Spec: evpn.NetworkSpec{CIDR: "10.12.0.0/24"}}
	startEVPN(ctx, t, env, api, n)

	registry := bootstrapRegistry(t)
	host := strings.TrimPrefix(registry.URL, "https://")
	for name, h := range map[string]string{"bootstrap-reader": host, "guest-reader": "registry.example.org"} {
		data, err := json.Marshal(map[string]any{"auths": map[string]any{h: map[string]string{"username": "reader", "password": "pull-only"}}})
		must(t, err)
		must(t, api.Create(ctx, &core.Secret{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns}, Type: core.SecretTypeDockerConfigJson, Data: map[string][]byte{core.DockerConfigJsonKey: data}}))
	}
	secret := &core.Secret{ObjectMeta: metav1.ObjectMeta{Name: "cloudprovider", Namespace: shootNS}, Data: map[string][]byte{
		"namespace": []byte(ns), "endpoint": []byte(cfg.Host), "caBundle": cfg.CAData,
		"token": []byte(machines.BearerToken), "nodeToken": []byte(nodes.BearerToken),
		"bootstrapRepository": []byte(host + "/private/bootstrap"), "bootstrapUsername": []byte("writer"), "bootstrapPassword": []byte("password"),
		"bootstrapPullSecret": []byte("bootstrap-reader"), "bootstrapCA": pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: registry.Certificate().Raw}),
	}}
	return tenant{registry: registry, api: api, network: n, cell: env.Cells()[0].Name(), secret: secret}
}

func bootstrapRegistry(t *testing.T) *httptest.Server {
	t.Helper()
	handler := registryserver.New(registryserver.Logger(log.New(io.Discard, "", 0)))
	registry := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		user, password, ok := r.BasicAuth()
		reader := user == "reader" && password == "pull-only" && (r.Method == http.MethodGet || r.Method == http.MethodHead)
		writer := user == "writer" && password == "password"
		if !ok || (!reader && !writer) {
			w.Header().Set("WWW-Authenticate", `Basic realm="test"`)
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		handler.ServeHTTP(w, r)
	}))
	t.Cleanup(registry.Close)
	return registry
}

func (c tenant) checkBootstrap(t *testing.T, uid string, want int) {
	t.Helper()
	url := c.registry.URL + "/v2/private/bootstrap/manifests/mcm-" + uid
	req, err := http.NewRequestWithContext(t.Context(), http.MethodHead, url, nil)
	must(t, err)
	req.SetBasicAuth("reader", "pull-only")
	res, err := c.registry.Client().Do(req)
	must(t, err)
	defer res.Body.Close()
	if res.StatusCode != want {
		t.Fatalf("bootstrap manifest returned HTTP %d, want %d", res.StatusCode, want)
	}
}

// Issue new tokens for the target seed. Never copy seed-local metadata or finalizers.
func (c tenant) freshCredentials(ctx context.Context, t *testing.T) *core.Secret {
	t.Helper()
	data := c.secret.DeepCopy().Data
	for k, name := range map[string]string{"nodeToken": "gardener-nodes", "token": "gardener-machines"} {
		sa := &core.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: c.network.Namespace}}
		token := &auth.TokenRequest{}
		must(t, c.api.SubResource("token").Create(ctx, sa, token))
		if token.Status.Token == "" || token.Status.Token == string(data[k]) {
			t.Fatal("expected a fresh service account token")
		}
		data[k] = []byte(token.Status.Token)
	}
	return &core.Secret{ObjectMeta: metav1.ObjectMeta{Name: c.secret.Name, Namespace: shootNS}, Data: data}
}
