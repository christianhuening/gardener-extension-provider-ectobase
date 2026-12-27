// SPDX-License-Identifier: Apache-2.0

package credentials_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/christianhuening/gardener-extension-provider-ectobase/pkg/credentials"
)

func TestProjectedCentralCredentials(t *testing.T) {
	dir := t.TempDir()
	for key, value := range map[string]string{"namespace": "tenant", "endpoint": "https://central.example.org", "token": "read-only"} {
		if err := os.WriteFile(filepath.Join(dir, key), []byte(value), 0600); err != nil {
			t.Fatal(err)
		}
	}
	config, err := credentials.NodeConfig(dir, "tenant")
	if err != nil {
		t.Fatal(err)
	}
	if config.Host != "https://central.example.org" || config.BearerTokenFile != filepath.Join(dir, "token") || config.TLSClientConfig.Insecure {
		t.Fatal("expected rotating bearer credentials over TLS")
	}
	if _, err := credentials.NodeConfig(dir, "other"); err == nil {
		t.Fatal("misdirected credentials")
	}
	if err := os.Remove(filepath.Join(dir, "token")); err != nil {
		t.Fatal(err)
	}
	if _, err := credentials.NodeConfig(dir, "tenant"); err == nil {
		t.Fatal("missing projected token")
	}
}
