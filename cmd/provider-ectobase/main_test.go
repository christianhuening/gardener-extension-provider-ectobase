// SPDX-License-Identifier: Apache-2.0

package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestProjectedCentralCredentials(t *testing.T) {
	dir := t.TempDir()
	for key, value := range map[string]string{"namespace": "tenant", "endpoint": "https://central.example.org", "token": "read-only"} {
		if err := os.WriteFile(filepath.Join(dir, key), []byte(value), 0600); err != nil {
			t.Fatal(err)
		}
	}
	config, err := centralConfig(dir, "tenant")
	if err != nil {
		t.Fatal(err)
	}
	if config.Host != "https://central.example.org" || config.BearerTokenFile != filepath.Join(dir, "token") || config.TLSClientConfig.Insecure {
		t.Fatal("expected rotating bearer credentials over TLS")
	}
	if _, err := centralConfig(dir, "other"); err == nil {
		t.Fatal("misdirected credentials")
	}
	if err := os.Remove(filepath.Join(dir, "token")); err != nil {
		t.Fatal(err)
	}
	if _, err := centralConfig(dir, "tenant"); err == nil {
		t.Fatal("missing projected token")
	}
}
func TestRejectInvalidModeAndMissingSettings(t *testing.T) {
	for _, test := range []struct {
		args []string
		want string
	}{{[]string{"--mode=unsupported"}, "mode"}, {[]string{"--mode=nodes"}, "network"}, {nil, "image"}} {
		if err := run(t.Context(), test.args); err == nil || !strings.Contains(err.Error(), test.want) {
			t.Errorf("want %s in %v", test.want, err)
		}
	}
}
