// SPDX-License-Identifier: Apache-2.0

package examples_test

import (
	"bytes"
	"encoding/json"
	"io"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	operator "github.com/gardener/gardener/pkg/apis/operator/v1alpha1"
	apps "k8s.io/api/apps/v1"
	core "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/yaml"
)

// Release CI sets the chart's appVersion from the Git tag. A local chart
// with explicit image overrides can hide a stale default registry path.
func testReleaseReferences(t *testing.T, e operator.Extension) {
	t.Helper()
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("make check requires Helm")
	}
	if e.Spec.Deployment == nil || e.Spec.Deployment.ExtensionDeployment == nil {
		t.Fatal("missing example deployment")
	}
	d := e.Spec.Deployment.ExtensionDeployment
	if d.Helm == nil || d.Helm.OCIRepository == nil || d.Values == nil {
		t.Fatal("expected an OCI chart and explicit image values")
	}
	chart := d.Helm.OCIRepository
	if chart.Tag == nil || chart.Repository == nil {
		t.Fatal("expected a versioned chart in the example")
	}
	const controller = "ghcr.io/ectobase/gardener-extension-provider-ectobase"
	const driver = "ghcr.io/ectobase/machine-controller-manager-provider-ectobase"
	version := *chart.Tag
	if chart.GetURL() != controller+"/charts/provider-ectobase:"+version {
		t.Errorf("unexpected chart reference %q", chart.GetURL())
	}
	var images struct {
		Image    string `json:"image"`
		MCMImage string `json:"mcmImage"`
	}
	if err := json.Unmarshal(d.Values.Raw, &images); err != nil {
		t.Fatal(err)
	}
	if images.Image != controller+":v"+version || !strings.HasPrefix(images.MCMImage, driver+":v") {
		t.Errorf("unexpected example images %q and %q", images.Image, images.MCMImage)
	}

	c := packagedController(t, version)
	if c.Image != images.Image || !slices.Contains(c.Args, "--image="+images.Image) || !slices.Contains(c.Args, "--mcm-image="+images.MCMImage) {
		t.Errorf("packaged chart disagrees with example: %s %v", c.Image, c.Args)
	}
}

func packagedController(t *testing.T, version string) core.Container {
	t.Helper()
	dir := t.TempDir()
	helm := func(args ...string) []byte {
		t.Helper()
		cmd := exec.CommandContext(t.Context(), "helm", args...)
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		out, err := cmd.Output()
		if err != nil {
			t.Fatalf("helm %s: %v: %s", args[0], err, stderr.String())
		}
		return out
	}
	helm("package", "../../charts/provider-ectobase", "--destination", dir, "--version", version, "--app-version", "v"+version)
	out := helm("template", "test", filepath.Join(dir, "provider-ectobase-"+version+".tgz"))
	docs := yaml.NewYAMLOrJSONDecoder(bytes.NewReader(out), 1024)
	for {
		var dep apps.Deployment
		if err := docs.Decode(&dep); err == io.EOF {
			t.Fatal("no extension controller container in chart")
		} else if err != nil {
			t.Fatal(err)
		}
		if dep.Kind != "Deployment" {
			continue
		}
		for _, container := range dep.Spec.Template.Spec.Containers {
			if container.Name == "gardener-extension-provider-ectobase" {
				return container
			}
		}
	}
}
