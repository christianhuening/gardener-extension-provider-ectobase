// SPDX-License-Identifier: Apache-2.0

package integration_test

import (
	"bytes"
	"io"
	"os/exec"
	"strings"
	"testing"

	resources "github.com/gardener/gardener/pkg/apis/resources/v1alpha1"
	kubeutils "github.com/gardener/gardener/pkg/utils/kubernetes"
	apps "k8s.io/api/apps/v1"
	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const extension = "gardener-extension-provider-ectobase"

func installChart(t *testing.T, seed client.Client, config *rest.Config, namespace string) *rest.Config {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), "helm", "template", "test", "../../charts/provider-ectobase", "--namespace", namespace,
		"--set-string", "image=registry.example.org/extension:v1", "--set-string", "mcmImage=registry.example.org/mcm:v1", "--set", "privateNetworks=true")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("helm template: %v: %s", err, out)
	}
	decoder := yaml.NewYAMLOrJSONDecoder(bytes.NewReader(out), 1024)
	var sawService, sawDeployment bool
	for {
		obj := &unstructured.Unstructured{}
		if err := decoder.Decode(obj); err == io.EOF {
			break
		} else if err != nil {
			t.Fatal(err)
		}
		if obj.GetKind() == "" {
			continue
		}
		switch obj.GetKind() {
		case "Service":
			ports, _, _ := unstructured.NestedSlice(obj.Object, "spec", "ports")
			if obj.GetName() != extension || len(ports) != 1 {
				t.Fatal("webhook service mismatch")
			}
			sawService = true
		case "Deployment":
			spec, _, _ := unstructured.NestedMap(obj.Object, "spec", "template", "spec")
			if spec["serviceAccountName"] != extension {
				t.Fatal("wrong extension service account")
			}
			for _, arg := range []string{"--image=registry.example.org/extension:v1", "--mcm-image=registry.example.org/mcm:v1", "--private-networks=true", "networking.gardener.cloud/to-private-networks"} {
				if !strings.Contains(string(out), arg) {
					t.Errorf("missing %s", arg)
				}
			}
			sawDeployment = true
		}
		if err := seed.Create(t.Context(), obj); err != nil {
			t.Fatalf("creating %s %s: %v", obj.GetKind(), obj.GetName(), err)
		}
	}
	if !sawService || !sawDeployment {
		t.Fatal("missing service or deployment")
	}
	return accountConfig(t, config, namespace, extension)
}

func testMCMPermissions(t *testing.T, seed client.Client, config *rest.Config) {
	t.Helper()
	ctx := t.Context()
	c, err := client.New(config, client.Options{})
	if err != nil {
		t.Fatal(err)
	}
	key := client.ObjectKey{Namespace: shootNS, Name: "machine-controller-manager"}
	labels := map[string]string{"role": key.Name}
	dep := &apps.Deployment{ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace}, Spec: apps.DeploymentSpec{
		Selector: &metav1.LabelSelector{MatchLabels: labels}, Template: core.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: labels}, Spec: core.PodSpec{Containers: []core.Container{{Name: "mcm", Image: "test"}}}},
	}}
	if err := seed.Create(ctx, dep); err != nil {
		t.Fatal(err)
	}
	applyManagedResource(t, seed, "extension-controlplane-seed")
	for _, n := range []int32{0, 1} {
		if err := kubeutils.ScaleDeployment(ctx, c, key, n); err != nil {
			t.Fatalf("scaling MCM: %v", err)
		}
	}
	if err := kubeutils.ScaleDeployment(ctx, c, client.ObjectKey{Namespace: shootNS, Name: "kube-apiserver"}, 0); !apierrors.IsForbidden(err) {
		t.Fatalf("unexpected permission to scale a control plane: %v", err)
	}
	if err := c.List(ctx, &core.PodList{}, client.InNamespace(shootNS)); err != nil {
		t.Fatal(err)
	}
	for _, ns := range []string{shootNS, "tenant"} {
		err := c.Delete(ctx, &core.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "missing"}})
		if (ns == shootNS && !apierrors.IsNotFound(err)) || (ns != shootNS && !apierrors.IsForbidden(err)) {
			t.Errorf("unexpected pod removal rights in %s: %v", ns, err)
		}
	}
}

// The test API has no gardener-resource-manager. Install its inputs directly.
func applyManagedResource(t *testing.T, seed client.Client, name string) {
	t.Helper()
	ctx := t.Context()
	mr := &resources.ManagedResource{}
	if err := seed.Get(ctx, client.ObjectKey{Namespace: shootNS, Name: name}, mr); err != nil {
		t.Fatal(err)
	}
	secret := &core.Secret{}
	if err := seed.Get(ctx, client.ObjectKey{Namespace: shootNS, Name: mr.Spec.SecretRefs[0].Name}, secret); err != nil {
		t.Fatal(err)
	}
	for _, data := range secret.Data {
		obj := &unstructured.Unstructured{}
		if err := obj.UnmarshalJSON(data); err != nil {
			t.Fatal(err)
		}
		if err := seed.Create(ctx, obj); err != nil {
			t.Fatal(err)
		}
	}
}
