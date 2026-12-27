// SPDX-License-Identifier: Apache-2.0

package integration_test

import (
	"bytes"
	"io"
	"os/exec"
	"strings"
	"testing"

	auth "k8s.io/api/authentication/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/client-go/kubernetes"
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
	cs, err := kubernetes.NewForConfig(config)
	if err != nil {
		t.Fatal(err)
	}
	token, err := cs.CoreV1().ServiceAccounts(namespace).CreateToken(t.Context(), extension, &auth.TokenRequest{}, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	restricted := rest.AnonymousClientConfig(config)
	restricted.BearerToken = token.Status.Token
	return restricted
}
