// SPDX-License-Identifier: Apache-2.0

package controlplane_test

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/gardener/gardener/extensions/pkg/controller"
	garden "github.com/gardener/gardener/pkg/apis/core/v1beta1"
	constants "github.com/gardener/gardener/pkg/apis/core/v1beta1/constants"
	ext "github.com/gardener/gardener/pkg/apis/extensions/v1alpha1"
	resources "github.com/gardener/gardener/pkg/apis/resources/v1alpha1"
	"github.com/go-logr/logr"
	apps "k8s.io/api/apps/v1"
	core "k8s.io/api/core/v1"
	rbac "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/christianhuening/gardener-extension-provider-ectobase/pkg/controlplane"
)

const namespace = "shoot--demo--test"

func fixture(t *testing.T) (client.Client, *ext.ControlPlane, *controller.Cluster) {
	t.Helper()
	scheme := runtime.NewScheme()
	for _, register := range []func(*runtime.Scheme) error{apps.AddToScheme, core.AddToScheme, resources.AddToScheme, ext.AddToScheme} {
		if err := register(scheme); err != nil {
			t.Fatal(err)
		}
	}
	cp := &ext.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "test", Namespace: namespace}, Spec: ext.ControlPlaneSpec{
		DefaultSpec: ext.DefaultSpec{Type: "ectobase"}, SecretRef: core.SecretReference{Name: "cloudprovider", Namespace: namespace},
		InfrastructureProviderStatus: &runtime.RawExtension{Raw: []byte(`{"apiVersion":"ectobase.provider.extensions.gardener.cloud/v1alpha1","kind":"InfrastructureStatus","namespace":"tenant","network":"blue","networkUID":"net-uid","networkClass":"evpn","managed":false,"mtu":1450}`)}}}
	cl := &controller.Cluster{ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{constants.AnnotationKeyGenericTokenKubeconfigSecretName: "generic-v2"}}, Shoot: &garden.Shoot{ObjectMeta: metav1.ObjectMeta{UID: "shoot-a"}}}
	creds := &core.Secret{ObjectMeta: metav1.ObjectMeta{Name: "cloudprovider", Namespace: namespace}, Data: map[string][]byte{"endpoint": []byte("https://central.example.org"), "namespace": []byte("tenant"), "token": []byte("sensitive"), "nodeToken": []byte("restricted"), "bootstrapPassword": []byte("do-not-disclose")}}
	return fake.NewClientBuilder().WithScheme(scheme).WithObjects(cp, creds).Build(), cp, cl
}

func rendered(t *testing.T, c client.Client, name string) map[string][]byte {
	t.Helper()
	mr := &resources.ManagedResource{}
	if err := c.Get(t.Context(), client.ObjectKey{Namespace: namespace, Name: name}, mr); err != nil {
		t.Fatal(err)
	}
	if len(mr.Spec.SecretRefs) != 1 {
		t.Fatalf("expected one manifest Secret, got %v", mr.Spec.SecretRefs)
	}
	s := &core.Secret{}
	if err := c.Get(t.Context(), client.ObjectKey{Namespace: namespace, Name: mr.Spec.SecretRefs[0].Name}, s); err != nil {
		t.Fatal(err)
	}
	return s.Data
}

func TestHostedControlPlane(t *testing.T) {
	seed, cp, c := fixture(t)
	a := &controlplane.Actuator{InstallationNamespace: "extension-provider-ectobase", Seed: seed, Image: "registry.example.org/extension:v1"}
	for range 2 {
		if requeue, err := a.Reconcile(t.Context(), logr.Discard(), cp, c); err != nil || requeue {
			t.Fatalf("unexpected requeue or error %v", err)
		}
	}
	var dep apps.Deployment
	data := rendered(t, seed, "extension-controlplane-seed")["deployment.json"]
	if err := json.Unmarshal(data, &dep); err != nil {
		t.Fatal(err)
	}
	pod := dep.Spec.Template.Spec
	if ptr.Deref(dep.Spec.Replicas, 0) != 1 || ptr.Deref(pod.AutomountServiceAccountToken, true) || len(pod.Containers) != 1 || pod.Containers[0].Image != a.Image {
		t.Fatal("unexpected cloud controller deployment")
	}
	for _, required := range []string{"--mode=nodes", "--shoot-uid=shoot-a", "--network-uid=net-uid", "nodeToken", "generic-v2", "shoot-access-cloud-controller-manager", "to-kube-apiserver-tcp-443"} {
		if !strings.Contains(string(data), required) {
			t.Errorf("missing %s", required)
		}
	}
	for _, forbidden := range []string{"sensitive", "restricted", "do-not-disclose", "bootstrapPassword"} {
		if strings.Contains(string(data), forbidden) {
			t.Error("credential leaked")
		}
	}
	access := &core.Secret{}
	if err := seed.Get(t.Context(), client.ObjectKey{Namespace: namespace, Name: "shoot-access-cloud-controller-manager"}, access); err != nil || access.Annotations[resources.ServiceAccountName] != "cloud-controller-manager" {
		t.Fatal("missing Shoot access request")
	}
	rb := rendered(t, seed, "extension-controlplane-shoot")
	role := &rbac.ClusterRole{}
	binding := &rbac.ClusterRoleBinding{}
	if err := json.Unmarshal(rb["role.json"], role); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(rb["binding.json"], binding); err != nil {
		t.Fatal(err)
	}
	if len(role.Rules) == 0 || role.Name != binding.RoleRef.Name || binding.Subjects[0].Namespace != "kube-system" || binding.Subjects[0].Name != access.Annotations[resources.ServiceAccountName] {
		t.Fatal("Shoot controller has no matching grant")
	}
	if strings.Contains(string(rb["role.json"]), "secrets") || strings.Contains(string(rb["role.json"]), "delete") {
		t.Error("excessive Shoot RBAC")
	}
}

func TestControlPlaneHibernationAndMigration(t *testing.T) {
	seed, cp, c := fixture(t)
	ctx := t.Context()
	a := &controlplane.Actuator{InstallationNamespace: "extension-provider-ectobase", Seed: seed, Image: "registry.example.org/extension:v1"}
	c.Shoot.Spec.Hibernation = &garden.Hibernation{Enabled: ptr.To(true)}
	api := &apps.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "kube-apiserver", Namespace: namespace}, Spec: apps.DeploymentSpec{Replicas: ptr.To[int32](1)}}
	if err := seed.Create(ctx, api); err != nil {
		t.Fatal(err)
	}
	replicas := func(want int32, requeue bool) {
		t.Helper()
		if got, err := a.Reconcile(ctx, logr.Discard(), cp, c); err != nil || got != requeue {
			t.Fatalf("expected requeue %t, got %t: %v", requeue, got, err)
		}
		var dep apps.Deployment
		if err := json.Unmarshal(rendered(t, seed, "extension-controlplane-seed")["deployment.json"], &dep); err != nil || ptr.Deref(dep.Spec.Replicas, -1) != want {
			t.Fatalf("expected replicas %d: %v", want, err)
		}
	}
	replicas(1, true)
	api.Spec.Replicas = ptr.To[int32](0)
	if err := seed.Update(ctx, api); err != nil {
		t.Fatal(err)
	}
	replicas(0, false)
	c.Shoot.Spec.Hibernation = nil
	replicas(1, false)
	if err := a.Migrate(ctx, logr.Discard(), cp, c); err != nil {
		t.Fatal(err)
	}
	list := &resources.ManagedResourceList{}
	if err := seed.List(ctx, list); err != nil || len(list.Items) != 0 {
		t.Fatal("managed resources remain after migration")
	}
	if _, err := a.Restore(ctx, logr.Discard(), cp, c); err != nil {
		t.Fatal(err)
	}
	if err := a.Delete(ctx, logr.Discard(), cp, c); err != nil {
		t.Fatal(err)
	}
	if err := a.ForceDelete(ctx, logr.Discard(), cp, c); err != nil {
		t.Fatal(err)
	}
	if err := seed.Get(ctx, client.ObjectKey{Namespace: namespace, Name: "cloudprovider"}, &core.Secret{}); err != nil {
		t.Fatal("deleted credentials")
	}
	if err := seed.Get(ctx, client.ObjectKey{Namespace: namespace, Name: "shoot-access-cloud-controller-manager"}, &core.Secret{}); !apierrors.IsNotFound(err) {
		t.Fatal("shoot access still present")
	}
}
