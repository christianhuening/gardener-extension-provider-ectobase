// SPDX-License-Identifier: Apache-2.0

package webhook_test

import (
	"context"
	"strings"
	"testing"

	"github.com/coreos/go-systemd/v22/unit"
	"github.com/gardener/gardener/extensions/pkg/controller"
	garden "github.com/gardener/gardener/pkg/apis/core/v1beta1"
	apps "k8s.io/api/apps/v1"
	core "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	vpa "k8s.io/autoscaler/vertical-pod-autoscaler/pkg/apis/autoscaling.k8s.io/v1"

	"github.com/christianhuening/gardener-extension-provider-ectobase/pkg/webhook"
)

type gardenContext struct{}

func (gardenContext) GetCluster(context.Context) (*controller.Cluster, error) {
	return &controller.Cluster{Shoot: &garden.Shoot{Spec: garden.ShootSpec{Provider: garden.Provider{Type: "ectobase"}}}}, nil
}

func TestWebhookReinvocation(t *testing.T) {
	ctx := t.Context()
	e := webhook.Ensurer{Image: "registry.example.org/mcm:v1"}
	dep := &apps.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "machine-controller-manager", Namespace: "shoot--demo--test"}}
	pod := &dep.Spec.Template.Spec
	pod.Containers = []core.Container{{Name: "machine-controller-manager", Image: "gardener/mcm"}}
	autoscaler := &vpa.VerticalPodAutoscaler{}
	opts := []*unit.UnitOption{{Section: "Service", Name: "ExecStart", Value: "/usr/bin/kubelet --cloud-provider=old --v=2"}}
	for range 2 {
		if err := e.EnsureMachineControllerManagerDeployment(ctx, gardenContext{}, dep, nil); err != nil {
			t.Fatal(err)
		}
		if err := e.EnsureMachineControllerManagerVPA(ctx, gardenContext{}, autoscaler, nil); err != nil {
			t.Fatal(err)
		}
		var err error
		opts, err = e.EnsureKubeletServiceUnitOptions(ctx, gardenContext{}, nil, opts, nil)
		if err != nil {
			t.Fatal(err)
		}
	}
	if len(pod.Containers) != 2 || pod.Containers[0].Image != "gardener/mcm" || len(pod.Volumes) != 1 || pod.Volumes[0].EmptyDir == nil || pod.Volumes[0].EmptyDir.Medium != core.StorageMediumMemory {
		t.Fatal("sidecar must have one memory-only staging area")
	}
	sidecar := pod.Containers[1]
	if sidecar.Name != "machine-controller-manager-provider-ectobase" || sidecar.Image != e.Image || sidecar.LivenessProbe == nil || len(sidecar.VolumeMounts) != 2 || sidecar.VolumeMounts[1].MountPath != "/tmp" {
		t.Fatal("missing sidecar, target kubeconfig or private temp dir")
	}
	args := strings.Join(sidecar.Args, " ")
	for _, key := range []string{"--namespace=" + dep.Namespace, "--control-kubeconfig=inClusterConfig", "--target-kubeconfig=/var/run/secrets/gardener.cloud/shoot/generic-kubeconfig/kubeconfig", "--port=10259"} {
		if !strings.Contains(args, key) {
			t.Errorf("missing %s in %s", key, args)
		}
	}
	if policies := autoscaler.Spec.ResourcePolicy.ContainerPolicies; len(policies) != 1 || policies[0].ContainerName != sidecar.Name {
		t.Errorf("unexpected VPA policies: %v", policies)
	}
	if cmd := opts[0].Value; !strings.Contains(cmd, "--cloud-provider=external") || strings.Count(cmd, "--cloud-provider=") != 1 || !strings.Contains(cmd, "--v=2") {
		t.Errorf("wrong kubelet options: %v", cmd)
	}
}

func TestPrivateEgressIsOptInEvenOnPrelabelledPods(t *testing.T) {
	const key = "networking.gardener.cloud/to-private-networks"
	dep := &apps.Deployment{}
	dep.Spec.Template.Labels = map[string]string{key: "allowed"}
	for _, allow := range []bool{false, true, false} {
		e := webhook.Ensurer{Image: "test", PrivateNetworks: allow}
		if err := e.EnsureMachineControllerManagerDeployment(t.Context(), gardenContext{}, dep, nil); err != nil {
			t.Fatal(err)
		}
		if (dep.Spec.Template.Labels[key] == "allowed") != allow {
			t.Fatal("private egress label differs from the installation setting")
		}
	}
}
