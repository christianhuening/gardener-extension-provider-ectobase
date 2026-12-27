// SPDX-License-Identifier: Apache-2.0

package webhook

import (
	"context"

	wh "github.com/gardener/gardener/extensions/pkg/webhook"
	"github.com/gardener/gardener/extensions/pkg/webhook/cmd"
	"github.com/gardener/gardener/extensions/pkg/webhook/controlplane"
	"github.com/gardener/gardener/extensions/pkg/webhook/controlplane/genericmutator"
	constants "github.com/gardener/gardener/pkg/apis/core/v1beta1/constants"
	ext "github.com/gardener/gardener/pkg/apis/extensions/v1alpha1"
	"github.com/gardener/gardener/pkg/component/extensions/operatingsystemconfig/original/components/kubelet"
	osc "github.com/gardener/gardener/pkg/component/extensions/operatingsystemconfig/utils"
	apps "k8s.io/api/apps/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	vpa "k8s.io/autoscaler/vertical-pod-autoscaler/pkg/apis/autoscaling.k8s.io/v1"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	"github.com/christianhuening/machine-controller-manager-provider-ectobase/pkg/provider"
)

// AddToManager registers a seed webhook. Gardener owns the serving certificate,
// CA rotation and admission configuration in the installation namespace.
func (e Ensurer) AddToManager(ctx context.Context, mgr manager.Manager, namespace string) error {
	opts := cmd.NewAddToManagerOptions(Name, "", nil, nil,
		&cmd.ServerOptions{Namespace: namespace, ServicePort: 443},
		cmd.NewSwitchOptions(cmd.Switch(controlplane.WebhookName, e.Webhook)))
	if err := opts.Complete(); err != nil {
		return err
	}
	_, err := opts.Completed().AddToManager(ctx, mgr, nil)
	return err
}

func (e Ensurer) Webhook(mgr manager.Manager) (*wh.Webhook, error) {
	codec := osc.NewFileContentInlineCodec()
	return controlplane.New(mgr, controlplane.Args{
		Kind: controlplane.KindShoot, Provider: provider.Type,
		Types:          []wh.Type{{Obj: &apps.Deployment{}}, {Obj: &vpa.VerticalPodAutoscaler{}}, {Obj: &ext.OperatingSystemConfig{}}},
		ObjectSelector: &metav1.LabelSelector{MatchLabels: map[string]string{constants.LabelExtensionProviderMutatedByControlplaneWebhook: "true"}},
		Mutator:        genericmutator.NewMutator(mgr, &e, osc.NewUnitSerializer(), kubelet.NewConfigCodec(codec), codec, mgr.GetLogger()),
	})
}
