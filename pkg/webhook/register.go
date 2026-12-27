// SPDX-License-Identifier: Apache-2.0

package webhook

import (
	"context"
	"strings"
	"time"

	wh "github.com/gardener/gardener/extensions/pkg/webhook"
	"github.com/gardener/gardener/extensions/pkg/webhook/certificates"
	"github.com/gardener/gardener/extensions/pkg/webhook/controlplane"
	"github.com/gardener/gardener/extensions/pkg/webhook/controlplane/genericmutator"
	constants "github.com/gardener/gardener/pkg/apis/core/v1beta1/constants"
	ext "github.com/gardener/gardener/pkg/apis/extensions/v1alpha1"
	"github.com/gardener/gardener/pkg/component/extensions/operatingsystemconfig/original/components/kubelet"
	osc "github.com/gardener/gardener/pkg/component/extensions/operatingsystemconfig/utils"
	apps "k8s.io/api/apps/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	vpa "k8s.io/autoscaler/vertical-pod-autoscaler/pkg/apis/autoscaling.k8s.io/v1"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	"github.com/christianhuening/machine-controller-manager-provider-ectobase/pkg/provider"
)

// AddToManager registers a seed webhook. Gardener owns the serving certificate,
// CA rotation and admission configuration in the installation namespace.
func (e Ensurer) AddToManager(ctx context.Context, mgr manager.Manager, namespace string) error {
	hook, err := e.Webhook(mgr)
	if err != nil {
		return err
	}
	mgr.GetWebhookServer().Register("/"+strings.TrimPrefix(hook.Path, "/"), hook.Webhook)
	seed, _, err := wh.BuildWebhookConfigs([]*wh.Webhook{hook}, mgr.GetClient(), namespace, Name, false, 443, wh.ModeService, "", nil, false)
	if err != nil {
		return err
	}

	// Gardener v1.156.1's command helper shares a mutable object between
	// registration and certificate rotation. The client decodes responses
	// into its argument, so each registration attempt needs a private copy.
	if err := mgr.Add(manager.RunnableFunc(func(ctx context.Context) error {
		return wait.ExponentialBackoffWithContext(ctx, wait.Backoff{Steps: 6, Duration: 200 * time.Millisecond, Factor: 2}, func(ctx context.Context) (bool, error) {
			err := wh.ReconcileSeedWebhookConfig(ctx, mgr.GetClient(), seed.MutatingWebhookConfig.DeepCopy(), namespace, nil)
			if err != nil {
				mgr.GetLogger().Error(err, "Registering Ectobase admission webhook")
			}
			return err == nil, nil
		})
	})); err != nil {
		return err
	}
	return certificates.AddCertificateManagementToManager(ctx, mgr, nil, clock.RealClock{}, seed, nil, nil, nil, "", Name, false, namespace, wh.ModeService, "")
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
