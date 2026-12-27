// SPDX-License-Identifier: Apache-2.0

// Package manager assembles the Gardener seed controllers and admission webhook.
package manager

import (
	"context"
	"fmt"
	"time"

	druid "github.com/gardener/etcd-druid/api/core/v1alpha1"
	"github.com/gardener/gardener/extensions/pkg/controller"
	cp "github.com/gardener/gardener/extensions/pkg/controller/controlplane"
	"github.com/gardener/gardener/extensions/pkg/controller/heartbeat"
	infra "github.com/gardener/gardener/extensions/pkg/controller/infrastructure"
	workers "github.com/gardener/gardener/extensions/pkg/controller/worker"
	"github.com/gardener/gardener/extensions/pkg/controller/worker/genericactuator"
	ext "github.com/gardener/gardener/pkg/apis/extensions/v1alpha1"
	gardenclient "github.com/gardener/gardener/pkg/client/kubernetes"
	gardenhealth "github.com/gardener/gardener/pkg/healthz"
	machine "github.com/gardener/machine-controller-manager/pkg/apis/machine/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	vpa "k8s.io/autoscaler/vertical-pod-autoscaler/pkg/apis/autoscaling.k8s.io/v1"
	"k8s.io/client-go/rest"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/cluster"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/webhook"

	"github.com/christianhuening/gardener-extension-provider-ectobase/pkg/controlplane"
	"github.com/christianhuening/gardener-extension-provider-ectobase/pkg/infrastructure"
	admission "github.com/christianhuening/gardener-extension-provider-ectobase/pkg/webhook"
	"github.com/christianhuening/gardener-extension-provider-ectobase/pkg/worker"
	"github.com/christianhuening/machine-controller-manager-provider-ectobase/pkg/provider"
)

type Options struct {
	Namespace, Image, MCMImage, GardenKubeconfig string
	WebhookHost, CertDir, HealthAddress          string
	WebhookPort                                  int
	PrivateNetworks                              bool
}

func (o Options) Validate() error {
	if o.Namespace == "" || o.Image == "" || o.MCMImage == "" {
		return fmt.Errorf("require installation namespace, controller image and MCM image")
	}
	return nil
}

func (o Options) Run(ctx context.Context, config *rest.Config) error {
	if err := o.Validate(); err != nil {
		return err
	}
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{controller.AddToScheme, machine.AddToScheme, vpa.AddToScheme, druid.AddToScheme} {
		if err := add(scheme); err != nil {
			return err
		}
	}
	metav1.AddToGroupVersion(scheme, machine.SchemeGroupVersion)
	mgr, err := manager.New(config, manager.Options{
		Scheme: scheme, LeaderElection: true, LeaderElectionNamespace: o.Namespace, LeaderElectionID: "gardener-extension-provider-ectobase",
		LeaderElectionReleaseOnCancel: true,
		HealthProbeBindAddress:        o.HealthAddress, Metrics: server.Options{BindAddress: "0"},
		WebhookServer: webhook.NewServer(webhook.Options{Host: o.WebhookHost, Port: o.WebhookPort, CertDir: o.CertDir}),
	})
	if err != nil {
		return err
	}
	if err = o.register(ctx, mgr); err != nil {
		return err
	}
	return mgr.Start(ctx)
}

var classes = []ext.ExtensionClass{ext.ExtensionClassShoot}

func (o Options) register(ctx context.Context, mgr manager.Manager) error {
	var garden cluster.Cluster
	if o.GardenKubeconfig != "" {
		config, err := gardenclient.RESTConfigFromKubeconfigFile(o.GardenKubeconfig, gardenclient.AuthTokenFile)
		if err != nil {
			return err
		}
		garden, err = cluster.New(config, func(opts *cluster.Options) { opts.Scheme = gardenclient.GardenScheme })
		if err != nil {
			return err
		}
		if err := mgr.Add(garden); err != nil {
			return err
		}
	}
	seed := mgr.GetClient()
	ensurer := admission.Ensurer{Image: o.MCMImage, PrivateNetworks: o.PrivateNetworks}
	if err := ensurer.AddToManager(ctx, mgr, o.Namespace); err != nil {
		return err
	}
	if err := infra.Add(mgr, infra.AddArgs{Type: provider.Type, ExtensionClasses: classes, Predicates: infra.DefaultPredicates(ctx, mgr, false),
		Actuator: &infrastructure.Actuator{Seed: seed, Central: CentralClient}}); err != nil {
		return err
	}
	if err := cp.Add(mgr, cp.AddArgs{Type: provider.Type, ExtensionClasses: classes, Predicates: cp.DefaultPredicates(ctx, mgr, false),
		Actuator: &controlplane.Actuator{InstallationNamespace: o.Namespace, Seed: seed, Image: o.Image, PrivateNetworks: o.PrivateNetworks}}); err != nil {
		return err
	}
	if err := workers.Add(ctx, mgr, workers.AddArgs{Type: provider.Type, ExtensionClasses: classes, Predicates: workers.DefaultPredicates(ctx, mgr, false),
		Actuator: worker.Actuator{Seed: seed, Reader: mgr.GetAPIReader(), Actuator: genericactuator.NewActuator(mgr, garden, worker.Factory{Seed: seed, Reader: mgr.GetAPIReader()}, nil)}}); err != nil {
		return err
	}
	if err := heartbeat.Add(mgr, heartbeat.AddArgs{ExtensionName: admission.Name, Namespace: o.Namespace, RenewIntervalSeconds: 30, Clock: clock.RealClock{}}); err != nil {
		return err
	}
	if err := mgr.AddHealthzCheck("ping", healthz.Ping); err != nil {
		return err
	}
	if err := mgr.AddHealthzCheck("cache", gardenhealth.NewCacheSyncHealthzWithDeadline(mgr.GetLogger(), clock.RealClock{}, mgr.GetCache(), gardenhealth.DefaultCacheSyncDeadline)); err != nil {
		return err
	}
	if err := mgr.AddReadyzCheck("cache", gardenhealth.NewCacheSyncHealthz(mgr.GetCache())); err != nil {
		return err
	}
	if err := mgr.AddReadyzCheck("webhook", mgr.GetWebhookServer().StartedChecker()); err != nil {
		return err
	}
	return registerHealth(mgr, 30*time.Second)
}
