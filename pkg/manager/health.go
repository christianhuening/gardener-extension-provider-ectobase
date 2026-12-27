// SPDX-License-Identifier: Apache-2.0

package manager

import (
	"time"

	config "github.com/gardener/gardener/extensions/pkg/apis/config/v1alpha1"
	"github.com/gardener/gardener/extensions/pkg/controller/healthcheck"
	"github.com/gardener/gardener/extensions/pkg/controller/healthcheck/general"
	"github.com/gardener/gardener/extensions/pkg/controller/healthcheck/worker"
	garden "github.com/gardener/gardener/pkg/apis/core/v1beta1"
	ext "github.com/gardener/gardener/pkg/apis/extensions/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	"github.com/christianhuening/machine-controller-manager-provider-ectobase/pkg/provider"
)

func registerHealth(mgr manager.Manager, period time.Duration) error {
	opts := healthcheck.DefaultAddArgs{ExtensionClasses: classes, HealthCheckConfig: config.HealthCheckConfig{SyncPeriod: metav1.Duration{Duration: period}}}
	if err := healthcheck.DefaultRegistration(provider.Type, ext.SchemeGroupVersion.WithKind(ext.WorkerResource),
		func() client.ObjectList { return &ext.WorkerList{} }, func() ext.Object { return &ext.Worker{} }, mgr, opts, nil,
		[]healthcheck.ConditionTypeToHealthCheck{{ConditionType: string(garden.ShootEveryNodeReady), HealthCheck: worker.NewNodesChecker()}}, nil); err != nil {
		return err
	}
	return healthcheck.DefaultRegistration(provider.Type, ext.SchemeGroupVersion.WithKind(ext.ControlPlaneResource),
		func() client.ObjectList { return &ext.ControlPlaneList{} }, func() ext.Object { return &ext.ControlPlane{} }, mgr, opts, nil,
		[]healthcheck.ConditionTypeToHealthCheck{{ConditionType: string(garden.ShootControlPlaneHealthy), HealthCheck: general.NewSeedDeploymentHealthChecker("cloud-controller-manager")}}, nil)
}
