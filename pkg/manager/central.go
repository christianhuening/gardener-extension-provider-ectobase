// SPDX-License-Identifier: Apache-2.0

package manager

import (
	evpn "github.com/ectobase/ectobase-provider-evpn/api/v1alpha1"
	compute "github.com/ectobase/ectobase/api/compute/v1alpha1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func CentralClient(config *rest.Config) (client.Client, error) {
	scheme := runtime.NewScheme()
	if err := evpn.AddToScheme(scheme); err != nil {
		return nil, err
	}
	if err := compute.AddToScheme(scheme); err != nil {
		return nil, err
	}
	return client.New(config, client.Options{Scheme: scheme})
}
