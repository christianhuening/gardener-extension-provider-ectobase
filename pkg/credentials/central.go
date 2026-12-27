// SPDX-License-Identifier: Apache-2.0

// Package credentials limits access to the Shoot's central API credentials.
package credentials

import (
	"context"
	"fmt"
	"os"
	"path/filepath"

	core "k8s.io/api/core/v1"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/christianhuening/machine-controller-manager-provider-ectobase/pkg/provider"
)

type Connection struct {
	Secret *core.Secret
	Config *rest.Config
	Tenant string
}

func Lookup(ctx context.Context, seed client.Reader, namespace string, ref core.SecretReference) (*Connection, error) {
	if ref.Namespace != namespace || namespace == "" || ref.Name == "" {
		return nil, fmt.Errorf("require credentials in the Shoot namespace")
	}
	secret := &core.Secret{}
	if err := seed.Get(ctx, client.ObjectKey{Namespace: namespace, Name: ref.Name}, secret); err != nil {
		return nil, err
	}
	cfg, tenant, err := provider.Central(secret)
	if err != nil {
		return nil, err
	}
	return &Connection{Secret: secret, Config: cfg, Tenant: tenant}, nil
}

const NodeMount = "/var/run/secrets/ectobase"

// The node controller never receives the provisioning token or OCI keys.
func NodeVolume(name string) core.Volume {
	ref := core.LocalObjectReference{Name: name}
	return core.Volume{Name: "central", VolumeSource: core.VolumeSource{Projected: &core.ProjectedVolumeSource{Sources: []core.VolumeProjection{
		{Secret: &core.SecretProjection{LocalObjectReference: ref, Items: []core.KeyToPath{
			{Key: "endpoint", Path: "endpoint"}, {Key: "namespace", Path: "namespace"}, {Key: "nodeToken", Path: "token"},
		}}},
		{Secret: &core.SecretProjection{LocalObjectReference: ref, Items: []core.KeyToPath{{Key: "caBundle", Path: "caBundle"}}, Optional: ptr.To(true)}},
	}}}}
}

func NodeConfig(dir, tenant string) (*rest.Config, error) {
	s := &core.Secret{Data: map[string][]byte{}}
	for _, source := range NodeVolume("").Projected.Sources {
		for _, item := range source.Secret.Items {
			data, err := os.ReadFile(filepath.Join(dir, item.Path))
			if ptr.Deref(source.Secret.Optional, false) && os.IsNotExist(err) {
				continue
			}
			if err != nil {
				return nil, err
			}
			s.Data[item.Path] = data
		}
	}
	cfg, ns, err := provider.Central(s)
	if err != nil {
		return nil, err
	}
	if ns != tenant {
		return nil, fmt.Errorf("mounted credentials do not match tenant")
	}
	cfg.BearerTokenFile = filepath.Join(dir, "token")
	return cfg, nil
}
