// SPDX-License-Identifier: Apache-2.0

// Command provider-ectobase runs the seed controller or the per-Shoot cloud node controller.
package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	garden "github.com/gardener/gardener/pkg/client/kubernetes"
	"github.com/spf13/pflag"
	core "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/manager/signals"

	"github.com/christianhuening/gardener-extension-provider-ectobase/pkg/apis"
	"github.com/christianhuening/gardener-extension-provider-ectobase/pkg/cloud"
	"github.com/christianhuening/gardener-extension-provider-ectobase/pkg/manager"
	"github.com/christianhuening/machine-controller-manager-provider-ectobase/pkg/provider"
)

func main() {
	log.SetLogger(klog.NewKlogr())
	if err := run(signals.SetupSignalHandler(), os.Args[1:]); err != nil && !errors.Is(err, pflag.ErrHelp) {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	opts := manager.Options{WebhookPort: 9443, CertDir: "/tmp/webhook", HealthAddress: ":8081", GardenKubeconfig: os.Getenv("GARDEN_KUBECONFIG")}
	var network apis.InfrastructureStatus
	fs := pflag.NewFlagSet("provider-ectobase", pflag.ContinueOnError)
	mode := fs.String("mode", "controller", "controller on a seed, or nodes for a Shoot")
	fs.StringVar(&opts.Namespace, "namespace", os.Getenv("POD_NAMESPACE"), "installation namespace")
	fs.StringVar(&opts.Image, "image", "", "controller image to use for Shoot node controllers")
	fs.StringVar(&opts.MCMImage, "mcm-image", "", "Ectobase MCM sidecar image")
	fs.BoolVar(&opts.PrivateNetworks, "private-networks", false, "allow private-network egress from MCM and cloud controller pods")
	shootUID := fs.String("shoot-uid", "", "Shoot UID for node initialization")
	kubeconfig := fs.String("kubeconfig", "", "generic Shoot kubeconfig for node initialization")
	fs.StringVar(&network.Namespace, "tenant", "", "central tenant namespace")
	fs.StringVar(&network.Network, "network", "", "EVPN network name")
	fs.StringVar(&network.NetworkUID, "network-uid", "", "EVPN network UID")
	fs.StringVar(&network.NetworkClass, "network-class", "", "network attachment class")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return errors.New("unexpected positional arguments")
	}
	switch *mode {
	case "controller":
		if opts.Image == "" || opts.MCMImage == "" || opts.Namespace == "" {
			return errors.New("require installation namespace, controller image and MCM image")
		}
		config, err := rest.InClusterConfig()
		if err != nil {
			return err
		}
		return opts.Run(ctx, config)
	case "nodes":
		if *shootUID == "" || *kubeconfig == "" || network.Namespace == "" || network.Network == "" || network.NetworkClass == "" || network.NetworkUID == "" {
			return errors.New("nodes mode requires a Shoot UID, kubeconfig, tenant and network identity")
		}
		central, err := centralConfig("/var/run/secrets/ectobase", network.Namespace)
		if err != nil {
			return err
		}
		reader, err := manager.CentralClient(central)
		if err != nil {
			return err
		}
		config, err := garden.RESTConfigFromKubeconfigFile(*kubeconfig, garden.AuthTokenFile)
		if err != nil {
			return err
		}
		shoot, err := kubernetes.NewForConfig(config)
		if err != nil {
			return err
		}
		return cloud.New(reader, *shootUID, network).Run(ctx, shoot)
	default:
		return fmt.Errorf("unknown mode %q", *mode)
	}
}

func centralConfig(dir, tenant string) (*rest.Config, error) {
	s := &core.Secret{Data: map[string][]byte{}}
	for _, key := range []string{"endpoint", "namespace", "token", "caBundle"} {
		data, err := os.ReadFile(filepath.Join(dir, key))
		if key == "caBundle" && os.IsNotExist(err) {
			continue
		}
		if err != nil {
			return nil, err
		}
		s.Data[key] = data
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
