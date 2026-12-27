// SPDX-License-Identifier: Apache-2.0

// Package apis defines the Ectobase fields stored in Gardener's provider extensions.
package apis

import (
	"encoding/json"
	"fmt"
	"net/netip"

	garden "github.com/gardener/gardener/pkg/apis/core/v1beta1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/validation"
	strict "sigs.k8s.io/json"
)

const Version = "ectobase.provider.extensions.gardener.cloud/v1alpha1"

type InfrastructureConfig struct {
	metav1.TypeMeta `json:",inline"`
	Network         Network `json:"network"`
}

type Network struct {
	Managed bool   `json:"managed,omitempty"`
	CIDR    string `json:"cidr,omitempty"`
	MTU     int32  `json:"mtu,omitempty"`
	Name    string `json:"name"`
	Class   string `json:"class"`
}

type InfrastructureStatus struct {
	metav1.TypeMeta `json:",inline"`
	Namespace       string `json:"namespace"`
	Network         string `json:"network"`
	NetworkClass    string `json:"networkClass"`
	NetworkUID      string `json:"networkUID"`
	MTU             int32  `json:"mtu"`
	Managed         bool   `json:"managed"`
}

func Encode(v any) (*runtime.RawExtension, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	return &runtime.RawExtension{Raw: raw}, nil
}

// Decode rejects unsupported versions, duplicate keys and misspelled fields.
func Decode(raw *runtime.RawExtension, kind string, out schema.ObjectKind) error {
	if raw == nil {
		return fmt.Errorf("%s is required", kind)
	}
	b, err := raw.MarshalJSON()
	if err != nil {
		return fmt.Errorf("invalid %s", kind)
	}
	fields, err := strict.UnmarshalStrict(b, out)
	if err != nil || len(fields) != 0 {
		return fmt.Errorf("invalid %s, check field names and types", kind)
	}
	gvk := out.GroupVersionKind()
	if gvk.Kind != kind || gvk.GroupVersion().String() != Version {
		return fmt.Errorf("expected %s %s", Version, kind)
	}
	return nil
}

func Infrastructure(raw *runtime.RawExtension, shoot *garden.Shoot) (Network, error) {
	var cfg InfrastructureConfig
	if err := Decode(raw, "InfrastructureConfig", &cfg); err != nil {
		return Network{}, err
	}
	if len(validation.IsDNS1123Label(cfg.Network.Name)) > 0 || len(validation.IsDNS1123Label(cfg.Network.Class)) > 0 {
		return Network{}, fmt.Errorf("require a DNS label for network name and class")
	}
	if shoot == nil || shoot.UID == "" || shoot.Spec.Networking == nil {
		return Network{}, fmt.Errorf("missing Shoot identity or networking")
	}
	for _, family := range shoot.Spec.Networking.IPFamilies {
		if family != garden.IPFamilyIPv4 {
			return Network{}, fmt.Errorf("EVPN requires IPv4-only networking")
		}
	}
	n := cfg.Network
	if n.Managed {
		cidr, err := netip.ParsePrefix(n.CIDR)
		if err != nil || !cidr.Addr().Is4() || cidr.Masked() != cidr || cidr.Bits() < 16 || cidr.Bits() > 30 {
			return Network{}, fmt.Errorf("require a canonical IPv4 network between /16 and /30")
		}
		if nodes := shoot.Spec.Networking.Nodes; nodes != nil && *nodes != n.CIDR {
			return Network{}, fmt.Errorf("network CIDR must match Shoot node CIDR")
		}
		if n.MTU != 0 && (n.MTU < 576 || n.MTU > 9000) {
			return Network{}, fmt.Errorf("invalid network MTU")
		}
	} else if n.MTU != 0 || n.CIDR != "" {
		return Network{}, fmt.Errorf("only managed networks accept cidr and mtu")
	}
	return n, nil
}

type CloudProfileConfig struct {
	metav1.TypeMeta `json:",inline"`
	Images          []Image `json:"images"`
	Zones           []Zone  `json:"zones"`
}

type Image struct {
	Name         string `json:"name"`
	Version      string `json:"version"`
	Architecture string `json:"architecture"`
	Reference    string `json:"reference"`
	PullSecret   string `json:"pullSecret,omitempty"`
}

type Zone struct {
	Region       string            `json:"region"`
	Name         string            `json:"name"`
	CellSelector map[string]string `json:"cellSelector"`
}

type WorkerStatus struct {
	metav1.TypeMeta `json:",inline"`
	Images          []Image `json:"images"`
}
