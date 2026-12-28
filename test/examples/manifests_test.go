// SPDX-License-Identifier: Apache-2.0

package examples_test

import (
	"os"
	"path/filepath"
	"testing"

	corevalidation "github.com/gardener/gardener/pkg/api/core/validation"
	operatorvalidation "github.com/gardener/gardener/pkg/api/operator/v1alpha1/validation"
	securityvalidation "github.com/gardener/gardener/pkg/api/security/validation"
	"github.com/gardener/gardener/pkg/apis/core"
	coreinstall "github.com/gardener/gardener/pkg/apis/core/install"
	operator "github.com/gardener/gardener/pkg/apis/operator/v1alpha1"
	"github.com/gardener/gardener/pkg/apis/security"
	securityinstall "github.com/gardener/gardener/pkg/apis/security/install"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	"sigs.k8s.io/yaml"
)

func TestManifestsPassGardenerValidation(t *testing.T) {
	scheme := runtime.NewScheme()
	coreinstall.Install(scheme)
	securityinstall.Install(scheme)
	decoder := serializer.NewCodecFactory(scheme, serializer.EnableStrict).UniversalDecoder()
	for _, file := range []string{"cloudprofile", "shoot", "credentialsbinding", "extension"} {
		t.Run(file, func(t *testing.T) {
			raw, err := os.ReadFile(filepath.Join("../../example", file+".yaml"))
			if err != nil {
				t.Fatal(err)
			}
			if file == "extension" {
				var e operator.Extension
				if err := yaml.UnmarshalStrict(raw, &e); err != nil {
					t.Fatal(err)
				}
				if errs := operatorvalidation.ValidateExtension(&e); len(errs) > 0 {
					t.Fatal(errs)
				}
				t.Run("release", func(t *testing.T) { testReleaseReferences(t, e) })
				return
			}
			obj, _, err := decoder.Decode(raw, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			switch v := obj.(type) {
			case *core.CloudProfile:
				if errs := corevalidation.ValidateCloudProfile(v); len(errs) > 0 {
					t.Fatal(errs)
				}
			case *core.Shoot:
				if errs := corevalidation.ValidateShoot(v); len(errs) > 0 {
					t.Fatal(errs)
				}
			case *security.CredentialsBinding:
				if errs := securityvalidation.ValidateCredentialsBinding(v); len(errs) > 0 {
					t.Fatal(errs)
				}
			default:
				t.Fatalf("unexpected %T", obj)
			}
		})
	}
}
