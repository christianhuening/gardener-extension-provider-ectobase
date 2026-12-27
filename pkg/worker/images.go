// SPDX-License-Identifier: Apache-2.0

package worker

import (
	"context"
	"fmt"
	"slices"

	"github.com/gardener/gardener/extensions/pkg/controller/worker"
	garden "github.com/gardener/gardener/pkg/apis/core/v1beta1"
	ext "github.com/gardener/gardener/pkg/apis/extensions/v1alpha1"
	autoscaling "k8s.io/api/autoscaling/v1"
	core "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	"github.com/christianhuening/gardener-extension-provider-ectobase/pkg/apis"
	"github.com/christianhuening/machine-controller-manager-provider-ectobase/pkg/provider"
)

const imageMap = "ectobase-worker-images"

func (d *delegate) imageKey() client.ObjectKey {
	return client.ObjectKey{Namespace: d.worker.Namespace, Name: imageMap}
}

func imageResource() garden.NamedResourceReference {
	return garden.NamedResourceReference{Name: imageMap, ResourceRef: autoscaling.CrossVersionObjectReference{APIVersion: "v1", Kind: "ConfigMap", Name: imageMap}}
}

func (d *delegate) resolveImage(ctx context.Context, images []apis.Image, requested ext.MachineImage, arch string) (apis.Image, error) {
	matches := func(img apis.Image) bool {
		return img.Name == requested.Name && img.Version == requested.Version && img.Architecture == arch
	}
	if i := slices.IndexFunc(images, matches); i >= 0 {
		if slices.ContainsFunc(images[i+1:], matches) {
			return apis.Image{}, fmt.Errorf("ambiguous disk image mapping for %s", requested.Name)
		}
		return images[i], nil
	}
	raw := d.worker.Status.ProviderStatus
	if raw == nil && slices.Contains(d.worker.Status.Resources, imageResource()) {
		cm := &core.ConfigMap{}
		if err := d.seed.Get(ctx, d.imageKey(), cm); err != nil {
			return apis.Image{}, err
		}
		if cm.Labels[provider.ClusterLabel] != string(d.cluster.Shoot.UID) {
			return apis.Image{}, fmt.Errorf("image mapping belongs to another Shoot")
		}
		raw = &runtime.RawExtension{Raw: []byte(cm.Data["images.json"])}
	}
	if raw != nil {
		var status apis.WorkerStatus
		if err := apis.Decode(raw, "WorkerStatus", &status); err != nil {
			return apis.Image{}, err
		}
		if i := slices.IndexFunc(status.Images, matches); i >= 0 {
			return status.Images[i], nil
		}
	}
	return apis.Image{}, worker.ErrorMachineImageNotFound(requested.Name, requested.Version, arch)
}

func (d *delegate) UpdateMachineImagesStatus(ctx context.Context) error {
	if err := d.prepare(ctx); err != nil {
		return err
	}
	raw, err := apis.Encode(apis.WorkerStatus{TypeMeta: metav1.TypeMeta{APIVersion: apis.Version, Kind: "WorkerStatus"}, Images: d.plan.images})
	if err != nil {
		return err
	}
	// Gardener reserves Worker.status.state for its machine snapshot. The
	// referenced ConfigMap lets the gardenlet transfer only the disk mappings.
	key := d.imageKey()
	cm := &core.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace}}
	if _, err := controllerutil.CreateOrPatch(ctx, d.seed, cm, func() error {
		id := string(d.cluster.Shoot.UID)
		if cm.ResourceVersion != "" && cm.Labels[provider.ClusterLabel] != id {
			return fmt.Errorf("foreign image mapping %s", key.Name)
		}
		metav1.SetMetaDataLabel(&cm.ObjectMeta, provider.ClusterLabel, id)
		cm.Data = map[string]string{"images.json": string(raw.Raw)}
		return nil
	}); err != nil {
		return err
	}
	patch := client.MergeFrom(d.worker.DeepCopy())
	if !slices.Contains(d.worker.Status.Resources, imageResource()) {
		d.worker.Status.Resources = append(d.worker.Status.Resources, imageResource())
	}
	d.worker.Status.ProviderStatus = raw
	return d.seed.Status().Patch(ctx, d.worker, patch)
}
