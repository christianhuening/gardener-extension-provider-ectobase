// SPDX-License-Identifier: Apache-2.0

package worker

import (
	"context"
	"fmt"
	"slices"
	"strings"

	workers "github.com/gardener/gardener/extensions/pkg/controller/worker"
	"github.com/gardener/gardener/pkg/utils/gardener/shootstate"
	machine "github.com/gardener/machine-controller-manager/pkg/apis/machine/v1alpha1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// A paused MachineDeployment is matched with its restored MachineSets by
// MCM, but cannot begin a new rollout. Write the pause with the new class
// on both the initial creation and Gardener's merge patch on retries.
type importClient struct {
	client.Client
	reader client.Reader
	state  *shootstate.MachineState
	id     string
}

func (s importClient) Create(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
	if dep, ok := obj.(*machine.MachineDeployment); ok {
		s.pauseRollout(dep)
	}
	err := s.Client.Create(ctx, obj, opts...)
	if !apierrors.IsAlreadyExists(err) {
		return err
	}
	// Gardener ignores AlreadyExists while importing Machines and MachineSets.
	// Confirm that the object belongs to this snapshot before allowing MCM to start.
	switch expected := obj.(type) {
	case *machine.Machine:
		live := &machine.Machine{}
		if err := s.reader.Get(ctx, client.ObjectKeyFromObject(obj), live); err != nil {
			return err
		}
		if live.DeletionTimestamp != nil || live.Spec.ProviderID != expected.Spec.ProviderID ||
			live.Spec.Class != expected.Spec.Class || live.Labels[workers.LabelKeyMachineDeploymentName] != expected.Labels[workers.LabelKeyMachineDeploymentName] {
			return fmt.Errorf("existing Machine %s does not match the restore snapshot", expected.Name)
		}
	case *machine.MachineSet:
		live := &machine.MachineSet{}
		if err := s.reader.Get(ctx, client.ObjectKeyFromObject(obj), live); err != nil {
			return err
		}
		if live.DeletionTimestamp != nil || live.Spec.Template.Spec.Class != expected.Spec.Template.Spec.Class ||
			live.Labels[workers.LabelKeyMachineDeploymentName] != expected.Labels[workers.LabelKeyMachineDeploymentName] ||
			!equality.Semantic.DeepEqual(live.Spec.Selector, expected.Spec.Selector) {
			return fmt.Errorf("existing MachineSet %s does not match the restore snapshot", expected.Name)
		}
	default:
		return err
	}
	return nil
}

func (s importClient) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	dep, ok := obj.(*machine.MachineDeployment)
	if !ok {
		return s.Client.Patch(ctx, obj, patch, opts...)
	}
	// Gardener has already serialized the patch. Rebuild it from the same
	// revision so a concurrent operator pause cannot become our own.
	before := &machine.MachineDeployment{}
	if err := s.reader.Get(ctx, client.ObjectKeyFromObject(dep), before); err != nil {
		return err
	}
	if before.UID != dep.UID || before.ResourceVersion != dep.ResourceVersion || before.DeletionTimestamp != nil {
		return fmt.Errorf("MachineDeployment %s changed during import", dep.Name)
	}
	s.pauseRollout(dep)
	return s.Client.Patch(ctx, dep, client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{}), opts...)
}

func (s importClient) pauseRollout(dep *machine.MachineDeployment) {
	// A newer snapshot on this Worker may supersede an interrupted import.
	uid, _, _ := strings.Cut(s.id, "/")
	ours := strings.HasPrefix(dep.Annotations[adoptingSnapshot], uid+"/")
	if dep.Spec.Paused && !ours {
		return
	}
	saved := s.state.MachineDeployments[dep.Name]
	if ours || saved != nil && dep.Spec.Replicas > 0 && slices.ContainsFunc(saved.Machines, func(m machine.Machine) bool {
		return m.Spec.ProviderID != "" && m.Spec.Class.Name != dep.Spec.Template.Spec.Class.Name
	}) {
		dep.Spec.Paused = true
		metav1.SetMetaDataAnnotation(&dep.ObjectMeta, adoptingSnapshot, s.id)
	}
}
