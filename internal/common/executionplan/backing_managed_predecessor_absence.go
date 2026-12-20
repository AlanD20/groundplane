package executionplan

import (
	"bytes"
	"encoding/json"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/jcs"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// MaximumManagedPostgresPredecessorAbsenceBytes bounds the installed topology
// plus up to 512 exact named Volume IDs and 255-byte immutable keys.
const MaximumManagedPostgresPredecessorAbsenceBytes = 192 * 1024

type ManagedPostgresPrior struct {
	Topology backingchange.ManagedPostgresTopology
	Absence  *backingchange.ManagedPostgresPredecessorAbsence
}

func OpenManagedPostgresRestorePrior(priorRuntime, priorAbsence []byte, plan backingchange.Plan,
	authority backingchange.ManagedEndpointAuthority, volumeDir string,
) (ManagedPostgresPrior, error) {
	var zero ManagedPostgresPrior
	if plan.PriorAbsence == nil && len(priorAbsence) == 0 {
		source, err := OpenManagedPostgresPredecessor(plan, authority, priorRuntime)
		return ManagedPostgresPrior{Topology: source}, err
	}
	if plan.PriorRuntime != nil || len(priorRuntime) != 0 {
		return zero, invalidBackingChangeDelivery()
	}
	proof, err := OpenManagedPostgresPredecessorAbsenceFromVolumeDirectory(priorAbsence, plan, authority, volumeDir)
	if err != nil {
		return zero, err
	}
	return ManagedPostgresPrior{Topology: proof.Topology, Absence: &proof}, nil
}
func CaptureManagedPostgresPredecessorAbsence(
	inputID, volumeRoot string,
	proof backingchange.ManagedPostgresPredecessorAbsence,
) (
	[]byte, workexecution.Input, error,
) {
	encoded, err := canonicalManagedPostgresPredecessorAbsence(proof, volumeRoot)
	if err != nil {
		return nil, workexecution.Input{}, err
	}
	reference := instanceRestoreArtifactReference(inputID, encoded)
	if err := reference.Validate(); err != nil {
		return nil, workexecution.Input{}, err
	}
	return encoded, reference, nil
}

func OpenManagedPostgresPredecessorAbsence(encoded []byte, plan backingchange.Plan,
	authority backingchange.ManagedEndpointAuthority, volumeRoot string,
) (backingchange.ManagedPostgresPredecessorAbsence, error) {
	var zero, proof backingchange.ManagedPostgresPredecessorAbsence
	if plan.Validate() != nil || plan.Mode != backingchange.Managed ||
		plan.Operation != backingchange.RestoreInstance ||
		plan.PriorRuntime != nil ||
		plan.PriorAbsence == nil ||
		len(encoded) == 0 ||
		len(encoded) > MaximumManagedPostgresPredecessorAbsenceBytes ||
		instanceRestoreArtifactReference(plan.PriorAbsence.ID, encoded) != *plan.PriorAbsence ||
		json.Unmarshal(encoded, &proof) != nil {
		return zero, invalidBackingChangeDelivery()
	}
	source := proof.Topology
	canonical, err := canonicalManagedPostgresPredecessorAbsence(proof, volumeRoot)
	if err != nil || !bytes.Equal(canonical, encoded) || source.Primary.ProjectID != plan.BackingProject ||
		source.Primary.EnvironmentID != plan.Environment || source.ServiceID != plan.Service ||
		source.Primary.DataVolumeID != plan.PriorVolume || authority.OriginalVolumeKey != source.Primary.DataVolumeKey ||
		authority.OriginalAbsence != *plan.PriorAbsence || authority.HostID != source.HostID ||
		!authority.Proxy.StartedAt.Equal(source.Proxy.StartedAt) {
		return zero, invalidBackingChangeDelivery()
	}
	authority.Proxy.StartedAt = source.Proxy.StartedAt
	if authority.Proxy != source.Proxy || authority.ConsumerNetwork != source.ConsumerNetwork ||
		authority.ConsumerEndpointID != source.ConsumerEndpointID || authority.ConsumerIP != source.ConsumerIP ||
		authority.UpstreamNetwork != source.UpstreamNetwork || authority.Transition.Before != source.Route ||
		authority.Transition.Port != source.Port || authority.Transition.After.Upstream != source.SpareIP ||
		authority.CandidateRenderGeneration != source.RenderGeneration+1 {
		return zero, invalidBackingChangeDelivery()
	}
	if _, err := authority.Reference(plan); err != nil {
		return zero, err
	}
	return proof, nil
}

func OpenManagedPostgresPredecessorAbsenceFromVolumeDirectory(encoded []byte, plan backingchange.Plan,
	authority backingchange.ManagedEndpointAuthority, volumeDir string,
) (backingchange.ManagedPostgresPredecessorAbsence, error) {
	root, err := backingInstanceVolumeRoot(plan, volumeDir)
	if err != nil {
		return backingchange.ManagedPostgresPredecessorAbsence{}, err
	}
	return OpenManagedPostgresPredecessorAbsence(encoded, plan, authority, root)
}

func canonicalManagedPostgresPredecessorAbsence(
	proof backingchange.ManagedPostgresPredecessorAbsence, volumeRoot string,
) ([]byte, error) {
	if err := proof.Validate(volumeRoot); err != nil {
		return nil, err
	}
	raw, err := json.Marshal(proof)
	if err != nil {
		return nil, errs.Wrap(errs.KindInternal, err)
	}
	canonical, err := jcs.Canonicalize(raw)
	if err != nil || len(canonical) > MaximumManagedPostgresPredecessorAbsenceBytes {
		return nil, invalidBackingChangeDelivery()
	}
	return canonical, nil
}
