package executionplan

import (
	"bytes"
	"encoding/json"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/jcs"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// CaptureBackingInstanceAbsence seals the reviewed missing predecessor scope.
// A host effect must reopen this input and prove current absence on that host.
func CaptureBackingInstanceAbsence(inputID, volumeRoot string, proof backingchange.DirectPredecessorAbsence) (
	[]byte, workexecution.Input, error,
) {
	encoded, err := canonicalBackingInstanceAbsence(proof, volumeRoot)
	if err != nil {
		return nil, workexecution.Input{}, err
	}
	reference := instanceRestoreArtifactReference(inputID, encoded)
	if err := reference.Validate(); err != nil {
		return nil, workexecution.Input{}, err
	}
	return encoded, reference, nil
}

func OpenBackingInstanceAbsence(encoded []byte, plan backingchange.Plan, hostID, volumeRoot string) (
	backingchange.DirectPredecessorAbsence, error,
) {
	var proof backingchange.DirectPredecessorAbsence
	if plan.Validate() != nil || plan.Operation != backingchange.RestoreInstance || plan.Mode != backingchange.Direct ||
		plan.PriorRuntime != nil || plan.PriorAbsence == nil || len(encoded) == 0 || len(encoded) > maximumBackingPredecessorBytes ||
		instanceRestoreArtifactReference(
			plan.PriorAbsence.ID,
			encoded,
		) != *plan.PriorAbsence || json.Unmarshal(encoded, &proof) != nil {
		return backingchange.DirectPredecessorAbsence{}, invalidBackingInstanceAbsence()
	}
	canonical, err := canonicalBackingInstanceAbsence(proof, volumeRoot)
	var volumeID string
	if proof.RetainedVolume != nil {
		volumeID = proof.RetainedVolume.ID
	}
	if err != nil || !bytes.Equal(canonical, encoded) || proof.HostID != hostID ||
		proof.ProjectID != plan.BackingProject ||
		proof.EnvironmentID != plan.Environment ||
		proof.ServiceID != plan.Service ||
		plan.PriorVolume != volumeID {
		return backingchange.DirectPredecessorAbsence{}, invalidBackingInstanceAbsence()
	}
	return proof, nil
}

func canonicalBackingInstanceAbsence(proof backingchange.DirectPredecessorAbsence, volumeRoot string) ([]byte, error) {
	if err := proof.Validate(volumeRoot); err != nil {
		return nil, err
	}
	raw, err := json.Marshal(proof)
	if err != nil {
		return nil, errs.Wrap(errs.KindInternal, err)
	}
	canonical, err := jcs.Canonicalize(raw)
	if err != nil {
		return nil, err
	}
	if len(canonical) > maximumBackingPredecessorBytes {
		return nil, invalidBackingInstanceAbsence()
	}
	return canonical, nil
}

func invalidBackingInstanceAbsence() error {
	return errs.New(errs.KindValidationFailed, "approved Direct restore differs from its missing predecessor authority")
}
