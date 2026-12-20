package executionplan

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"

	"github.com/AlanD20/groundplane/internal/common/backupobject"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

const maximumInstanceRestoreArtifactBytes = 32 * 1024

// CaptureBackupInstanceRestoreArtifact seals the object authority for the
// candidate input. The surrounding plan also binds approved runtime settings
// and consumer impact before a native operation may start.
func CaptureBackupInstanceRestoreArtifact(inputID string, artifact *agentpb.BackupInstanceRestoreArtifact) (
	[]byte, workexecution.Input, error,
) {
	if err := validateInstanceRestoreInput(artifact); err != nil {
		return nil, workexecution.Input{}, err
	}
	encoded, err := (proto.MarshalOptions{Deterministic: true}).Marshal(artifact)
	if err != nil {
		return nil, workexecution.Input{}, errs.Wrap(errs.KindInternal, err)
	}
	reference := instanceRestoreArtifactReference(inputID, encoded)
	if err := reference.Validate(); err != nil {
		return nil, workexecution.Input{}, err
	}
	if len(encoded) > maximumInstanceRestoreArtifactBytes {
		return nil, workexecution.Input{}, invalidInstanceRestoreInput()
	}
	return encoded, reference, nil
}

// OpenBackupInstanceRestoreArtifact requires the exact canonical bytes bound
// by the reviewed candidate input. Callers still authenticate the assignment.
func OpenBackupInstanceRestoreArtifact(encoded []byte, reference workexecution.Input) (
	*agentpb.BackupInstanceRestoreArtifact, error,
) {
	if len(encoded) == 0 || len(encoded) > maximumInstanceRestoreArtifactBytes || reference.Validate() != nil ||
		instanceRestoreArtifactReference(reference.ID, encoded) != reference {
		return nil, invalidInstanceRestoreInput()
	}
	artifact := &agentpb.BackupInstanceRestoreArtifact{}
	if err := proto.Unmarshal(encoded, artifact); err != nil {
		return nil, invalidInstanceRestoreInput()
	}
	canonical, _, err := CaptureBackupInstanceRestoreArtifact(reference.ID, artifact)
	if err != nil || !bytes.Equal(canonical, encoded) {
		return nil, invalidInstanceRestoreInput()
	}
	return artifact, nil
}

func validateInstanceRestoreInput(artifact *agentpb.BackupInstanceRestoreArtifact) error {
	if artifact == nil || RejectUnknown(artifact) != nil || artifact.GetPointModRevision() <= 0 ||
		ids.Validate(ids.KindProject, artifact.GetBackingProjectId()) != nil ||
		ids.Validate(ids.KindEnvironment, artifact.GetEnvironmentId()) != nil ||
		ids.Validate(ids.KindService, artifact.GetBackingServiceId()) != nil ||
		ids.Validate(ids.KindBackupSource, artifact.GetSourceId()) != nil {
		return invalidInstanceRestoreInput()
	}
	object, sourceEnvironment := artifact.GetObject(), artifact.GetEnvironmentId()
	if logical := artifact.GetPostgresLogicalReplacement(); logical != nil {
		if err := validatePostgresLogicalReplacement(artifact, logical); err != nil {
			return err
		}
		sourceEnvironment = logical.GetSourceEnvironmentId()
	} else {
		if err := ValidateInstanceRestoreArtifact(artifact.GetPointId(), object, artifact.GetExpectedEvidence(),
			artifact.GetEncryption(), artifact.GetArchive(), artifact.GetStaging()); err != nil {
			return err
		}
	}
	key := backupobject.Artifact{EnvironmentID: sourceEnvironment, SourceID: artifact.GetSourceId(),
		RecoveryPointID: artifact.GetPointId()}
	if key.ExpectedKey(object.GetConnector().GetPrefix()) != object.GetObjectKey() {
		return invalidInstanceRestoreInput()
	}
	return nil
}

func instanceRestoreArtifactReference(id string, encoded []byte) workexecution.Input {
	digest := sha256.Sum256(encoded)
	return workexecution.Input{ID: id, SHA256: hex.EncodeToString(digest[:])}
}

func invalidInstanceRestoreInput() error {
	return errs.New(errs.KindValidationFailed, "instance restore input differs from its sealed artifact authority")
}
