package taskmaterialization

import (
	"encoding/hex"

	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// BuildFileDescriptor carries captured file metadata to a typed operation.
// Content remains in its retained source; no generic execution step is required.
func BuildFileDescriptor(reference Record, artifactID string) (*agentpb.MaterializeFile, error) {
	digest, err := hex.DecodeString(reference.SHA256)
	if err != nil || len(digest) != 32 {
		return nil, errs.New(errs.KindInternal, "durable materialization digest is corrupt")
	}
	outputKind, err := taskMaterializationOutputKind(reference.OutputKind)
	if err != nil {
		return nil, err
	}
	return &agentpb.MaterializeFile{
		ArtifactId: artifactID, MaterializationId: reference.MaterializationID,
		EnvironmentId: reference.EnvironmentID, Destination: reference.Destination,
		ServiceId: reference.ServiceID, ServiceName: reference.ServiceName,
		OutputKind: outputKind, Uid: reference.UID, Gid: reference.GID, Mode: reference.Mode,
		Length: reference.Length, Sha256: digest,
	}, nil
}

func taskMaterializationOutputKind(
	value OutputKind,
) (agentpb.MaterializationOutputKind, error) {
	switch value {
	case OutputGeneratedEnvironment:
		return agentpb.MaterializationOutputKind_MATERIALIZATION_OUTPUT_KIND_GENERATED_ENV, nil
	case OutputPlainFile:
		return agentpb.MaterializationOutputKind_MATERIALIZATION_OUTPUT_KIND_PLAIN_FILE, nil
	case OutputSecretFile:
		return agentpb.MaterializationOutputKind_MATERIALIZATION_OUTPUT_KIND_SECRET_FILE, nil
	case OutputRemoveGeneratedEnv:
		return agentpb.MaterializationOutputKind_MATERIALIZATION_OUTPUT_KIND_REMOVE_GENERATED_ENV, nil
	case OutputRemovePlainFile:
		return agentpb.MaterializationOutputKind_MATERIALIZATION_OUTPUT_KIND_REMOVE_PLAIN_FILE, nil
	case OutputRemoveSecretFile:
		return agentpb.MaterializationOutputKind_MATERIALIZATION_OUTPUT_KIND_REMOVE_SECRET_FILE, nil
	default:
		return 0, errs.New(errs.KindInternal, "durable materialization output kind is corrupt")
	}
}
