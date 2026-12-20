package serviceobservation

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workloadimage"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

// BackingGenerationProbe selects the request's engine-specific branch. The
// enclosing request validation rejects simultaneous probe branches.
func BackingGenerationProbe(target *agentpb.ServiceObservationTarget) *agentpb.PostgresGenerationProbe {
	if probe := target.GetMysqlGenerationProbe(); probe != nil {
		return probe
	}
	return target.GetPostgresGenerationProbe()
}

func validBackingGenerationProbe(target *agentpb.ServiceObservationTarget) bool {
	probe := BackingGenerationProbe(target)
	return len(probe.ProtoReflect().GetUnknown()) == 0 &&
		ids.Validate(
			ids.KindConfig,
			probe.ArtifactId,
		) == nil && ids.Validate(ids.KindProject, probe.ProjectId) == nil &&
		composeNameValid(probe.ComposeProject) && workloadimage.LocalIDValid(probe.LocalImageId) &&
		(validPostgresGenerationContainerID(probe.ContainerId) || probe.ContainerId == "" && target.RuntimeRole == "singleton") &&
		(target.RuntimeRole == "backing" || target.RuntimeRole == "singleton") &&
		target.ProxyComposeName == "" && target.DatabaseProbe == nil && validOptionalPostgresAbsenceScope(target) &&
		(probe.GetReplicationSource() == nil || target.GetMysqlGenerationProbe() == nil &&
			probe.ComposeProject == "gp-"+strings.ToLower(target.EnvironmentId) && validPostgresReplicationSourceProbe(probe))
}

func validBackingGenerationResult(target *agentpb.ServiceObservationTarget, row *agentpb.ServiceObservationRow) bool {
	probe, result, absence := target.GetPostgresGenerationProbe(), row.GetPostgresGeneration(), row.GetPostgresAbsence()
	if target.GetMysqlGenerationProbe() != nil {
		if result != nil || absence != nil {
			return false
		}
		probe, result, absence = target.GetMysqlGenerationProbe(), row.GetMysqlGeneration(), row.GetMysqlAbsence()
	} else if row.GetMysqlGeneration() != nil || row.GetMysqlAbsence() != nil {
		return false
	}
	if absence != nil {
		return result == nil && len(row.GetContainers()) == 0 && PostgresAbsenceMatches(probe, absence)
	}
	if probe == nil {
		return result == nil
	}
	return result != nil && len(result.ProtoReflect().GetUnknown()) == 0 &&
		len(row.GetContainers()) == 1 && row.Containers[0].GetReplica() == 1 &&
		PostgresGenerationMatches(probe, result) && row.Containers[0].GetId() == result.GetContainerId() &&
		(probe.GetReplicationSource() == nil || target.GetMysqlGenerationProbe() == nil && row.Containers[0].GetState() == "running")
}

func validPostgresReplicationSourceProbe(probe *agentpb.PostgresGenerationProbe) bool {
	source := probe.GetReplicationSource()
	if source == nil {
		return true
	}
	volume := backingchange.RetainedPredecessorVolume{ID: source.GetVolumeId(), Key: source.GetVolumeKey()}
	return probe.GetAbsenceScope() == nil && validPostgresGenerationContainerID(probe.GetContainerId()) &&
		len(source.ProtoReflect().GetUnknown()) == 0 && volume.Validate() == nil
}

func validOptionalPostgresAbsenceScope(target *agentpb.ServiceObservationTarget) bool {
	probe := BackingGenerationProbe(target)
	scope := probe.GetAbsenceScope()
	if scope == nil {
		return true
	}
	volume := backingchange.RetainedPredecessorVolume{ID: scope.RetainedVolumeId, Key: scope.RetainedVolumeKey}
	return len(scope.ProtoReflect().GetUnknown()) == 0 &&
		ids.Validate(ids.KindNetwork, scope.ConsumerNetworkId) == nil && volume.Validate() == nil
}

// PostgresAbsenceMatches verifies the complete dedicated census response. An
// unavailable generation result carries no evidence of missing runtime state.
func PostgresAbsenceMatches(probe *agentpb.PostgresGenerationProbe, result *agentpb.PostgresAbsenceObservation) bool {
	return probe.GetAbsenceScope() != nil && probe.GetReplicationSource() == nil &&
		result != nil && len(result.ProtoReflect().GetUnknown()) == 0 &&
		result.ArtifactId == probe.ArtifactId && result.PriorContainerId == probe.ContainerId &&
		validPostgresGenerationContainerID(result.ConsumerDockerId) && proto.Equal(result.Scope, probe.AbsenceScope)
}

// PostgresGenerationMatches binds boot and restart evidence to the exact
// requested runtime and rejects Docker's zero start time for created containers.
func PostgresGenerationMatches(
	probe *agentpb.PostgresGenerationProbe,
	result *agentpb.PostgresGenerationObservation,
) bool {
	if probe == nil || result == nil || result.ArtifactId != probe.ArtifactId ||
		result.LocalImageId != probe.LocalImageId || !validPostgresGenerationContainerID(result.ContainerId) ||
		probe.ContainerId != "" && result.ContainerId != probe.ContainerId ||
		result.StartedAt == nil || result.StartedAt.CheckValid() != nil || result.StartedAt.GetSeconds() <= 0 ||
		!postgresReplicationSourceMatches(probe, result.GetReplicationSource()) {
		return false
	}
	switch result.RestartPolicy {
	case "on-failure":
		return true
	case "", "no", "always", "unless-stopped":
		return result.MaximumRestartRetries == 0
	default:
		return false
	}
}

func postgresReplicationSourceMatches(
	probe *agentpb.PostgresGenerationProbe,
	result *agentpb.PostgresReplicationSourceObservation,
) bool {
	if probe.GetReplicationSource() == nil {
		return result == nil
	}
	var zero [sha256.Size]byte
	return validPostgresReplicationSourceProbe(probe) && result != nil &&
		len(result.ProtoReflect().GetUnknown()) == 0 &&
		result.GetDataDevice() != 0 &&
		result.GetDataInode() != 0 &&
		len(result.GetConfigSha256()) == sha256.Size &&
		!bytes.Equal(result.GetConfigSha256(), zero[:])
}

func validPostgresGenerationContainerID(id string) bool {
	value, err := hex.DecodeString(id)
	return err == nil && len(value) == 32 && hex.EncodeToString(value) == id
}
