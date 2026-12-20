package backingchange

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingpostgresruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func managedPostgresPublicationRollback(ref AttemptRef, loaded snapshot, inputs InstanceInputs,
	compiled environmentprojection.EnvironmentComposeProjection, prior change.ManagedPostgresTopology,
	postgres, applied *keyvalue.KeyValue,
) (PostgresServingPublication, error) {
	plan := loaded.state.Plan
	result := PostgresServingPublication{Attempt: ref, ServiceID: plan.Service, OriginalRuntime: inputs.PriorRuntime,
		OriginalAbsence: inputs.PriorAbsence, ServingProof: loaded.state.Cutover.Receipts[5].Proof}
	if applied == nil {
		return PostgresServingPublication{}, conflict(
			"Managed PostgreSQL serving publication lost the predecessor projection",
		)
	}
	previous, err := environmentprojection.DecodeEnvironmentComposeProjectionStorage(applied.Value)
	if err != nil || previous.EnvironmentID != plan.Environment ||
		previous.RenderGeneration != prior.RenderGeneration ||
		len(previous.DesiredServices) != 1 ||
		previous.DesiredServices[0].Desired.ID != plan.Service ||
		previous.DesiredServices[0].Desired.Name != compiled.DesiredServices[0].Desired.Name ||
		previous.DesiredServices[0].BackingNetworkID != prior.ConsumerNetwork.ID {
		return PostgresServingPublication{}, conflict(
			"Managed PostgreSQL serving publication changed the original Backing identity",
		)
	}
	previousArtifact := &agentpb.ComposeArtifact{}
	digest := sha256.Sum256(previous.ComposeArtifact)
	if proto.Unmarshal(previous.ComposeArtifact, previousArtifact) != nil ||
		previousArtifact.GetArtifactId() != prior.PrimaryArtifactID ||
		hex.EncodeToString(digest[:]) != prior.PrimaryArtifactSHA256 {
		return PostgresServingPublication{}, conflict(
			"Managed PostgreSQL serving publication lost the exact predecessor artifact",
		)
	}
	if err := validateRetainedManagedPostgresVolumes(previous, previousArtifact, prior.Primary); err != nil {
		return PostgresServingPublication{}, err
	}
	result.OriginalApplied, result.OriginalAppliedRev = applied.Value, applied.ModRevision
	if postgres == nil {
		return result, nil
	}
	current, err := backingpostgresruntime.Decode(postgres.Value)
	if err != nil || current.EnvironmentID != plan.Environment || current.ServiceID != plan.Service ||
		current.LocalImageID != prior.Primary.ImageID || !bytes.Equal(current.Artifact, previous.ComposeArtifact) {
		return PostgresServingPublication{}, conflict(
			"Managed PostgreSQL serving publication changed the retained primary runtime",
		)
	}
	artifact, workload, err := backingpostgresruntime.Select(current)
	if err != nil || artifact.GetArtifactId() != prior.PrimaryArtifactID ||
		workload.GetServiceId() != prior.Primary.ServiceID ||
		workload.GetComposeName() != prior.Primary.ComposeName {
		return PostgresServingPublication{}, conflict(
			"Managed PostgreSQL serving publication lost the retained primary artifact",
		)
	}
	result.OriginalPostgres, result.OriginalPostgresRev = postgres.Value, postgres.ModRevision
	return result, nil
}

func postgresPublicationRollback(
	ref AttemptRef,
	loaded snapshot,
	inputs InstanceInputs,
	compiled environmentprojection.EnvironmentComposeProjection,
	postgres, applied *keyvalue.KeyValue,
	volumeDirectory string,
) (PostgresServingPublication, error) {
	plan := loaded.state.Plan
	result := PostgresServingPublication{Attempt: ref, ServiceID: plan.Service, OriginalRuntime: inputs.PriorRuntime,
		OriginalAbsence: inputs.PriorAbsence, ServingProof: loaded.state.Cutover.Receipts[5].Proof}
	if applied != nil {
		previous, err := environmentprojection.DecodeEnvironmentComposeProjectionStorage(applied.Value)
		if err != nil || previous.EnvironmentID != plan.Environment || len(previous.DesiredServices) != 1 ||
			previous.DesiredServices[0].Desired.ID != plan.Service || previous.DesiredServices[0].Desired.Name != compiled.DesiredServices[0].Desired.Name {
			return PostgresServingPublication{}, conflict(
				"PostgreSQL serving publication changed the original Backing identity",
			)
		}
		result.OriginalApplied, result.OriginalAppliedRev = applied.Value, applied.ModRevision
	}
	if postgres != nil {
		previous, err := backingpostgresruntime.Decode(postgres.Value)
		if err != nil || previous.EnvironmentID != plan.Environment || previous.ServiceID != plan.Service {
			return PostgresServingPublication{}, conflict(
				"PostgreSQL serving publication changed current runtime ownership",
			)
		}
		if plan.PriorRuntime != nil {
			prior, err := executionplan.OpenBackingInstancePredecessorFromVolumeDirectory(
				inputs.PriorRuntime,
				plan,
				ref.Executor.HostID,
				volumeDirectory,
			)
			digest := sha256.Sum256(previous.Artifact)
			if err != nil || prior.ServingRevision != postgres.ModRevision ||
				prior.AppliedArtifactSHA256 != hex.EncodeToString(digest[:]) {
				return PostgresServingPublication{}, conflict(
					"PostgreSQL serving publication changed the sealed predecessor runtime",
				)
			}
		}
		result.OriginalPostgres, result.OriginalPostgresRev = postgres.Value, postgres.ModRevision
	} else if plan.PriorRuntime != nil {
		return PostgresServingPublication{}, conflict("PostgreSQL serving publication lost the sealed predecessor runtime")
	}
	return result, nil
}
