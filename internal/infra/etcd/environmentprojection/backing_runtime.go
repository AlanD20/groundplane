package environmentprojection

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingcatalog"
	"github.com/AlanD20/groundplane/internal/common/backingprovision"
	"github.com/AlanD20/groundplane/internal/common/backingruntimefact"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/common/workloadimage"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

// BackingRuntimeReceipt seals the actual native image and exact artifact from
// successful assigned provisioning. It exists only in acknowledged applied state.
type BackingRuntimeReceipt struct {
	ServiceID            string                                        `json:"service_id"`
	ArtifactSHA256       string                                        `json:"artifact_sha256"`
	LocalImageID         string                                        `json:"local_image_id"`
	ManagedReleaseSHA256 string                                        `json:"managed_release_sha256"`
	Adapter              string                                        `json:"adapter"`
	Attempt              workexecution.Attempt                         `json:"attempt"`
	Checkpoint           workexecution.Checkpoint                      `json:"checkpoint"`
	Observation          backingruntimefact.Observation                `json:"observation"`
	RenderGeneration     uint64                                        `json:"render_generation"`
	AcknowledgedAt       time.Time                                     `json:"acknowledged_at"`
	ManagedProvision     *ManagedPostgresProvisionRuntime              `json:"managed_provision,omitempty"`
	ManagedAdoption      *BackingManagedPostgresAdoptionRuntime        `json:"managed_adoption,omitempty"`
	Restore              *BackingRestoreRuntimeReceipt                 `json:"restore,omitempty"`
	MySQLRestore         *BackingMySQLRestoreRuntimeReceipt            `json:"mysql_restore,omitempty"`
	Rollback             *BackingRollbackRuntimeReceipt                `json:"rollback,omitempty"`
	ManagedRollback      *BackingManagedPostgresRollbackRuntimeReceipt `json:"managed_rollback,omitempty"`
	RuntimeChange        *BackingPostgresRuntimeChangeReceipt          `json:"runtime_change,omitempty"`
}

// ValidateBackingProvisioningReceipt validates self-contained native execution
// proof. No Task journal or live executor slot is needed after publication.
func ValidateBackingProvisioningReceipt(source BackingRuntimeReceipt) error {
	attempt, checkpoint := source.Attempt, source.Checkpoint
	if backingRuntimeKinds(source) != 0 ||
		attempt.Validate() != nil || attempt.Direction != workexecution.Forward ||
		attempt.Executor.Executor != workexecution.Agent ||
		attempt.StartedAt == nil ||
		attempt.FinishedAt == nil ||
		attempt.Result == nil ||
		attempt.Outcome != workexecution.Succeeded && attempt.Outcome != workexecution.Cancelled &&
			attempt.Outcome != workexecution.Superseded ||
		checkpoint.AttemptID != attempt.ID ||
		checkpoint.Sequence == 0 ||
		checkpoint.Evidence.Validate() != nil ||
		checkpoint.Evidence.ID != attempt.Input.ID ||
		!source.AcknowledgedAt.Equal(*attempt.FinishedAt) ||
		checkpoint.RecordedAt.IsZero() ||
		checkpoint.RecordedAt.Location() != time.UTC ||
		checkpoint.RecordedAt.Before(*attempt.StartedAt) ||
		checkpoint.RecordedAt.After(source.AcknowledgedAt) ||
		backingruntimefact.ValidateObservation(source.Observation) != nil ||
		source.Observation.ServiceID != source.ServiceID ||
		source.Observation.ObservedAt.Before(*attempt.StartedAt) ||
		source.Observation.ObservedAt.After(source.AcknowledgedAt) ||
		source.Observation.LocalImageID != source.LocalImageID {
		return invalidBackingRuntime()
	}
	stageID, err := backingprovision.StageID(attempt.WorkItemID, backingprovision.VerifyRuntime)
	if err != nil || stageID != checkpoint.StageID {
		return invalidBackingRuntime()
	}
	evidence, err := backingprovision.CompletionEvidence(attempt, checkpoint, source.Observation)
	if err != nil || evidence != *attempt.Result {
		return invalidBackingRuntime()
	}
	return nil
}

func CloneBackingRuntimeReceipt(source *BackingRuntimeReceipt) *BackingRuntimeReceipt {
	if source == nil {
		return nil
	}
	copy := *source
	if source.Attempt.StartedAt != nil {
		at := *source.Attempt.StartedAt
		copy.Attempt.StartedAt = &at
	}
	if source.Attempt.FinishedAt != nil {
		at := *source.Attempt.FinishedAt
		copy.Attempt.FinishedAt = &at
	}
	if source.Attempt.Result != nil {
		result := *source.Attempt.Result
		copy.Attempt.Result = &result
	}
	copy.Observation = backingruntimefact.CloneObservations([]backingruntimefact.Observation{source.Observation})[0]
	if source.ManagedProvision != nil {
		provision := *source.ManagedProvision
		provision.Plan.Environment = bytes.Clone(provision.Plan.Environment)
		copy.ManagedProvision = &provision
	}
	if source.ManagedAdoption != nil {
		adoption := *source.ManagedAdoption
		copy.ManagedAdoption = &adoption
	}
	if source.Restore != nil {
		restore := *source.Restore
		restore.Files = make([]*agentpb.MaterializeFile, len(source.Restore.Files))
		for i, file := range source.Restore.Files {
			restore.Files[i] = proto.CloneOf(file)
		}
		if restore.ManagedEndpoint != nil {
			endpoint := *restore.ManagedEndpoint
			restore.ManagedEndpoint = &endpoint
		}
		copy.Restore = &restore
	}
	if source.MySQLRestore != nil {
		restore := *source.MySQLRestore
		restore.Runtime = bytes.Clone(restore.Runtime)
		restore.Cutover.Receipts = slices.Clone(restore.Cutover.Receipts)
		if restore.Cutover.Pending != nil {
			effect := *restore.Cutover.Pending
			restore.Cutover.Pending = &effect
		}
		copy.MySQLRestore = &restore
	}
	if source.Rollback != nil {
		rollback := cloneBackingRollbackRuntimeReceipt(*source.Rollback)
		copy.Rollback = &rollback
	}
	if source.ManagedRollback != nil {
		rollback := cloneBackingManagedRollbackRuntimeReceipt(*source.ManagedRollback)
		copy.ManagedRollback = &rollback
	}
	if source.RuntimeChange != nil {
		runtimeChange := cloneBackingPostgresRuntimeChange(*source.RuntimeChange)
		copy.RuntimeChange = &runtimeChange
	}
	return &copy
}

func ValidateBackingRuntimeReceipt(projection EnvironmentComposeProjection) error {
	if projection.BackingRuntime == nil {
		return nil
	}
	_, _, err := SelectBackingRuntime(projection, projection.BackingRuntime.ServiceID)
	return err
}

// SelectBackingRuntime never substitutes a prepared projection for a receipt.
// Metadata may advance the aggregate generation while preserving these bytes.
func SelectBackingRuntime(
	projection EnvironmentComposeProjection,
	serviceID string,
) (*agentpb.ComposeArtifact, *agentpb.ComposeService, error) {
	source := projection.BackingRuntime
	if source == nil || source.ServiceID != serviceID || backingRuntimeKinds(*source) > 1 ||
		!recordcodec.ValidSHA256(source.ArtifactSHA256) ||
		(!backingcatalog.Managed(source.Adapter) && source.Adapter != "custom") ||
		(source.Adapter == "postgres" && !recordcodec.ValidSHA256(source.ManagedReleaseSHA256)) ||
		(source.Adapter != "postgres" && source.ManagedReleaseSHA256 != "") ||
		!workloadimage.LocalIDValid(source.LocalImageID) || source.RenderGeneration > projection.RenderGeneration ||
		source.AcknowledgedAt.IsZero() || source.AcknowledgedAt.Location() != time.UTC {
		return nil, nil, invalidBackingRuntime()
	}
	member := false
	for _, desired := range projection.DesiredServices {
		if desired.Desired.ID == serviceID && desired.EnvironmentID == projection.EnvironmentID &&
			desired.Desired.Adapter == source.Adapter && desired.BackingNetworkID != "" &&
			(source.ManagedAdoption == nil || desired.Desired.AdapterVersion == "16" &&
				desired.BackingNetworkID == source.ManagedAdoption.Topology.ConsumerNetwork.ID) &&
			(source.Rollback == nil || desired.BackingNetworkID == source.Rollback.Original.ConsumerNetworkID) &&
			(source.Restore == nil || source.Restore.ManagedEndpoint == nil ||
				desired.BackingNetworkID == source.Restore.ManagedEndpoint.ConsumerNetwork.ID) &&
			(source.RuntimeChange == nil || desired.Desired.AdapterVersion == "16" &&
				desired.Desired.Restart == source.RuntimeChange.Restarted.Policy.Name &&
				desired.BackingNetworkID == runtimeChangeConsumerNetwork(*source.RuntimeChange)) {
			member = true
		}
	}
	digest := sha256.Sum256(projection.ComposeArtifact)
	if !member || hex.EncodeToString(digest[:]) != source.ArtifactSHA256 {
		return nil, nil, invalidBackingRuntime()
	}
	if source.ManagedProvision != nil {
		plan, err := validateManagedPostgresProvisionProjection(projection)
		if err != nil || source.ManagedProvision.Topology.ConsumerNetwork.ID != plan.ConsumerID {
			return nil, nil, invalidBackingRuntime()
		}
		_, reference, err := backingprovision.CaptureManagedPostgresProvision(plan)
		if err != nil || reference != source.Attempt.Input {
			return nil, nil, invalidBackingRuntime()
		}
		return SelectManagedPostgresProvisionRuntime(*source, projection.ComposeArtifact)
	}
	if projection.ManagedPostgresProvision != nil {
		return nil, nil, invalidBackingRuntime()
	}
	if source.ManagedAdoption != nil {
		if source.ManagedAdoption.Topology.Primary.EnvironmentID != projection.EnvironmentID {
			return nil, nil, invalidBackingRuntime()
		}
		return SelectBackingManagedPostgresAdoptionRuntime(*source, projection.ComposeArtifact)
	}
	if source.ManagedRollback != nil {
		if !matchesManagedRollbackProjection(projection, source.ManagedRollback.Assignment.Original) {
			return nil, nil, invalidBackingRuntime()
		}
		return SelectBackingManagedPostgresRollbackRuntime(*source, projection.ComposeArtifact)
	}
	if source.MySQLRestore != nil {
		return selectBackingMySQLRestoreRuntime(*source, projection.ComposeArtifact)
	}
	if source.Rollback != nil {
		return SelectBackingRollbackRuntime(*source, projection.ComposeArtifact)
	}
	if source.Restore != nil {
		return SelectBackingRestoreRuntime(*source, projection.ComposeArtifact)
	}
	if source.RuntimeChange != nil {
		if source.RuntimeChange.Plan.Environment != projection.EnvironmentID {
			return nil, nil, invalidBackingRuntime()
		}
		return SelectBackingPostgresRuntimeChange(*source, projection.ComposeArtifact)
	}
	if err := ValidateBackingProvisioningReceipt(*source); err != nil {
		return nil, nil, err
	}
	artifact := &agentpb.ComposeArtifact{}
	if proto.Unmarshal(projection.ComposeArtifact, artifact) != nil || artifact.OwnerId != projection.EnvironmentID {
		return nil, nil, invalidBackingRuntime()
	}
	workload, err := backingruntimefact.Workload(artifact, serviceID, source.Attempt.Input.ID, source.RenderGeneration)
	if err != nil {
		return nil, nil, err
	}
	if !backingruntimefact.MatchesObservation(source.Observation, artifact, workload) {
		return nil, nil, invalidBackingRuntime()
	}
	return artifact, workload, nil
}

func backingRuntimeKinds(source BackingRuntimeReceipt) int {
	count := 0
	for _, present := range []bool{source.ManagedProvision != nil, source.ManagedAdoption != nil, source.Restore != nil, source.MySQLRestore != nil,
		source.Rollback != nil, source.ManagedRollback != nil, source.RuntimeChange != nil} {
		if present {
			count++
		}
	}
	return count
}

func invalidBackingRuntime() error {
	return errs.New(errs.KindStateConflict, "acknowledged Backing runtime receipt is unavailable or changed")
}
