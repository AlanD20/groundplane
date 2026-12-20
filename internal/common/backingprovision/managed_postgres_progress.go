package backingprovision

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"slices"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type ManagedPostgresStage string

const (
	ManagedPrepareDirectories ManagedPostgresStage = "prepare_directories"
	ManagedWriteConfiguration ManagedPostgresStage = "write_configuration"
	ManagedConsumerBridge     ManagedPostgresStage = "consumer_bridge"
	ManagedUpstreamBridge     ManagedPostgresStage = "upstream_bridge"
	ManagedDataVolume         ManagedPostgresStage = "data_volume"
	ManagedSocketVolume       ManagedPostgresStage = "socket_volume"
	ManagedPrimaryCreate      ManagedPostgresStage = "primary_create"
	ManagedProxyCreate        ManagedPostgresStage = "proxy_create"
	ManagedVerifyDormant      ManagedPostgresStage = "verify_dormant"
	ManagedStartPrimary       ManagedPostgresStage = "start_primary"
	ManagedStartProxy         ManagedPostgresStage = "start_proxy"
)

var managedPostgresStages = [...]ManagedPostgresStage{ManagedPrepareDirectories, ManagedWriteConfiguration,
	ManagedConsumerBridge, ManagedUpstreamBridge, ManagedDataVolume, ManagedSocketVolume, ManagedPrimaryCreate, ManagedProxyCreate,
	ManagedVerifyDormant, ManagedStartPrimary, ManagedStartProxy}

type ManagedPostgresGrant struct {
	Stage      ManagedPostgresStage `json:"stage"`
	AdmittedAt time.Time            `json:"admitted_at"`
}

type ManagedPostgresObservation struct {
	Stage         ManagedPostgresStage                  `json:"stage"`
	GrantRevision int64                                 `json:"grant_revision"`
	ObservedAt    time.Time                             `json:"observed_at"`
	Object        string                                `json:"object,omitempty"`
	Storage       backingchange.PostgresStorageIdentity `json:"storage,omitzero"`
	StartedAt     time.Time                             `json:"started_at,omitzero"`
	ContentSHA256 string                                `json:"content_sha256,omitempty"`
	PrimaryHash   string                                `json:"primary_hash,omitempty"`
	ProxyHash     string                                `json:"proxy_hash,omitempty"`
}

type ManagedPostgresReceipt struct {
	Grant       ManagedPostgresGrant       `json:"grant"`
	Observation ManagedPostgresObservation `json:"observation"`
}

type ManagedPostgresProgress struct {
	AttemptID string                   `json:"attempt_id"`
	Input     workexecution.Input      `json:"input"`
	Receipts  []ManagedPostgresReceipt `json:"receipts,omitempty"`
	Pending   *ManagedPostgresGrant    `json:"pending,omitempty"`
}

func (progress ManagedPostgresProgress) Sequence() uint64 {
	sequence := uint64(2 * len(progress.Receipts))
	if progress.Pending != nil {
		sequence++
	}
	return sequence
}

func (progress ManagedPostgresProgress) Complete() bool {
	return progress.Pending == nil && len(progress.Receipts) == len(managedPostgresStages)
}

// Checkpoint binds the native cursor to the exact effect ledger, independently
// of the storage envelope used by the Controller.
func (progress ManagedPostgresProgress) Checkpoint(
	plan ManagedPostgresProvision,
	attempt workexecution.Attempt,
) (workexecution.Checkpoint, error) {
	if progress.Validate(plan, attempt) != nil || progress.Sequence() == 0 {
		return workexecution.Checkpoint{}, invalidManagedPostgresProvision()
	}
	var stage ManagedPostgresStage
	var recordedAt time.Time
	if pending := progress.Pending; pending != nil {
		stage, recordedAt = pending.Stage, pending.AdmittedAt
	} else {
		observation := progress.Receipts[len(progress.Receipts)-1].Observation
		stage, recordedAt = observation.Stage, observation.ObservedAt
	}
	stageID, err := ManagedPostgresStageID(attempt.WorkItemID, stage)
	if err != nil {
		return workexecution.Checkpoint{}, err
	}
	raw, err := json.Marshal(progress)
	if err != nil {
		return workexecution.Checkpoint{}, invalidManagedPostgresProvision()
	}
	digest := sha256.Sum256(append([]byte("groundplane-managed-postgres-provision-progress-v1\n"), raw...))
	return workexecution.Checkpoint{
		AttemptID:  attempt.ID,
		StageID:    stageID,
		Sequence:   progress.Sequence(),
		RecordedAt: recordedAt,
		Evidence:   workexecution.Input{ID: attempt.Input.ID, SHA256: hex.EncodeToString(digest[:])},
	}, nil
}

func (progress ManagedPostgresProgress) MatchesInstallation(topology backingchange.ManagedPostgresTopology) bool {
	if !progress.Complete() {
		return false
	}
	consumer, _ := progress.Receipt(ManagedConsumerBridge)
	upstream, _ := progress.Receipt(ManagedUpstreamBridge)
	dormant, _ := progress.Receipt(ManagedVerifyDormant)
	primary, _ := progress.Receipt(ManagedStartPrimary)
	proxy, _ := progress.Receipt(ManagedStartProxy)
	return consumer.Observation.Object == topology.ConsumerNetwork.DockerID &&
		upstream.Observation.Object == topology.UpstreamNetwork.DockerID &&
		dormant.Observation.Storage == topology.PrimaryStorage &&
		primary.Observation.Object == topology.Primary.ContainerID &&
		proxy.Observation.Object == topology.Proxy.ContainerID &&
		primary.Observation.StartedAt.Equal(topology.Primary.StartedAt) &&
		proxy.Observation.StartedAt.Equal(topology.Proxy.StartedAt) &&
		!topology.ObservedAt.Before(proxy.Observation.ObservedAt)
}

func (progress ManagedPostgresProgress) Receipt(stage ManagedPostgresStage) (ManagedPostgresReceipt, bool) {
	index := slices.Index(managedPostgresStages[:], stage)
	if index < 0 || index >= len(progress.Receipts) {
		return ManagedPostgresReceipt{}, false
	}
	return progress.Receipts[index], true
}

func (progress ManagedPostgresProgress) CanBegin(stage ManagedPostgresStage) bool {
	return progress.Pending == nil && len(progress.Receipts) < len(managedPostgresStages) &&
		stage == managedPostgresStages[len(progress.Receipts)]
}

func ManagedPostgresStageID(workID string, stage ManagedPostgresStage) (string, error) {
	switch stage {
	case ManagedPrepareDirectories:
		return StageID(workID, PrepareDirectories)
	case ManagedWriteConfiguration:
		return StageID(workID, WriteConfiguration)
	}
	at, err := ids.Timestamp(ids.KindWorkItem, workID)
	if err != nil || !slices.Contains(managedPostgresStages[:], stage) {
		return "", invalidManagedPostgresProvision()
	}
	return ids.DeriveAt(ids.KindStep, at, workID, "managed-postgres-"+string(stage)), nil
}

func (progress ManagedPostgresProgress) Validate(plan ManagedPostgresProvision, attempt workexecution.Attempt) error {
	if attempt.StartedAt == nil || attempt.Direction != workexecution.Forward ||
		attempt.Executor.HostID != plan.Placement.HostID ||
		progress.AttemptID != attempt.ID ||
		progress.Input != attempt.Input ||
		plan.PlanID != progress.Input.ID ||
		plan.TaskID != attempt.TaskID ||
		plan.WorkItemID != attempt.WorkItemID ||
		len(progress.Receipts) > len(managedPostgresStages) {
		return invalidManagedPostgresProvision()
	}
	previousAt, previousRevision := *attempt.StartedAt, int64(0)
	for index, receipt := range progress.Receipts {
		grant, observation := receipt.Grant, receipt.Observation
		if grant.Stage != managedPostgresStages[index] || grant.AdmittedAt.Before(previousAt) ||
			!managedProvisionInstant(grant.AdmittedAt) ||
			observation.Stage != grant.Stage ||
			observation.GrantRevision <= previousRevision ||
			!managedProvisionInstant(observation.ObservedAt) ||
			observation.ObservedAt.Before(grant.AdmittedAt) ||
			!observation.ObservedAt.Before(attempt.Deadline) ||
			!progress.validObservation(plan, grant, observation) {
			return invalidManagedPostgresProvision()
		}
		previousAt, previousRevision = observation.ObservedAt, observation.GrantRevision
	}
	if pending := progress.Pending; pending != nil {
		if len(progress.Receipts) == len(managedPostgresStages) ||
			pending.Stage != managedPostgresStages[len(progress.Receipts)] ||
			!managedProvisionInstant(pending.AdmittedAt) ||
			pending.AdmittedAt.Before(previousAt) ||
			!pending.AdmittedAt.Before(attempt.Deadline) {
			return invalidManagedPostgresProvision()
		}
	}
	return nil
}

func (progress ManagedPostgresProgress) validObservation(
	plan ManagedPostgresProvision,
	grant ManagedPostgresGrant,
	value ManagedPostgresObservation,
) bool {
	// Each stage owns only the fields it can actually observe.
	selected := ManagedPostgresObservation{
		Stage:         value.Stage,
		GrantRevision: value.GrantRevision,
		ObservedAt:    value.ObservedAt,
	}
	switch value.Stage {
	case ManagedPrepareDirectories:
		selected.Storage = value.Storage
		if !value.Storage.Valid() {
			return false
		}
	case ManagedWriteConfiguration:
		var descriptor agentpb.MaterializeFile
		if proto.Unmarshal(plan.Environment, &descriptor) != nil || len(descriptor.GetSha256()) != 32 {
			return false
		}
		selected.ContentSHA256 = hex.EncodeToString(descriptor.GetSha256())
	case ManagedConsumerBridge, ManagedUpstreamBridge, ManagedPrimaryCreate, ManagedProxyCreate:
		if !managedPostgresDockerID(value.Object) {
			return false
		}
		for _, stage := range []ManagedPostgresStage{ManagedConsumerBridge, ManagedUpstreamBridge, ManagedPrimaryCreate, ManagedProxyCreate} {
			if earlier, found := progress.Receipt(stage); stage != value.Stage && found &&
				earlier.Observation.Object == value.Object {
				return false
			}
		}
		selected.Object = value.Object
	case ManagedDataVolume:
		selected.Object = "gp_vol_" + strings.ToLower(plan.DataVolumeID)
	case ManagedSocketVolume:
		var artifact agentpb.ComposeArtifact
		if proto.Unmarshal(plan.Compose, &artifact) != nil {
			return false
		}
		for _, service := range artifact.GetServices() {
			if service.GetServiceId() == plan.PrimaryID {
				socket, err := postgres16protocol.SelectSocketVolume(&artifact, service)
				if err != nil || socket == nil {
					return false
				}
				selected.Object = socket.DockerName()
				break
			}
		}
		if selected.Object == "" {
			return false
		}
	case ManagedVerifyDormant:
		directories, found := progress.Receipt(ManagedPrepareDirectories)
		if !found || !managedPostgresDockerID(value.PrimaryHash) || !managedPostgresDockerID(value.ProxyHash) {
			return false
		}
		selected.Storage, selected.PrimaryHash, selected.ProxyHash = directories.Observation.Storage, value.PrimaryHash, value.ProxyHash
	case ManagedStartPrimary, ManagedStartProxy:
		create := ManagedPrimaryCreate
		if value.Stage == ManagedStartProxy {
			create = ManagedProxyCreate
		}
		previous, found := progress.Receipt(create)
		if !found || !managedProvisionInstant(value.StartedAt) || value.StartedAt.Before(grant.AdmittedAt) ||
			value.StartedAt.After(value.ObservedAt) {
			return false
		}
		selected.Object, selected.StartedAt = previous.Observation.Object, value.StartedAt
	default:
		return false
	}
	return selected == value
}

func managedProvisionInstant(value time.Time) bool {
	return !value.IsZero() && value.Location() == time.UTC
}

func managedPostgresDockerID(value string) bool {
	if len(value) != 64 || value != strings.ToLower(value) || strings.Trim(value, "0") == "" {
		return false
	}
	_, err := hex.DecodeString(value)
	return err == nil
}
