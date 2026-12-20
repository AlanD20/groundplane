package executionplan

import (
	"bytes"
	"encoding/json"
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingcatalog"
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
	"gopkg.in/yaml.v3"
)

const maximumPostgresRuntimeChangeReviewBytes = 16 * 1024

// PostgresRuntimeChangeReview describes the non-secret source and preparation
// selected by the Controller. Replication material and effects have separate grants.
type PostgresRuntimeChangeReview struct {
	Source                  backingchange.PostgresReplicationRuntimePin     `json:"source"`
	Bridge                  backingchange.PostgresReplicationBridgeTopology `json:"bridge"`
	SlotNonce               [16]byte                                        `json:"slot_nonce"`
	MaximumRetainedWALBytes int64                                           `json:"maximum_retained_wal_bytes"`
	SeedTools               postgres16protocol.ManagedReleaseImage          `json:"seed_tools"`
}

// PostgresRuntimeChangeAssignment is the approved runtime and committed
// cutover snapshot. A saved Start or a pending effect is never a new grant.
type PostgresRuntimeChangeAssignment struct {
	Plan                 backingchange.Plan
	RuntimeInput         []byte
	Cutover              backingchange.Cutover
	PendingGrantRevision int64
	ManagedEndpoint      *backingchange.ManagedEndpointAuthority
	ManagedEndpointInput workexecution.Input
	Review               PostgresRuntimeChangeReview
}

func EncodePostgresRuntimeChangeAssignment(
	attempt workexecution.Attempt,
	snapshot PostgresRuntimeChangeAssignment,
) (*agentpb.BackingChangeAssignment, error) {
	identity, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		return nil, err
	}
	plan, _, err := CaptureBackingChangePlan(snapshot.Plan)
	if err != nil {
		return nil, err
	}
	progress, err := CaptureBackingChangeProgress(snapshot.Plan, snapshot.Cutover, snapshot.PendingGrantRevision)
	if err != nil {
		return nil, err
	}
	review, err := capturePostgresRuntimeChangeReview(snapshot.Review)
	if err != nil {
		return nil, err
	}
	payload := &agentpb.BackingChangePostgresRuntimeChangeAssignment{
		Plan: plan, RuntimeInput: snapshot.RuntimeInput, CutoverProgress: progress,
		PendingGrantRevision: snapshot.PendingGrantRevision, ReplicationReview: review,
	}
	if attempt.StartedAt != nil {
		if !postgresRollbackWireInstant(*attempt.StartedAt) {
			return nil, invalidBackingChangeDelivery()
		}
		payload.AttemptStartedAtUnixNano = attempt.StartedAt.UnixNano()
	}
	if snapshot.ManagedEndpoint != nil {
		raw, reference, err := CaptureManagedEndpointAuthority(snapshot.Plan, *snapshot.ManagedEndpoint)
		if err != nil || managedEndpointInput(reference) != snapshot.ManagedEndpointInput {
			return nil, invalidBackingChangeDelivery()
		}
		payload.ManagedEndpointAuthority, payload.ManagedEndpointInput = raw, reference
	} else if snapshot.ManagedEndpointInput != (workexecution.Input{}) {
		return nil, invalidBackingChangeDelivery()
	}
	wire := &agentpb.BackingChangeAssignment{Attempt: identity, PostgresRuntimeChange: payload}
	if _, _, err := OpenPostgresRuntimeChangeAssignment(wire, attempt.Executor); err != nil {
		return nil, err
	}
	payload.RuntimeInput = slices.Clone(payload.RuntimeInput)
	return wire, nil
}

// OpenPostgresRuntimeChangeAssignment borrows the runtime bytes from wire.
// The authenticated Agent identity must match the admitted forward attempt.
func OpenPostgresRuntimeChangeAssignment(wire *agentpb.BackingChangeAssignment, identity workexecution.Identity) (
	workexecution.Attempt, PostgresRuntimeChangeAssignment, error,
) {
	var zero PostgresRuntimeChangeAssignment
	payload := wire.GetPostgresRuntimeChange()
	if payload == nil || RejectUnknown(wire) != nil ||
		!proto.Equal(
			wire,
			&agentpb.BackingChangeAssignment{Attempt: wire.GetAttempt(), PostgresRuntimeChange: payload},
		) {
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	attempt, err := workexecution.DecodeAgentAttempt(wire.GetAttempt(), identity)
	if err != nil {
		return workexecution.Attempt{}, zero, err
	}
	if raw := payload.GetAttemptStartedAtUnixNano(); raw != 0 {
		started := time.Unix(0, raw).UTC()
		if !postgresRollbackWireInstant(started) || !started.Before(attempt.Deadline) {
			return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
		}
		attempt.StartedAt = &started
	}
	snapshot, err := openPostgresRuntimeChangeSnapshot(attempt, payload)
	if err != nil {
		return workexecution.Attempt{}, zero, err
	}
	return attempt, snapshot, nil
}

func openPostgresRuntimeChangeSnapshot(
	attempt workexecution.Attempt,
	payload *agentpb.BackingChangePostgresRuntimeChangeAssignment,
) (
	PostgresRuntimeChangeAssignment, error,
) {
	var result PostgresRuntimeChangeAssignment
	if attempt.Direction != workexecution.Forward || attempt.Validate() != nil ||
		len(payload.GetPlan()) == 0 || len(payload.GetPlan()) > maximumBackingChangePlanBytes ||
		json.Unmarshal(payload.GetPlan(), &result.Plan) != nil || result.Plan.Operation != backingchange.ChangeRuntime {
		return PostgresRuntimeChangeAssignment{}, invalidBackingChangeDelivery()
	}
	canonical, reference, err := CaptureBackingChangePlan(result.Plan)
	if err != nil || reference != attempt.Input || !bytes.Equal(canonical, payload.GetPlan()) {
		return PostgresRuntimeChangeAssignment{}, invalidBackingChangeDelivery()
	}
	result.PendingGrantRevision = payload.GetPendingGrantRevision()
	result.Cutover, err = openBackingChangeProgress(
		payload.GetCutoverProgress(),
		result.Plan,
		result.PendingGrantRevision,
	)
	if err != nil || attempt.StartedAt == nil && (result.Cutover.Pending != nil || len(result.Cutover.Receipts) != 0) {
		return PostgresRuntimeChangeAssignment{}, invalidBackingChangeDelivery()
	}
	raw := payload.GetReplicationReview()
	if len(raw) == 0 || len(raw) > maximumPostgresRuntimeChangeReviewBytes ||
		json.Unmarshal(raw, &result.Review) != nil {
		return PostgresRuntimeChangeAssignment{}, invalidBackingChangeDelivery()
	}
	review, err := capturePostgresRuntimeChangeReview(result.Review)
	if err != nil || !bytes.Equal(raw, review) || !result.Review.matchesPlan(result.Plan) {
		return PostgresRuntimeChangeAssignment{}, invalidBackingChangeDelivery()
	}
	result.RuntimeInput = payload.GetRuntimeInput()
	if err := openPostgresRuntimeChangeCandidate(attempt, payload, &result); err != nil {
		return PostgresRuntimeChangeAssignment{}, err
	}
	return result, nil
}

func capturePostgresRuntimeChangeReview(review PostgresRuntimeChangeReview) ([]byte, error) {
	review.Source.Target.StartedAt = review.Source.Target.StartedAt.UTC()
	payload, err := json.Marshal(review)
	if err != nil || len(payload) > maximumPostgresRuntimeChangeReviewBytes {
		return nil, invalidBackingChangeDelivery()
	}
	return payload, nil
}

func (review PostgresRuntimeChangeReview) matchesPlan(plan backingchange.Plan) bool {
	if plan.PriorRuntime == nil || review.SlotNonce == ([16]byte{}) || review.MaximumRetainedWALBytes <= 0 ||
		review.SeedTools.Validate() != nil || review.Bridge.Validate() != nil {
		return false
	}
	target := review.Source.Target
	source, err := review.Source.Reference(plan.PriorRuntime.ID)
	return err == nil && source.Runtime == *plan.PriorRuntime && source.VolumeID == plan.PriorVolume &&
		target.ProjectID == plan.BackingProject && target.EnvironmentID == plan.Environment
}

func openPostgresRuntimeChangeCandidate(
	attempt workexecution.Attempt,
	payload *agentpb.BackingChangePostgresRuntimeChangeAssignment,
	result *PostgresRuntimeChangeAssignment,
) error {
	plan, source := result.Plan, result.Review.Source.Target
	if plan.Mode == backingchange.Direct {
		if len(payload.GetManagedEndpointAuthority()) != 0 || payload.GetManagedEndpointInput() != nil ||
			source.ServiceID != plan.Service {
			return invalidBackingChangeDelivery()
		}
		runtime, err := OpenBackingInstanceRuntime(result.RuntimeInput, plan)
		if err != nil || !validDirectPostgresRuntimeChangeCandidate(runtime) {
			return invalidBackingChangeDelivery()
		}
		for _, network := range runtime.GetCompose().GetNetworks() {
			if network.GetNetworkId() == result.Review.Bridge.Network {
				return invalidBackingChangeDelivery()
			}
		}
		return nil
	}
	authority, reference, err := OpenManagedEndpointAuthority(plan, attempt.Executor.HostID,
		payload.GetManagedEndpointAuthority(), payload.GetManagedEndpointInput())
	if err != nil || source.ServiceID == plan.Service || source.ServiceID == authority.Proxy.ServiceID ||
		source.ServiceID == authority.CandidateServiceID || source.DataVolumeKey != authority.OriginalVolumeKey ||
		result.Review.Bridge.Network == authority.ConsumerNetwork.ID || result.Review.Bridge.Network == authority.UpstreamNetwork.ID {
		return invalidBackingChangeDelivery()
	}
	if _, err := OpenManagedPostgresPreparation(plan, authority, reference, attempt.Executor.HostID, result.RuntimeInput); err != nil {
		return err
	}
	result.ManagedEndpoint, result.ManagedEndpointInput = &authority, reference
	return nil
}

func validDirectPostgresRuntimeChangeCandidate(runtime *agentpb.BackingInstanceRuntime) bool {
	artifact := runtime.GetCompose()
	if !backingcatalog.ValidImage("postgres", "16", runtime.GetImageReference()) || len(artifact.GetServices()) != 1 {
		return false
	}
	service := artifact.GetServices()[0]
	var document struct {
		Services map[string]struct {
			Restart string `yaml:"restart"`
		} `yaml:"services"`
	}
	return service.GetHasHealthcheck() && yaml.Unmarshal(artifact.GetCanonicalYaml(), &document) == nil &&
		document.Services[service.GetComposeName()].Restart == "no"
}
