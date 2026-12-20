package composehelper

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

type PostgresReplicationBridgeAction string

const (
	PostgresReplicationBridgeCreate         PostgresReplicationBridgeAction = "create"
	PostgresReplicationBridgeAttach         PostgresReplicationBridgeAction = "attach_source"
	postgresReplicationBridgeDispatchWindow                                 = 15 * time.Second
)

type PostgresReplicationPrivateBridgePreflight struct {
	Action                PostgresReplicationBridgeAction
	Scope                 workexecution.Input
	Source                backingchange.RuntimeGeneration
	NetworkID             string
	CreateRevision        int64
	ServingNetworksSHA256 string
	ObservedAt            time.Time
}

// PostgresReplicationPrivateBridgeGrant must come from the current authenticated
// Controller attempt. An action is admitted once by a transaction that stores
// its exact preflight. Replay reopens evidence only; it cannot dispatch.
type PostgresReplicationPrivateBridgeGrant struct {
	Preflight  PostgresReplicationPrivateBridgePreflight
	Revision   int64
	AdmittedAt time.Time
	ExpiresAt  time.Time
	Replay     bool
}

type PostgresReplicationCreatedPrivateBridge struct {
	Scope                 workexecution.Input
	CreateRevision        int64
	NetworkID             string
	CreatedAt, ObservedAt time.Time
	ServingNetworksSHA256 string
	ServingTopologySHA256 string
}

type PostgresReplicationAttachedPrivateBridge struct {
	Created          PostgresReplicationCreatedPrivateBridge
	AttachRevision   int64
	SourceEndpointID string
	ObservedAt       time.Time
}

func openPostgresPrivateBridgeSpec(spec PostgresReplicationPrivateBridgeSpec) (string, workexecution.Input, error) {
	if !spec.valid() {
		return "", workexecution.Input{}, invalidReplicationProbe()
	}
	name, err := networkname.New(spec.Network)
	if err != nil {
		return "", workexecution.Input{}, err
	}
	attempt := spec.Scope.Attempt
	const version = "postgres16-private-replication-bridge-v1"
	raw, err := json.Marshal(struct {
		Version, Task, Work, Attempt, Name, Subnet, Gateway, SourceAddress, StandbyAddress string
		Executor                                                                           workexecution.Identity
		Plan                                                                               workexecution.Input
		Original                                                                           backingchange.RuntimeGeneration
	}{version, attempt.TaskID, attempt.WorkItemID, attempt.ID, name, spec.Subnet.String(), spec.Gateway.String(),
		spec.SourceAddress.String(), spec.StandbyAddress.String(), attempt.Executor, attempt.Input, spec.Scope.Source.Generation})
	if err != nil {
		return "", workexecution.Input{}, err
	}
	digest := sha256.Sum256(raw)
	return name, workexecution.Input{ID: attempt.Input.ID, SHA256: hex.EncodeToString(digest[:])}, nil
}

func validPostgresPrivateBridgeGrant(spec PostgresReplicationPrivateBridgeSpec, scope workexecution.Input,
	grant PostgresReplicationPrivateBridgeGrant, action PostgresReplicationBridgeAction, now time.Time, dispatch bool,
) bool {
	preflight := grant.Preflight
	attempt := spec.Scope.Attempt
	if preflight.Action != action || preflight.Scope != scope || preflight.Source != spec.Scope.Source.Generation ||
		!validReplicationDockerID(preflight.ServingNetworksSHA256) || grant.Revision <= preflight.CreateRevision ||
		grant.Revision <= 0 || preflight.ObservedAt.Before(*attempt.StartedAt) || grant.AdmittedAt.Before(preflight.ObservedAt) ||
		grant.AdmittedAt.After(
			now,
		) || grant.ExpiresAt.After(attempt.Deadline) || !grant.ExpiresAt.After(grant.AdmittedAt) ||
		grant.ExpiresAt.Sub(
			grant.AdmittedAt,
		) > postgresReplicationBridgeDispatchWindow || !now.Before(attempt.Deadline) ||
		dispatch && (grant.Replay || !now.Before(grant.ExpiresAt)) {
		return false
	}
	if action == PostgresReplicationBridgeCreate {
		return preflight.CreateRevision == 0 && preflight.NetworkID == ""
	}
	return preflight.CreateRevision > 0 && validReplicationDockerID(preflight.NetworkID)
}

func privateBridgeReadContext(ctx context.Context, taskRunner runner.Runner, spec PostgresReplicationPrivateBridgeSpec,
) (context.Context, context.CancelFunc, string, workexecution.Input, error) {
	name, scope, err := openPostgresPrivateBridgeSpec(spec)
	if err != nil || ctx == nil || taskRunner == nil || ctx.Err() != nil ||
		!time.Now().Before(spec.Scope.Attempt.Deadline) {
		return nil, nil, "", workexecution.Input{}, invalidReplicationProbe()
	}
	until := time.Now().Add(postgresPrivateBridgeObservationWindow)
	if spec.Scope.Attempt.Deadline.Before(until) {
		until = spec.Scope.Attempt.Deadline
	}
	bounded, cancel := context.WithDeadline(ctx, until)
	return bounded, cancel, name, scope, nil
}
