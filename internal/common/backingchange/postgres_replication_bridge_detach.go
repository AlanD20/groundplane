package backingchange

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

// PostgresReplicationBridgeDetachPreflight repeats the committed source-only
// observation immediately before granting disconnection of the exact source.
type PostgresReplicationBridgeDetachPreflight struct {
	Observed            PostgresReplicationBridgeAttachObservation `json:"observed"`
	ObservationRevision int64                                      `json:"observation_revision"`
	SourceContainerID   string                                     `json:"source_container_id"`
}

func (before PostgresReplicationBridgeDetachPreflight) Validate(anchor PostgresReplicationBridgeAttachObservation,
	anchorRevision int64, sourceContainerID string,
) error {
	fresh := before.Observed
	fresh.ObservedAt = anchor.ObservedAt
	if anchor.AttachRevision <= 0 || anchorRevision <= anchor.AttachRevision ||
		anchorRevision <= anchor.AttachedReceiptRevision ||
		before.ObservationRevision != anchorRevision ||
		fresh != anchor ||
		anchor.Scope.Validate() != nil ||
		!validFenceDigest(anchor.NetworkID) ||
		!validFenceDigest(anchor.SourceEndpointID) ||
		!validFenceDigest(anchor.ServingNetworksSHA256) ||
		!validFenceDigest(sourceContainerID) ||
		before.SourceContainerID != sourceContainerID ||
		!validPostgresReplicationCleanupInstant(anchor.ObservedAt) ||
		!validPostgresReplicationCleanupInstant(before.Observed.ObservedAt) ||
		before.Observed.ObservedAt.Before(anchor.ObservedAt) {
		return invalidPostgresReplication()
	}
	return nil
}

// PostgresReplicationBridgeDetachGrant authorizes one disconnect. Its retained
// replay is evidence for an absence check and carries no dispatch permission.
type PostgresReplicationBridgeDetachGrant struct {
	Preflight  PostgresReplicationBridgeDetachPreflight `json:"preflight"`
	Actor      workexecution.Identity                   `json:"actor"`
	Revision   int64                                    `json:"revision"`
	AdmittedAt time.Time                                `json:"admitted_at"`
	ExpiresAt  time.Time                                `json:"expires_at"`
	Replay     bool                                     `json:"replay"`
}

func (grant PostgresReplicationBridgeDetachGrant) Validate(anchor PostgresReplicationBridgeAttachObservation,
	anchorRevision int64, sourceContainerID string, original, actor workexecution.Identity,
) error {
	if grant.Preflight.Validate(anchor, anchorRevision, sourceContainerID) != nil ||
		!validPostgresReplicationCleanupActor(
			original,
			grant.Actor,
		) || !validPostgresReplicationCleanupActor(original, actor) ||
		(grant.Actor != actor && (!grant.Replay || grant.Actor.Generation >= actor.Generation)) ||
		grant.Revision <= anchorRevision || !validPostgresReplicationCleanupInstant(grant.AdmittedAt) ||
		grant.AdmittedAt.Before(grant.Preflight.Observed.ObservedAt) ||
		grant.AdmittedAt.Sub(grant.Preflight.Observed.ObservedAt) > PostgresReplicationPrivateBridgeGrantWindow ||
		!validPostgresReplicationCleanupInstant(grant.ExpiresAt) || !grant.ExpiresAt.After(grant.AdmittedAt) ||
		grant.ExpiresAt.Sub(grant.AdmittedAt) > PostgresReplicationPrivateBridgeGrantWindow {
		return invalidPostgresReplication()
	}
	return nil
}

// PostgresReplicationBridgeDetached proves the owned bridge is now empty
// while the original still serves on its unchanged networks.
type PostgresReplicationBridgeDetached struct {
	Empty         PostgresReplicationPrivateBridgeRetirementPreflight `json:"empty"`
	GrantRevision int64                                               `json:"grant_revision"`
	Actor         workexecution.Identity                              `json:"actor"`
}

func (detached PostgresReplicationBridgeDetached) Validate(
	grant PostgresReplicationBridgeDetachGrant,
	actor workexecution.Identity,
) error {
	before := grant.Preflight.Observed.PostgresReplicationPrivateBridgeRetirementPreflight
	observed := detached.Empty
	observed.ObservedAt = before.ObservedAt
	if detached.GrantRevision <= 0 || detached.GrantRevision != grant.Revision || detached.Actor != actor ||
		actor.Validate() != nil ||
		observed != before ||
		!validPostgresReplicationCleanupInstant(detached.Empty.ObservedAt) ||
		detached.Empty.ObservedAt.Before(grant.AdmittedAt) {
		return invalidPostgresReplication()
	}
	return nil
}

func validPostgresReplicationCleanupActor(original, actor workexecution.Identity) bool {
	return original.Validate() == nil && original.Executor == workexecution.Agent &&
		actor.Validate() == nil && actor.Executor == workexecution.Agent &&
		actor.HostID == original.HostID && actor.Generation > original.Generation
}

func validPostgresReplicationCleanupInstant(at time.Time) bool {
	return at.Location() == time.UTC && at.UnixNano() > 0 && at.Equal(time.Unix(0, at.UnixNano()))
}
