package backingchange

import "time"

type PostgresReplicationBridgeAttachRecovery struct {
	Attach           PostgresReplicationPrivateBridgeGrant    `json:"attach"`
	Attached         PostgresReplicationAttachedPrivateBridge `json:"attached"`
	AttachedRevision int64                                    `json:"attached_revision"`
}

func (recovery PostgresReplicationBridgeAttachRecovery) Validate(
	created PostgresReplicationCreatedPrivateBridge,
	createdRevision int64,
) error {
	attach, attached := recovery.Attach, recovery.Attached
	before := attach.Preflight
	if !attach.Replay || attach.Revision <= createdRevision || createdRevision <= created.CreateRevision ||
		before.Validate() != nil || before.Action != PostgresReplicationBridgeAttach || before.Scope != created.Scope ||
		before.NetworkID != created.NetworkID || before.CreateRevision != created.CreateRevision ||
		before.ServingNetworksSHA256 != created.ServingNetworksSHA256 || before.ObservedAt.Before(created.ObservedAt) ||
		attach.AdmittedAt.Before(before.ObservedAt) || !attach.ExpiresAt.After(attach.AdmittedAt) ||
		attach.ExpiresAt.Sub(attach.AdmittedAt) > PostgresReplicationPrivateBridgeGrantWindow {
		return invalidPostgresReplication()
	}
	if recovery.AttachedRevision == 0 && attached == (PostgresReplicationAttachedPrivateBridge{}) {
		return nil
	}
	if recovery.AttachedRevision <= attach.Revision || attached.Validate(attach, created) != nil {
		return invalidPostgresReplication()
	}
	return nil
}

// PostgresReplicationBridgeAttachObservation distinguishes an empty bridge
// from one occupied only by the original primary. It carries no grant.
type PostgresReplicationBridgeAttachObservation struct {
	PostgresReplicationPrivateBridgeRetirementPreflight
	AttachRevision          int64  `json:"attach_revision"`
	AttachedReceiptRevision int64  `json:"attached_receipt_revision"`
	SourceEndpointID        string `json:"source_endpoint_id,omitempty"`
}

func (observed PostgresReplicationBridgeAttachObservation) Validate(recovery PostgresReplicationBridgeAttachRecovery,
	created PostgresReplicationCreatedPrivateBridge, createdRevision int64,
) error {
	if recovery.Validate(created, createdRevision) != nil ||
		observed.PostgresReplicationPrivateBridgeRetirementPreflight.Validate(created, createdRevision) != nil ||
		observed.AttachRevision != recovery.Attach.Revision || observed.AttachedReceiptRevision != recovery.AttachedRevision ||
		observed.ObservedAt.Location() != time.UTC || observed.ObservedAt.Before(recovery.Attach.ExpiresAt) ||
		observed.SourceEndpointID != "" && !validFenceDigest(observed.SourceEndpointID) ||
		recovery.AttachedRevision > 0 && (observed.SourceEndpointID == "" ||
			observed.SourceEndpointID != recovery.Attached.SourceEndpointID && !observed.RestartedAt.After(recovery.Attached.ObservedAt) ||
			observed.ObservedAt.Before(recovery.Attached.ObservedAt)) {
		return invalidPostgresReplication()
	}
	return nil
}
