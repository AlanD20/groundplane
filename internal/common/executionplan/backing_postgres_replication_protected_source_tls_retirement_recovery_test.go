package executionplan

import (
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

func verifyPostgresReplicationProtectedSourceTLSRetirementRecoveryWire(
	t *testing.T,
	scope PostgresReplicationBridgeRetirementScope,
	prior backingchange.PostgresReplicationProtectedSourceTLSRetirementGrant,
	retired backingchange.PostgresReplicationProtectedSourceTLSRetired,
) {
	t.Helper()
	t.Run("protected source TLS retry", func(t *testing.T) {
		protected := scope.ProtectedSourceRecovery
		role := protected.SQLRecovery.Reload.RoleRetirement
		previous := role.TLSRetirement
		tls := *previous
		role.TLSRetirement = &tls
		defer func() { role.TLSRetirement = previous }()
		evidence := func(pair string) workexecution.Input {
			return workexecution.Input{ID: scope.Forward.Input.ID, SHA256: strings.Repeat(pair, 32)}
		}
		prior.Replay = true
		tls.Recovery = &PostgresReplicationProtectedSourceTLSRetirementRecovery{
			PriorGrant: prior, PriorEvidence: evidence("91"),
		}
		delivery, err := EncodePostgresReplicationBridgeRetirementDelivery(scope)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := EncodePostgresReplicationProtectedSourceTLSRetirementRequest(delivery.Scope, nil); err == nil {
			t.Fatal("TLS retry scope reopened the initial retirement request")
		}
		if _, err := EncodePostgresReplicationProtectedSourceTLSRetirementRecoveryRequest(delivery.Scope, nil, nil); err == nil {
			t.Fatal("TLS retry accepted without its recorded observation")
		}
		files := role.ReloadGrant.FilesRestored
		hbaNext := backingchange.PostgresStorageIdentity{Device: files.ActiveHBA.Device, Inode: 500}
		autoNext := backingchange.PostgresStorageIdentity{Device: files.ActiveAuto.Device, Inode: 501}
		observed := backingchange.PostgresReplicationProtectedSourceTLSRetirementRetryObservation{
			PreviousGrantRevision: prior.Revision, Actor: scope.Replacement, JournalInventorySHA256: strings.Repeat("8", 64),
			Files: backingchange.PostgresReplicationSourceFileCustody{
				State: backingchange.PostgresReplicationSourceStaged, Journal: files.Journal, TLSFiles: files.TLSFiles,
				HBA:      backingchange.PostgresReplicationSourceFilePair{Prior: files.ActiveHBA, Next: hbaNext},
				Auto:     backingchange.PostgresReplicationSourceFilePair{Prior: files.ActiveAuto, Next: autoNext},
				StagedAt: protected.Install.AdmittedAt,
			},
			Observation: tls.RoleRetired.Observation,
		}
		observed.Observation.ObservedAt = prior.ExpiresAt
		early := observed
		early.Observation.ObservedAt = prior.ExpiresAt.Add(-time.Nanosecond)
		if _, err := EncodePostgresReplicationProtectedSourceTLSRetirementRecoveryRequest(delivery.Scope, &early, nil); err == nil {
			t.Fatal("accepted a retry observation before prior grant expiry")
		}
		foreign := observed
		foreign.Files.Journal.Inode++
		if _, err := EncodePostgresReplicationProtectedSourceTLSRetirementRecoveryRequest(delivery.Scope, &foreign, nil); err == nil {
			t.Fatal("accepted a foreign journal")
		}
		request, err := EncodePostgresReplicationProtectedSourceTLSRetirementRecoveryRequest(
			delivery.Scope,
			&observed,
			nil,
		)
		if err != nil {
			t.Fatal(err)
		}
		observedResult := PostgresReplicationBridgeRetirementResult{
			ProtectedSourceTLSRetirementRetryObservation: &observed, Revision: prior.Revision + 1, Evidence: evidence("92"),
		}
		ack, err := EncodePostgresReplicationBridgeRetirementReply(request, observedResult)
		if err != nil {
			t.Fatal(err)
		}
		opened, err := OpenPostgresReplicationBridgeRetirementReply(ack, request, scope.Replacement)
		if err != nil || opened.ProtectedSourceTLSRetirementRetryObservation == nil ||
			*opened.ProtectedSourceTLSRetirementRetryObservation != observed || opened.Evidence != observedResult.Evidence {
			t.Fatalf("retry observation acknowledgment changed: %+v, %v", opened, err)
		}
		retired.Observation.ObservedAt = prior.ExpiresAt
		if _, err := EncodePostgresReplicationProtectedSourceTLSRetirementRecoveryRequest(delivery.Scope, nil, &retired); err != nil {
			t.Fatalf("could not report verified TLS absence after expired prior grant: %v", err)
		}
		tls.Recovery.Observation, tls.Recovery.ObservationRevision, tls.Recovery.ObservationEvidence =
			&observed, observedResult.Revision, observedResult.Evidence
		delivery, err = EncodePostgresReplicationBridgeRetirementDelivery(scope)
		if err != nil {
			t.Fatal(err)
		}
		request, err = EncodePostgresReplicationProtectedSourceTLSRetirementRecoveryRequest(delivery.Scope, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		grant := prior
		grant.Replay = false
		grant.Revision = observedResult.Revision + 1
		grant.AdmittedAt, grant.ExpiresAt = observed.Observation.ObservedAt, observed.Observation.ObservedAt.Add(
			time.Second,
		)
		grant.Retry, grant.RetryRevision, grant.RetryEvidence = &observed, observedResult.Revision, observedResult.Evidence
		grantResult := PostgresReplicationBridgeRetirementResult{
			ProtectedSourceTLSRetirementGrant: &grant, Revision: grant.Revision, Evidence: evidence("93"),
		}
		ack, err = EncodePostgresReplicationBridgeRetirementReply(request, grantResult)
		if err != nil {
			t.Fatal(err)
		}
		opened, err = OpenPostgresReplicationBridgeRetirementReply(ack, request, scope.Replacement)
		if err != nil ||
			!equalPostgresReplicationProtectedSourceTLSRetirementGrants(
				opened.ProtectedSourceTLSRetirementGrant,
				&grant,
			) ||
			opened.Evidence != grantResult.Evidence ||
			opened.Revision != grant.Revision {
			t.Fatalf("retry grant did not bind the exact observation value: %+v, %v", opened, err)
		}
		different, badGrant := observed, grant
		different.JournalInventorySHA256 = strings.Repeat("9", 64)
		badGrant.Retry = &different
		badResult := grantResult
		badResult.ProtectedSourceTLSRetirementGrant = &badGrant
		if _, err := EncodePostgresReplicationBridgeRetirementReply(request, badResult); err == nil {
			t.Fatal("retry grant substituted the journal inventory observation")
		}
		if _, err := EncodePostgresReplicationProtectedSourceTLSRetirementRecoveryRequest(delivery.Scope, nil, &retired); err == nil {
			t.Fatal("TLS completion reused the superseded prior grant")
		}
		retired.GrantRevision = grant.Revision
		retired.Observation.ObservedAt = grant.AdmittedAt
		if _, err := EncodePostgresReplicationProtectedSourceTLSRetirementRecoveryRequest(delivery.Scope, nil, &retired); err != nil {
			t.Fatalf("could not report verified TLS absence after retry: %v", err)
		}
	})
}
