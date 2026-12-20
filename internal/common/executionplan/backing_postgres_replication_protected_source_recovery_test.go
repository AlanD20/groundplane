package executionplan

import (
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"google.golang.org/protobuf/proto"
)

func verifyPostgresReplicationProtectedSourceRecoveryWire(
	t *testing.T,
	scope PostgresReplicationBridgeRetirementScope,
	seedObserved backingchange.PostgresReplicationSeedObservation,
) {
	t.Helper()
	evidence := func(digit string) workexecution.Input {
		return workexecution.Input{ID: scope.Forward.Input.ID, SHA256: strings.Repeat(digit, 64)}
	}
	storage := func(inode uint64) backingchange.PostgresStorageIdentity {
		return backingchange.PostgresStorageIdentity{Device: scope.Review.Source.Storage.Device, Inode: inode}
	}
	seedScope, err := EncodePostgresReplicationBridgeRetirementDelivery(scope)
	if err != nil {
		t.Fatal(err)
	}
	seed := *scope.SeedRecovery
	seed.SeedReceiptRevision, seed.SeedReceiptEvidence = seed.LaunchRevision+1, evidence("6")
	scope.SeedRecovery = &seed
	seedStarted := seed.LaunchRecordedAt.Add(time.Second)
	seedReceipt := backingchange.PostgresReplicationSeedReceipt{
		LaunchRevision: seed.LaunchRevision, Launch: seed.Launch,
		Data: backingchange.PostgresStorageIdentity{
			Device: seed.Launch.StageStorage.Device,
			Inode:  seed.Launch.StageStorage.Inode + 1,
		},
		ManifestSHA256: strings.Repeat("a", 64), StartedAt: seedStarted, ObservedAt: seedStarted.Add(time.Second),
	}
	materials := backingchange.PostgresReplicationProtectedMaterials{
		SourceConfig:  workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("a", 64)},
		StandbyConfig: workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("b", 64)},
		SourceFiles: backingchange.PostgresReplicationSourceFileManifest{
			PriorHBA: strings.Repeat("1", 64), PriorAuto: strings.Repeat("2", 64),
			NextHBA: strings.Repeat("3", 64), NextAuto: strings.Repeat("4", 64),
			TLSFiles: [3]string{strings.Repeat("5", 64), strings.Repeat("6", 64), strings.Repeat("7", 64)},
		},
		TLS: backingchange.PostgresReplicationTLSProof{
			RecipeSHA256: strings.Repeat("c", 64), CASHA256: strings.Repeat("d", 64),
			SourceSHA256: strings.Repeat("e", 64), StandbySHA256: strings.Repeat("f", 64),
			ExpiresAt: scope.Forward.Deadline.UTC().Truncate(time.Second),
		},
		ObservedAt: seedReceipt.ObservedAt.Add(time.Second),
	}
	install := backingchange.PostgresReplicationProtectedSourceInstallGrant{
		Revision: seed.SeedReceiptRevision + 2, MaterialRevision: seed.SeedReceiptRevision + 1,
		MaterialEvidence: evidence("7"), SourceConfig: materials.SourceConfig, Replay: true,
		AdmittedAt: materials.ObservedAt, ExpiresAt: materials.ObservedAt.Add(8 * time.Second),
	}
	recovery := PostgresReplicationProtectedSourceRecovery{
		SeedReceipt: seedReceipt, Materials: materials, Install: install, InstallEvidence: evidence("8"),
	}
	files := backingchange.PostgresReplicationSourceFileCustody{
		State: backingchange.PostgresReplicationSourceStaged, Journal: storage(42),
		HBA:      backingchange.PostgresReplicationSourceFilePair{Prior: storage(43), Next: storage(44)},
		Auto:     backingchange.PostgresReplicationSourceFilePair{Prior: storage(45), Next: storage(46)},
		TLSFiles: [3]backingchange.PostgresStorageIdentity{storage(47), storage(48), storage(49)},
		StagedAt: install.AdmittedAt.Add(time.Second),
	}
	installedAt := files.StagedAt.Add(time.Second)
	for _, test := range []struct {
		name        string
		state       backingchange.PostgresReplicationSourceFileState
		withReceipt bool
	}{
		{name: "staged without receipt", state: backingchange.PostgresReplicationSourceStaged},
		{name: "published without receipt", state: backingchange.PostgresReplicationSourcePublished},
		{name: "published with receipt", state: backingchange.PostgresReplicationSourcePublished, withReceipt: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			phase, protected, custody := scope, recovery, files
			custody.State = test.state
			if test.withReceipt {
				protected.SourceReceiptRevision, protected.SourceReceiptEvidence = install.Revision+1, evidence("9")
				protected.SourceReceipt = backingchange.PostgresReplicationProtectedSourceObservation{
					AdmissionRevision: install.Revision, SourceConfig: materials.SourceConfig, MaterialEvidence: install.MaterialEvidence,
					Role: scope.SlotRecovery.Receipt.Intent.Slot, Source: scope.SlotRecovery.Receipt.Source,
					InstalledAt: installedAt, ConfigLoadedAt: installedAt.Add(time.Second), ObservedAt: installedAt.Add(2 * time.Second),
				}
				custody.InstalledAt = installedAt
			}
			phase.ProtectedSourceRecovery = &protected
			delivery, err := EncodePostgresReplicationBridgeRetirementDelivery(phase)
			if err != nil {
				t.Fatal(err)
			}
			observed := backingchange.PostgresReplicationProtectedSourceRecoveryObservation{
				InstallRevision: install.Revision, Files: custody, ObservedAt: scope.Forward.Deadline.Add(time.Second),
			}
			request, err := EncodePostgresReplicationProtectedSourceRecoveryRequest(delivery.Scope, observed)
			if err != nil {
				t.Fatal(err)
			}
			opened, received, err := DecodePostgresReplicationProtectedSourceRecoveryRequest(request, scope.Replacement)
			if err != nil || received != observed || opened.ProtectedSourceRecovery == nil ||
				*opened.ProtectedSourceRecovery != protected {
				t.Fatalf("protected source request changed its scope or observation: %v", err)
			}
			result := PostgresReplicationBridgeRetirementResult{
				ProtectedSourceObservation: &observed,
				Revision: max(
					install.Revision,
					protected.SourceReceiptRevision,
				) + 1, Evidence: evidence("0"),
			}
			reply, err := EncodePostgresReplicationBridgeRetirementReply(request, result)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := PostgresReplicationBridgeRetirementRoute(request); err != nil {
				t.Fatalf("protected source observation has no route: %v", err)
			}
			got, err := OpenPostgresReplicationBridgeRetirementReply(reply, request, scope.Replacement)
			if err != nil || got.ProtectedSourceObservation == nil || *got.ProtectedSourceObservation != observed ||
				got.Revision != result.Revision || got.Evidence != result.Evidence {
				t.Fatalf("protected source observation ACK changed its receipt: %v", err)
			}
			if _, err := EncodePostgresReplicationProtectedSourceRecoveryRequest(seedScope.Scope, observed); err == nil {
				t.Fatal("seed-only scope accepted protected source observation")
			}
			if _, err := EncodePostgresReplicationSeedObservationRequest(delivery.Scope, seedObserved); err == nil {
				t.Fatal("protected source scope reopened the seed phase")
			}
			if _, err := EncodePostgresReplicationProtectedSourceFileUndoRequest(delivery.Scope, nil); err == nil {
				t.Fatal("observation scope requested undo before an observation was recorded")
			}
			if _, err := OpenPostgresReplicationBridgeRetirementReply(reply, request, scope.Forward.Executor); err == nil {
				t.Fatal("original Agent reopened replacement observation")
			}
			tampered := proto.CloneOf(reply)
			tampered.SeedHelperRetirementGrant = []byte("unexpected grant")
			if _, err := OpenPostgresReplicationBridgeRetirementReply(tampered, request, scope.Replacement); err == nil {
				t.Fatal("protected source observation ACK carried seed removal authority")
			}
			verifyPostgresReplicationProtectedSourceFileUndoWire(t, phase, observed, result)
			if test.withReceipt {
				verifyPostgresReplicationStandbyRecoveryWire(t, phase)
				observed.Files.InstalledAt = installedAt.Add(time.Second)
				if _, err := EncodePostgresReplicationProtectedSourceRecoveryRequest(delivery.Scope, observed); err == nil {
					t.Fatal("a different publication timestamp satisfied the accepted source receipt")
				}
				observed.Files.State, observed.Files.InstalledAt = backingchange.PostgresReplicationSourceStaged, time.Time{}
				if _, err := EncodePostgresReplicationProtectedSourceRecoveryRequest(delivery.Scope, observed); err == nil {
					t.Fatal("staged files satisfied an accepted publication receipt")
				}
			}
		})
	}
}

func verifyPostgresReplicationProtectedSourceFileUndoWire(t *testing.T, scope PostgresReplicationBridgeRetirementScope,
	observed backingchange.PostgresReplicationProtectedSourceRecoveryObservation,
	observation PostgresReplicationBridgeRetirementResult,
) {
	t.Helper()
	protected := *scope.ProtectedSourceRecovery
	protected.FileUndo = &PostgresReplicationProtectedSourceFileUndo{
		Observation: observed, Revision: observation.Revision, Evidence: observation.Evidence,
	}
	scope.ProtectedSourceRecovery = &protected
	delivery, err := EncodePostgresReplicationBridgeRetirementDelivery(scope)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := EncodePostgresReplicationProtectedSourceRecoveryRequest(delivery.Scope, observed); err == nil {
		t.Fatal("undo scope reopened file custody observation")
	}
	request, err := EncodePostgresReplicationProtectedSourceFileUndoRequest(delivery.Scope, nil)
	if err != nil {
		t.Fatal(err)
	}
	undo := backingchange.PostgresReplicationProtectedSourceFileUndoGrant{
		Observation: observed, ObservationRevision: observation.Revision, Actor: scope.Replacement,
		Revision: observation.Revision + 1, AdmittedAt: observed.ObservedAt.Add(time.Second),
		ExpiresAt: observed.ObservedAt.Add(2 * time.Second),
	}
	proof := workexecution.Input{ID: scope.Forward.Input.ID, SHA256: strings.Repeat("f", 64)}
	result := PostgresReplicationBridgeRetirementResult{
		ProtectedSourceFileUndoGrant: &undo, Revision: undo.Revision, Evidence: proof,
	}
	reply, err := EncodePostgresReplicationBridgeRetirementReply(request, result)
	if err != nil {
		t.Fatal(err)
	}
	opened, err := OpenPostgresReplicationBridgeRetirementReply(reply, request, scope.Replacement)
	if err != nil || opened.ProtectedSourceFileUndoGrant == nil || *opened.ProtectedSourceFileUndoGrant != undo {
		t.Fatalf("undo grant did not reopen: %v", err)
	}
	verifyPostgresReplicationProtectedSourceUndoContinuationWire(t, scope, undo, proof)
	undo.Observation.Files.HBA.Prior.Inode++
	if _, err := EncodePostgresReplicationBridgeRetirementReply(request, result); err == nil {
		t.Fatal("undo granted a different custody observation")
	}
	files := observed.Files
	restored := backingchange.PostgresReplicationProtectedSourceFilesRestored{
		UndoRevision: undo.Revision, Actor: scope.Replacement, ActiveHBA: files.HBA.Prior,
		ActiveAuto: files.Auto.Prior, Journal: files.Journal, TLSFiles: files.TLSFiles, ObservedAt: undo.AdmittedAt,
	}
	report, err := EncodePostgresReplicationProtectedSourceFileUndoRequest(delivery.Scope, &restored)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := EncodePostgresReplicationBridgeRetirementReply(report, PostgresReplicationBridgeRetirementResult{
		ProtectedSourceFilesRestored: &restored, Revision: undo.Revision + 1,
		Evidence: workexecution.Input{ID: scope.Forward.Input.ID, SHA256: strings.Repeat("e", 64)},
	}); err != nil {
		t.Fatal(err)
	}
	restored.ActiveAuto = files.Auto.Next
	if _, err := EncodePostgresReplicationProtectedSourceFileUndoRequest(delivery.Scope, &restored); err == nil {
		t.Fatal("restoration accepted the replacement auto.conf inode")
	}
}

func verifyPostgresReplicationProtectedSourceUndoContinuationWire(
	t *testing.T,
	scope PostgresReplicationBridgeRetirementScope,
	undo backingchange.PostgresReplicationProtectedSourceFileUndoGrant,
	undoEvidence workexecution.Input,
) {
	t.Helper()
	undo.Replay = true
	continuation := &PostgresReplicationProtectedSourceUndoContinuation{Grant: undo, GrantEvidence: undoEvidence}
	scope.ProtectedSourceRecovery.FileUndo.Continuation = continuation
	defer func() { scope.ProtectedSourceRecovery.FileUndo.Continuation = nil }()
	delivery, err := EncodePostgresReplicationBridgeRetirementDelivery(scope)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := EncodePostgresReplicationProtectedSourceFileUndoRequest(delivery.Scope, nil); err == nil {
		t.Fatal("an expired undo delivery reopened the original grant")
	}
	custody := backingchange.PostgresReplicationProtectedSourceFileUndoObservation{
		UndoRevision: undo.Revision, Actor: scope.Replacement, Files: undo.Observation.Files, ObservedAt: undo.ExpiresAt,
	}
	report, err := EncodePostgresReplicationProtectedSourceUndoContinuationRequest(delivery.Scope, &custody, nil)
	if err != nil {
		t.Fatal(err)
	}
	evidence := func(digit string) workexecution.Input {
		return workexecution.Input{ID: scope.Forward.Input.ID, SHA256: strings.Repeat(digit, 64)}
	}
	result := PostgresReplicationBridgeRetirementResult{
		ProtectedSourceUndoObservation: &custody, Revision: undo.Revision + 1, Evidence: evidence("c"),
	}
	ack, err := EncodePostgresReplicationBridgeRetirementReply(report, result)
	if err != nil {
		t.Fatal(err)
	}
	opened, err := OpenPostgresReplicationBridgeRetirementReply(ack, report, scope.Replacement)
	if err != nil || opened.ProtectedSourceUndoObservation == nil || *opened.ProtectedSourceUndoObservation != custody {
		t.Fatalf("partial undo observation ACK changed its proof: %v", err)
	}
	continuation.Observation, continuation.ObservationRevision, continuation.ObservationEvidence = &custody, result.Revision, result.Evidence
	delivery, err = EncodePostgresReplicationBridgeRetirementDelivery(scope)
	if err != nil {
		t.Fatal(err)
	}
	dispatch, err := EncodePostgresReplicationProtectedSourceUndoContinuationRequest(delivery.Scope, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	grant := backingchange.PostgresReplicationProtectedSourceContinueUndoGrant{
		Observation: custody, ObservationRevision: result.Revision, Actor: scope.Replacement,
		Revision: result.Revision + 1, AdmittedAt: custody.ObservedAt, ExpiresAt: custody.ObservedAt.Add(time.Second),
	}
	if _, err := EncodePostgresReplicationBridgeRetirementReply(dispatch, PostgresReplicationBridgeRetirementResult{
		ProtectedSourceUndoContinuationGrant: &grant, Revision: grant.Revision, Evidence: evidence("d"),
	}); err != nil {
		t.Fatal(err)
	}
	restored := backingchange.PostgresReplicationProtectedSourceFilesRestored{
		UndoRevision: undo.Revision, ContinuationRevision: grant.Revision, Actor: scope.Replacement,
		ActiveHBA: custody.Files.HBA.Prior, ActiveAuto: custody.Files.Auto.Prior,
		Journal: custody.Files.Journal, TLSFiles: custody.Files.TLSFiles, ObservedAt: grant.AdmittedAt,
	}
	if _, err := EncodePostgresReplicationProtectedSourceUndoContinuationRequest(delivery.Scope, nil, &restored); err != nil {
		t.Fatal(err)
	}
	verifyPostgresReplicationProtectedSourceSQLRecoveryWire(t, scope, undo, grant, restored)
	restored.ContinuationRevision = undo.Revision
	if _, err := EncodePostgresReplicationProtectedSourceUndoContinuationRequest(delivery.Scope, nil, &restored); err == nil {
		t.Fatal("continuation reported restoration against the original grant")
	}
}

func verifyPostgresReplicationProtectedSourceSQLRecoveryWire(
	t *testing.T,
	scope PostgresReplicationBridgeRetirementScope,
	undo backingchange.PostgresReplicationProtectedSourceFileUndoGrant,
	grant backingchange.PostgresReplicationProtectedSourceContinueUndoGrant,
	restored backingchange.PostgresReplicationProtectedSourceFilesRestored,
) {
	t.Helper()
	protected := *scope.ProtectedSourceRecovery
	before := *protected.FileUndo
	before.Continuation = nil
	protected.FileUndo = &before
	scope.ProtectedSourceRecovery = &protected
	grant.Replay = true
	input := func(digit string) workexecution.Input {
		return workexecution.Input{ID: scope.Forward.Input.ID, SHA256: strings.Repeat(digit, 64)}
	}
	protected.SQLRecovery = &PostgresReplicationProtectedSourceSQLRecovery{
		Undo: undo, Continuation: &grant, Restored: restored, RestoredRevision: grant.Revision + 1, RestoredEvidence: input("e"),
	}
	delivery, err := EncodePostgresReplicationBridgeRetirementDelivery(scope)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := EncodePostgresReplicationProtectedSourceFileUndoRequest(delivery.Scope, nil); err == nil {
		t.Fatal("completed file restore reopened undo grant")
	}
	slot := scope.SlotRecovery.Receipt
	observation := backingchange.PostgresReplicationSourceSQLRecoveryObservation{
		InstallRevision: protected.Install.Revision, Source: slot.Source, Role: slot.Intent.Slot,
		ConfigLoadedAt: protected.Install.AdmittedAt, ObservedAt: restored.ObservedAt.Add(time.Second),
		BaselineTLS: true, DiskHBAParseOK: true,
	}
	report, err := EncodePostgresReplicationProtectedSourceSQLRecoveryRequest(delivery.Scope, observation)
	if err != nil {
		t.Fatal(err)
	}
	result := PostgresReplicationBridgeRetirementResult{
		ProtectedSourceSQLObservation: &observation, Revision: protected.SQLRecovery.RestoredRevision + 1, Evidence: input("d"),
	}
	ack, err := EncodePostgresReplicationBridgeRetirementReply(report, result)
	if err != nil {
		t.Fatal(err)
	}
	opened, err := OpenPostgresReplicationBridgeRetirementReply(ack, report, scope.Replacement)
	if err != nil || opened.ProtectedSourceSQLObservation == nil ||
		*opened.ProtectedSourceSQLObservation != observation {
		t.Fatalf("SQL observation ACK altered its proof: %v", err)
	}
	verifyPostgresReplicationProtectedSourceRoleRetirementWire(t, scope, observation, result)
	observation.DiskHBAHasRole = true
	if _, err := EncodePostgresReplicationProtectedSourceSQLRecoveryRequest(delivery.Scope, observation); err == nil {
		t.Fatal("SQL recovery accepted an HBA rule for the protected role")
	}
}

func verifyPostgresReplicationProtectedSourceRoleRetirementWire(
	t *testing.T,
	scope PostgresReplicationBridgeRetirementScope,
	observed backingchange.PostgresReplicationSourceSQLRecoveryObservation,
	sqlResult PostgresReplicationBridgeRetirementResult,
) {
	sql := scope.ProtectedSourceRecovery.SQLRecovery
	sql.Reload = &PostgresReplicationProtectedSourceReload{
		Observation: observed,
		Revision:    sqlResult.Revision,
		Evidence:    sqlResult.Evidence,
	}
	delivery, err := EncodePostgresReplicationBridgeRetirementDelivery(scope)
	if err != nil {
		t.Fatal(err)
	}
	request, err := EncodePostgresReplicationProtectedSourceReloadRequest(delivery.Scope, nil)
	if err != nil {
		t.Fatal(err)
	}
	evidence := func(digit string) workexecution.Input {
		return workexecution.Input{ID: scope.Forward.Input.ID, SHA256: strings.Repeat(digit, 64)}
	}
	reload := backingchange.PostgresReplicationProtectedSourceReloadGrant{
		FilesRestored: sql.Restored, FilesRestoredRevision: sql.RestoredRevision, FilesRestoredEvidence: sql.RestoredEvidence,
		Observation: observed, ObservationRevision: sqlResult.Revision, ObservationEvidence: sqlResult.Evidence,
		Actor: scope.Replacement, Revision: sqlResult.Revision + 1,
		AdmittedAt: observed.ObservedAt.Add(time.Second), ExpiresAt: observed.ObservedAt.Add(3 * time.Second),
	}
	if _, err := EncodePostgresReplicationBridgeRetirementReply(request, PostgresReplicationBridgeRetirementResult{
		ProtectedSourceReloadGrant: &reload, Revision: reload.Revision, Evidence: evidence("c"),
	}); err != nil {
		t.Fatal(err)
	}
	verifyPostgresReplicationProtectedSourceReloadRecoveryWire(t, scope, reload, evidence("c"))
	reloaded := backingchange.PostgresReplicationProtectedSourceReloaded{
		GrantRevision: reload.Revision, Actor: scope.Replacement, Observation: observed,
	}
	if _, err := EncodePostgresReplicationProtectedSourceReloadRequest(delivery.Scope, &reloaded); err == nil {
		t.Fatal("reload proof accepted stale config load time")
	}
	reloaded.Observation.ConfigLoadedAt = reload.AdmittedAt
	reloaded.Observation.ObservedAt = reload.AdmittedAt.Add(time.Second)
	if _, err := EncodePostgresReplicationProtectedSourceReloadRequest(delivery.Scope, &reloaded); err != nil {
		t.Fatal(err)
	}
	reload.Replay = true
	role := &PostgresReplicationProtectedSourceRoleRetirement{
		ReloadGrant: reload, ReloadEvidence: evidence("c"), Reloaded: reloaded,
		ReloadedRevision: reload.Revision + 1, ReloadedEvidence: evidence("b"),
	}
	sql.Reload.RoleRetirement = role
	delivery, err = EncodePostgresReplicationBridgeRetirementDelivery(scope)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := EncodePostgresReplicationProtectedSourceReloadRequest(delivery.Scope, nil); err == nil {
		t.Fatal("role retirement reopened reload authority")
	}
	roleRequest, err := EncodePostgresReplicationProtectedSourceRoleRetirementRequest(delivery.Scope, nil)
	if err != nil {
		t.Fatal(err)
	}
	grant := backingchange.PostgresReplicationProtectedSourceRoleRetirementGrant{
		Reloaded: reloaded, ReloadedRevision: role.ReloadedRevision, ReloadedEvidence: role.ReloadedEvidence,
		Actor: scope.Replacement, Revision: role.ReloadedRevision + 1,
		AdmittedAt: reloaded.Observation.ObservedAt, ExpiresAt: reloaded.Observation.ObservedAt.Add(time.Second),
	}
	if _, err := EncodePostgresReplicationBridgeRetirementReply(roleRequest, PostgresReplicationBridgeRetirementResult{
		ProtectedSourceRoleRetirementGrant: &grant, Revision: grant.Revision, Evidence: evidence("a"),
	}); err != nil {
		t.Fatal(err)
	}
	retired := backingchange.PostgresReplicationProtectedSourceRoleRetired{
		GrantRevision: grant.Revision, Actor: scope.Replacement, Observation: reloaded.Observation,
	}
	if _, err := EncodePostgresReplicationProtectedSourceRoleRetirementRequest(delivery.Scope, &retired); err != nil {
		t.Fatal(err)
	}
	verifyPostgresReplicationProtectedSourceRoleRetirementRecoveryWire(t, scope, grant)
	verifyPostgresReplicationProtectedSourceTLSRetirementWire(t, scope, grant, retired)
	retired.PriorRoleOID = 14
	if _, err := EncodePostgresReplicationProtectedSourceRoleRetirementRequest(delivery.Scope, &retired); err == nil {
		t.Fatal("incorrect retired role OID satisfied the exact prior role")
	}
}

func verifyPostgresReplicationProtectedSourceTLSRetirementWire(
	t *testing.T,
	scope PostgresReplicationBridgeRetirementScope,
	roleGrant backingchange.PostgresReplicationProtectedSourceRoleRetirementGrant,
	roleRetired backingchange.PostgresReplicationProtectedSourceRoleRetired,
) {
	role := scope.ProtectedSourceRecovery.SQLRecovery.Reload.RoleRetirement
	roleGrant.Replay = true
	input := func(digit string) workexecution.Input {
		return workexecution.Input{ID: scope.Forward.Input.ID, SHA256: strings.Repeat(digit, 64)}
	}
	role.TLSRetirement = &PostgresReplicationProtectedSourceTLSRetirement{
		RoleGrant: roleGrant, RoleRetirementEvidence: input("a"), RoleRetired: roleRetired,
		RoleRetiredRevision: roleGrant.Revision + 1, RoleRetiredEvidence: input("5"),
	}
	delivery, err := EncodePostgresReplicationBridgeRetirementDelivery(scope)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := EncodePostgresReplicationProtectedSourceRoleRetirementRequest(delivery.Scope, nil); err == nil {
		t.Fatal("TLS retirement reopened role retirement")
	}
	request, err := EncodePostgresReplicationProtectedSourceTLSRetirementRequest(delivery.Scope, nil)
	if err != nil {
		t.Fatal(err)
	}
	tls := role.TLSRetirement
	grant := backingchange.PostgresReplicationProtectedSourceTLSRetirementGrant{
		RoleRetired: roleRetired, RoleRetiredRevision: tls.RoleRetiredRevision, RoleRetiredEvidence: tls.RoleRetiredEvidence,
		Actor: scope.Replacement, Revision: tls.RoleRetiredRevision + 1,
		AdmittedAt: roleGrant.ExpiresAt, ExpiresAt: roleGrant.ExpiresAt.Add(time.Second),
	}
	if _, err := EncodePostgresReplicationBridgeRetirementReply(request, PostgresReplicationBridgeRetirementResult{
		ProtectedSourceTLSRetirementGrant: &grant, Revision: grant.Revision, Evidence: input("4"),
	}); err != nil {
		t.Fatal(err)
	}
	retired := backingchange.PostgresReplicationProtectedSourceTLSRetired{
		GrantRevision: grant.Revision, Actor: scope.Replacement, Observation: roleRetired.Observation,
		Journal: role.ReloadGrant.FilesRestored.Journal,
	}
	retired.Observation.ObservedAt = grant.AdmittedAt
	if _, err := EncodePostgresReplicationProtectedSourceTLSRetirementRequest(delivery.Scope, &retired); err != nil {
		t.Fatal(err)
	}
	verifyPostgresReplicationProtectedSourceTLSRetirementRecoveryWire(t, scope, grant, retired)
	retired.Journal.Inode++
	if _, err := EncodePostgresReplicationProtectedSourceTLSRetirementRequest(delivery.Scope, &retired); err == nil {
		t.Fatal("TLS absence receipt accepted a foreign journal")
	}
}
