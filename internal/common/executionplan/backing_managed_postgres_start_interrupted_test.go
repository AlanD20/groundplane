package executionplan

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backupformat"
	"github.com/AlanD20/groundplane/internal/common/backupobject"
	"github.com/AlanD20/groundplane/internal/common/backupsecret"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestInterruptedManagedPostgresStartAccountsOnlyForAdmittedCandidate(t *testing.T) {
	t.Parallel()
	next, _, bound, _ := interruptedManagedEndpointFixture(t)
	_, preflight, _, _ := postgresRollbackWireFixture(t)
	candidate := next.Candidate
	bound.Plan, bound.Artifact = interruptedManagedPostgresRestoreFixture(t, bound, candidate)
	planReference, err := bound.Plan.Reference()
	if err != nil {
		t.Fatal(err)
	}
	next.Forward.Input, bound.Attempt.Input = planReference, planReference
	bound.Cutover.Plan = planReference
	original := preflight.Original
	original.StartedAt = next.Forward.StartedAt.Add(-time.Hour)
	original.FinishedAt = *next.Forward.StartedAt
	scope := InterruptedManagedPostgresStartScope{Forward: next.Forward, Replacement: next.Replacement,
		GrantRevision: 10, DispatchRevision: 11, AdmittedAt: *next.Forward.StartedAt, Fence: original}
	forward, err := workexecution.EncodeAgentAttempt(scope.Forward)
	if err != nil {
		t.Fatal(err)
	}
	wire := &agentpb.BackingChangeManagedPostgresStartInterruptedScope{Forward: forward,
		ForwardStartedAtUnixNano: scope.Forward.StartedAt.UnixNano(), ReplacementHostId: scope.Replacement.HostID,
		ReplacementAgentId: scope.Replacement.AgentID, ReplacementGeneration: scope.Replacement.Generation,
		GrantRevision: scope.GrantRevision, DispatchRevision: scope.DispatchRevision, AdmittedAtUnixNano: scope.AdmittedAt.UnixNano(),
		Fence: encodePostgresRollbackFence(original)}
	observedAt := scope.Forward.Deadline.Add(time.Minute)
	report, err := EncodeInterruptedManagedPostgresStartReport(wire, candidate, observedAt)
	if err != nil {
		t.Fatal(err)
	}
	got, started, checked, err := OpenInterruptedManagedPostgresStartReport(report, scope.Replacement)
	if err != nil || started != candidate || !checked.Equal(observedAt) ||
		!workexecution.SameAssignment(
			got.Forward,
			scope.Forward,
		) || !got.Forward.StartedAt.Equal(*scope.Forward.StartedAt) ||
		got.Fence != original {
		t.Fatalf("valid late observation changed the retained attempt, fence, or candidate: %v", err)
	}
	generation, err := candidate.Prepared.Generation()
	if err != nil {
		t.Fatal(err)
	}
	effect := backingchange.Effect{Plan: next.Forward.Input, Sequence: 4, Step: backingchange.EnableCandidate,
		Target: generation, After: workexecution.Input{ID: scope.Forward.Input.ID, SHA256: strings.Repeat("c", 64)}}
	bound.Cutover.Receipts = bound.Cutover.Receipts[:3]
	bound.Cutover.Pending, bound.PendingGrantRevision = &effect, scope.GrantRevision
	bound.VerifiedPostgresCandidate, bound.StartedPostgresCandidate, bound.StartedPostgresDispatchRevision = &candidate.Prepared, nil, 0
	bound.ManagedPredecessor.Primary.ContainerID, bound.ManagedPredecessor.Primary.StartedAt = original.ContainerID, original.StartedAt
	bound.ManagedPredecessor.PrimaryStorage = original.Storage
	if err := ValidateInterruptedManagedPostgresStartReport(got, bound, started, checked); err != nil {
		t.Fatal(err)
	}
	wrong := got
	wrong.Fence.Storage.Inode++
	if ValidateInterruptedManagedPostgresStartReport(wrong, bound, started, checked) == nil {
		t.Fatal("accepted a different retained predecessor inode")
	}
	wrong = got
	wrong.GrantRevision--
	if ValidateInterruptedManagedPostgresStartReport(wrong, bound, started, checked) == nil {
		t.Fatal("accepted a different pending Start grant")
	}

	receipt := backingchange.Receipt{Effect: effect, Observed: generation,
		Proof: workexecution.Input{ID: scope.Forward.Input.ID, SHA256: strings.Repeat("d", 64)}}
	ack, err := EncodeInterruptedManagedPostgresStartAck(report, receipt, scope.DispatchRevision+1)
	if err != nil {
		t.Fatal(err)
	}
	if saved, revision, err := OpenInterruptedManagedPostgresStartAck(ack, report, scope.Replacement); err != nil ||
		saved != receipt || revision != scope.DispatchRevision+1 {
		t.Fatalf("ACK changed the committed enable receipt: %v", err)
	}
	ack.ReceiptRevision = scope.DispatchRevision
	if _, _, err := OpenInterruptedManagedPostgresStartAck(ack, report, scope.Replacement); err == nil {
		t.Fatal("ACK confused dispatch with a committed receipt")
	}
	ack.ReceiptRevision++
	ack.Accepted.ObservedAtUnixNano++
	if _, _, err := OpenInterruptedManagedPostgresStartAck(ack, report, scope.Replacement); err == nil {
		t.Fatal("ACK matched a different report")
	}
	foreign := scope.Replacement
	foreign.Generation++
	if _, _, _, err := OpenInterruptedManagedPostgresStartReport(report, foreign); err == nil {
		t.Fatal("observation accepted an unauthenticated replacement generation")
	}
	for name, mutate := range map[string]func(*agentpb.BackingChangeManagedPostgresStartInterruptedReport){
		"nonclean exit": func(changed *agentpb.BackingChangeManagedPostgresStartInterruptedReport) {
			*changed.Scope.Fence.ExitCode = 1
		},
		"no explicit exit": func(changed *agentpb.BackingChangeManagedPostgresStartInterruptedReport) {
			changed.Scope.Fence.ExitCode = nil
		},
		"late start": func(changed *agentpb.BackingChangeManagedPostgresStartInterruptedReport) {
			changed.Started.StartedAtUnixNano = scope.Forward.Deadline.UnixNano()
		},
		"early start": func(changed *agentpb.BackingChangeManagedPostgresStartInterruptedReport) {
			changed.Started.StartedAtUnixNano = scope.AdmittedAt.Add(-time.Nanosecond).UnixNano()
		},
		"missing dispatch": func(changed *agentpb.BackingChangeManagedPostgresStartInterruptedReport) {
			changed.Scope.DispatchRevision = changed.Scope.GrantRevision
		},
	} {
		t.Run(name, func(t *testing.T) {
			changed := proto.CloneOf(report)
			mutate(changed)
			if _, _, _, err := OpenInterruptedManagedPostgresStartReport(changed, scope.Replacement); err == nil {
				t.Fatal("accepted contradictory start evidence")
			}
		})
	}
}

func interruptedManagedPostgresRestoreFixture(t *testing.T, bound BoundBackingChange,
	candidate StartedBackingPostgresCandidate,
) (backingchange.Plan, *agentpb.BackupInstanceRestoreArtifact) {
	t.Helper()
	authority := bound.ManagedEndpoint
	plan := backingchange.Plan{
		ID: bound.Attempt.Input.ID, BackingProject: ids.New(ids.KindProject), Environment: ids.New(ids.KindEnvironment),
		Service: authority.Transition.ServiceID, Operation: backingchange.RestoreInstance, Mode: backingchange.Managed,
		RecoveryPoint: ids.New(
			ids.KindRecoveryPoint,
		), PriorRuntime: &authority.Original.Runtime, PriorVolume: authority.Original.VolumeID,
		CandidateInput: candidate.Prepared.Input, CandidateVolume: candidate.Prepared.DataVolumeID,
		Consumers:     workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("a", 64)},
		EndpointEpoch: authority.Transition.Before.Generation,
	}
	source := ids.New(ids.KindBackupSource)
	connector := testBackupConnector(ids.New(ids.KindConnector), "https://objects.example.test", "production/", true)
	object := backupobject.Artifact{
		EnvironmentID:   plan.Environment,
		SourceID:        source,
		RecoveryPointID: plan.RecoveryPoint,
	}
	storedSize, err := backupformat.AgeStoredSize(4096)
	if err != nil {
		t.Fatal(err)
	}
	artifact := &agentpb.BackupInstanceRestoreArtifact{
		BackingProjectId: plan.BackingProject, EnvironmentId: plan.Environment, BackingServiceId: plan.Service,
		SourceId: source, PointId: plan.RecoveryPoint, PointModRevision: 7,
		Object: &agentpb.BackupObjectIdentity{
			Connector: connector, Bucket: "groundplane-backups", ObjectKey: object.ExpectedKey(connector.Prefix),
			Discriminator: &agentpb.BackupObjectIdentity_VersionId{
				VersionId: &agentpb.BackupS3VersionId{Value: "version-1"},
			},
		},
		ExpectedEvidence: &agentpb.BackupArtifactEvidence{
			SourceSizeBytes: 4096, StoredSizeBytes: storedSize,
			SourceSha256: bytes.Repeat([]byte{1}, 32), StoredSha256: bytes.Repeat([]byte{2}, 32),
		},
		Encryption: &agentpb.BackupEncryptionAuthority{
			Kind: agentpb.BackupEncryption_BACKUP_ENCRYPTION_AGE, KeyEra: proto.Uint64(1),
			SecretSlotId: backupsecret.OperatorOldAgeIdentitySlotID, RecipientSha256: bytes.Repeat([]byte{3}, 32),
		},
		Archive: &agentpb.BackupInstanceArchiveEvidence{
			Format:                 agentpb.BackupInstanceArchiveFormat_BACKUP_INSTANCE_ARCHIVE_FORMAT_POSTGRES_BASE_BACKUP_V1,
			AdapterContractVersion: backupobject.InstanceAdapterContractVersion,
			SourceServerVersion:    "16.13", BackupToolVersion: "16.13",
			CatalogInventorySha256: bytes.Repeat([]byte{4}, 32), ContentManifestSha256: bytes.Repeat([]byte{5}, 32),
			FullTreeSha256: bytes.Repeat([]byte{6}, 32), TreeSizeBytes: 512, EntryCount: 4,
		},
		Staging: &agentpb.BackupInstanceStagingAuthority{MaxTreeBytes: 512, MaxPlaintextBytes: 4096, MaxEntries: 4},
	}
	_, artifactReference, err := CaptureBackupInstanceRestoreArtifact(ids.New(ids.KindPlan), artifact)
	if err != nil {
		t.Fatal(err)
	}
	plan.RestoreArtifact = &artifactReference
	return plan, artifact
}
