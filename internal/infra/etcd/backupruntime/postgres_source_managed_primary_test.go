package backupruntime

import (
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/databaseversion"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestPostgresAttachSnapshotsBindManagedPrimaryToRestoreReview(t *testing.T) {
	now := time.Date(2026, 12, 1, 21, 17, 0, 0, time.UTC)
	run := testBackupRun(now, now.Add(time.Second), newTestBackupRecipient(t))
	source := run.Sources[0].Snapshot.Postgres
	primary := &agentpb.ManagedPostgresCommandPrimary{
		HostId: ids.New(ids.KindHost), ProjectId: source.BackingProjectID, EnvironmentId: source.BackingEnvironmentID,
		ServiceId: ids.New(ids.KindService), PlanId: ids.New(ids.KindPlan), RenderGeneration: 3,
		ImageId: "sha256:" + strings.Repeat(
			"a",
			64,
		), ContainerId: strings.Repeat("b", 64), StartedAt: timestamppb.New(now),
	}
	if err := source.BindManagedPostgresPrimary(primary, 19); err != nil {
		t.Fatal(err)
	}
	raw, err := EncodeBackupRunRecord(run)
	if err != nil {
		t.Fatal(err)
	}
	reopened, err := DecodeBackupRunRecord(raw)
	if err != nil || reopened.Sources[0].Snapshot.Postgres == nil ||
		!reopened.Sources[0].Snapshot.Postgres.MatchesManagedPostgresPrimary(primary) ||
		reopened.Sources[0].Snapshot.Postgres.ManagedPrimaryRevision != 19 {
		t.Fatalf("durable capture lost the exact physical PostgreSQL authority: %v", err)
	}
	record := BackupRestoreRecord{
		CurrentTarget: BackupRestoreTargetSnapshot{Postgres: &BackupRestorePostgresTarget{Source: *source}},
		TargetVersions: &databaseversion.Target{Family: "postgres", ServerVersion: "16.9", RestoreToolVersion: "16.9",
			ContainerID: primary.ContainerId, ImageID: primary.ImageId},
	}
	approved, err := RestoreVersionReviewDigest(record)
	if err != nil {
		t.Fatal(err)
	}
	restarted := proto.CloneOf(primary)
	restarted.StartedAt = timestamppb.New(now.Add(time.Second))
	if err := record.CurrentTarget.Postgres.Source.BindManagedPostgresPrimary(restarted, 20); err != nil {
		t.Fatal(err)
	}
	if reopened.Sources[0].Snapshot.Postgres.MatchesManagedPostgresPrimary(restarted) ||
		reopened.Sources[0].Snapshot.Postgres.MatchesManagedPostgresPrimary(nil) {
		t.Fatal("frozen backup accepted another start or loss of the physical authority")
	}
	current, err := RestoreVersionReviewDigest(record)
	if err != nil || current == approved {
		t.Fatalf("a new physical start did not invalidate the original Restore review: %v", err)
	}
	record.TargetVersions.ContainerID = strings.Repeat("c", 64)
	if _, err := RestoreVersionReviewDigest(record); err == nil {
		t.Fatal("version readback from a different container was accepted")
	}
}
