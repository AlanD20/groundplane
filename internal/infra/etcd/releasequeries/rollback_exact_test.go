package releasequeries

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/core/release"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releases"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func TestExactRollbackSelectsOneRetainedReleaseWhenTagsRepeat(t *testing.T) {
	first, firstPublication := nativePublicationFixture(t)
	serving, servingPublication := nativePublicationFixture(t)
	another, anotherPublication := nativePublicationFixture(t)
	putOnService := func(intent *release.Intent, publication *releases.WorkPublication, tag string) {
		intent.ServiceID, intent.EnvironmentID, intent.Workspace = first.ServiceID, first.EnvironmentID, first.Workspace
		intent.Tag = tag
		publication.ServiceID, publication.EnvironmentID = first.ServiceID, first.EnvironmentID
		publication.NativePredecessors[0].ServiceID = first.ServiceID
	}
	putOnService(&first, &firstPublication, "previous")
	putOnService(&another, &anotherPublication, "previous")
	another.CandidateWorkload.LocalImageID = "sha256:" + strings.Repeat("e", 64)
	putOnService(&serving, &servingPublication, "current")
	store := &nativePublicationReadStore{values: make(map[string][]byte)}
	add := func(intent release.Intent, marker releases.WorkPublication) {
		t.Helper()
		index, err := json.Marshal(releases.ReleaseServiceIndexValue{Schema: 1, PublicationID: marker.PublicationID})
		if err != nil {
			t.Fatal(err)
		}
		publication, err := releases.EncodeWorkPublication(marker)
		if err != nil {
			t.Fatal(err)
		}
		store.values[releases.ReleaseServiceIndexKey(intent.EnvironmentID, intent.ServiceID, intent.ID)] = index
		store.values[releases.ReleasePublicationKey(marker.PublicationID)] = publication
		store.values[releases.ReleaseIntentStagingKey(marker.PublicationID, intent.ID)] = encodeRollbackRecord(
			t,
			"release-intent",
			intent,
		)
		store.values[releases.ReleaseCheckpointStagingKey(marker.PublicationID, intent.ID)] = encodeRollbackRecord(
			t,
			"release-checkpoint",
			release.Checkpoint{ReleaseID: intent.ID, State: release.StateCompleted, UpdatedAt: intent.CreatedAt},
		)
		store.values[releases.ReleaseTerminalKey(intent.ID)] = encodeRollbackRecord(
			t,
			"release-terminal-summary",
			release.TerminalSummary{
				ReleaseID:             intent.ID,
				Outcome:               release.StateCompleted,
				FinalServingReleaseID: intent.ID,
			},
		)
		store.values[releases.ReleaseRetentionKey(intent.ID)] = encodeRollbackRecord(
			t,
			"release-retention",
			release.RollbackMaterial{
				ReleaseID:  intent.ID,
				Status:     release.RetentionAvailable,
				References: []string{intent.CandidateWorkload.LocalImageID},
			},
		)
	}
	add(first, firstPublication)
	add(another, anotherPublication)
	add(serving, servingPublication)
	projection := release.ServiceProjection{
		EnvironmentID:    first.EnvironmentID,
		ServiceID:        first.ServiceID,
		ServingReleaseID: serving.ID,
	}
	store.values[releases.ReleaseProjectionKey(first.ServiceID)] = encodeRollbackRecord(
		t,
		"service-release-projection",
		projection,
	)
	scope := ReleasePlanningScope{ReadRevision: 42}
	scope.Environment.Record.ID = first.EnvironmentID
	planning := ReleasePlanningService{Projection: projection}
	planning.Service.Record.EnvironmentID = first.EnvironmentID
	planning.Service.Record.Desired.ID = first.ServiceID
	reader := NewReader(store)
	selected, snapshot, err := reader.SelectRollbackByID(t.Context(), scope, planning, first.ID)
	if err != nil || selected.ID != first.ID || snapshot.ReleaseID != first.ID ||
		selected.CandidateWorkload != first.CandidateWorkload {
		t.Fatalf("wrong historical image selected: %v", err)
	}
	for _, readAt := range store.revisions {
		if readAt != scope.ReadRevision {
			t.Fatalf("Rollback mixed planning snapshots: %v", store.revisions)
		}
	}
	store.values[releases.ReleaseRetentionKey(first.ID)] = encodeRollbackRecord(t, "release-retention",
		release.RollbackMaterial{ReleaseID: first.ID, Status: release.RetentionExpired})
	selected, _, err = reader.SelectRollbackByID(t.Context(), scope, planning, first.ID)
	kind, _ := errs.KindOf(err)
	if kind != errs.KindRollbackSourceExpired || selected.ID != "" {
		t.Fatal("expired image was silently replaced by another Release with the same tag")
	}
}

func encodeRollbackRecord(t *testing.T, kind string, payload any) []byte {
	t.Helper()
	raw, err := releases.EncodeReleaseRecord(kind, payload)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}
