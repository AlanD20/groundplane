package backup

import (
	"context"
	"errors"
	"testing"

	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func TestBackingRecoveryPointCursorPinsProjectAndRevision(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	const backingProjectID = "prj_01J00000000000000000000000"
	const otherProjectID = "prj_01J00000000000000000000001"
	points := &recoveryPointRepositoryStub{pages: []backupruntime.BackupRecoveryPointPage{
		{Revision: 41, NextID: testRecoveryPointID},
		{Revision: 41},
		{Revision: 42, NextID: testRecoveryPointID},
	}}
	service, err := NewRecoveryPointReadService(
		&recoveryPointEnvironmentReaderStub{}, points, newRecoveryPointCursorTestCipher(),
	)
	if err != nil {
		t.Fatal(err)
	}
	first, err := service.ListBackingRecoveryPoints(ctx, backingProjectID, "")
	if err != nil || first.Revision != 41 || first.NextCursor == "" {
		t.Fatalf("first Backing page: %#v, %v", first, err)
	}
	cursorError := errs.New(errs.KindMalformedRequest, "")
	if _, err := service.ListBackingRecoveryPoints(ctx, otherProjectID, first.NextCursor); !errors.Is(
		err,
		cursorError,
	) {
		t.Fatalf("cross-project cursor accepted: %v", err)
	}
	if _, err := service.ListRecoveryPoints(ctx, testRecoveryPointEnvironmentID, first.NextCursor); !errors.Is(
		err,
		cursorError,
	) {
		t.Fatalf("Backing cursor accepted for a consumer Environment: %v", err)
	}
	if len(points.requests) != 1 {
		t.Fatalf("out-of-scope cursors reached storage: %v", points.requests)
	}
	next, err := service.ListBackingRecoveryPoints(ctx, backingProjectID, first.NextCursor)
	want := backupruntime.BackupRecoveryPointPageRequest{
		Limit:    recoveryPointPageLimit,
		Revision: 41,
		AfterID:  testRecoveryPointID,
	}
	if err != nil || next.Revision != 41 || next.NextCursor != "" || len(points.requests) != 2 ||
		points.requests[1] != want || len(points.backingProjects) != 2 || points.backingProjects[1] != backingProjectID {
		t.Fatalf("fixed Backing continuation: %#v, %v, requests %v", next, err, points.requests)
	}
	consumer, err := service.ListRecoveryPoints(ctx, testRecoveryPointEnvironmentID, "")
	if err != nil || consumer.NextCursor == "" {
		t.Fatalf("consumer cursor fixture: %#v, %v", consumer, err)
	}
	if _, err := service.ListBackingRecoveryPoints(ctx, backingProjectID, consumer.NextCursor); !errors.Is(
		err,
		cursorError,
	) {
		t.Fatalf("consumer cursor accepted for a Backing Project: %v", err)
	}
}
