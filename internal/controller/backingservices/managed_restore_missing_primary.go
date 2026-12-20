package backingservices

import (
	"context"
	"slices"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	backingrecords "github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

type ManagedPostgresRestorePredecessorObservation struct {
	// Present is true only after inspecting the exact installed container.
	// It is mutually exclusive with a positively attested absence.
	Present    bool
	Absence    *backingchange.ManagedPostgresAbsenceObservation
	Conditions []keyvalue.Condition
}

type ManagedPostgresRestorePredecessorObserver func(context.Context, backingrecords.BackupOwner, backingchange.ManagedPostgresPredecessorAbsence) (
	ManagedPostgresRestorePredecessorObservation, error,
)

type ManagedPostgresMissingPrimaryReview struct {
	VolumeRoot string
	Observe    ManagedPostgresRestorePredecessorObserver
}

type managedPostgresMissingPrimary struct {
	reference workexecution.Input
	encoded   []byte
	guards    []keyvalue.Condition
}

func (review ManagedPostgresMissingPrimaryReview) observeMissing(
	ctx context.Context,
	owner backingrecords.BackupOwner,
	draft backingchange.Plan,
	installed backingrecords.ManagedPostgresInstallationSnapshot,
) (*managedPostgresMissingPrimary, error) {
	scope := backingchange.ManagedPostgresPredecessorAbsence{
		Installation: installed.Reference, Topology: installed.Installation.Topology,
		AuthorizedVolumeDirectory: owner.Environment.VolumeDir,
		AdoptionHolder:            installed.AdoptionHolder,
	}
	primary := scope.Topology.Primary
	if !owner.OwnsRetainedVolume(primary.DataVolumeID, primary.DataVolumeKey) {
		return nil, invalidManagedPostgresRestoreProfile()
	}
	for _, volume := range owner.Volumes {
		if volume.ID != primary.DataVolumeID {
			scope.AdditionalVolumes = append(
				scope.AdditionalVolumes,
				backingchange.RetainedPredecessorVolume{ID: volume.ID, Key: volume.Key},
			)
		}
	}
	slices.SortFunc(scope.AdditionalVolumes, func(left, right backingchange.RetainedPredecessorVolume) int {
		return strings.Compare(left.ID, right.ID)
	})
	if review.Observe == nil || draft.Operation != backingchange.RestoreInstance ||
		scope.Validate(review.VolumeRoot) != nil {
		return nil, invalidManagedPostgresRestoreProfile()
	}
	sentAt := time.Now().UTC()
	seen, err := review.Observe(ctx, owner, scope)
	if err != nil {
		return nil, err
	}
	if seen.Present == (seen.Absence != nil) || len(seen.Conditions) == 0 {
		return nil, invalidManagedPostgresRestoreProfile()
	}
	if seen.Present {
		return &managedPostgresMissingPrimary{guards: seen.Conditions}, nil
	}
	const clockSkew = 2 * time.Second
	if seen.Absence.Validate(scope) != nil || seen.Absence.ObservedAt.Before(sentAt.Add(-clockSkew)) ||
		seen.Absence.ObservedAt.After(time.Now().UTC().Add(clockSkew)) {
		return nil, invalidManagedPostgresRestoreProfile()
	}
	at, err := ids.Timestamp(ids.KindPlan, draft.ID)
	if err != nil {
		return nil, err
	}
	encoded, reference, err := executionplan.CaptureManagedPostgresPredecessorAbsence(
		ids.DeriveAt(ids.KindPlan, at, draft.ID, "managed-instance-restore-absence"), review.VolumeRoot, scope,
	)
	if err != nil {
		return nil, err
	}
	return &managedPostgresMissingPrimary{reference: reference, encoded: encoded, guards: seen.Conditions}, nil
}
