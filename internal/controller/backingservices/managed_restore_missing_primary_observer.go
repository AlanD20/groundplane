package backingservices

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/hostplacement"
	backingrecords "github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type managedPostgresRestorePredecessorChannel interface {
	ObserveManagedPostgresRestorePredecessor(context.Context, workexecution.Identity, [16]byte, string,
		backingchange.ManagedPostgresPredecessorAbsence) (bool, *backingchange.ManagedPostgresAbsenceObservation, error)
}

func NewManagedPostgresMissingPrimaryReview(
	placement *hostplacement.Resolver,
	channel managedPostgresRestorePredecessorChannel,
	volumeRoot string,
) (ManagedPostgresMissingPrimaryReview, error) {
	if placement == nil || channel == nil {
		return ManagedPostgresMissingPrimaryReview{}, errs.New(
			errs.KindInternal,
			"Managed PostgreSQL predecessor observation is not configured",
		)
	}
	if err := environmentpath.ValidateRoot(volumeRoot); err != nil {
		return ManagedPostgresMissingPrimaryReview{}, err
	}
	observe := func(ctx context.Context, owner backingrecords.BackupOwner, scope backingchange.ManagedPostgresPredecessorAbsence) (
		ManagedPostgresRestorePredecessorObservation, error,
	) {
		var zero ManagedPostgresRestorePredecessorObservation
		topology := scope.Topology
		if ctx == nil || owner.ReadRevision <= 0 || scope.Validate(volumeRoot) != nil ||
			topology.Primary.ProjectID != owner.ProjectID || topology.Primary.EnvironmentID != owner.EnvironmentID ||
			topology.ServiceID != owner.ServiceID || scope.AuthorizedVolumeDirectory != owner.Environment.VolumeDir {
			return zero, invalidManagedPostgresRestoreProfile()
		}
		selected, err := placement.Resolve(ctx, topology.HostID, owner.ReadRevision, workexecution.BackingChange)
		if err != nil {
			return zero, err
		}
		present, absent, err := channel.ObserveManagedPostgresRestorePredecessor(ctx, selected.Identity,
			selected.ProcessGeneration, volumeRoot, scope)
		if err != nil {
			return zero, err
		}
		return ManagedPostgresRestorePredecessorObservation{
			Present:    present,
			Absence:    absent,
			Conditions: selected.Conditions,
		}, nil
	}
	return ManagedPostgresMissingPrimaryReview{VolumeRoot: volumeRoot, Observe: observe}, nil
}
