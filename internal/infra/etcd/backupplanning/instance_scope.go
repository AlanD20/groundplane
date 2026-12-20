package backupplanning

import (
	"context"

	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backuppolicy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/taskjournal"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func (repository *Planner) manualBackupRunOwner(
	ctx context.Context,
	input ManualBackupRunInput,
	environment hierarchy.EnvironmentRecord,
	revision int64,
) (taskjournal.TaskOwner, *backingservices.BackupOwner, error) {
	backingProjectID := input.BackingProjectID
	// The internal scheduler discovers enabled policies by Environment key.
	// Manual work must instead supply its explicitly reviewed Backing Project.
	if backingProjectID == "" && input.Initiator == backupruntime.BackupRunInitiatorSchedule {
		read, err := repository.reader.ReadFixedKeys(
			ctx,
			[]string{hierarchy.ProjectKey(environment.ProjectID)},
			revision,
		)
		if err != nil {
			return taskjournal.TaskOwner{}, nil, err
		}
		defer keyvalue.ClearValues(read.Values)
		if read.Values[0] == nil {
			return taskjournal.TaskOwner{}, nil, errs.New(
				errs.KindStateConflict,
				"scheduled backup Project is unavailable",
			)
		}
		project, err := hierarchy.DecodeProject(read.Values[0].Value)
		if err != nil || project.ID != environment.ProjectID {
			return taskjournal.TaskOwner{}, nil, backupruntime.CorruptBackupRuntimeRecord()
		}
		if project.Kind == hierarchy.ProjectKindBacking {
			backingProjectID = project.ID
		}
	}
	if backingProjectID == "" {
		owner, err := repository.manualBackupOwner(ctx, environment, revision)
		return owner, nil, err
	}
	if environment.ProjectID != backingProjectID {
		return taskjournal.TaskOwner{}, nil, errs.New(
			errs.KindScopeUnauthorized,
			"backup Environment belongs to another Project",
		)
	}
	backings, err := backingservices.NewRepository(repository.store)
	if err != nil {
		return taskjournal.TaskOwner{}, nil, err
	}
	backing, err := backings.ReadBackupOwner(ctx, backingProjectID, revision)
	if err != nil {
		return taskjournal.TaskOwner{}, nil, err
	}
	if backing.EnvironmentID != environment.ID {
		return taskjournal.TaskOwner{}, nil, errs.New(
			errs.KindScopeUnauthorized,
			"backup target is outside the Backing Service's main Environment",
		)
	}
	owner, err := taskjournal.EnvironmentTaskOwner(backing.Project, backing.Environment)
	if err != nil {
		return taskjournal.TaskOwner{}, nil, err
	}
	return owner, &backing, nil
}

func (repository *Planner) validateBackupRunSourceScope(
	ctx context.Context,
	source backuppolicy.BackupSourceRecord,
	backing *backingservices.BackupOwner,
	revision int64,
) error {
	if backing == nil {
		if source.Kind == core.BackupSourceInstance {
			return errs.New(errs.KindScopeUnauthorized, "consumer Environment backup cannot capture a whole instance")
		}
		return nil
	}
	if source.Kind != core.BackupSourceInstance || source.EnvironmentID != backing.EnvironmentID ||
		source.TargetID != backing.ServiceID {
		return backupruntime.CorruptBackupRuntimeRecord()
	}
	read, err := repository.reader.ReadFixedKeys(ctx, []string{
		backuppolicy.BackupSourceEnvironmentKey(source.EnvironmentID, source.ID),
		backuppolicy.BackupSourceIdentityKey(source.EnvironmentID, source.Kind, source.TargetID),
	}, revision)
	if err != nil {
		return err
	}
	defer keyvalue.ClearValues(read.Values)
	if read.Values[0] == nil || string(read.Values[0].Value) != source.ID ||
		read.Values[1] == nil || string(read.Values[1].Value) != source.ID {
		return backupruntime.CorruptBackupRuntimeRecord()
	}
	return nil
}
