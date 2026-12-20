//go:build linux

package instancestage

import (
	"context"
	"errors"

	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/moby/moby/client"
)

// PostgresRestoreRecovery owns the exact stage lease during interrupted
// pre-adoption cleanup. A nil Stage proves absence at both allowed layouts.
type PostgresRestoreRecovery struct {
	Spec           Spec
	Stage          *Stage
	VolumePresent  bool
	PayloadPresent bool
	manager        *Manager
	authority      Spec
	lease          *Stage
}

// OpenPostgresRestoreRecovery checks both exact layouts under descriptor
// confinement. It never interprets a validation or Docker error as absence.
func (manager *Manager) OpenPostgresRestoreRecovery(
	ctx context.Context,
	spec Spec,
	device, inode uint64,
) (_ PostgresRestoreRecovery, resultErr error) {
	var zero PostgresRestoreRecovery
	if err := checkContext(ctx, spec); err != nil {
		return zero, err
	}
	if spec.Engine != Postgres || spec.PostgresRestore == (PostgresRestoreTarget{}) || device == 0 || inode == 0 {
		return zero, invalidPostgresRestoreRecovery()
	}
	legacy := spec
	legacy.PostgresRestore = PostgresRestoreTarget{}
	var retained *Stage
	selected := spec
	defer func() {
		if resultErr != nil && retained != nil {
			resultErr = errors.Join(resultErr, retained.Close())
		}
	}()
	for _, candidate := range []Spec{spec, legacy} {
		stage, err := manager.root.open(ctx, candidate, false, true, true)
		if errors.Is(err, errStageAbsent) {
			continue
		}
		if err != nil {
			return zero, errs.Wrap(errs.KindStorageUnavailable, err)
		}
		if retained != nil || stage.identity != (identity{Device: device, Inode: inode}) {
			return zero, errors.Join(invalidPostgresRestoreRecovery(), stage.Close())
		}
		retained, selected = stage, candidate
	}
	volume, present, err := manager.inspect(ctx, spec)
	if err != nil {
		return zero, err
	}
	if present {
		if retained == nil || retained.payload == nil {
			return zero, invalidPostgresRestoreRecovery()
		}
		if err := manager.root.validateVolume(ctx, selected, volume, retained.identity); err != nil {
			return zero, err
		}
	}
	return PostgresRestoreRecovery{Spec: selected, Stage: retained, VolumePresent: present,
		PayloadPresent: retained != nil &&
			retained.payload != nil, manager: manager, authority: selected, lease: retained}, nil
}

// RemovePostgresRestoreRecovery removes only the owned stage under the still
// held descriptor lease. A remaining Docker helper blocks non-force removal.
func (manager *Manager) RemovePostgresRestoreRecovery(ctx context.Context, opened PostgresRestoreRecovery) error {
	stage, spec := opened.Stage, opened.Spec
	if opened.manager != manager || spec != opened.authority || stage == nil || stage != opened.lease ||
		stage.operation == nil ||
		checkContext(ctx, spec) != nil ||
		spec.Engine != Postgres {
		return invalidPostgresRestoreRecovery()
	}
	actual, found, err := manager.inspect(ctx, spec)
	if err != nil {
		return err
	}
	if found != opened.VolumePresent {
		return invalidPostgresRestoreRecovery()
	}
	if found {
		if err := manager.root.validateVolume(ctx, spec, actual, stage.identity); err != nil {
			return err
		}
		if _, err := manager.volumes.VolumeRemove(ctx, actual.Name, client.VolumeRemoveOptions{}); err != nil {
			return errs.Wrap(errs.KindResourceInUse, err)
		}
		if _, exists, err := manager.inspect(ctx, spec); err != nil || exists {
			return errors.Join(invalidPostgresRestoreRecovery(), err)
		}
	}
	return stage.removeFiles(ctx, spec)
}

// PostgresRestoreRecoveryOperationIdentity returns the verified identity of
// the protected directory enclosing the payload and its ownership receipt.
func (manager *Manager) PostgresRestoreRecoveryOperationIdentity(ctx context.Context,
	opened PostgresRestoreRecovery,
) (device, inode uint64, err error) {
	stage, spec := opened.Stage, opened.Spec
	if opened.manager != manager || spec != opened.authority || stage == nil || stage != opened.lease ||
		stage.operation == nil ||
		checkContext(ctx, spec) != nil ||
		spec.Engine != Postgres {
		return 0, 0, invalidPostgresRestoreRecovery()
	}
	if err := confirmBoundSeedDirectory(ctx, stage.root, spec.AttemptID, stage.operation); err != nil {
		return 0, 0, err
	}
	operation, err := inspectPrivateDirectory(stage.operation, manager.root.owner)
	if err != nil {
		return 0, 0, err
	}
	return operation.Device, operation.Inode, nil
}

func invalidPostgresRestoreRecovery() error {
	return errs.New(
		errs.KindStateConflict,
		"PostgreSQL restore cleanup cannot prove the exact attempt stage and Docker binding",
	)
}
