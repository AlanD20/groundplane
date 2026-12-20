//go:build !linux

package instancestage

import "context"

type PostgresRestoreRecovery struct {
	Spec           Spec
	Stage          *Stage
	VolumePresent  bool
	PayloadPresent bool
}

func (*Manager) OpenPostgresRestoreRecovery(context.Context, Spec, uint64, uint64) (PostgresRestoreRecovery, error) {
	return PostgresRestoreRecovery{}, unavailable()
}

func (*Manager) RemovePostgresRestoreRecovery(context.Context, PostgresRestoreRecovery) error {
	return unavailable()
}

func (*Manager) PostgresRestoreRecoveryOperationIdentity(
	context.Context,
	PostgresRestoreRecovery,
) (uint64, uint64, error) {
	return 0, 0, unavailable()
}
