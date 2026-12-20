//go:build !linux

package pginstancebackup

import "context"

func requireUnadoptedRestoreDirectory(context.Context, RestoreCandidateVolumeTarget) error {
	return restoreTargetConflict()
}
