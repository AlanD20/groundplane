//go:build !linux

package mysqlrestorecandidate

import "context"

func verifyCensusAdoptedUUID(ctx context.Context, _ Request, _ StorageTransferEvidence) error {
	return stateError(ctx, "MySQL adopted census requires Linux descriptor confinement")
}
