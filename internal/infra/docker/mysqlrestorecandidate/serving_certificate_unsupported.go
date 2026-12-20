//go:build !linux

package mysqlrestorecandidate

import (
	"context"
	"crypto/sha256"
)

func ReadServingCertificatePin(context.Context, Request, StorageTransferEvidence) ([sha256.Size]byte, error) {
	return [sha256.Size]byte{}, invalid("MySQL serving certificate requires Linux storage ownership")
}
