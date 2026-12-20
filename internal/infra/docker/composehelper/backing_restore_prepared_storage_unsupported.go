//go:build !linux

package composehelper

import "github.com/AlanD20/groundplane/internal/infra/docker/pginstancebackup"

func verifyDormantPostgresInode(string, string, pginstancebackup.RestoreCandidateTransfer) error {
	return foreignDormantPostgresRestore()
}

func readPostgresDataIdentity(string, string) (PostgresDataIdentity, error) {
	return PostgresDataIdentity{}, foreignDormantPostgresRestore()
}

func readPostgresVolumeIdentity(string, string) (PostgresDataIdentity, error) {
	return PostgresDataIdentity{}, foreignDormantPostgresRestore()
}
