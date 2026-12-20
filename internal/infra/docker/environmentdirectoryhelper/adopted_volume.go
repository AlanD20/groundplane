package environmentdirectoryhelper

import "github.com/AlanD20/groundplane/pkg/errs"

// AdoptedManagedVolumeIdentity is the storage identity recorded when a
// stopped PostgreSQL candidate's directory is adopted by its dedicated bind.
type AdoptedManagedVolumeIdentity struct {
	Device          uint64
	Inode           uint64
	PriorComposeKey string
}

func invalidAdoptedManagedVolume() error {
	return errs.New(
		errs.KindStateConflict,
		"adopted PostgreSQL candidate directory differs from its recorded storage identity",
	)
}
