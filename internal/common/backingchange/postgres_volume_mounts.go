package backingchange

import (
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/scriptpolicy"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const MaxPostgresAdditionalVolumes = 16

func ValidatePostgresAdditionalVolumes(mounts []PostgresAdditionalVolumeMount) error {
	if len(mounts) > MaxPostgresAdditionalVolumes {
		return invalidPostgresAdditionalVolume()
	}
	seen := make(map[string]bool, len(mounts))
	for index, mount := range mounts {
		if ids.Validate(ids.KindVolume, mount.VolumeID) != nil || seen[mount.VolumeID] ||
			len(mount.Target) > 1024 || scriptpolicy.ValidateMountTarget(mount.Target) != nil {
			return invalidPostgresAdditionalVolume()
		}
		for _, reserved := range []string{"/var/lib/postgresql", "/opt/groundplane", "/docker-entrypoint-initdb.d"} {
			if scriptpolicy.PathsOverlap(mount.Target, reserved) {
				return invalidPostgresAdditionalVolume()
			}
		}
		for _, existing := range mounts[:index] {
			if scriptpolicy.PathsOverlap(mount.Target, existing.Target) {
				return invalidPostgresAdditionalVolume()
			}
		}
		seen[mount.VolumeID] = true
	}
	return nil
}

func invalidPostgresAdditionalVolume() error {
	return errs.New(
		errs.KindValidationFailed,
		"PostgreSQL replacement requires distinct owned Volumes and non-overlapping absolute mount targets",
	)
}
