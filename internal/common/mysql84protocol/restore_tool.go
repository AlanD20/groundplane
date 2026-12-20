package mysql84protocol

import (
	"strings"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// RestoreToolPin binds the native MySQL Shell artifact to the intended host
// and its independently attested Docker image identity. The approved runtime
// seals the whole value. Docker must report the selected child manifest or
// its config as the local identity.
type RestoreToolPin struct {
	HostID       string
	Image        ReleaseImage
	LocalImageID string
}

func (pin RestoreToolPin) Validate() error {
	const emptyDigest = "sha256:0000000000000000000000000000000000000000000000000000000000000000"
	if ids.Validate(ids.KindHost, pin.HostID) != nil || pin.Image.Validate() != nil ||
		pin.Image.ConfigDigest == emptyDigest || strings.HasSuffix(pin.Image.RepositoryDigest, "@"+emptyDigest) ||
		!pin.Image.MatchesLocalID(pin.LocalImageID) {
		return errs.New(
			errs.KindValidationFailed,
			"MySQL restore tool differs from its pinned native release, host or local image",
		)
	}
	return nil
}
