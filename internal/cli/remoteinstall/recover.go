package remoteinstall

import (
	"context"
	"os"
	"path/filepath"

	"github.com/AlanD20/groundplane/internal/common/imageref"
	"github.com/AlanD20/groundplane/internal/common/jcs"
	"github.com/AlanD20/groundplane/internal/common/remotehost"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// Recover restores the local runtime from its existing enrollment. The receipt
// identifies the immutable image and Host. The offline verifier checks the
// currently selected credential, which may have replaced the one in the receipt.
func Recover(ctx context.Context, installerPath string) (remotehost.Identity, error) {
	var identity remotehost.Identity
	if os.Geteuid() != 0 {
		return identity, errs.New(errs.KindRequestForbidden, "Run Agent recovery as root on the destination Host")
	}
	installer, err := validateInstaller(installerPath)
	if err != nil {
		return identity, err
	}
	if err := trustedParents(filepath.Dir(configDirectory)); err != nil {
		return identity, err
	}
	directory, err := lockConfig(configDirectory)
	if err != nil {
		return identity, err
	}
	defer directory.Close()
	raw, err := readPrivate(filepath.Join(directory.Name(), ".registration.json"), maximumReply)
	if err != nil {
		return identity, errs.New(
			errs.KindStateConflict,
			"Remote Agent recovery requires its saved registration receipt",
		)
	}
	saved, err := jcs.Decode[receipt](raw)
	if err != nil || !saved.Response.Identity.Valid() || !imageref.IsDigestPinned(saved.Response.AgentImage) {
		return identity, errs.New(errs.KindStateConflict, "The saved remote Agent registration is invalid")
	}
	if err := runInstaller(ctx, installer, saved.Response, true); err != nil {
		return identity, errs.New(errs.KindRequestFailed,
			"Remote Agent recovery failed. Verify the saved Agent state, current credential and Docker runtime.")
	}
	return saved.Response.Identity, nil
}
