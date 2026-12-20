package softwarepreparation

import (
	"context"
	"log/slog"
	"runtime"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/imagefetch"
	"github.com/AlanD20/groundplane/internal/common/mysql84protocol"
	"github.com/AlanD20/groundplane/internal/infra/registryimages"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func validateMySQLShellInput(input Input, sourceController bool) error {
	catalog, digest := input.ControllerMySQLShellCatalog, input.ControllerMySQLShellSHA256
	if len(catalog) == 0 && digest == "" {
		return nil
	}
	if !sourceController || len(catalog) == 0 || len(catalog) > mysql84protocol.MaximumReleaseIndexBytes ||
		digest != sha256Value(catalog) {
		return errs.New(errs.KindValidationFailed, "captured MySQL Shell catalog identity is invalid")
	}
	_, err := selectMySQLShell(catalog, input.Source.Platform)
	return err
}

func selectMySQLShell(catalog []byte, platform Platform) (*mysql84protocol.ReleaseImage, error) {
	if len(catalog) == 0 {
		return nil, nil
	}
	index, err := mysql84protocol.DecodeReleaseIndex(catalog)
	if err != nil {
		return nil, err
	}
	if platform.OS != "linux" {
		return nil, errs.New(errs.KindValidationFailed, "MySQL Shell staging requires a Linux host platform")
	}
	image, err := index.Select(platform.Architecture)
	if err != nil {
		return nil, err
	}
	return &image, nil
}

type mysqlShellFetcher interface {
	Fetch(context.Context, imagefetch.Plan, imagefetch.Reporter) (string, error)
}

func validatePreparedMySQLShell(image mysql84protocol.ReleaseImage, platform Platform) error {
	if image != (mysql84protocol.ReleaseImage{}) &&
		(image.Validate() != nil || image.Architecture != platform.Architecture) {
		return errs.New(errs.KindValidationFailed, "prepared MySQL Shell image does not match the Controller platform")
	}
	return nil
}

func ensurePreparedMySQLShell(ctx context.Context, image mysql84protocol.ReleaseImage) error {
	if image == (mysql84protocol.ReleaseImage{}) {
		return nil
	}
	return stageMySQLShell(ctx, registryimages.Local{}, image)
}

func stageMySQLShell(ctx context.Context, fetcher mysqlShellFetcher, image mysql84protocol.ReleaseImage) error {
	if err := image.Validate(); err != nil {
		return err
	}
	repository, manifest, _ := strings.Cut(image.RepositoryDigest, "@")
	plan := imagefetch.Plan{
		Requested: image.RepositoryDigest, Repository: repository, ManifestDigest: manifest,
		ConfigDigest: image.ConfigDigest, Architecture: image.Architecture, Variant: image.Variant,
	}
	if err := plan.Validate(); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	digest, err := fetcher.Fetch(ctx, plan, func(imagefetch.Progress) error { return ctx.Err() })
	if err != nil {
		return err
	}
	if digest != image.ConfigDigest {
		return errs.New(errs.KindStateConflict, "staged MySQL Shell image differs from the release catalog")
	}
	return nil
}

// ReconcileCompiledMySQLShell completes tooling installation even when the
// predecessor prepared the release without reading its toolbox catalog.
// This only caches one compiled native image. It owns no workload effects.
func ReconcileCompiledMySQLShell(ctx context.Context, logger *slog.Logger) {
	catalog, err := mysql84protocol.CompiledRelease()
	if kind, _ := errs.KindOf(err); kind == errs.KindStrategyNotImplemented {
		return
	}
	if err != nil {
		logger.WarnContext(ctx, "MySQL instance tools catalog cannot be loaded", "error", err)
		return
	}
	image, err := catalog.Select(runtime.GOARCH)
	if err != nil {
		logger.WarnContext(ctx, "MySQL instance tools are unavailable on this host", "error", err)
		return
	}
	const retryMinimum, retryMaximum = 30 * time.Second, 5 * time.Minute
	for delay := retryMinimum; ctx.Err() == nil; delay = min(delay*2, retryMaximum) {
		err = stageMySQLShell(ctx, registryimages.Local{}, image)
		if err == nil || ctx.Err() != nil {
			return
		}
		if delay == retryMinimum {
			logger.WarnContext(ctx, "MySQL instance tools installation will retry", "error", err)
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}
