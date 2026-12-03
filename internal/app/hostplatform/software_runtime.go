package hostplatform

import (
	"context"

	"github.com/AlanD20/groundplane/internal/app/consoleplatform"
	"github.com/AlanD20/groundplane/internal/app/softwareplatform"
	upgrade "github.com/AlanD20/groundplane/internal/common/controllerupgrade"
	"github.com/AlanD20/groundplane/internal/infra/consolerelease"
	"github.com/AlanD20/groundplane/internal/infra/controllerrelease"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func (platform *Platform) NewSoftware() (*softwareplatform.Composition, error) {
	software, err := softwareplatform.New(softwareplatform.Dependencies{
		Submitter: platform.dependencies.Accepted, Store: platform.dependencies.Store, Tasks: platform.dependencies.Tasks, Evidence: platform.dependencies.Idempotency, Intents: platform.dependencies.Intents,
		Agents: platform.agents, ControllerUpdates: platform.Upgrades,
		Releases: platform.releases, WorkspaceRoot: platform.dependencies.Config.Storage.VolumeRoot,
		PreparationWorkspace: platform.dependencies.Config.Storage.SoftwarePreparationWorkspace,
		Logger:               platform.dependencies.Logger, Console: platform.dependencies.Console,
	})
	if err != nil {
		return nil, err
	}
	platform.preparations = software.Preparations
	platform.activations = software.Activations
	if store := platform.dependencies.Console; store != nil && platform.releases != nil {
		store.SetTrialProtection(platform.protectTrialConsole)
	}
	return software, nil
}

func (platform *Platform) selectTrialConsole(ctx context.Context, journal upgrade.Journal) error {
	if platform.activations == nil {
		return errs.New(errs.KindInternal, "software activation authority is unavailable")
	}
	artifact, paired, err := platform.activations.PairedConsoleTrial(ctx, journal)
	if err != nil || !paired {
		return err
	}
	if platform.dependencies.Console == nil {
		return errs.New(errs.KindStateConflict, "the paired Console store is unavailable")
	}
	return platform.dependencies.Console.SelectTrial(journal.TaskID, journal.Manifest.ControllerSHA256, artifact)
}

// qualifyTrialConsole checks the actual serving selection after startup
// has bound the candidate API, whether the upgrade changed the Console or not.
func (platform *Platform) qualifyTrialConsole(ctx context.Context, journal upgrade.Journal) error {
	if err := platform.selectTrialConsole(ctx, journal); err != nil {
		return err
	}
	if store := platform.dependencies.Console; store != nil {
		_, err := store.Assets()
		return err
	}
	return nil
}

// BindConsole binds the running API and restores a qualified trial selection
// before dispatch starts.
func (platform *Platform) BindConsole(ctx context.Context, bind func() error) error {
	if err := bind(); err != nil {
		return err
	}
	store := platform.dependencies.Console
	if platform.releases == nil || store == nil {
		return nil
	}
	journal, found, err := platform.releases.Current(ctx)
	if err != nil || !found || (journal.Phase != upgrade.PhaseHealthy && journal.Phase != upgrade.PhaseStarting) {
		return err
	}
	process, err := controllerrelease.ExecutingDigest(ctx)
	if err != nil {
		return err
	}
	if process != journal.Manifest.ControllerSHA256 {
		return errs.New(errs.KindStateConflict, "the qualified Controller does not match the running binary")
	}
	if journal.Phase == upgrade.PhaseStarting {
		return platform.selectTrialConsole(ctx, journal)
	}
	restored, err := store.RestoreTrial(journal.TaskID, process)
	if err != nil {
		return err
	}
	if !restored {
		protected, err := platform.activations.PairedConsoleProtected(ctx, journal, consolerelease.Artifact{})
		if err != nil {
			return err
		}
		if protected {
			return errs.New(
				errs.KindStateConflict,
				"the unfinished paired activation has no retained Console selection",
			)
		}
		// Keep the API reachable to repair a mismatched active Console.
		// The Console handler checks compatibility on each request.
		return nil
	}
	if err := store.PromoteTrial(journal.TaskID, process); err != nil {
		platform.dependencies.Logger.WarnContext(ctx, "qualified Console selection still needs to be finalized",
			"task_id", journal.TaskID, "error", err)
	}
	return nil
}

func (platform *Platform) finalizeTrialConsole(_ context.Context, journal upgrade.Journal) error {
	store := platform.dependencies.Console
	if store == nil {
		return nil
	}
	return store.PromoteTrial(journal.TaskID, journal.Manifest.ControllerSHA256)
}

func (platform *Platform) requireIndependentConsoleUpdate(ctx context.Context, candidate upgrade.Manifest) error {
	if store := platform.dependencies.Console; store != nil {
		if _, installed := consoleplatform.InstalledRelease(candidate.ControllerVersion, candidate.ControllerSource); !installed {
			return errs.New(
				errs.KindStateConflict,
				"the Controller candidate would bypass the installed Console release store",
			)
		}
		return store.RequireIndependentUpdate(ctx)
	}
	return nil
}

func (platform *Platform) protectTrialConsole(
	ctx context.Context, taskID string, controller upgrade.Digest, artifact consolerelease.Artifact,
) (bool, error) {
	journal, found, err := platform.releases.Current(ctx)
	if err != nil {
		return true, err
	}
	if !found || journal.TaskID != taskID || journal.Manifest.ControllerSHA256 != controller ||
		journal.Phase != upgrade.PhaseHealthy {
		return true, errs.New(errs.KindStateConflict, "the paired Console selection has no matching Healthy journal")
	}
	return platform.activations.PairedConsoleProtected(ctx, journal, artifact)
}
