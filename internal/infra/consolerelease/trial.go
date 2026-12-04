package consolerelease

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"time"

	upgrade "github.com/AlanD20/groundplane/internal/common/controllerupgrade"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/jcs"
	"github.com/AlanD20/groundplane/pkg/errs"
	"golang.org/x/sys/unix"
)

type trialReceipt struct {
	Schema            int            `json:"schema"`
	TaskID            string         `json:"task_id"`
	Controller        upgrade.Digest `json:"controller"`
	Artifact          Artifact       `json:"artifact"`
	PredecessorSHA256 string         `json:"predecessor_sha256"`
	PromotedSHA256    string         `json:"promoted_sha256"`
	ActivatedAt       time.Time      `json:"activated_at"`
}

type trialSelection struct {
	receipt  trialReceipt
	release  releaseFS
	healthy  bool
	promoted bool
	resolved bool
}

type trialProtection func(context.Context, string, upgrade.Digest, Artifact) (bool, error)

// SetTrialProtection configures the parent Task authority before dispatch.
// The check runs under the Store lock and must not call back into the Store.
func (store *Store) SetTrialProtection(check func(context.Context, string, upgrade.Digest, Artifact) (bool, error)) {
	store.mu.Lock()
	defer store.mu.Unlock()
	store.protectTrial = check
}

// RequireIndependentUpdate checks whether a different update may proceed.
func (store *Store) RequireIndependentUpdate(ctx context.Context) error {
	store.mu.Lock()
	defer store.mu.Unlock()
	return store.allowIndependentUpdate(ctx)
}

// SelectTrial serves an exact staged Console for a paired Controller trial.
// Its caller owns native journal authority. It never changes active.json.
func (store *Store) SelectTrial(taskID string, controller upgrade.Digest, artifact Artifact) error {
	if err := validateTrialIdentity(taskID, controller, artifact); err != nil {
		return err
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	if err := checkAPICompatibility(store.apiHash, artifact.APISHA256); err != nil {
		return err
	}
	if store.pendingTrial() && !store.trial.receipt.matches(taskID, controller, artifact) {
		return consoleTrialInUse()
	}
	current, predecessor, err := store.boundActiveTrialReceipt()
	if err != nil {
		return err
	}
	release, err := store.openRelease(artifact)
	if err != nil {
		return err
	}
	expected := trialReceipt{
		Schema: 1, TaskID: taskID, Controller: controller, Artifact: artifact, PredecessorSHA256: predecessor,
	}
	shadow, promoted, err := store.readTrialState(taskID)
	found := !errors.Is(err, fs.ErrNotExist)
	if err != nil && found {
		return err
	}
	if promoted {
		return invalidConsoleTrial()
	}
	expected.ActivatedAt = store.now().UTC().Truncate(time.Second)
	if found {
		expected.ActivatedAt = shadow.ActivatedAt
	}
	_, expected.PromotedSHA256, err = planTrialPromotion(current, expected)
	if err != nil {
		return err
	}
	if found && shadow != expected {
		return invalidConsoleTrial()
	}
	if !found {
		if err := store.publishTrial(expected); err != nil {
			return err
		}
	}
	// On a replay the prior process may have stopped after the rename and
	// before the directory sync. Complete durability before using the shadow.
	if err := syncDirectory(store.root); err != nil {
		return err
	}
	shadow, promoted, err = store.readTrialState(taskID)
	if err != nil {
		return err
	}
	if shadow != expected || promoted {
		return invalidConsoleTrial()
	}
	_, bound, err := store.boundActiveTrialReceipt()
	if err != nil {
		return err
	}
	if bound != expected.PredecessorSHA256 {
		return invalidConsoleTrial()
	}
	healthy := store.pendingTrial() && store.trial.receipt == shadow && store.trial.healthy
	store.trial = &trialSelection{receipt: shadow, release: release, healthy: healthy}
	return nil
}

// RestoreTrial reopens a trial authorized by the caller's exact Healthy native
// journal. Historical receipts do not replace a later committed Console.
func (store *Store) RestoreTrial(taskID string, controller upgrade.Digest) (bool, error) {
	if err := validateTrialController(taskID, controller); err != nil {
		return false, err
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	if store.pendingTrial() && !store.trial.receipt.sameController(taskID, controller) {
		return false, consoleTrialInUse()
	}
	shadow, promoted, err := store.readTrialState(taskID)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !shadow.sameController(taskID, controller) {
		return false, invalidConsoleTrial()
	}
	current, ancestry, err := store.boundActiveTrialReceipt()
	if err != nil {
		return false, err
	}
	if promoted && ancestry != shadow.PromotedSHA256 {
		if ancestry == shadow.PredecessorSHA256 || current.ActivatedAt.Before(shadow.ActivatedAt) {
			return false, invalidConsoleTrial()
		}
		return false, nil
	}
	if err := checkAPICompatibility(store.apiHash, shadow.Artifact.APISHA256); err != nil {
		return false, err
	}
	switch ancestry {
	case shadow.PromotedSHA256:
		if current.Active != shadow.Artifact || len(store.releases) == 0 {
			return false, invalidConsoleTrial()
		}
		if promoted {
			// Resolve a prior crash after marker rename but before directory sync.
			if err := syncDirectory(store.root); err != nil {
				return false, err
			}
			actual, completed, err := store.readTrialState(taskID)
			if err != nil {
				return false, err
			}
			if actual != shadow || !completed {
				return false, invalidConsoleTrial()
			}
		}
		store.trial = &trialSelection{receipt: shadow, release: store.releases[0], healthy: true, promoted: promoted}
	case shadow.PredecessorSHA256:
		_, expected, err := planTrialPromotion(current, shadow)
		if err != nil {
			return false, err
		}
		if expected != shadow.PromotedSHA256 {
			return false, invalidConsoleTrial()
		}
		release, err := store.openRelease(shadow.Artifact)
		if err != nil {
			return false, err
		}
		store.trial = &trialSelection{receipt: shadow, release: release, healthy: true}
	default:
		return false, invalidConsoleTrial()
	}
	return true, nil
}

// PromoteTrial finalizes the exact selected trial after the caller establishes
// native Healthy authority. A failed promotion preserves the live proof.
func (store *Store) PromoteTrial(taskID string, controller upgrade.Digest) error {
	if err := validateTrialController(taskID, controller); err != nil {
		return err
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	trial := store.trial
	if trial == nil {
		return nil
	}
	if !trial.receipt.sameController(taskID, controller) {
		return consoleTrialInUse()
	}
	if trial.promoted {
		return nil
	}
	trial.healthy = true
	return store.promoteTrial()
}

func (store *Store) allowIndependentUpdate(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if store.pendingTrial() {
		if !store.trial.healthy {
			return consoleTrialInUse()
		}
		if err := store.promoteTrial(); err != nil {
			return errs.New(
				errs.KindResourceInUse,
				"The selected Console is still serving. Its paired update could not be finalized. Check Console storage and retry.",
			)
		}
	}
	trial := store.trial
	if trial == nil || trial.resolved || store.protectTrial == nil {
		return nil
	}
	protected, err := store.protectTrial(ctx, trial.receipt.TaskID, trial.receipt.Controller, trial.receipt.Artifact)
	if err != nil {
		return err
	}
	if protected {
		return consoleTrialInUse()
	}
	trial.resolved = true
	return nil
}

func (store *Store) promoteTrial() error {
	trial := store.trial
	taskID := trial.receipt.TaskID
	shadow, promoted, err := store.readTrialState(taskID)
	if err != nil {
		return err
	}
	if shadow != trial.receipt {
		return invalidConsoleTrial()
	}
	current, ancestry, err := store.readActiveTrialReceipt()
	if err != nil {
		return err
	}
	switch ancestry {
	case shadow.PromotedSHA256:
		if current.Active != shadow.Artifact {
			return invalidConsoleTrial()
		}
		if err := syncDirectory(store.root); err != nil {
			return err
		}
		if err := store.loadReceipt(current); err != nil {
			return err
		}
	case shadow.PredecessorSHA256:
		if promoted {
			return invalidConsoleTrial()
		}
		next, expected, err := planTrialPromotion(current, shadow)
		if err != nil {
			return err
		}
		if expected != shadow.PromotedSHA256 {
			return invalidConsoleTrial()
		}
		if err := store.commitReceipt(next); err != nil {
			return err
		}
	default:
		return invalidConsoleTrial()
	}
	_, active, err := store.boundActiveTrialReceipt()
	if err != nil {
		return err
	}
	if active != shadow.PromotedSHA256 {
		return invalidConsoleTrial()
	}
	if !promoted {
		pending := store.trialPath(taskID, false)
		completed := store.trialPath(taskID, true)
		if err := unix.Renameat2(unix.AT_FDCWD, pending, unix.AT_FDCWD, completed, unix.RENAME_NOREPLACE); err != nil {
			return errs.Wrap(errs.KindInternal, err)
		}
	}
	if err := syncDirectory(store.root); err != nil {
		return err
	}
	actual, promoted, err := store.readTrialState(taskID)
	if err != nil {
		return err
	}
	if actual != shadow || !promoted {
		return invalidConsoleTrial()
	}
	trial.promoted = true
	return nil
}

func planTrialPromotion(current activeReceipt, shadow trialReceipt) (activeReceipt, string, error) {
	next, _, err := planActivation(current, shadow.Artifact, shadow.ActivatedAt)
	if err != nil {
		return activeReceipt{}, "", err
	}
	identity, err := consoleReceiptSHA256(next)
	return next, identity, err
}

// VerifyTrial proves the serving selection from the exact synced shadow and
// predecessor admitted by SelectTrial. A restart must re-establish that proof.
func (store *Store) VerifyTrial(taskID string, controller upgrade.Digest, artifact Artifact) error {
	if err := validateTrialIdentity(taskID, controller, artifact); err != nil {
		return err
	}
	store.mu.RLock()
	defer store.mu.RUnlock()
	if err := checkAPICompatibility(store.apiHash, artifact.APISHA256); err != nil {
		return err
	}
	trial := store.trial
	if trial == nil || !trial.receipt.matches(taskID, controller, artifact) || store.servingArtifact() != artifact {
		return invalidConsoleTrial()
	}
	return nil
}

func (store *Store) Assets() (fs.FS, error) {
	store.mu.RLock()
	defer store.mu.RUnlock()
	active, err := store.servingRelease()
	if err != nil {
		return nil, err
	}
	releases := make([]releaseFS, 0, len(store.releases)+1)
	if store.pendingTrial() {
		releases = append(releases, active)
	}
	for _, release := range store.releases {
		if !store.pendingTrial() || release.artifact.ManifestSHA256 != active.artifact.ManifestSHA256 {
			releases = append(releases, release)
		}
	}
	return compositeFS{releases: releases}, nil
}

// CurrentSource reports the verified manifest source for the serving Console.
// A bootstrap release can be identified without a verified source commit.
func (store *Store) CurrentSource() (release, sourceCommit string, ok bool) {
	store.mu.RLock()
	defer store.mu.RUnlock()
	active, err := store.servingRelease()
	if err != nil {
		return "", "", false
	}
	if active.sourceCommit == "" || active.sourceCommit == unknownSourceCommit {
		return active.artifact.Release, "", false
	}
	return active.artifact.Release, active.sourceCommit, true
}

func (store *Store) servingRelease() (releaseFS, error) {
	if store.apiHash == "" || len(store.releases) == 0 {
		return releaseFS{}, errs.New(errs.KindRequestUnavailable, "verified Console assets are unavailable")
	}
	active := store.releases[0]
	if store.pendingTrial() {
		active = store.trial.release
	}
	if active.artifact.APISHA256 != store.apiHash {
		return releaseFS{}, errs.Newf(errs.KindRequestUnavailable,
			"installed Console requires API %s but this Controller provides %s; apply a matching Console release",
			active.artifact.APISHA256, store.apiHash)
	}
	return active, nil
}

func (store *Store) Current() (Artifact, bool) {
	store.mu.RLock()
	defer store.mu.RUnlock()
	active := store.servingArtifact()
	return active, active.Valid()
}

func (store *Store) servingArtifact() Artifact {
	if store.pendingTrial() {
		return store.trial.release.artifact
	}
	return store.receipt.Active
}

func (store *Store) pendingTrial() bool {
	return store.trial != nil && !store.trial.promoted
}

func (store *Store) readActiveTrialReceipt() (activeReceipt, string, error) {
	receipt, found, err := store.readReceipt()
	if err != nil {
		return activeReceipt{}, "", err
	}
	if !found {
		return activeReceipt{}, "", invalidConsoleTrial()
	}
	identity, err := consoleReceiptSHA256(receipt)
	return receipt, identity, err
}

func (store *Store) boundActiveTrialReceipt() (activeReceipt, string, error) {
	receipt, current, err := store.readActiveTrialReceipt()
	if err != nil {
		return activeReceipt{}, "", err
	}
	bound, err := consoleReceiptSHA256(store.receipt)
	if err != nil {
		return activeReceipt{}, "", err
	}
	if bound != current {
		return activeReceipt{}, "", invalidConsoleTrial()
	}
	return receipt, current, nil
}

func consoleReceiptSHA256(receipt activeReceipt) (string, error) {
	if err := validateReceipt(receipt); err != nil {
		return "", err
	}
	raw, err := json.Marshal(receipt)
	if err != nil {
		return "", errs.Wrap(errs.KindInternal, err)
	}
	canonical, err := jcs.Canonicalize(raw)
	if err != nil {
		return "", err
	}
	return digest(canonical), nil
}

func (store *Store) trialPath(taskID string, promoted bool) string {
	name := "trial-" + taskID
	if promoted {
		name += ".promoted"
	}
	return filepath.Join(store.root, name+".json")
}

func (store *Store) readTrialState(taskID string) (trialReceipt, bool, error) {
	pending, pendingErr := store.readTrial(taskID, false)
	completed, completionErr := store.readTrial(taskID, true)
	if pendingErr == nil {
		if !errors.Is(completionErr, fs.ErrNotExist) {
			return trialReceipt{}, false, invalidConsoleTrial()
		}
		return pending, false, nil
	}
	if !errors.Is(pendingErr, fs.ErrNotExist) {
		return trialReceipt{}, false, pendingErr
	}
	return completed, completionErr == nil, completionErr
}

func (store *Store) readTrial(taskID string, promoted bool) (trialReceipt, error) {
	const maximumTrialBytes = 4 << 10
	name := store.trialPath(taskID, promoted)
	fd, err := unix.Open(name, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if errors.Is(err, fs.ErrNotExist) {
		return trialReceipt{}, err
	}
	if err != nil {
		return trialReceipt{}, invalidConsoleTrial()
	}
	file := os.NewFile(uintptr(fd), name)
	defer file.Close()
	info, err := file.Stat()
	stat, ok := infoSys(info)
	if err != nil || !ok || !info.Mode().IsRegular() || info.Mode().Perm() != 0o600 ||
		stat.Uid != uint32(os.Geteuid()) || stat.Nlink != 1 || info.Size() <= 0 || info.Size() > maximumTrialBytes {
		return trialReceipt{}, invalidConsoleTrial()
	}
	raw, err := io.ReadAll(io.LimitReader(file, maximumTrialBytes+1))
	if err != nil || len(raw) > maximumTrialBytes {
		return trialReceipt{}, invalidConsoleTrial()
	}
	receipt, err := jcs.Decode[trialReceipt](raw)
	if err != nil || receipt.Schema != 1 || receipt.TaskID != taskID ||
		validateTrialIdentity(receipt.TaskID, receipt.Controller, receipt.Artifact) != nil ||
		!digestPattern.MatchString(receipt.PredecessorSHA256) || !digestPattern.MatchString(receipt.PromotedSHA256) ||
		receipt.ActivatedAt.Before(time.Unix(0, 0)) || receipt.ActivatedAt.Nanosecond() != 0 {
		return trialReceipt{}, invalidConsoleTrial()
	}
	return receipt, nil
}

func (store *Store) publishTrial(receipt trialReceipt) error {
	raw, err := json.Marshal(receipt)
	if err != nil {
		return errs.Wrap(errs.KindInternal, err)
	}
	raw, err = jcs.Canonicalize(raw)
	if err != nil {
		return err
	}
	file, err := os.CreateTemp(store.root, ".trial-next-")
	if err != nil {
		return errs.Wrap(errs.KindInternal, err)
	}
	defer func() {
		// Best effort cleanup of a preparation that did not publish.
		_ = os.Remove(file.Name())
	}()
	_, writeErr := file.Write(raw)
	if err := errors.Join(writeErr, file.Sync(), file.Close()); err != nil {
		return errs.Wrap(errs.KindInternal, err)
	}
	err = unix.Renameat2(
		unix.AT_FDCWD,
		file.Name(),
		unix.AT_FDCWD,
		store.trialPath(receipt.TaskID, false),
		unix.RENAME_NOREPLACE,
	)
	if err != nil && !errors.Is(err, fs.ErrExist) {
		return errs.Wrap(errs.KindInternal, err)
	}
	// A concurrent publication can only be adopted after exact readback.
	return nil
}

func (receipt trialReceipt) matches(taskID string, controller upgrade.Digest, artifact Artifact) bool {
	return receipt.sameController(taskID, controller) && receipt.Artifact == artifact
}

func (receipt trialReceipt) sameController(taskID string, controller upgrade.Digest) bool {
	return receipt.TaskID == taskID && receipt.Controller == controller
}

func validateTrialIdentity(taskID string, controller upgrade.Digest, artifact Artifact) error {
	if !artifact.Valid() {
		return errs.New(errs.KindValidationFailed, "Console trial identity is invalid")
	}
	return validateTrialController(taskID, controller)
}

func validateTrialController(taskID string, controller upgrade.Digest) error {
	if ids.Validate(ids.KindTask, taskID) != nil || !controller.Valid() {
		return errs.New(errs.KindValidationFailed, "Console trial identity is invalid")
	}
	return nil
}

func invalidConsoleTrial() error {
	return errs.New(errs.KindStateConflict, "Console trial selection or predecessor differs from its durable receipt")
}

func consoleTrialInUse() error {
	return errs.New(errs.KindResourceInUse, "a paired Console trial owns the active selection")
}
