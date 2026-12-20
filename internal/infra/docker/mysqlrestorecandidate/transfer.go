package mysqlrestorecandidate

import (
	"context"
	"crypto/sha256"
	"math"
	"path/filepath"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/composekey"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/ids"
	containerderrdefs "github.com/containerd/errdefs"
	"github.com/moby/moby/client"
)

// StorageTarget comes from the approved Compose volume plan and local Agent
// policy. The candidate must have a fresh, Backing-owned managed Volume.
type StorageTarget struct {
	VolumeRoot, AuthorizedVolumeDir, BackingServiceID, EnvironmentID       string
	CandidateVolumeID, CandidateComposeKey, PriorVolumeID, PriorComposeKey string
	MaxBytes, MaxEntries                                                   uint64
}

type StorageTransferIntent struct {
	Target        StorageTarget
	Source        HandoffEvidence
	Device, Inode uint64
}

type StorageTransferRecorder func(context.Context, StorageTransferIntent) error

type StorageTransferEvidence struct {
	Intent                   StorageTransferIntent
	DockerVolume, ServerUUID string
	TreeSHA256               [sha256.Size]byte
	Bytes, Entries           uint64
}

// PrepareStorageTransfer allocates a private sibling, durably records its
// exact inode, and materializes the stopped source before atomic adoption.
// The Task owner does not create its Compose binding until evidence is durable.
func (executor *Executor) PrepareStorageTransfer(ctx context.Context, request Request, handoff HandoffEvidence,
	target StorageTarget, record StorageTransferRecorder,
) (StorageTransferEvidence, error) {
	if record == nil {
		return StorageTransferEvidence{}, invalid("MySQL candidate transfer requires a durable recorder")
	}
	if err := executor.checkTransfer(ctx, request, handoff, target); err != nil {
		return StorageTransferEvidence{}, err
	}
	return executor.prepareStorageTransfer(ctx, request, StorageTransferIntent{Target: target, Source: handoff}, record)
}

// ResumeStorageTransfer reconciles the exact recorded inode, whether adopted
// by rename or retained in private staging after a partial copy.
func (executor *Executor) ResumeStorageTransfer(ctx context.Context, request Request, intent StorageTransferIntent,
) (StorageTransferEvidence, error) {
	if intent.Inode == 0 {
		return StorageTransferEvidence{}, invalid("MySQL candidate transfer lacks a recorded data inode")
	}
	if err := executor.checkTransfer(ctx, request, intent.Source, intent.Target); err != nil {
		return StorageTransferEvidence{}, err
	}
	return executor.resumeStorageTransfer(ctx, request, intent)
}

// DiscardStorageTransfer removes only the private, unadopted stage. The Task
// owner must first fence the former worker. With no durable intent, supply zero
// Device/Inode only after proving the checkpoint was never accepted; such a
// stage is removable only if it is still empty and owned by the Agent.
func (executor *Executor) DiscardStorageTransfer(
	ctx context.Context,
	request Request,
	intent StorageTransferIntent,
) error {
	if intent.Inode == 0 && intent.Device != 0 {
		return invalid("MySQL candidate transfer cleanup has an invalid inode record")
	}
	if err := executor.checkTransfer(ctx, request, intent.Source, intent.Target); err != nil {
		return err
	}
	return discardStorageTransfer(ctx, request, intent)
}

func validateStorageTarget(target StorageTarget) error {
	scope, err := environmentpath.Parse(target.VolumeRoot, target.AuthorizedVolumeDir)
	if err != nil || scope.ProjectKind != environmentpath.ProjectKindBacking ||
		scope.ProjectID != target.BackingServiceID ||
		scope.EnvironmentID != target.EnvironmentID ||
		ids.Validate(ids.KindVolume, target.CandidateVolumeID) != nil ||
		target.CandidateComposeKey != "db-"+strings.ToLower(target.CandidateVolumeID) ||
		target.PriorVolumeID == target.CandidateVolumeID ||
		target.PriorComposeKey == target.CandidateComposeKey ||
		!validPriorStorage(target.PriorVolumeID, target.PriorComposeKey) ||
		target.MaxBytes == 0 ||
		target.MaxBytes >= math.MaxInt64 ||
		target.MaxEntries == 0 ||
		target.MaxEntries > 1_000_000 {
		return invalid(
			"MySQL candidate transfer requires a separate authorized Backing Service volume and bounded inventory",
		)
	}
	return nil
}

func validPriorStorage(id, key string) bool {
	if id == "" {
		return key == ""
	}
	return ids.Validate(ids.KindVolume, id) == nil && composekey.Validate(key) == nil && key != "." && key != ".." &&
		len(key) <= 255
}

func managedStorageName(id string) string { return "gp_vol_" + strings.ToLower(id) }

func (executor *Executor) checkTransfer(
	ctx context.Context,
	request Request,
	handoff HandoffEvidence,
	target StorageTarget,
) error {
	if err := executor.checkStoppedTransferSource(ctx, request, handoff, target); err != nil {
		return err
	}
	_, err := executor.docker.VolumeInspect(
		ctx,
		managedStorageName(target.CandidateVolumeID),
		client.VolumeInspectOptions{},
	)
	if !containerderrdefs.IsNotFound(err) {
		return stateError(ctx, "MySQL candidate managed volume is already bound or binding is unproven")
	}
	return nil
}

func (executor *Executor) checkStoppedTransferSource(
	ctx context.Context,
	request Request,
	handoff HandoffEvidence,
	target StorageTarget,
) error {
	if err := validateStorageTarget(target); err != nil {
		return err
	}
	if !handoff.RequiresManagedVolumeTransfer {
		return invalid("MySQL candidate transfer requires a verified stopped data volume")
	}
	observed, err := executor.ResumeHandoff(ctx, request, handoff.Intent)
	if err != nil {
		return err
	}
	if observed != handoff {
		return stateError(ctx, "MySQL candidate shutdown changed before storage transfer")
	}
	launch := handoff.Intent.Launch
	list, err := executor.docker.ContainerList(ctx, client.ContainerListOptions{
		All: true, Filters: make(client.Filters).Add("volume", launch.DataVolume),
	})
	if err != nil || len(list.Items) != 1 || list.Items[0].ID != launch.ContainerID {
		return stateError(ctx, "MySQL candidate retained volume has another or unproven Docker consumer")
	}
	if target.PriorVolumeID == "" {
		return nil
	}
	name := managedStorageName(target.PriorVolumeID)
	prior, err := executor.docker.VolumeInspect(ctx, name, client.VolumeInspectOptions{})
	if containerderrdefs.IsNotFound(err) {
		return nil
	}
	options := prior.Volume.Options
	if err != nil || prior.Volume.Name != name || prior.Volume.Driver != "local" || prior.Volume.Scope != "local" ||
		len(options) != 3 || options["type"] != "none" || options["o"] != "bind" ||
		options["device"] != filepath.Join(target.AuthorizedVolumeDir, target.PriorComposeKey) {
		return stateError(ctx, "MySQL candidate prior managed volume binding changed")
	}
	return nil
}
