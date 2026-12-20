package backingservices

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"slices"
	"strconv"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	intent "github.com/AlanD20/groundplane/internal/controller/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingpostgresruntime"
	backingrecords "github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentfence"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const BackingPostgresRuntimeSettingsRoute = "/backing-services/{project_id}/runtime-settings"

type SavedPostgresRuntimeSettings struct {
	Revision string                         `json:"revision"`
	Settings *PostgresRuntimeChangeSettings `json:"settings,omitempty"`
	Current  *PostgresRuntimeChangeConfig   `json:"current,omitempty"`
}

type runtimeSettingsSnapshot struct {
	owner        backingrecords.BackupOwner
	draft        backingpostgresruntime.Settings
	guard        keyvalue.Condition
	headRevision int64
}

func (s runtimeSettingsSnapshot) view() SavedPostgresRuntimeSettings {
	digest := sha256.Sum256(
		[]byte(
			s.owner.ServiceID + "/" + strconv.FormatInt(
				s.headRevision,
				10,
			) + "/" + strconv.FormatUint(
				s.owner.RenderGeneration,
				10,
			) + "/" + s.draft.ID,
		),
	)
	return SavedPostgresRuntimeSettings{Revision: hex.EncodeToString(digest[:]), Settings: s.draft.Changes}
}

func (r *PostgresRuntimeChangeReviewService) readSettings(
	ctx context.Context,
	project string,
) (runtimeSettingsSnapshot, error) {
	var s runtimeSettingsSnapshot
	owner, err := r.owners.ReadBackupOwner(ctx, project, 0)
	if err != nil {
		return s, err
	}
	if owner.ProjectID != project || owner.Adapter != "postgres" || owner.AdapterVersion != "16" {
		return s, errs.New(errs.KindValidationFailed, "Runtime settings require PostgreSQL 16")
	}
	s.owner = owner
	s.draft, s.guard, err = backingpostgresruntime.ReadSettings(
		ctx,
		r.compiler.store,
		owner.EnvironmentID,
		owner.ServiceID,
		owner.ReadRevision,
	)
	if err != nil {
		return s, err
	}

	for _, condition := range owner.Conditions {
		if condition.Key == blueprints.EnvironmentBlueprintHeadKey(owner.EnvironmentID) {
			s.headRevision = condition.ModRevision
		}
	}
	return s, nil
}

func (service *PostgresRuntimeChangeService) RuntimeSettings(
	ctx context.Context,
	project string,
) (SavedPostgresRuntimeSettings, error) {
	s, err := service.settings.readSettings(ctx, project)
	if err != nil {
		return SavedPostgresRuntimeSettings{}, err
	}
	view := s.view()
	runtime, found, err := service.settings.primaries.runtimes.GetPostgresRuntimeAt(
		ctx,
		s.owner.EnvironmentID,
		s.owner.ServiceID,
		s.owner.ReadRevision,
	)
	if err != nil || !found {
		return view, err
	}
	artifact, _, err := backingpostgresruntime.Select(runtime.Record)
	if err != nil {
		return view, err
	}
	defer clear(artifact.CanonicalYaml)
	current, _, err := readPostgresRuntimeChangeConfig(artifact, 0)
	if err != nil {
		return view, err
	}
	view.Current = &current
	return view, nil
}

func settingsConflict() error {
	return errs.New(errs.KindStateConflict, "PostgreSQL settings changed. Refresh before saving again.")
}

func (service *PostgresRuntimeChangeService) SaveRuntimeSettings(
	ctx context.Context,
	project, key, revision string,
	settings *PostgresRuntimeChangeSettings,
) (idempotency.IdempotencyResponse, error) {
	var zero idempotency.IdempotencyResponse
	locator := idempotency.IdempotencyLocator{
		Method:    http.MethodPut,
		Route:     BackingPostgresRuntimeSettingsRoute,
		ScopeKind: idempotency.IdempotencyScopeProject,
		ScopeID:   project,
		Key:       key,
	}
	if err := idempotency.ValidateIdempotencyLocator(locator); err != nil {
		return zero, err
	}
	fields := []intent.Field{{Name: "revision", Value: intent.String(revision)}}
	if settings != nil {
		changes, err := postgresRuntimeChangeIntentFields(*settings)
		if err != nil {
			return zero, err
		}
		if len(changes) == 0 {
			return zero, errs.New(errs.KindValidationFailed, "Choose at least one runtime setting")
		}
		fields = append(fields, intent.Field{Name: "settings", Value: intent.Object(changes...)})
	}
	version, digest, err := intent.Canonicalize(ctx, intent.CanonicalIntentV1{
		Method: locator.Method, Route: locator.Route, Scope: intent.Scope{Kind: intent.ScopeProject, ID: project},
		Path: []intent.PathBinding{
			{Name: "project_id", Value: project},
		}, Query: intent.Object(), Body: intent.JSONBody(intent.Object(fields...))})
	if err != nil {
		return zero, err
	}
	defer digest.Destroy()
	evidence, err := service.coordinator.ProtectIntent(ctx, version, digest)
	if err != nil {
		return zero, err
	}
	defer evidence.Destroy()
	resolved, existing, err := service.coordinator.ResolveExisting(ctx, service.replay, locator, evidence)
	if err != nil || existing {
		return resolved.Response, err
	}
	s, err := service.settings.readSettings(ctx, project)
	if err != nil {
		return zero, err
	}
	if s.view().Revision != revision {
		return zero, settingsConflict()
	}
	store := service.settings.compiler.store
	if settings != nil {
		if err := validateSavedSettings(ctx, store, s.owner, *settings); err != nil {
			return zero, err
		}
	}
	fence, err := environmentfence.LoadOrdinary(ctx, store, s.owner.EnvironmentID, s.owner.ReadRevision)
	if err != nil {
		return zero, err
	}
	conditions, err := environmentfence.AppendConditions(append(slices.Clone(s.owner.Conditions), s.guard), fence)
	if err != nil {
		return zero, err
	}
	epoch, err := fence.EpochRewriteMutation()
	if err != nil {
		return zero, err
	}
	s.draft = backingpostgresruntime.Settings{ID: ids.NewULID(), Changes: settings}
	mutation, err := s.draft.Mutation(s.guard)
	if err != nil {
		return zero, err
	}
	plan, err := etcd.NewIdempotencyMutationPlan(
		conditions,
		[]keyvalue.Mutation{mutation, epoch},
		func(int64, []*keyvalue.KeyValue) error { return settingsConflict() },
	)
	if err != nil {
		return zero, err
	}
	durable, err := evidence.DurableRecord()
	if err != nil {
		return zero, err
	}
	defer clear(durable.Ciphertext)
	body, err := json.Marshal(s.view())
	if err != nil {
		return zero, errs.Wrap(errs.KindInternal, err)
	}
	marker, err := idempotency.NewCompletedDirectIdempotencyMarker(
		locator,
		durable,
		idempotency.IdempotencyResponse{Status: http.StatusOK, ContentKind: "application/json", Body: body},
		time.Now().UTC(),
	)
	if err != nil {
		return zero, err
	}
	defer clear(marker.Intent.Ciphertext)
	result, err := service.writer.Apply(ctx, marker, plan)
	if err != nil {
		resolved, err = service.coordinator.ResolveUnknown(ctx, service.replay, locator, evidence, err)
	} else {
		resolved, err = service.coordinator.ResolveKnown(ctx, evidence, result)
		if err == nil && resolved.Kind == intent.ResolutionApplied {
			return marker.Response, nil
		}
	}
	return resolved.Response, err
}

func validateSavedSettings(
	ctx context.Context,
	store directRestoreSnapshotReader,
	owner backingrecords.BackupOwner,
	settings PostgresRuntimeChangeSettings,
) error {
	projection, found, err := blueprints.ReadCurrentProjection(ctx, store, owner.EnvironmentID, owner.ReadRevision)
	if err != nil {
		return err
	}
	if !found || len(projection.Record.DesiredServices) != 1 ||
		projection.Record.DesiredServices[0].Desired.ID != owner.ServiceID {
		return settingsConflict()
	}
	proposed, err := postgresRuntimeChangeProposedService(projection.Record.DesiredServices[0].Desired, settings)
	if err != nil {
		return err
	}
	if err := proposed.Validate(); err != nil {
		return errs.Wrap(errs.KindValidationFailed, err)
	}
	if settings.AdditionalVolumes != nil {
		if err := backingchange.ValidatePostgresAdditionalVolumes(*settings.AdditionalVolumes); err != nil {
			return err
		}
		for _, mount := range *settings.AdditionalVolumes {
			if !slices.ContainsFunc(
				owner.Volumes,
				func(v environmentprojection.EnvironmentVolumeIdentity) bool { return v.ID == mount.VolumeID },
			) {
				return errs.New(errs.KindValidationFailed, "Volume is outside this Backing Service")
			}
		}
	}
	return nil
}
