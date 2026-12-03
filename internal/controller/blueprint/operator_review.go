package blueprint

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"maps"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	hierarchyrecord "github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// OperatorBlueprintReview identifies a retained authored Blueprint and the
// current revision it was validated against. It contains no authored values.
type OperatorBlueprintReview struct {
	EnvironmentID     string
	Target            string
	CandidateRevision string
	ExpectedRevision  string
	Fingerprint       string
	Changes           []api.EnvironmentBlueprintChange
}

func (service *Service) ReviewOperatorBlueprint(
	ctx context.Context, environmentID, candidateRevision, expectedRevision string,
) (OperatorBlueprintReview, error) {
	review, bundle, err := service.reviewOperatorBlueprint(ctx, environmentID, candidateRevision, expectedRevision)
	clearOperatorBlueprintBundle(bundle)
	return review, err
}

func (service *Service) ApplyOperatorBlueprint(
	ctx context.Context, review OperatorBlueprintReview, key string,
) (idempotency.IdempotencyResponse, error) {
	if ids.Validate(ids.KindEnvironment, review.EnvironmentID) != nil ||
		ids.Validate(ids.KindTask, review.CandidateRevision) != nil ||
		(review.ExpectedRevision != api.EnvironmentBlueprintInitialRevision &&
			ids.Validate(ids.KindTask, review.ExpectedRevision) != nil) || review.Fingerprint == "" || key == "" {
		return idempotency.IdempotencyResponse{}, errs.New(
			errs.KindValidationFailed,
			"Exact Blueprint approval is required",
		)
	}
	bundle, retainedRevision, err := service.operatorBlueprintBundle(
		ctx,
		review.EnvironmentID,
		review.CandidateRevision,
	)
	defer clearOperatorBlueprintBundle(bundle)
	if err != nil {
		return idempotency.IdempotencyResponse{}, err
	}
	return service.acceptBlueprint(ctx, review.EnvironmentID, bundle, review.ExpectedRevision, key, false, nil,
		func(ctx context.Context) ([]keyvalue.Condition, error) {
			snapshot, err := service.loadEnvironmentBlueprintSnapshot(ctx, review.EnvironmentID)
			if err != nil {
				return nil, err
			}
			current, err := service.validateOperatorBlueprint(ctx, snapshot, bundle,
				review.CandidateRevision, review.ExpectedRevision, retainedRevision)
			if err != nil {
				return nil, err
			}
			if current.Fingerprint != review.Fingerprint {
				return nil, errs.New(errs.KindStateConflict, "Blueprint preview changed")
			}
			return operatorBlueprintGuards(snapshot, review.CandidateRevision, retainedRevision), nil
		})
}

func operatorBlueprintGuards(
	snapshot environmentBlueprintSnapshot, candidateRevision string, retainedRevision int64,
) []keyvalue.Condition {
	environmentID := snapshot.environment.Record.ID
	return []keyvalue.Condition{
		{Key: hierarchyrecord.TenantKey(snapshot.tenant.Record.ID), ModRevision: snapshot.tenant.Revision},
		{Key: hierarchyrecord.ProjectKey(snapshot.project.Record.ID), ModRevision: snapshot.project.Revision},
		{Key: hierarchyrecord.EnvironmentKey(environmentID), ModRevision: snapshot.environment.Revision},
		{Key: blueprints.EnvironmentBlueprintHeadKey(environmentID), ModRevision: snapshot.head.Revision},
		{Key: blueprints.EnvironmentBlueprintRootKey(environmentID, candidateRevision), ModRevision: retainedRevision},
	}
}

func (service *Service) reviewOperatorBlueprint(
	ctx context.Context, environmentID, candidateRevision, expectedRevision string,
) (OperatorBlueprintReview, core.BlueprintBundle, error) {
	snapshot, err := service.loadEnvironmentBlueprintSnapshot(ctx, environmentID)
	if err != nil {
		return OperatorBlueprintReview{}, core.BlueprintBundle{}, err
	}
	head := environmentBlueprintRevision(snapshot.head, snapshot.hasHead)
	if candidateRevision == "" {
		candidateRevision = head
	}
	bundle, retainedRevision, err := service.operatorBlueprintBundle(ctx, environmentID, candidateRevision)
	if err != nil {
		return OperatorBlueprintReview{}, bundle, err
	}
	review, err := service.validateOperatorBlueprint(ctx, snapshot, bundle,
		candidateRevision, expectedRevision, retainedRevision)
	return review, bundle, err
}

func (service *Service) operatorBlueprintBundle(
	ctx context.Context, environmentID, candidateRevision string,
) (core.BlueprintBundle, int64, error) {
	if ids.Validate(ids.KindTask, candidateRevision) != nil {
		return core.BlueprintBundle{}, 0, errs.New(
			errs.KindRequestNotFound, "No retained authored Blueprint revision was selected",
		)
	}
	stored, found, err := service.repository.GetEnvironmentBlueprintRevision(ctx, environmentID, candidateRevision)
	if err != nil {
		return core.BlueprintBundle{}, 0, err
	}
	if !found {
		return core.BlueprintBundle{}, 0, errs.New(
			errs.KindRequestNotFound, "The selected authored Blueprint revision is unavailable",
		)
	}
	if stored.Record.EnvironmentID != environmentID || stored.Record.RevisionID != candidateRevision ||
		stored.Revision <= 0 {
		return core.BlueprintBundle{}, 0, errs.New(
			errs.KindStateConflict, "The selected authored Blueprint revision changed",
		)
	}
	bundle := core.BlueprintBundle{
		RootPath: stored.Record.RootPath, ComposeSources: slices.Clone(stored.Record.ComposeSources),
		Interpolation: maps.Clone(stored.Record.Interpolation),
		Files:         make([]core.BlueprintFile, len(stored.Record.Files)),
	}
	for index, file := range stored.Record.Files {
		bundle.Files[index] = core.BlueprintFile{Path: file.Path, Content: slices.Clone(file.Content)}
	}
	return bundle, stored.Revision, nil
}

func (service *Service) validateOperatorBlueprint(
	ctx context.Context, snapshot environmentBlueprintSnapshot, bundle core.BlueprintBundle,
	candidateRevision, expectedRevision string, retainedRevision int64,
) (OperatorBlueprintReview, error) {
	if snapshot.project.Record.Kind != hierarchyrecord.ProjectKindTenant {
		return OperatorBlueprintReview{}, errs.New(
			errs.KindRequestForbidden, "Operator Blueprint tools require a tenant application Environment",
		)
	}
	head := environmentBlueprintRevision(snapshot.head, snapshot.hasHead)
	if expectedRevision != "" && expectedRevision != head {
		return OperatorBlueprintReview{}, errs.New(
			errs.KindStateConflict,
			"Environment Blueprint changed after preview",
		)
	}
	environmentID := snapshot.environment.Record.ID
	validation, err := service.ValidateBlueprint(ctx, environmentID, bundle, head)
	if err != nil {
		return OperatorBlueprintReview{}, err
	}
	review := OperatorBlueprintReview{
		EnvironmentID:     environmentID,
		Target:            snapshot.tenant.Record.Slug + "/" + snapshot.project.Record.Slug + "/" + snapshot.environment.Record.Name,
		CandidateRevision: candidateRevision, ExpectedRevision: head, Changes: validation.Changes,
	}
	// The sealed revision's creation revision binds content identity without
	// hashing authored values into a fingerprint returned to the model.
	pinned, err := json.Marshal(struct {
		Review OperatorBlueprintReview
		Guards []keyvalue.Condition
	}{Review: review, Guards: operatorBlueprintGuards(snapshot, candidateRevision, retainedRevision)})
	if err != nil {
		return OperatorBlueprintReview{}, errs.Wrap(errs.KindInternal, err)
	}
	digest := sha256.Sum256(pinned)
	review.Fingerprint = hex.EncodeToString(digest[:])
	return review, nil
}

func clearOperatorBlueprintBundle(bundle core.BlueprintBundle) {
	for _, file := range bundle.Files {
		clear(file.Content)
	}
	clear(bundle.Interpolation)
}
