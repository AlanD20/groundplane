package blueprint

import (
	"context"
	"errors"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/controller/desiredrevision"
	intent "github.com/AlanD20/groundplane/internal/controller/idempotency"
	"github.com/AlanD20/groundplane/internal/controller/secretvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/attachments"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	desiredstore "github.com/AlanD20/groundplane/internal/infra/etcd/desiredrevision"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func TestOperatorBlueprintApplyRejectsStalePreviewBeforeTaskAdmission(t *testing.T) {
	store := newBlueprintTestStore()
	hierarchyStore, err := etcd.NewEnvironmentBlueprintRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	desired, err := desiredstore.NewRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	protector, err := secretvalue.NewProtector(blueprintTestCrypt{}, blueprintTestCrypt{})
	if err != nil {
		t.Fatal(err)
	}
	coordinator, err := intent.NewCoordinator(protector)
	if err != nil {
		t.Fatal(err)
	}
	replays, err := etcd.NewIdempotencyRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	idempotency, err := desiredrevision.NewIdempotency(coordinator, replays)
	if err != nil {
		t.Fatal(err)
	}
	tenantID, projectID := ids.New(ids.KindTenant), ids.New(ids.KindProject)
	environmentID, candidateID := ids.New(ids.KindEnvironment), ids.New(ids.KindTask)
	source := []byte("kind: environment\nschema: 1\nmetadata:\n  tenant: tenant\n  project: project\n" +
		"  environment: staging\nx-gp-network-pool: 10.40.0.0/16\nservices:\n  web:\n    image: nginx:1\n" +
		"networks:\n  default:\n    driver: bridge\n    ipam:\n      config:\n        - subnet: 10.40.1.0/24\n")
	fixture := &operatorBlueprintFixture{
		blueprintPreflightRepository: &blueprintPreflightRepository{
			durableRepository: &durableRepository{EnvironmentBlueprintRepository: hierarchyStore, desired: desired},
			tenant:            hierarchy.TenantRecord{ID: tenantID, Slug: "tenant"},
			project: hierarchy.ProjectRecord{ID: projectID, TenantID: tenantID, Slug: "project",
				Kind: hierarchy.ProjectKindTenant},
			environment: hierarchy.EnvironmentRecord{ID: environmentID, ProjectID: projectID, Name: "staging",
				NetworkPool: "10.40.0.0/16", VolumeDir: "/var/lib/groundplane/vol/" + environmentID},
		},
		revision: blueprints.EnvironmentBlueprintRevision{
			EnvironmentID: environmentID, RevisionID: candidateID, RootPath: "groundplane.yaml",
			ComposeSources: []string{"groundplane.yaml"},
			Files:          []blueprints.EnvironmentBlueprintFile{{Path: "groundplane.yaml", Content: source}},
		},
	}
	service := &Service{repository: fixture, idempotency: idempotency}
	review, err := service.ReviewOperatorBlueprint(t.Context(), environmentID, candidateID, "")
	if err != nil || review.CandidateRevision != candidateID ||
		review.ExpectedRevision != api.EnvironmentBlueprintInitialRevision ||
		review.Fingerprint == "" ||
		len(review.Changes) == 0 {
		t.Fatalf("native preview is invalid: %+v, %v", review, err)
	}
	fresh, err := service.ReviewOperatorBlueprint(t.Context(), environmentID, candidateID, review.ExpectedRevision)
	if err != nil || fresh.Fingerprint != review.Fingerprint || source[0] != 'k' {
		t.Fatalf("retained candidate was modified or produced an unstable preview: %+v, %v", fresh, err)
	}
	// Change the sealed audit revision after operator review while keeping the
	// returned authoring summary the same. The native admission must reject.
	fixture.retainedChanged = true
	_, err = service.ApplyOperatorBlueprint(t.Context(), review, ids.NewULID())
	if !errors.Is(err, errs.New(errs.KindStateConflict, "stale review")) || store.writes != 0 {
		t.Fatalf("changed preview reached native Task admission: %v, writes=%d", err, store.writes)
	}
}

type operatorBlueprintFixture struct {
	*blueprintPreflightRepository
	revision        blueprints.EnvironmentBlueprintRevision
	retainedChanged bool
}

func (fixture *operatorBlueprintFixture) GetEnvironmentBlueprintRevision(
	_ context.Context, environmentID, revisionID string,
) (keyvalue.Versioned[blueprints.EnvironmentBlueprintRevision], bool, error) {
	if fixture.revision.EnvironmentID != environmentID || fixture.revision.RevisionID != revisionID {
		return keyvalue.Versioned[blueprints.EnvironmentBlueprintRevision]{}, false, nil
	}
	revision := int64(7)
	if fixture.retainedChanged {
		revision++
	}
	return keyvalue.Versioned[blueprints.EnvironmentBlueprintRevision]{
		Record:   fixture.revision,
		Revision: revision,
	}, true, nil
}

func (*operatorBlueprintFixture) ListAttaches(
	context.Context, string, keyvalue.PageRequest,
) (keyvalue.Page[attachments.Record], error) {
	return keyvalue.Page[attachments.Record]{Revision: 7}, nil
}
