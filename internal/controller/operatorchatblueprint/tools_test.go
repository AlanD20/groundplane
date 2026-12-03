package operatorchatblueprint

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/controller/blueprint"
	"github.com/AlanD20/groundplane/internal/controller/operatorchat"
	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	"github.com/AlanD20/groundplane/pkg/api"
)

func TestBlueprintPreviewOmitsInputsAndApplyPinsItToApproval(t *testing.T) {
	candidate := ids.New(ids.KindTask)
	base := ids.New(ids.KindTask)
	environment := ids.New(ids.KindEnvironment)
	service := &toolBlueprintFixture{
		review: blueprint.OperatorBlueprintReview{
			EnvironmentID: environment, Target: "tenant/project/staging",
			CandidateRevision: candidate, ExpectedRevision: base, Fingerprint: strings.Repeat("a", 64),
			Changes: []api.EnvironmentBlueprintChange{
				{
					Resource:         "entry",
					Key:              "PRIVATE_ENTRY_KEY",
					Action:           api.BlueprintChangeCreate,
					EmptySecretValue: true,
				},
				{Resource: "service", Key: "web", Action: api.BlueprintChangeUpdate, ReleaseStrategy: "rolling"},
			},
		},
		taskID: ids.New(ids.KindTask),
	}
	tools := Tools(service)
	readOnly := operatorchat.Authority{OperatorID: "operator"}
	readWrite := operatorchat.Authority{OperatorID: "operator", CanWrite: true}
	input, _ := json.Marshal(previewInput{EnvironmentID: environment, CandidateRevision: candidate})
	plan, err := tools[0].Plan(t.Context(), readOnly, input)
	if err != nil {
		t.Fatal(err)
	}
	preview, err := tools[0].Execute(t.Context(), readOnly, plan, "")
	if err != nil || strings.Contains(preview.Text, "PRIVATE_ENTRY_KEY") ||
		!strings.Contains(preview.Text, "rolling") ||
		service.applies != 0 {
		t.Fatalf("preview leaked input, lost strategy, or attempted mutation: %+v, %v", preview, err)
	}
	var decoded safePreview
	if err := json.Unmarshal([]byte(preview.Text), &decoded); err != nil {
		t.Fatal(err)
	}
	apply, _ := json.Marshal(decoded.ApprovalInput)
	if _, err := tools[1].Plan(t.Context(), readOnly, apply); err == nil {
		t.Fatal("read-only authority prepared Apply")
	}
	approved, err := tools[1].Plan(t.Context(), readWrite, apply)
	if err != nil || approved.Revision != service.review.Fingerprint || service.applies != 0 {
		t.Fatalf("approval preparation was not a stable preview: %+v, %v", approved, err)
	}
	service.review.Fingerprint = strings.Repeat("b", 64)
	if _, err := tools[1].Plan(t.Context(), readWrite, apply); err == nil || service.applies != 0 {
		t.Fatal("approval silently followed a changed preview")
	}
	service.review.Fingerprint = approved.Revision
	approvalID := ids.NewULID()
	outcome, err := tools[1].Execute(t.Context(), readWrite, approved, approvalID)
	if err != nil || outcome.TaskID != service.taskID || service.applies != 1 || service.key != approvalID {
		t.Fatalf("Apply failed to return the native Task using the approval key: %+v, %v", outcome, err)
	}
	if service.applied != decoded.ApprovalInput {
		t.Fatalf("Apply changed the exact approved input: %+v", service.applied)
	}
}

type toolBlueprintFixture struct {
	review  blueprint.OperatorBlueprintReview
	applied applyInput
	applies int
	key     string
	taskID  string
}

func (fixture *toolBlueprintFixture) ReviewOperatorBlueprint(
	context.Context, string, string, string,
) (blueprint.OperatorBlueprintReview, error) {
	return fixture.review, nil
}

func (fixture *toolBlueprintFixture) ApplyOperatorBlueprint(
	_ context.Context, review blueprint.OperatorBlueprintReview, key string,
) (idempotency.IdempotencyResponse, error) {
	fixture.applies++
	fixture.applied, fixture.key = approvedInput(review), key
	body, err := json.Marshal(api.TaskAccepted{TaskID: fixture.taskID})
	return idempotency.IdempotencyResponse{Status: http.StatusAccepted, Body: body}, err
}
