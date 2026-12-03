// Package operatorchatblueprint binds Operator Chat approvals to retained
// authored Blueprints and the native Environment revision fence.
package operatorchatblueprint

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/operatorchatmodel"
	"github.com/AlanD20/groundplane/internal/controller/blueprint"
	"github.com/AlanD20/groundplane/internal/controller/operatorchat"
	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	"github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type blueprintOperations interface {
	ReviewOperatorBlueprint(context.Context, string, string, string) (blueprint.OperatorBlueprintReview, error)
	ApplyOperatorBlueprint(
		context.Context, blueprint.OperatorBlueprintReview, string,
	) (idempotency.IdempotencyResponse, error)
}

type previewInput struct {
	EnvironmentID     string `json:"environment_id"`
	CandidateRevision string `json:"candidate_revision,omitempty"`
}

type applyInput struct {
	EnvironmentID     string `json:"environment_id"`
	CandidateRevision string `json:"candidate_revision"`
	ExpectedRevision  string `json:"expected_revision"`
	Fingerprint       string `json:"preview_fingerprint"`
}

const previewSchema = `{"type":"object","properties":{"environment_id":{"type":"string","maxLength":30},` +
	`"candidate_revision":{"type":"string","maxLength":31}},"required":["environment_id"],"additionalProperties":false}`

const applySchema = `{"type":"object","properties":{"environment_id":{"type":"string","maxLength":30},` +
	`"candidate_revision":{"type":"string","maxLength":31},"expected_revision":{"type":"string","maxLength":31},` +
	`"preview_fingerprint":{"type":"string","minLength":64,"maxLength":64}},"required":` +
	`["environment_id","candidate_revision","expected_revision","preview_fingerprint"],"additionalProperties":false}`

func Tools(service blueprintOperations) []operatorchat.Tool {
	return []operatorchat.Tool{previewTool(service), applyTool(service)}
}

func previewTool(service blueprintOperations) operatorchat.Tool {
	return operatorchat.Tool{
		Tool: operatorchatmodel.Tool{
			Name: "preview_blueprint",
			Description: "Validate a retained authored Blueprint against the current Environment without changing it. " +
				"Use a retained Blueprint Apply Task ID as candidate_revision, or omit it to use the current authored revision. " +
				"Returns change counts and an exact approval input. Blueprint contents are private.",
			Schema: json.RawMessage(previewSchema),
		},
		Plan: func(_ context.Context, actor operatorchat.Authority, raw json.RawMessage) (operatorchat.Action, error) {
			if actor.OperatorID == "" {
				return operatorchat.Action{}, errs.New(
					errs.KindRequestForbidden,
					"Blueprint preview requires an operator",
				)
			}
			var input previewInput
			if err := decodeInput(raw, &input); err != nil {
				return operatorchat.Action{}, err
			}
			if ids.Validate(ids.KindEnvironment, input.EnvironmentID) != nil ||
				input.CandidateRevision != "" && ids.Validate(ids.KindTask, input.CandidateRevision) != nil {
				return operatorchat.Action{}, invalidInput()
			}
			encoded, err := json.Marshal(input)
			return operatorchat.Action{Target: "Environment " + input.EnvironmentID, Input: encoded}, err
		},
		Execute: func(ctx context.Context, actor operatorchat.Authority, plan operatorchat.Action, _ string) (operatorchat.Outcome, error) {
			if actor.OperatorID == "" {
				return operatorchat.Outcome{}, errs.New(
					errs.KindRequestForbidden,
					"Blueprint preview requires an operator",
				)
			}
			var input previewInput
			if err := json.Unmarshal(plan.Input, &input); err != nil {
				return operatorchat.Outcome{}, errs.Wrap(errs.KindInternal, err)
			}
			review, err := service.ReviewOperatorBlueprint(ctx, input.EnvironmentID, input.CandidateRevision, "")
			if err != nil {
				return operatorchat.Outcome{}, err
			}
			summary := summarize(review)
			encoded, err := json.Marshal(summary)
			return operatorchat.Outcome{Text: string(encoded)}, err
		},
	}
}

func applyTool(service blueprintOperations) operatorchat.Tool {
	return operatorchat.Tool{
		Tool: operatorchatmodel.Tool{
			Name: "apply_blueprint",
			Description: "Propose a native Blueprint Apply using the exact approval input returned by preview_blueprint. " +
				"Apply can change the entire Environment and requires explicit operator approval.",
			Schema: json.RawMessage(applySchema),
		},
		Writes: true,
		Plan: func(ctx context.Context, actor operatorchat.Authority, raw json.RawMessage) (operatorchat.Action, error) {
			if err := requireWrite(actor); err != nil {
				return operatorchat.Action{}, err
			}
			var input applyInput
			if err := decodeInput(raw, &input); err != nil {
				return operatorchat.Action{}, err
			}
			if !input.valid() {
				return operatorchat.Action{}, invalidInput()
			}
			review, err := service.ReviewOperatorBlueprint(
				ctx,
				input.EnvironmentID,
				input.CandidateRevision,
				input.ExpectedRevision,
			)
			if err != nil {
				return operatorchat.Action{}, err
			}
			if input != approvedInput(review) {
				return operatorchat.Action{}, errs.New(
					errs.KindStateConflict,
					"Blueprint review changed; preview again",
				)
			}
			encoded, err := json.Marshal(input)
			summary := summarize(review)
			return operatorchat.Action{
				Target: review.Target + " (" + input.EnvironmentID + ")",
				Title: fmt.Sprintf("Apply retained Blueprint %s to Environment revision %s. "+
					"Preview: %d create, %d update, %d remove, %d retain. "+
					"Services use their declared release strategies. Inspect the Task for execution and recovery.",
					input.CandidateRevision, input.ExpectedRevision,
					summary.Total.Create, summary.Total.Update, summary.Total.Remove, summary.Total.Retain),
				Revision: input.Fingerprint,
				Input:    encoded,
			}, err
		},
		Execute: func(ctx context.Context, actor operatorchat.Authority, plan operatorchat.Action, key string) (operatorchat.Outcome, error) {
			if err := requireWrite(actor); err != nil {
				return operatorchat.Outcome{}, err
			}
			var input applyInput
			if err := json.Unmarshal(plan.Input, &input); err != nil {
				return operatorchat.Outcome{}, errs.Wrap(errs.KindInternal, err)
			}
			if !input.valid() || plan.Revision != input.Fingerprint || key == "" {
				return operatorchat.Outcome{}, invalidInput()
			}
			response, err := service.ApplyOperatorBlueprint(ctx, blueprint.OperatorBlueprintReview{
				EnvironmentID: input.EnvironmentID, CandidateRevision: input.CandidateRevision,
				ExpectedRevision: input.ExpectedRevision, Fingerprint: input.Fingerprint,
			}, key)
			if err != nil {
				return operatorchat.Outcome{}, err
			}
			var accepted api.TaskAccepted
			if response.Status != http.StatusAccepted || json.Unmarshal(response.Body, &accepted) != nil ||
				ids.Validate(ids.KindTask, accepted.TaskID) != nil {
				return operatorchat.Outcome{}, errs.New(errs.KindInternal, "Blueprint Apply Task receipt is invalid")
			}
			return operatorchat.Outcome{Text: "Blueprint Apply Task accepted", TaskID: accepted.TaskID}, nil
		},
	}
}

func (input applyInput) valid() bool {
	digest, err := hex.DecodeString(input.Fingerprint)
	return ids.Validate(ids.KindEnvironment, input.EnvironmentID) == nil &&
		ids.Validate(ids.KindTask, input.CandidateRevision) == nil &&
		(input.ExpectedRevision == api.EnvironmentBlueprintInitialRevision ||
			ids.Validate(ids.KindTask, input.ExpectedRevision) == nil) &&
		err == nil && len(digest) == 32 && input.Fingerprint == strings.ToLower(input.Fingerprint)
}

func approvedInput(review blueprint.OperatorBlueprintReview) applyInput {
	return applyInput{
		EnvironmentID: review.EnvironmentID, CandidateRevision: review.CandidateRevision,
		ExpectedRevision: review.ExpectedRevision, Fingerprint: review.Fingerprint,
	}
}

func requireWrite(actor operatorchat.Authority) error {
	if actor.OperatorID == "" || !actor.CanWrite {
		return errs.New(errs.KindRequestForbidden, "Blueprint Apply requires an operator with write access")
	}
	return nil
}

func decodeInput(raw []byte, target any) error {
	if !bytes.HasPrefix(bytes.TrimSpace(raw), []byte("{")) {
		return invalidInput()
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil || decoder.Decode(&struct{}{}) != io.EOF {
		return invalidInput()
	}
	return nil
}

func invalidInput() error { return errs.New(errs.KindMalformedRequest, "Invalid Blueprint tool input") }
