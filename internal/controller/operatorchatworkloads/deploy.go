package operatorchatworkloads

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/operatorchatmodel"
	"github.com/AlanD20/groundplane/internal/controller/operatorchat"
	"github.com/AlanD20/groundplane/internal/controller/releaseoperation"
	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	"github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func DeployTool(releases *releaseoperation.Service) operatorchat.Tool {
	return operatorchat.Tool{
		Tool: operatorchatmodel.Tool{
			Name:        "deploy_service",
			Description: "Propose a native Deploy for a tenant application Service using its configured image repository and an optional tag. An operator must review and approve the exact deployment.",
			Schema: json.RawMessage(
				`{"type":"object","properties":{"service_id":{"type":"string","maxLength":30},"tag":{"type":"string","maxLength":128}},"required":["service_id"],"additionalProperties":false}`,
			),
		},
		Writes: true,
		Plan: func(ctx context.Context, actor operatorchat.Authority, raw json.RawMessage) (operatorchat.Action, error) {
			if actor.OperatorID == "" || !actor.CanWrite {
				return operatorchat.Action{}, errs.New(
					errs.KindRequestForbidden,
					"Operator Deploy requires write access",
				)
			}
			var input struct {
				ServiceID string `json:"service_id"`
				Tag       string `json:"tag,omitempty"`
			}
			if err := decodeInput(raw, &input); err != nil {
				return operatorchat.Action{}, err
			}
			review, err := releases.ReviewOperatorDeploy(ctx, input.ServiceID, input.Tag)
			if err != nil {
				return operatorchat.Action{}, err
			}
			encoded, err := json.Marshal(review)
			if err != nil {
				return operatorchat.Action{}, errs.Wrap(errs.KindInternal, err)
			}
			before := review.Workload.ServingReleaseID
			if before == "" {
				before = "none"
			}
			title := fmt.Sprintf(
				"Deploy using %s with %d replica(s) and %s on failure. Local image %s. Prior serving Release %s. Host %s.",
				review.Workload.Strategy,
				review.Workload.Replicas,
				review.Workload.OnFailure,
				review.Workload.LocalImageID,
				before,
				review.Workload.HostID,
			)
			fingerprint := sha256.Sum256(encoded)
			return operatorchat.Action{
				Target: review.Target + " (" + review.ServiceID + ") · " + review.Workload.Image, Title: title,
				Revision: hex.EncodeToString(fingerprint[:]), Input: encoded,
			}, nil
		},
		Execute: func(ctx context.Context, actor operatorchat.Authority, action operatorchat.Action, key string) (operatorchat.Outcome, error) {
			if actor.OperatorID == "" || !actor.CanWrite {
				return operatorchat.Outcome{}, errs.New(
					errs.KindRequestForbidden,
					"Operator Deploy requires write access",
				)
			}
			var review releaseoperation.OperatorDeployReview
			if err := json.Unmarshal(action.Input, &review); err != nil {
				return operatorchat.Outcome{}, errs.Wrap(errs.KindInternal, err)
			}
			response, err := releases.DeployOperatorReviewed(ctx, review, key)
			if err != nil {
				return operatorchat.Outcome{}, err
			}
			return releaseTaskOutcome(response, "Deploy")
		},
	}
}

func releaseTaskOutcome(response idempotency.IdempotencyResponse, operation string) (operatorchat.Outcome, error) {
	var accepted api.TaskAccepted
	if response.Status != http.StatusAccepted || json.Unmarshal(response.Body, &accepted) != nil ||
		ids.Validate(ids.KindTask, accepted.TaskID) != nil {
		return operatorchat.Outcome{}, errs.New(errs.KindInternal, operation+" Task receipt is invalid")
	}
	return operatorchat.Outcome{Text: operation + " Task accepted", TaskID: accepted.TaskID}, nil
}
