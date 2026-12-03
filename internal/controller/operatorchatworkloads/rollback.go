package operatorchatworkloads

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"

	"github.com/AlanD20/groundplane/internal/common/operatorchatmodel"
	"github.com/AlanD20/groundplane/internal/controller/operatorchat"
	"github.com/AlanD20/groundplane/internal/controller/releaseoperation"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func RollbackTool(releases *releaseoperation.Service) operatorchat.Tool {
	return operatorchat.Tool{
		Tool: operatorchatmodel.Tool{
			Name:        "rollback_service",
			Description: "Propose a native Rollback of a tenant application Service to one exact previous Release. Use the immutable release_id from Release history. Rollback uses that Release's retained image with the current Service configuration.",
			Schema: json.RawMessage(
				`{"type":"object","properties":{"service_id":{"type":"string","maxLength":30},"release_id":{"type":"string","maxLength":30}},"required":["service_id","release_id"],"additionalProperties":false}`,
			),
		},
		Writes: true,
		Plan: func(ctx context.Context, actor operatorchat.Authority, raw json.RawMessage) (operatorchat.Action, error) {
			if actor.OperatorID == "" || !actor.CanWrite {
				return operatorchat.Action{}, errs.New(
					errs.KindRequestForbidden,
					"Operator Rollback requires write access",
				)
			}
			var input struct {
				ServiceID string `json:"service_id"`
				ReleaseID string `json:"release_id"`
			}
			if err := decodeInput(raw, &input); err != nil {
				return operatorchat.Action{}, err
			}
			review, err := releases.ReviewOperatorRollback(ctx, input.ServiceID, input.ReleaseID)
			if err != nil {
				return operatorchat.Action{}, err
			}
			encoded, err := json.Marshal(review)
			if err != nil {
				return operatorchat.Action{}, errs.Wrap(errs.KindInternal, err)
			}
			title := fmt.Sprintf(
				"Roll back serving Release %s to the retained image from Release %s. Use %s with %d replica(s) and %s on failure. Local image %s. Host %s.",
				review.Workload.ServingReleaseID,
				review.Historical.ReleaseID,
				review.Workload.Strategy,
				review.Workload.Replicas,
				review.Workload.OnFailure,
				review.Workload.LocalImageID,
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
					"Operator Rollback requires write access",
				)
			}
			var review releaseoperation.OperatorRollbackReview
			if err := json.Unmarshal(action.Input, &review); err != nil {
				return operatorchat.Outcome{}, errs.Wrap(errs.KindInternal, err)
			}
			response, err := releases.RollbackOperatorReviewed(ctx, review, key)
			if err != nil {
				return operatorchat.Outcome{}, err
			}
			return releaseTaskOutcome(response, "Rollback")
		},
	}
}
