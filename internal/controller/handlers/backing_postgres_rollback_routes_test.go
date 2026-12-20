package handlers

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	apiTypes "github.com/AlanD20/groundplane/pkg/api"
)

func TestBackingPostgresRollbackRequiresExactReviewedChoice(t *testing.T) {
	for _, scenario := range []struct {
		name       string
		discard    bool
		reviewBody string
	}{
		{"no replacement write grant", false, `{}`},
		{"approved replacement write loss", true, `{"discard_candidate_writes":true}`},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			fixture := &postgresRollbackHTTPFixture{
				scope: BackingPostgresRollbackScope{
					ProjectID:     ids.New(ids.KindProject),
					RestoreTaskID: ids.New(ids.KindTask),
				},
				review: backingservices.PostgresRollbackReview{
					ApplyAvailable: true,
					Approval: workexecution.Input{
						ID:     ids.New(ids.KindPlan),
						SHA256: strings.Repeat("a", 64),
					},
					CandidateMayHaveWritten: scenario.discard, DiscardCandidateWrites: scenario.discard,
					OriginalVolumeID: ids.New(ids.KindVolume), CandidateVolumeID: ids.New(ids.KindVolume),
					OriginalBlueprintID: ids.New(ids.KindTask),
				},
				response: idempotency.IdempotencyResponse{Status: http.StatusAccepted, ContentKind: "application/json",
					Body: []byte(`{"task_id":"` + ids.New(ids.KindTask) + `"}`)},
			}
			server := New(nil, nil, Options{BackingPostgresRollback: fixture})
			path := fixture.path()
			response := callInstanceRestoreRoute(server, path+"/review", "", scenario.reviewBody)
			var review apiTypes.BackingPostgresRollbackReview
			if response.Code != http.StatusOK || json.Unmarshal(response.Body.Bytes(), &review) != nil ||
				!review.ApplyAvailable ||
				review.DiscardCandidateWrites != scenario.discard ||
				review.CandidateMayHaveWritten != scenario.discard ||
				review.ReviewID != fixture.review.Approval.ID ||
				review.ApprovalSHA256 != fixture.review.Approval.SHA256 ||
				review.BackingProjectID != fixture.scope.ProjectID ||
				review.RestoreTaskID != fixture.scope.RestoreTaskID ||
				fixture.seenReview != (backingservices.PostgresRollbackReviewRequest{BackingProjectID: fixture.scope.ProjectID,
					RestoreTaskID: fixture.scope.RestoreTaskID, DiscardCandidateWrites: scenario.discard}) {
				t.Fatalf(
					"read-only rollback review changed the scope or prospective choice: %d %s %#v",
					response.Code,
					response.Body,
					fixture.seenReview,
				)
			}
			after := ids.New(ids.KindTask)
			base := `{"review_id":"` + review.ReviewID + `","approval_sha256":"` + review.ApprovalSHA256 + `","after":["` + after + `"]`
			body := base + `,"discard_candidate_writes":` + strconv.FormatBool(scenario.discard) + "}"
			const key = "instance-rollback-001"
			for _, invalid := range []struct {
				path, key, body string
				status          int
			}{
				{path, key, base + "}", http.StatusUnprocessableEntity},
				{path, key, base + `,"discard_candidate_writes":null}`, http.StatusBadRequest},
				{path, key, base + `,"discard_candidate_writes":false,"discard_candidate_writes":true}`, http.StatusBadRequest},
				{path, key, base + `,"discard_candidate_writes":false,"Discard_Candidate_Writes":true}`, http.StatusBadRequest},
				{path, "", body, http.StatusUnprocessableEntity},
				{path + "?discard_candidate_writes=true", key, body, http.StatusBadRequest},
			} {
				response := callInstanceRestoreRoute(server, invalid.path, invalid.key, invalid.body)
				if response.Code != invalid.status || fixture.applyCalls != 0 {
					t.Fatalf(
						"rollback bypassed explicit body consent or replay protection: %d %s",
						response.Code,
						response.Body,
					)
				}
			}
			response = callInstanceRestoreRoute(server, path, key, body)
			applied := fixture.seenApply
			if response.Code != http.StatusAccepted || !bytes.Equal(response.Body.Bytes(), fixture.response.Body) ||
				fixture.applyCalls != 1 ||
				fixture.key != key ||
				applied.BackingProjectID != fixture.scope.ProjectID ||
				applied.RestoreTaskID != fixture.scope.RestoreTaskID ||
				applied.Approval != fixture.review.Approval ||
				applied.DiscardCandidateWrites != scenario.discard ||
				len(applied.After) != 1 ||
				applied.After[0] != after {
				t.Fatalf(
					"protected rollback lost its scope, prerequisites, consent or accepted Task: %d %s %#v",
					response.Code,
					response.Body,
					applied,
				)
			}
		})
	}
}

func TestManagedPostgresRollbackReviewProjectsApplyUnavailable(t *testing.T) {
	fixture := &postgresRollbackHTTPFixture{
		scope: BackingPostgresRollbackScope{ProjectID: ids.New(ids.KindProject), RestoreTaskID: ids.New(ids.KindTask)},
		review: backingservices.PostgresRollbackReview{
			Approval: workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("a", 64)}},
	}
	server := New(nil, nil, Options{BackingPostgresRollback: fixture})
	response := callInstanceRestoreRoute(server, fixture.path()+"/review", "", "{}")
	var review apiTypes.BackingPostgresRollbackReview
	if response.Code != http.StatusOK || json.Unmarshal(response.Body.Bytes(), &review) != nil ||
		review.ReviewID != fixture.review.Approval.ID || review.ApplyAvailable || fixture.applyCalls != 0 {
		t.Fatalf("Managed rollback review granted an Apply action: %d %s", response.Code, response.Body)
	}
}

func TestBackingPostgresRollbackUnconfiguredReturnsUnavailable(t *testing.T) {
	fixture := &postgresRollbackHTTPFixture{
		scope: BackingPostgresRollbackScope{ProjectID: ids.New(ids.KindProject), RestoreTaskID: ids.New(ids.KindTask)},
	}
	server := New(nil, nil, Options{})
	response := callInstanceRestoreRoute(server, fixture.path()+"/review", "", `{}`)
	if response.Code != http.StatusServiceUnavailable {
		t.Fatalf("unconfigured rollback review = %d %s", response.Code, response.Body)
	}
	body := `{"review_id":"` + ids.New(ids.KindPlan) + `","approval_sha256":"` + strings.Repeat("a", 64) +
		`","discard_candidate_writes":true}`
	response = callInstanceRestoreRoute(server, fixture.path(), "instance-rollback-001", body)
	if response.Code != http.StatusServiceUnavailable {
		t.Fatalf("unconfigured rollback Apply = %d %s", response.Code, response.Body)
	}
}

type postgresRollbackHTTPFixture struct {
	scope      BackingPostgresRollbackScope
	review     backingservices.PostgresRollbackReview
	response   idempotency.IdempotencyResponse
	seenReview backingservices.PostgresRollbackReviewRequest
	seenApply  backingservices.PostgresRollbackApplyRequest
	key        string
	applyCalls int
}

func (fixture *postgresRollbackHTTPFixture) path() string {
	return "/api/v1/backing-services/" + fixture.scope.ProjectID + "/restores/" + fixture.scope.RestoreTaskID + "/rollback"
}

func (fixture *postgresRollbackHTTPFixture) Review(
	_ context.Context,
	request backingservices.PostgresRollbackReviewRequest,
) (
	backingservices.PostgresRollbackReview, error,
) {
	fixture.seenReview = request
	return fixture.review, nil
}

func (fixture *postgresRollbackHTTPFixture) Apply(
	_ context.Context,
	key string,
	request backingservices.PostgresRollbackApplyRequest,
) (
	idempotency.IdempotencyResponse, error,
) {
	fixture.applyCalls++
	fixture.seenApply, fixture.key = request, key
	return fixture.response, nil
}
