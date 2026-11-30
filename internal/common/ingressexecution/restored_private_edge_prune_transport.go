package ingressexecution

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/jcs"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

const maximumPrunePlanBytes = 4 * MaximumPrivateEdgeBytes

// RestoredPrivateEdgePrunePlan binds one exact transport capture to its Host and Task.
type RestoredPrivateEdgePrunePlan struct {
	HostID  string                   `json:"host_id"`
	TaskID  string                   `json:"task_id"`
	Capture RestoredPrivateEdgePrune `json:"capture"`
}

func (plan RestoredPrivateEdgePrunePlan) Validate() error {
	if ids.Validate(ids.KindHost, plan.HostID) != nil || ids.Validate(ids.KindTask, plan.TaskID) != nil ||
		len(
			plan.Capture.Selected,
		) > MaximumPrivateEdgePublications || len(plan.Capture.Drain) > MaximumPrivateEdgePublications {
		return invalidTransport()
	}
	_, err := PruneRestoredPrivateEdge(plan.Capture)
	return err
}

func (plan RestoredPrivateEdgePrunePlan) CanonicalBytes() ([]byte, error) {
	if err := plan.Validate(); err != nil {
		return nil, err
	}
	record, err := json.Marshal(plan)
	if err != nil || len(record) > maximumPrunePlanBytes {
		clear(record)
		return nil, invalidTransport()
	}
	defer clear(record)
	sealed, err := jcs.Canonicalize(record)
	if err != nil || len(sealed) > maximumPrunePlanBytes {
		clear(sealed)
		return nil, invalidTransport()
	}
	return sealed, nil
}

func (plan RestoredPrivateEdgePrunePlan) SHA256() (string, error) {
	bytes, err := plan.CanonicalBytes()
	if err != nil {
		return "", err
	}
	defer clear(bytes)
	return prunePlanDigest(bytes), nil
}

func prunePlanDigest(bytes []byte) string {
	sum := sha256.Sum256(bytes)
	return hex.EncodeToString(sum[:])
}

func EncodeRestoredPrivateEdgePruneAssignment(attempt workexecution.Attempt,
	plan RestoredPrivateEdgePrunePlan,
) (*agentpb.PublicIngressAssignment, error) {
	bytes, err := plan.CanonicalBytes()
	if err != nil {
		return nil, err
	}
	if !matchesRestoredPruneAssignment(attempt, plan, prunePlanDigest(bytes)) {
		clear(bytes)
		return nil, restoredPruneConflict()
	}
	identity, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		clear(bytes)
		return nil, err
	}
	return &agentpb.PublicIngressAssignment{Attempt: identity,
		RestoredPrivateEdgePrune: &agentpb.RestoredPrivateEdgePruneAssignment{CanonicalPlan: bytes}}, nil
}

func DecodeRestoredPrivateEdgePruneAssignment(message *agentpb.PublicIngressAssignment,
	identity workexecution.Identity,
) (workexecution.Attempt, RestoredPrivateEdgePrunePlan, error) {
	var empty workexecution.Attempt
	var noPlan RestoredPrivateEdgePrunePlan
	bytes := message.GetRestoredPrivateEdgePrune().GetCanonicalPlan()
	if len(bytes) == 0 || len(bytes) > maximumPrunePlanBytes || !validMessage(message, maximumPrunePlanBytes+4096) ||
		message.HostId != "" || message.TaskId != "" || message.Revision != 0 || message.Digest != "" ||
		len(
			message.Addresses,
		) != 0 || len(message.Configuration) != 0 || message.Predecessor != nil || message.PrivateEdge != nil ||
		message.Remote != nil {
		return empty, noPlan, invalidTransport()
	}
	attempt, err := workexecution.DecodeAgentAttempt(message.Attempt, identity)
	if err != nil {
		return empty, noPlan, err
	}
	plan, err := DecodeRestoredPrivateEdgePrunePlan(bytes)
	if err != nil {
		return empty, noPlan, err
	}
	if !matchesRestoredPruneAssignment(attempt, plan, prunePlanDigest(bytes)) {
		return empty, noPlan, restoredPruneConflict()
	}
	return attempt, plan, nil
}

func DecodeRestoredPrivateEdgePrunePlan(bytes []byte) (RestoredPrivateEdgePrunePlan, error) {
	if len(bytes) == 0 || len(bytes) > maximumPrunePlanBytes {
		return RestoredPrivateEdgePrunePlan{}, invalidTransport()
	}
	plan, err := jcs.Decode[RestoredPrivateEdgePrunePlan](bytes)
	if err != nil {
		return RestoredPrivateEdgePrunePlan{}, err
	}
	return plan, plan.Validate()
}

func ValidateRestoredPrivateEdgePruneAssignment(
	attempt workexecution.Attempt,
	plan RestoredPrivateEdgePrunePlan,
) error {
	digest, err := plan.SHA256()
	if err != nil {
		return err
	}
	if !matchesRestoredPruneAssignment(attempt, plan, digest) {
		return restoredPruneConflict()
	}
	return nil
}

func matchesRestoredPruneAssignment(
	attempt workexecution.Attempt,
	plan RestoredPrivateEdgePrunePlan,
	digest string,
) bool {
	// Forward and Recovery use the same sealed plan. The authenticated Start's
	// direction determines whether the Agent may prune or only observe.
	return attempt.Validate() == nil && attempt.Executor.Executor == workexecution.Agent &&
		attempt.FinishedAt == nil &&
		attempt.Executor.HostID == plan.HostID && attempt.TaskID == plan.TaskID && attempt.Input.SHA256 == digest
}

// ValidateForRestoredPrivateEdgePrune admits no Caddy activation or restoration
// receipt. Success proves the same active incumbent and the exact next manifest.
func (report Report) ValidateForRestoredPrivateEdgePrune(plan RestoredPrivateEdgePrunePlan) error {
	if err := report.Validate(); err != nil {
		return err
	}
	if report.FailureStage != "" {
		return restoredPruneConflict()
	}
	if report.Result == Uncertain {
		return nil
	}
	if (report.Result != RestoredPrivateEdgePruned && report.Result != RestoredPrivateEdgeStaged) ||
		*report.Receipt != plan.Capture.Source {
		return restoredPruneConflict()
	}
	update, err := PruneRestoredPrivateEdge(plan.Capture)
	if err != nil {
		return err
	}
	if report.Result == RestoredPrivateEdgeStaged {
		if *report.PrivateEdge != plan.Capture.Observed {
			return restoredPruneConflict()
		}
		return nil
	}
	expected, err := update.Manifest.Observation()
	if err != nil || *report.PrivateEdge != expected {
		return restoredPruneConflict()
	}
	return nil
}
