package servicelifecycle

import (
	"encoding/hex"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/serviceruntimerecord"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// BuildCapturedDestroy produces host-only destruction of the exact captured
// Service members. Resource settlement is owned independently by the caller.
func BuildCapturedDestroy(taskID, workID string, created time.Time, reference workexecution.Input,
	captured serviceruntimerecord.Record,
) (*agentpb.ServiceLifecycleWorkInput, error) {
	if err := reference.Validate(); err != nil {
		return nil, err
	}
	if err := serviceruntimerecord.Validate(captured); err != nil {
		return nil, err
	}
	digest, err := hex.DecodeString(reference.SHA256)
	if err != nil {
		return nil, errs.New(errs.KindStateConflict, "captured Service destruction digest is invalid")
	}
	runtime := captured.Runtime
	artifacts, err := SplitRuntimeArtifacts(taskID, created, runtime.ServiceID,
		[][]byte{runtime.CurrentArtifact, runtime.RetainedPriorArtifact})
	if err != nil {
		return nil, err
	}
	input := &agentpb.ServiceLifecycleWorkInput{
		CapturedSource: &agentpb.WorkInputReference{InputId: reference.ID, Sha256: digest},
		EnvironmentId:  captured.EnvironmentID, ServiceId: runtime.ServiceID,
		Action: agentpb.ServiceLifecycleAction_SERVICE_LIFECYCLE_ACTION_DESTROY,
	}
	for _, artifact := range artifacts {
		step := ids.DeriveAt(ids.KindStep, created, workID, artifact.Services[0].ComposeName)
		ownership, err := RuntimeSource(artifact, step)
		if err != nil {
			return nil, err
		}
		input.Members = append(input.Members, &agentpb.ServiceLifecycleMember{Artifact: artifact, Ownership: ownership})
	}
	if err := executionplan.ValidateServiceLifecycleWorkInput(input); err != nil {
		return nil, err
	}
	return input, nil
}
