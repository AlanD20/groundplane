package releaseexecution

import (
	"bytes"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/jcs"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func EncodeRecoveryAssignment(input RecoveryInput) (*agentpb.ReleaseRecoveryAssignment, error) {
	if err := input.Validate(); err != nil {
		return nil, err
	}
	attempt, err := workexecution.EncodeAgentAttempt(input.Input.Attempt)
	if err != nil {
		return nil, err
	}
	forward, err := canonicalCheckpoint(input.Forward)
	if err != nil {
		return nil, err
	}
	var failure, group, git, interruption []byte
	switch {
	case input.Git != nil:
		git, err = canonicalCheckpoint(*input.Git)
	case input.Group != nil:
		group, err = canonicalCheckpoint(*input.Group)
	default:
		failure, _, err = EncodeFailure(input.Forward, input.Failure)
	}
	if err != nil {
		return nil, err
	}
	if input.Interruption != nil {
		interruption, err = canonicalCheckpoint(*input.Interruption)
		if err != nil {
			return nil, err
		}
	}
	return &agentpb.ReleaseRecoveryAssignment{
		Work: &agentpb.ReleaseWorkAssignment{
			Attempt: attempt,
			Release: proto.CloneOf(input.Input.Release),
		},
		ForwardAttempt:          forward,
		Failure:                 failure,
		GroupRestoration:        group,
		GitRestoration:          git,
		RestorationInterruption: interruption,
		Disposition:             input.Disposition,
	}, nil
}

func DecodeRecoveryAssignment(
	message *agentpb.ReleaseRecoveryAssignment,
	identity workexecution.Identity,
) (RecoveryInput, error) {
	if message == nil || executionplan.RejectUnknown(message) != nil || message.Work == nil ||
		len(message.ForwardAttempt) == 0 || len(message.ForwardAttempt) > MaximumCheckpointBytes ||
		!validRecoveryDeliveryCause(message) {
		return RecoveryInput{}, invalidProgress()
	}
	attempt, release, err := workexecution.DecodeReleaseDelivery(message.Work, identity)
	if err != nil {
		return RecoveryInput{}, err
	}
	forward, err := jcs.Decode[workexecution.Attempt](message.ForwardAttempt)
	if err != nil || forward.Validate() != nil || forward.Result == nil {
		return RecoveryInput{}, invalidProgress()
	}
	canonical, err := canonicalCheckpoint(forward)
	if err != nil || !bytes.Equal(canonical, message.ForwardAttempt) {
		return RecoveryInput{}, invalidProgress()
	}
	var failure Failure
	var group *GroupRestorationAuthority
	var git *GitRestorationAuthority
	switch {
	case len(message.Failure) != 0:
		failure, err = DecodeFailure(forward, message.Failure, *forward.Result)
	case len(message.GroupRestoration) != 0:
		group, err = decodeRecoveryAuthority[GroupRestorationAuthority](message.GroupRestoration)
	case len(message.GitRestoration) != 0:
		git, err = decodeRecoveryAuthority[GitRestorationAuthority](message.GitRestoration)
	}
	if err != nil {
		return RecoveryInput{}, err
	}
	artifacts, err := executionplan.OpenReleaseWorkArtifacts(attempt, release)
	if err != nil {
		return RecoveryInput{}, err
	}
	var interruption *RestorationInterruption
	if len(message.RestorationInterruption) != 0 {
		interruption, err = decodeRecoveryAuthority[RestorationInterruption](message.RestorationInterruption)
		if err != nil {
			return RecoveryInput{}, err
		}
	}
	input := RecoveryInput{
		Input:        Input{Attempt: attempt, Release: release, Artifacts: artifacts},
		Forward:      forward,
		Failure:      failure,
		Group:        group,
		Git:          git,
		Interruption: interruption,
		Disposition:  message.Disposition,
	}
	if err := input.Validate(); err != nil {
		return RecoveryInput{}, err
	}
	return input, nil
}

func validRecoveryDeliveryCause(message *agentpb.ReleaseRecoveryAssignment) bool {
	count := 0
	for _, cause := range [...][]byte{message.Failure, message.GroupRestoration, message.GitRestoration} {
		if len(cause) > MaximumCheckpointBytes {
			return false
		}
		if len(cause) != 0 {
			count++
		}
	}
	return count == 1 && len(message.RestorationInterruption) <= MaximumCheckpointBytes &&
		(len(message.RestorationInterruption) == 0 || len(message.GroupRestoration) != 0 || len(message.GitRestoration) != 0)
}

func decodeRecoveryAuthority[T any](raw []byte) (*T, error) {
	authority, err := jcs.Decode[T](raw)
	if err != nil {
		return nil, err
	}
	canonical, err := canonicalCheckpoint(authority)
	if err != nil || !bytes.Equal(canonical, raw) {
		return nil, invalidProgress()
	}
	return &authority, nil
}
