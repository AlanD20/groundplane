package composehelper

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"io"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/mysqlrestorecandidate"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const MySQLDormantHelperCommand = "mysql-dormant-helper"
const mysqlDormantMaximumResponse = 4 * 1024

type MySQLDormantHelperRequest struct {
	Input    MySQLDormantRestoreInput
	Deadline time.Time
	Recorded *executionplan.DormantBackingCandidate
}

type mysqlDormantMetadata struct {
	Version  uint32                                        `json:"version"`
	Plan     backingchange.Plan                            `json:"plan"`
	Deadline time.Time                                     `json:"deadline"`
	Origin   mysqlrestorecandidate.Request                 `json:"origin"`
	Adopted  mysqlrestorecandidate.StorageTransferEvidence `json:"adopted"`
	Recorded *executionplan.DormantBackingCandidate        `json:"recorded,omitempty"`
}

func MarshalMySQLDormantHelperRequest(request MySQLDormantHelperRequest) ([]byte, error) {
	if _, err := validateMySQLDormantHelperRequest(request); err != nil {
		return nil, err
	}
	metadata, err := json.Marshal(mysqlDormantMetadata{Version: SchemaVersion, Plan: request.Input.Plan,
		Deadline: request.Deadline.UTC(), Origin: request.Input.Origin, Adopted: request.Input.Adopted, Recorded: request.Recorded})
	if err != nil {
		return nil, errs.Wrap(errs.KindInternal, err)
	}
	return framePostgresRuntimePayload(metadata, request.Input.RuntimeInput)
}

func openMySQLDormantPayload(payload []byte, volumeRoot string) (MySQLDormantHelperRequest, error) {
	var zero MySQLDormantHelperRequest
	encoded, runtime, err := splitPostgresRuntimePayload(payload)
	if err != nil {
		return zero, invalidMySQLDormantHelper()
	}
	var metadata mysqlDormantMetadata
	if !decodeCanonicalPostgresMetadata(encoded, &metadata) || metadata.Version != SchemaVersion {
		return zero, invalidMySQLDormantHelper()
	}
	request := MySQLDormantHelperRequest{
		Input: MySQLDormantRestoreInput{Plan: metadata.Plan, RuntimeInput: runtime, VolumeRoot: volumeRoot,
			Origin: metadata.Origin, Adopted: metadata.Adopted},
		Deadline: metadata.Deadline,
		Recorded: metadata.Recorded,
	}
	if _, err := validateMySQLDormantHelperRequest(request); err != nil {
		return zero, err
	}
	return request, nil
}

// RunMySQLDormantHelper is the closed, capability-dropped executable entry.
// The Agent parent verifies the complete tree and UUID against the stopped
// source before it accepts the result. The helper confirms only the exact
// mounted inode, generated configuration, and unstarted Docker identity.
func RunMySQLDormantHelper(ctx context.Context, commands runner.Runner, input io.Reader, output io.Writer,
	volumeRoot string, storage *mysqlrestorecandidate.Executor,
) error {
	if ctx == nil || commands == nil || input == nil || output == nil || storage == nil {
		return invalidMySQLDormantHelper()
	}
	payload, err := readFrame(ctx, input)
	if err != nil {
		return err
	}
	defer clear(payload)
	request, err := openMySQLDormantPayload(payload, volumeRoot)
	if err != nil {
		return err
	}
	bounded, cancel := context.WithDeadline(ctx, request.Deadline)
	defer cancel()
	if err := bounded.Err(); err != nil {
		return err
	}
	recordedID := ""
	if request.Recorded != nil {
		recordedID = request.Recorded.ContainerID
	}
	spec, err := validateMySQLDormantHelperRequest(request)
	if err != nil {
		return err
	}
	verifier := mountedMySQLDormantVerifier{executor: storage, composeProject: spec.artifact.GetProjectName()}
	observation, err := reconcileDormantMySQLRestore(bounded, commands, request.Input, verifier, recordedID)
	if err != nil {
		return err
	}
	if err := validateMySQLDormantHelperResponse(request, observation); err != nil {
		return err
	}
	encoded, err := json.Marshal(observation)
	if err != nil || len(encoded) > mysqlDormantMaximumResponse {
		return invalidMySQLDormantHelper()
	}
	defer clear(encoded)
	framed, err := frame(encoded)
	if err != nil {
		return err
	}
	defer clear(framed)
	return writePostgresRuntimeFrame(bounded, output, framed)
}

func ReadMySQLDormantHelperResponse(ctx context.Context, input io.Reader,
	request MySQLDormantHelperRequest,
) (MySQLDormantObservation, error) {
	var observation MySQLDormantObservation
	raw, err := readFrame(ctx, input)
	if err != nil {
		return observation, err
	}
	defer clear(raw)
	if len(raw) > mysqlDormantMaximumResponse || !decodeCanonicalPostgresMetadata(raw, &observation) {
		return MySQLDormantObservation{}, invalidMySQLDormantHelper()
	}
	if err := validateMySQLDormantHelperResponse(request, observation); err != nil {
		return MySQLDormantObservation{}, err
	}
	return observation, nil
}

func validateMySQLDormantHelperRequest(request MySQLDormantHelperRequest) (dormantMySQLSpec, error) {
	if request.Deadline.IsZero() {
		return dormantMySQLSpec{}, invalidMySQLDormantHelper()
	}
	spec, err := openDormantMySQLSpec(request.Input)
	if err != nil {
		return dormantMySQLSpec{}, err
	}
	if recorded := request.Recorded; recorded != nil {
		if err := validateMySQLDormantCandidate(request.Input, spec, *recorded); err != nil {
			return dormantMySQLSpec{}, err
		}
	}
	return spec, nil
}

func validateMySQLDormantHelperResponse(request MySQLDormantHelperRequest, observation MySQLDormantObservation) error {
	spec, err := validateMySQLDormantHelperRequest(request)
	if err != nil {
		return err
	}
	candidate, binding := observation.Candidate, observation.Binding
	if err := validateMySQLDormantCandidate(request.Input, spec, candidate); err != nil {
		return err
	}
	if (request.Recorded != nil && candidate != *request.Recorded) ||
		binding.ContainerID != candidate.ContainerID || binding.PlanID != request.Input.Plan.ID ||
		binding.ComposeProject != spec.artifact.GetProjectName() || binding.ComposeService != spec.service.GetComposeName() ||
		binding.ConsumerNetwork != spec.network || !validOwnedNetworkID(binding.ConsumerNetworkID) ||
		binding.ComposeConfigHash != hex.EncodeToString(candidate.ConfigSHA256[:]) ||
		binding.RenderGeneration != spec.render || binding.ConfigImage != spec.service.GetImageReference() {
		return invalidMySQLDormantHelper()
	}
	return nil
}

func validateMySQLDormantCandidate(input MySQLDormantRestoreInput, spec dormantMySQLSpec,
	candidate executionplan.DormantBackingCandidate,
) error {
	if _, err := candidate.Generation(); err != nil {
		return err
	}
	adopted := input.Adopted
	if candidate.Input != input.Plan.CandidateInput || candidate.ArtifactID != spec.artifact.GetArtifactId() ||
		candidate.LocalImageID != spec.image || candidate.DataVolumeID != adopted.Intent.Target.CandidateVolumeID ||
		candidate.DataDockerName != adopted.DockerVolume || candidate.DataDevice != adopted.Intent.Device ||
		candidate.DataInode != adopted.Intent.Inode || candidate.ContainerID == adopted.Intent.Source.Intent.Launch.ContainerID {
		return invalidMySQLDormantHelper()
	}
	return nil
}

type mountedMySQLDormantVerifier struct {
	executor       *mysqlrestorecandidate.Executor
	composeProject string
}

func (verify mountedMySQLDormantVerifier) VerifyTransferredStorage(ctx context.Context,
	request mysqlrestorecandidate.Request, expected mysqlrestorecandidate.StorageTransferEvidence,
) error {
	return verify.executor.VerifyMountedTransferIdentity(ctx, request, expected, verify.composeProject)
}

func (verify mountedMySQLDormantVerifier) VerifyDormantTransferredStorage(ctx context.Context,
	request mysqlrestorecandidate.Request, expected mysqlrestorecandidate.StorageTransferEvidence,
	binding mysqlrestorecandidate.DormantManagedStorage,
) error {
	return verify.executor.VerifyMountedDormantIdentity(ctx, request, expected, binding)
}

func invalidMySQLDormantHelper() error {
	return errs.New(errs.KindStateConflict, "MySQL dormant helper frame or exact adopted runtime proof is invalid")
}
