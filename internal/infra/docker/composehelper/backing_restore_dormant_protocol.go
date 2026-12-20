package composehelper

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"io"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/pginstancebackup"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

const PostgresDormantHelperCommand = "postgres-dormant-helper"
const postgresDormantMaximumMetadata = 32 * 1024
const postgresDormantMaximumManagedAbsenceMetadata = postgresDormantMaximumMetadata +
	4*((executionplan.MaximumManagedPostgresPredecessorAbsenceBytes+2)/3)
const postgresDormantMaximumResponse = 4 * 1024

// PostgresDormantHelperRequest is an in-process request for the pinned
// one-shot helper. The local frame carries the sealed runtime, plan scope,
// deadline and adopted inode, without a Controller channel or credentials.
type PostgresDormantHelperRequest struct {
	Input       DormantPostgresRestoreInput
	Deadline    time.Time
	ContainerID string
	Managed     *ManagedPostgresRestoreDormancy
}

type postgresDormantMetadata struct {
	Version     uint32                          `json:"version"`
	Plan        backingchange.Plan              `json:"plan"`
	Deadline    time.Time                       `json:"deadline"`
	DataDevice  uint64                          `json:"data_device"`
	DataInode   uint64                          `json:"data_inode"`
	ContainerID string                          `json:"container_id,omitempty"`
	Managed     *ManagedPostgresRestoreDormancy `json:"managed,omitempty"`
}

// MarshalPostgresDormantHelperRequest leaves the sealed runtime bytes intact
// after its length-prefixed metadata. The overall Compose frame bound still
// applies when the Managed absence inventory needs a larger metadata field.
func MarshalPostgresDormantHelperRequest(request PostgresDormantHelperRequest) ([]byte, error) {
	if _, err := validatePostgresDormantHelperRequest(request); err != nil {
		return nil, err
	}
	metadata := postgresDormantMetadata{
		Version:     SchemaVersion,
		Plan:        request.Input.Plan,
		Deadline:    request.Deadline.UTC(),
		DataDevice:  request.Input.Adopted.DataDevice,
		DataInode:   request.Input.Adopted.DataInode,
		ContainerID: request.ContainerID,
		Managed:     request.Managed,
	}
	return framePostgresDormantPayload(metadata, request.Input.RuntimeInput)
}

func framePostgresDormantPayload(metadata postgresDormantMetadata, runtime []byte) ([]byte, error) {
	encoded, err := json.Marshal(metadata)
	if err != nil {
		return nil, errs.Wrap(errs.KindInternal, err)
	}
	return framePostgresRuntimePayloadLimited(encoded, runtime, metadata.maximumBytes())
}

func framePostgresRuntimePayload(encoded, runtime []byte) ([]byte, error) {
	return framePostgresRuntimePayloadLimited(encoded, runtime, postgresDormantMaximumMetadata)
}

func framePostgresRuntimePayloadLimited(encoded, runtime []byte, maximumMetadata int) ([]byte, error) {
	if len(encoded) > maximumMetadata || len(runtime) == 0 || len(runtime) > executionplan.MaximumPlanBytes ||
		frameHeaderBytes+len(encoded)+len(runtime) > maximumFramedBytes {
		return nil, invalidPostgresDormantHelper()
	}
	payload := make([]byte, frameHeaderBytes+len(encoded)+len(runtime))
	defer clear(payload)
	binary.BigEndian.PutUint32(payload, uint32(len(encoded)))
	copy(payload[frameHeaderBytes:], encoded)
	copy(payload[frameHeaderBytes+len(encoded):], runtime)
	return frame(payload)
}

// RunPostgresDormantHelper is the closed executable entry point. Its volume
// root comes from the authenticated parent's helper environment, never stdin.
func RunPostgresDormantHelper(ctx context.Context, taskRunner runner.Runner, input io.Reader, output io.Writer,
	volumeRoot string,
) error {
	if output == nil || taskRunner == nil {
		return invalidPostgresDormantHelper()
	}
	payload, err := readFrame(ctx, input)
	if err != nil {
		return err
	}
	defer clear(payload)
	request, err := openPostgresDormantPayload(payload, volumeRoot)
	if err != nil {
		return err
	}
	bounded, cancel := context.WithDeadline(ctx, request.Deadline)
	defer cancel()
	if err := bounded.Err(); err != nil {
		return err
	}
	var observation DormantPostgresRestore
	if request.Managed != nil {
		observation, err = runManagedPostgresRestoreDormancy(bounded, taskRunner, request)
	} else if request.ContainerID == "" {
		observation, err = PrepareDormantPostgresRestore(bounded, taskRunner, request.Input)
	} else {
		observation, err = ObserveDormantPostgresRestore(bounded, taskRunner, request.Input, request.ContainerID)
	}
	if err != nil {
		return err
	}
	return writePostgresDormantHelperResponse(bounded, output, request, observation)
}

func openPostgresDormantPayload(payload []byte, volumeRoot string) (PostgresDormantHelperRequest, error) {
	encoded, runtime, err := splitPostgresRuntimePayloadLimited(payload, postgresDormantMaximumManagedAbsenceMetadata)
	if err != nil {
		return PostgresDormantHelperRequest{}, err
	}
	var metadata postgresDormantMetadata
	if !decodeCanonicalPostgresMetadata(encoded, &metadata) || metadata.Version != SchemaVersion ||
		len(encoded) > metadata.maximumBytes() {
		return PostgresDormantHelperRequest{}, invalidPostgresDormantHelper()
	}
	request := PostgresDormantHelperRequest{
		Input: DormantPostgresRestoreInput{Plan: metadata.Plan, RuntimeInput: runtime, VolumeRoot: volumeRoot,
			Adopted: pginstancebackup.RestoreCandidateTransfer{VolumeID: metadata.Plan.CandidateVolume,
				DockerVolume: "gp_vol_" + strings.ToLower(
					metadata.Plan.CandidateVolume,
				), DataDevice: metadata.DataDevice, DataInode: metadata.DataInode}},
		Deadline: metadata.Deadline, ContainerID: metadata.ContainerID, Managed: metadata.Managed,
	}
	if _, err := validatePostgresDormantHelperRequest(request); err != nil {
		return PostgresDormantHelperRequest{}, err
	}
	return request, nil
}

func splitPostgresRuntimePayload(payload []byte) ([]byte, []byte, error) {
	return splitPostgresRuntimePayloadLimited(payload, postgresDormantMaximumMetadata)
}

func splitPostgresRuntimePayloadLimited(payload []byte, maximumMetadata int) ([]byte, []byte, error) {
	if len(payload) <= frameHeaderBytes || len(payload) > maximumFramedBytes {
		return nil, nil, invalidPostgresDormantHelper()
	}
	length := int(binary.BigEndian.Uint32(payload))
	remaining := payload[frameHeaderBytes:]
	if length <= 0 || length > maximumMetadata || len(remaining) <= length ||
		len(remaining)-length > executionplan.MaximumPlanBytes {
		return nil, nil, invalidPostgresDormantHelper()
	}
	return remaining[:length], remaining[length:], nil
}

func (metadata postgresDormantMetadata) maximumBytes() int {
	if metadata.Plan.Mode == backingchange.Managed && metadata.Plan.PriorAbsence != nil && metadata.Managed != nil {
		return postgresDormantMaximumManagedAbsenceMetadata
	}
	return postgresDormantMaximumMetadata
}

func decodeCanonicalPostgresMetadata[T any](encoded []byte, target *T) bool {
	if json.Unmarshal(encoded, target) != nil {
		return false
	}
	canonical, err := json.Marshal(target)
	return err == nil && bytes.Equal(encoded, canonical)
}

func ReadPostgresDormantHelperResponse(ctx context.Context, input io.Reader,
	request PostgresDormantHelperRequest,
) (DormantPostgresRestore, error) {
	encoded, err := readFrame(ctx, input)
	if err != nil {
		return DormantPostgresRestore{}, err
	}
	defer clear(encoded)
	response := &agentpb.BackingChangeDormantCandidate{}
	if len(encoded) > postgresDormantMaximumResponse || proto.Unmarshal(encoded, response) != nil {
		return DormantPostgresRestore{}, invalidPostgresDormantHelper()
	}
	observation, err := executionplan.DecodeDormantBackingCandidate(response)
	if err != nil {
		return DormantPostgresRestore{}, err
	}
	if err := verifyPostgresDormantHelperResponse(request, observation); err != nil {
		return DormantPostgresRestore{}, err
	}
	return observation, nil
}

func writePostgresDormantHelperResponse(ctx context.Context, output io.Writer, request PostgresDormantHelperRequest,
	observation DormantPostgresRestore,
) error {
	if err := verifyPostgresDormantHelperResponse(request, observation); err != nil {
		return err
	}
	encoded, err := (proto.MarshalOptions{Deterministic: true}).Marshal(
		executionplan.EncodeDormantBackingCandidate(observation),
	)
	if err != nil {
		return errs.Wrap(errs.KindInternal, err)
	}
	defer clear(encoded)
	if len(encoded) > postgresDormantMaximumResponse {
		return invalidPostgresDormantHelper()
	}
	framed, err := frame(encoded)
	if err != nil {
		return err
	}
	defer clear(framed)
	return writePostgresRuntimeFrame(ctx, output, framed)
}

func writePostgresRuntimeFrame(ctx context.Context, output io.Writer, framed []byte) error {
	for len(framed) != 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		written, err := output.Write(framed)
		if err != nil {
			return errs.Wrap(errs.KindInternal, err)
		}
		if written <= 0 || written > len(framed) {
			return errs.Wrap(errs.KindInternal, io.ErrShortWrite)
		}
		framed = framed[written:]
	}
	return nil
}

func validatePostgresDormantHelperRequest(request PostgresDormantHelperRequest) (dormantPostgresSpec, error) {
	if request.Deadline.IsZero() || request.Input.Adopted.DataDevice == 0 || request.Input.Adopted.DataInode == 0 ||
		(request.ContainerID != "" && (len(request.ContainerID) != 64 || !validComponentContainerID(request.ContainerID))) {
		return dormantPostgresSpec{}, invalidPostgresDormantHelper()
	}
	if request.Managed != nil {
		spec, _, err := openManagedPostgresRestoreDormancy(request)
		return spec, err
	}
	return openDormantPostgresSpec(request.Input)
}

func verifyPostgresDormantHelperResponse(
	request PostgresDormantHelperRequest,
	observation DormantPostgresRestore,
) error {
	spec, err := validatePostgresDormantHelperRequest(request)
	if err != nil {
		return err
	}
	if _, err := observation.Generation(); err != nil {
		return err
	}
	adopted := request.Input.Adopted
	if observation.Input != request.Input.Plan.CandidateInput || observation.ArtifactID != spec.artifact.ArtifactId ||
		observation.LocalImageID != spec.image ||
		observation.DataVolumeID != adopted.VolumeID ||
		observation.DataDockerName != adopted.DockerVolume ||
		observation.DataDevice != adopted.DataDevice ||
		observation.DataInode != adopted.DataInode ||
		request.ContainerID != "" && observation.ContainerID != request.ContainerID {
		return invalidPostgresDormantHelper()
	}
	return nil
}

func invalidPostgresDormantHelper() error {
	return errs.New(
		errs.KindValidationFailed,
		"postgres dormant helper frame or exact adopted runtime binding is invalid",
	)
}
