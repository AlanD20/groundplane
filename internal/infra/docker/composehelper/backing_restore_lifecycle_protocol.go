package composehelper

import (
	"context"
	"encoding/json"
	"io"
	"net/netip"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/internal/infra/docker/pginstancebackup"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const PostgresRestoreLifecycleHelperCommand = backingfence.PostgresRestoreLifecycleObserverCommand

type PostgresRestoreLifecycleOperation string

const (
	PostgresRestoreStart           PostgresRestoreLifecycleOperation = "start"
	PostgresRestoreReconcile       PostgresRestoreLifecycleOperation = "reconcile"
	PostgresRestoreObserveEndpoint PostgresRestoreLifecycleOperation = "observe_endpoint"
	PostgresRestoreVerify          PostgresRestoreLifecycleOperation = "verify"
)

// PostgresRestoreLifecycleAuthority comes from the authenticated Agent's exact
// persisted cutover. Start is permitted only on its freshly won one-time
// dispatch claim. A recovered or replayed claim always uses Reconcile.
type PostgresRestoreLifecycleAuthority struct {
	Operation        PostgresRestoreLifecycleOperation `json:"operation"`
	Cutover          backingchange.Cutover             `json:"cutover"`
	Prepared         DormantPostgresRestore            `json:"prepared"`
	Started          *StartedPostgresRestore           `json:"started,omitempty"`
	DispatchRevision int64                             `json:"dispatch_revision"`
	// PriorInput is the canonical reviewed predecessor or absence authority.
	PriorInput []byte `json:"prior_input"`
}

type PostgresRestoreLifecycleRequest struct {
	Input     DormantPostgresRestoreInput
	Authority PostgresRestoreLifecycleAuthority
	HostID    string
	Deadline  time.Time
}

type PostgresRestoreLifecycleResult struct {
	Started          StartedPostgresRestore  `json:"started"`
	Serving          *ServingPostgresRestore `json:"serving,omitempty"`
	DispatchRevision int64                   `json:"dispatch_revision"`
}

type postgresRestoreLifecycleMetadata struct {
	Version   uint32                            `json:"version"`
	Plan      backingchange.Plan                `json:"plan"`
	Authority PostgresRestoreLifecycleAuthority `json:"authority"`
	HostID    string                            `json:"host_id"`
	Deadline  time.Time                         `json:"deadline"`
}

func MarshalPostgresRestoreLifecycleRequest(request PostgresRestoreLifecycleRequest) ([]byte, error) {
	if _, _, err := validatePostgresLifecycleRequest(request); err != nil {
		return nil, err
	}
	metadata, err := json.Marshal(postgresRestoreLifecycleMetadata{Version: SchemaVersion, Plan: request.Input.Plan,
		Authority: request.Authority, HostID: request.HostID, Deadline: request.Deadline.UTC()})
	if err != nil {
		return nil, errs.Wrap(errs.KindInternal, err)
	}
	return framePostgresRuntimePayload(metadata, request.Input.RuntimeInput)
}

func RunPostgresRestoreLifecycleHelper(ctx context.Context, taskRunner runner.Runner, input io.Reader, output io.Writer,
	volumeRoot string,
) error {
	if output == nil || taskRunner == nil {
		return invalidPostgresRestoreEnable()
	}
	payload, err := readFrame(ctx, input)
	if err != nil {
		return err
	}
	defer clear(payload)
	encoded, runtime, err := splitPostgresRuntimePayload(payload)
	if err != nil {
		return err
	}
	var metadata postgresRestoreLifecycleMetadata
	if !decodeCanonicalPostgresMetadata(encoded, &metadata) || metadata.Version != SchemaVersion {
		return invalidPostgresRestoreEnable()
	}
	prepared := metadata.Authority.Prepared
	request := PostgresRestoreLifecycleRequest{Input: DormantPostgresRestoreInput{Plan: metadata.Plan,
		RuntimeInput: runtime, VolumeRoot: volumeRoot,
		Adopted: pginstancebackup.RestoreCandidateTransfer{
			VolumeID:     prepared.DataVolumeID,
			DockerVolume: prepared.DataDockerName,
			DataDevice:   prepared.DataDevice,
			DataInode:    prepared.DataInode,
		}}, Authority: metadata.Authority,
		HostID: metadata.HostID, Deadline: metadata.Deadline}
	bounded, cancel := context.WithDeadline(ctx, request.Deadline)
	defer cancel()
	if err := bounded.Err(); err != nil {
		return err
	}
	result, err := runPostgresLifecycleOperation(bounded, taskRunner, request)
	if err != nil {
		return err
	}
	if err := validatePostgresLifecycleResult(request, result); err != nil {
		return err
	}
	raw, err := json.Marshal(result)
	if err != nil {
		return errs.Wrap(errs.KindInternal, err)
	}
	defer clear(raw)
	if len(raw) > postgresDormantMaximumResponse {
		return invalidPostgresRestoreEnable()
	}
	framed, err := frame(raw)
	if err != nil {
		return err
	}
	defer clear(framed)
	return writePostgresRuntimeFrame(bounded, output, framed)
}

func ReadPostgresRestoreLifecycleResult(ctx context.Context, input io.Reader,
	request PostgresRestoreLifecycleRequest,
) (PostgresRestoreLifecycleResult, error) {
	raw, err := readFrame(ctx, input)
	if err != nil {
		return PostgresRestoreLifecycleResult{}, err
	}
	defer clear(raw)
	var result PostgresRestoreLifecycleResult
	if len(raw) > postgresDormantMaximumResponse || !decodeCanonicalPostgresMetadata(raw, &result) {
		return PostgresRestoreLifecycleResult{}, invalidPostgresRestoreEnable()
	}
	if err := validatePostgresLifecycleResult(request, result); err != nil {
		return PostgresRestoreLifecycleResult{}, err
	}
	return result, nil
}

func validatePostgresLifecycleResult(
	request PostgresRestoreLifecycleRequest,
	result PostgresRestoreLifecycleResult,
) error {
	spec, _, err := validatePostgresLifecycleRequest(request)
	if err != nil {
		return err
	}
	if result.DispatchRevision != request.Authority.DispatchRevision ||
		!validPostgresHelperStart(request, result.Started) ||
		result.Started.Network != spec.network {
		return invalidPostgresRestoreEnable()
	}
	if request.Authority.Operation == PostgresRestoreVerify {
		serving := result.Serving
		if serving == nil || serving.Started != result.Started || request.Authority.Started == nil ||
			*request.Authority.Started != result.Started ||
			serving.PostmasterStartedAt.Before(result.Started.StartedAt.Add(-2*time.Second)) ||
			serving.VerifiedAt.Before(
				serving.PostmasterStartedAt,
			) || serving.VerifiedAt.Before(result.Started.StartedAt) ||
			!serving.VerifiedAt.Before(request.Deadline) {
			return invalidPostgresRestoreEnable()
		}
		if version, err := postgres16protocol.ParseServerVersion(serving.ServerVersion); err != nil ||
			version != serving.ServerVersion {
			return invalidPostgresRestoreEnable()
		}
	} else if result.Serving != nil || request.Authority.Operation == PostgresRestoreObserveEndpoint &&
		(request.Authority.Started == nil || *request.Authority.Started != result.Started) {
		return invalidPostgresRestoreEnable()
	}
	return nil
}

func validPostgresHelperStart(request PostgresRestoreLifecycleRequest, started StartedPostgresRestore) bool {
	address, err := netip.ParseAddr(started.Address)
	return started.Prepared == request.Authority.Prepared && !started.StartedAt.IsZero() &&
		started.StartedAt.Before(request.Deadline) &&
		started.Network != "" &&
		validOwnedNetworkID(started.NetworkID) &&
		validOwnedNetworkID(started.EndpointID) &&
		err == nil &&
		address.Is4() &&
		address.IsGlobalUnicast()
}
