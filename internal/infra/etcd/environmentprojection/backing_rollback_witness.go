package environmentprojection

import (
	"net/netip"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/common/workloadimage"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
)

const (
	BackingPostgresRollbackWitnessKind  = "backing-change-postgres-rollback-original-serving"
	BackingPostgresRollbackEndpointKind = "backing-change-postgres-rollback-original-endpoint"
)

type BackingPostgresRollbackAttempt struct {
	TaskID    string                 `json:"task_id"`
	WorkID    string                 `json:"work_id"`
	AttemptID string                 `json:"attempt_id"`
	Executor  workexecution.Identity `json:"executor"`
}

type BackingPostgresRollbackStarted struct {
	ContainerID    string                         `json:"container_id"`
	LocalImageID   string                         `json:"local_image_id"`
	ArtifactSHA256 string                         `json:"artifact_sha256"`
	Storage        change.PostgresStorageIdentity `json:"storage"`
	StartedAt      time.Time                      `json:"started_at"`
	NetworkID      string                         `json:"network_id"`
	EndpointID     string                         `json:"endpoint_id"`
	Address        string                         `json:"address"`
}

type BackingPostgresRollbackFenced struct {
	ContainerID     string                         `json:"container_id"`
	Status          string                         `json:"status"`
	RestartDisabled bool                           `json:"restart_disabled"`
	StartedAt       time.Time                      `json:"started_at"`
	FinishedAt      time.Time                      `json:"finished_at"`
	ExitCode        int                            `json:"exit_code"`
	Storage         change.PostgresStorageIdentity `json:"storage"`
}

type BackingPostgresRollbackServing struct {
	StartedRevision     int64                          `json:"started_revision"`
	Original            BackingPostgresRollbackStarted `json:"original"`
	Candidate           BackingPostgresRollbackFenced  `json:"candidate"`
	StableAlias         string                         `json:"alias"`
	NetworkName         string                         `json:"network"`
	ServerVersion       string                         `json:"server_version"`
	PostmasterStartedAt time.Time                      `json:"postmaster_started_at"`
	Primary             bool                           `json:"primary"`
	CheckedAt           time.Time                      `json:"checked_at"`
	ObservedAt          time.Time                      `json:"observed_at"`
}

// BackingPostgresRollbackWitness is the terminal event covered by the native
// VerifyOriginalServing receipt. It stores observations, never Compose bytes.
type BackingPostgresRollbackWitness struct {
	Attempt       BackingPostgresRollbackAttempt `json:"attempt"`
	Request       BackingPostgresRollbackServing `json:"request"`
	EndpointProof workexecution.Input            `json:"endpoint_proof"`
	RecordedAt    time.Time                      `json:"recorded_at"`
}

func EncodeBackingPostgresRollbackWitness(witness BackingPostgresRollbackWitness) ([]byte, error) {
	request, attempt := witness.Request, witness.Attempt
	started, fenced := request.Original, request.Candidate
	version, versionErr := postgres16protocol.ParseServerVersion(request.ServerVersion)
	address, addressErr := netip.ParseAddr(started.Address)
	if ids.Validate(ids.KindTask, attempt.TaskID) != nil || ids.Validate(ids.KindWorkItem, attempt.WorkID) != nil ||
		ids.Validate(ids.KindAttempt, attempt.AttemptID) != nil || attempt.Executor.Validate() != nil ||
		attempt.Executor.Executor != workexecution.Agent || witness.EndpointProof.Validate() != nil ||
		request.StartedRevision <= 0 || !request.Primary || request.StableAlias == "" || request.NetworkName == "" ||
		versionErr != nil || version != request.ServerVersion ||
		!recordcodec.ValidNonZeroSHA256(started.ContainerID) || !workloadimage.LocalIDValid(started.LocalImageID) ||
		!recordcodec.ValidNonZeroSHA256(started.ArtifactSHA256) || !recordcodec.ValidNonZeroSHA256(started.NetworkID) ||
		!recordcodec.ValidNonZeroSHA256(started.EndpointID) || addressErr != nil || !address.IsGlobalUnicast() ||
		address.Is4In6() || address.Zone() != "" || address.String() != started.Address ||
		!recordcodec.ValidNonZeroSHA256(fenced.ContainerID) || started.ContainerID == fenced.ContainerID ||
		!started.Storage.Valid() || !fenced.Storage.Valid() || started.Storage == fenced.Storage ||
		fenced.Status != "exited" || !fenced.RestartDisabled || fenced.ExitCode != 0 {
		return nil, invalidBackingRuntime()
	}
	chronology := []time.Time{
		fenced.StartedAt,
		fenced.FinishedAt,
		started.StartedAt,
		request.CheckedAt,
		request.ObservedAt,
		witness.RecordedAt,
	}
	for i, at := range chronology {
		if !validRollbackWitnessTime(at) || i > 0 && at.Before(chronology[i-1]) {
			return nil, invalidBackingRuntime()
		}
	}
	if !started.StartedAt.After(fenced.FinishedAt) || !validRollbackWitnessTime(request.PostmasterStartedAt) ||
		request.PostmasterStartedAt.Before(started.StartedAt.Truncate(time.Microsecond)) ||
		request.PostmasterStartedAt.After(request.ObservedAt) {
		return nil, invalidBackingRuntime()
	}
	return recordcodec.Encode(BackingPostgresRollbackWitnessKind, witness)
}

func validRollbackWitnessTime(at time.Time) bool {
	return at.Location() == time.UTC && at.UnixNano() > 0 && time.Unix(0, at.UnixNano()).Equal(at)
}

// EncodeBackingPostgresRollbackEndpoint serializes the separately committed
// endpoint observation. It can run before the endpoint proof is assigned.
func EncodeBackingPostgresRollbackEndpoint(witness BackingPostgresRollbackWitness) ([]byte, error) {
	type endpoint struct {
		Attempt         BackingPostgresRollbackAttempt `json:"attempt"`
		StartedRevision int64                          `json:"started_revision"`
		Original        BackingPostgresRollbackStarted `json:"original"`
		Candidate       BackingPostgresRollbackFenced  `json:"candidate"`
		StableAlias     string                         `json:"alias"`
		NetworkName     string                         `json:"network"`
		CheckedAt       time.Time                      `json:"checked_at"`
		ObservedAt      time.Time                      `json:"observed_at"`
		RecordedAt      time.Time                      `json:"recorded_at"`
	}
	request := witness.Request
	return recordcodec.Encode(BackingPostgresRollbackEndpointKind, endpoint{
		Attempt: witness.Attempt, StartedRevision: request.StartedRevision, Original: request.Original, Candidate: request.Candidate,
		StableAlias: request.StableAlias, NetworkName: request.NetworkName, CheckedAt: request.CheckedAt, ObservedAt: request.ObservedAt,
		RecordedAt: witness.RecordedAt,
	})
}
