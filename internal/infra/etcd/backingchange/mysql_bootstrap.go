package backingchange

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/mysql84protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

const mysqlBootstrapRecordKind = "backing-change-mysql-bootstrap"
const maximumMySQLBootstrapRecordBytes = 8192
const maximumMySQLBootstrapCiphertextBytes = 4096

// MySQLBootstrapBinding is the non-secret authority authenticated inside the
// envelope and checked again before the Controller opens it. Before the
// candidate exists, its deterministic request digest is the boot identity.
type MySQLBootstrapBinding struct {
	Attempt       AttemptRef          `json:"attempt"`
	GrantRevision int64               `json:"grant_revision"`
	RuntimeInput  workexecution.Input `json:"runtime_input"`
	ArtifactInput workexecution.Input `json:"artifact_input"`
	BootSHA256    string              `json:"boot_sha256"`
	Deadline      time.Time           `json:"deadline"`
}

func (binding MySQLBootstrapBinding) Digest() ([sha256.Size]byte, error) {
	if binding.Attempt.validate() != nil || binding.GrantRevision <= 0 ||
		binding.RuntimeInput.Validate() != nil || binding.ArtifactInput.Validate() != nil ||
		!recordcodec.ValidSHA256(
			binding.BootSHA256,
		) || binding.Deadline.IsZero() || binding.Deadline.Location() != time.UTC {
		return [sha256.Size]byte{}, conflict("MySQL bootstrap credential binding is invalid")
	}
	encoded, err := json.Marshal(binding)
	if err != nil {
		return [sha256.Size]byte{}, err
	}
	return sha256.Sum256(encoded), nil
}

// MySQLBootstrapCredential owns only Controller-key ciphertext. It must remain
// available through candidate replay and cannot be retired until the lifecycle
// proves the bootstrap no longer has authority and recovery cannot require it.
type MySQLBootstrapCredential struct {
	Binding          MySQLBootstrapBinding `json:"binding"`
	CiphertextSHA256 string                `json:"ciphertext_sha256"`
	Ciphertext       []byte                `json:"ciphertext"`
}

func (secret *MySQLBootstrapCredential) Clear() {
	clear(secret.Ciphertext)
	secret.Ciphertext = nil
}

type SealMySQLBootstrapCredential func(context.Context, MySQLBootstrapBinding) (MySQLBootstrapCredential, error)

type PreparedMySQLBootstrapCredential struct {
	Change         workqueue.Change
	Credential     MySQLBootstrapCredential
	ReplayRevision int64
}

func mysqlBootstrapKey(ref AttemptRef) string {
	return "/v1/private/backing-change/" + ref.WorkID + "/mysql-bootstrap/" + ref.AttemptID
}

// PrepareMySQLBootstrap verifies the exact active VerifyCandidate grant and
// its boot lineage at one revision. The Controller must atomically join the
// authenticated session before opening or delivering the returned envelope.
func (repository *Repository) PrepareMySQLBootstrap(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	request *agentpb.BackingChangeLaunchRequest,
	reviewedRuntime workexecution.Input,
	at time.Time,
	seal SealMySQLBootstrapCredential,
) (PreparedMySQLBootstrapCredential, error) {
	var zero PreparedMySQLBootstrapCredential
	if !request.GetLookup() || seal == nil {
		return zero, conflict("MySQL bootstrap credential requires its exact candidate scope and protection")
	}
	launch, err := repository.PrepareCandidateLaunch(ctx, ref, revision, request, at)
	if err != nil {
		return zero, err
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	attempt, plan := loaded.view.Attempt.Attempt, loaded.state.Plan
	if reviewedRuntime != plan.CandidateInput || loaded.state.Cutover.Pending == nil ||
		loaded.state.Cutover.Pending.Step != change.VerifyCandidate ||
		attempt.StartedAt == nil ||
		at.Before(*attempt.StartedAt) ||
		!at.Before(attempt.Deadline) {
		return zero, conflict("MySQL bootstrap credential is outside its started candidate grant")
	}
	inputs, _, err := repository.ReadInstanceInputs(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	artifact, err := executionplan.OpenBackingInstanceRestoreCandidateArtifact(
		attempt,
		plan,
		*loaded.state.Cutover.Pending,
		inputs.Artifact,
	)
	if err != nil {
		return zero, err
	}
	runtime, err := executionplan.OpenBackingInstanceRuntime(inputs.Runtime, plan)
	if err != nil {
		return zero, err
	}
	binding, err := mysqlBootstrapBinding(ref, attempt, plan, artifact, runtime, request.GetGrantRevision())
	if err != nil {
		return zero, err
	}
	if launch.Launch != nil && (launch.Launch.GetMysql() == nil ||
		hex.EncodeToString(launch.Launch.GetMysql().GetRequestSha256()) != binding.BootSHA256) {
		return zero, conflict("MySQL bootstrap credential differs from the acknowledged boot request")
	}
	return repository.prepareMySQLBootstrapRecord(ctx, binding, revision, launch.LaunchRevision, launch.Change, seal)
}

func mysqlBootstrapBinding(
	ref AttemptRef,
	attempt workexecution.Attempt,
	plan change.Plan,
	artifact *agentpb.BackupInstanceRestoreArtifact,
	runtime *agentpb.BackingInstanceRuntime,
	grantRevision int64,
) (MySQLBootstrapBinding, error) {
	if plan.RestoreArtifact == nil || artifact.GetArchive().GetFormat() !=
		agentpb.BackupInstanceArchiveFormat_BACKUP_INSTANCE_ARCHIVE_FORMAT_MYSQL_SHELL_DUMP_V1 {
		return MySQLBootstrapBinding{}, conflict("bootstrap credential requires an approved MySQL instance restore")
	}
	tool, err := executionplan.DecodeBackingInstanceMySQLTool(runtime.GetMysqlRestoreTool())
	if err != nil || tool.HostID != ref.Executor.HostID {
		return MySQLBootstrapBinding{}, conflict("bootstrap credential requires the approved MySQL host and tool")
	}
	boot := mysql84protocol.InstanceCandidateRequest{
		TaskID: ref.TaskID, AttemptID: ref.AttemptID, PointID: plan.RecoveryPoint, ServiceID: plan.Service,
		ImageReference: runtime.GetImageReference(), ImageID: "sha256:" + hex.EncodeToString(runtime.GetLocalImageIdSha256()),
		ExpectedCatalogInventorySHA256: hex.EncodeToString(artifact.GetArchive().GetCatalogInventorySha256()),
	}
	digest, err := boot.Digest()
	if err != nil {
		return MySQLBootstrapBinding{}, err
	}
	return MySQLBootstrapBinding{
		Attempt: ref, GrantRevision: grantRevision, RuntimeInput: plan.CandidateInput, ArtifactInput: *plan.RestoreArtifact,
		BootSHA256: hex.EncodeToString(digest[:]), Deadline: attempt.Deadline.UTC(),
	}, nil
}

func (repository *Repository) prepareMySQLBootstrapRecord(ctx context.Context, binding MySQLBootstrapBinding,
	revision, launchRevision int64, authority workqueue.Change, seal SealMySQLBootstrapCredential,
) (PreparedMySQLBootstrapCredential, error) {
	var zero PreparedMySQLBootstrapCredential
	key := mysqlBootstrapKey(binding.Attempt)
	values, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(values)
	prepared := PreparedMySQLBootstrapCredential{Change: authority}
	if value := values[0]; value != nil {
		if value.Key != key || value.Version != 1 || value.ModRevision <= binding.GrantRevision ||
			value.ModRevision > revision ||
			launchRevision > 0 && value.ModRevision >= launchRevision ||
			len(value.Value) == 0 ||
			len(value.Value) > maximumMySQLBootstrapRecordBytes {
			return zero, conflict("durable MySQL bootstrap credential was not captured before its boot launch")
		}
		retained, err := recordcodec.Decode[MySQLBootstrapCredential](value.Value, mysqlBootstrapRecordKind)
		if err != nil || !validMySQLBootstrapCredential(retained, binding) {
			retained.Clear()
			return zero, conflict("durable MySQL bootstrap credential differs from its original attempt")
		}
		prepared.Change.Conditions = append(
			prepared.Change.Conditions,
			keyvalue.Condition{Key: key, ModRevision: value.ModRevision},
		)
		prepared.Credential, prepared.ReplayRevision = retained, value.ModRevision
		return prepared, nil
	}
	if launchRevision != 0 {
		return zero, conflict("MySQL bootstrap credential is missing for the recorded boot; refusing to replace it")
	}
	created, err := seal(ctx, binding)
	if err != nil || !validMySQLBootstrapCredential(created, binding) {
		created.Clear()
		if err != nil {
			return zero, err
		}
		return zero, conflict("new MySQL bootstrap credential has invalid protected authority")
	}
	raw, err := recordcodec.Encode(mysqlBootstrapRecordKind, created)
	if err != nil || len(raw) > maximumMySQLBootstrapRecordBytes {
		clear(raw)
		created.Clear()
		return zero, conflict("protected MySQL bootstrap credential exceeds its durable bounds")
	}
	prepared.Change.Conditions = append(prepared.Change.Conditions, keyvalue.Condition{Key: key})
	prepared.Change.Mutations = []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}}
	prepared.Credential = created
	return prepared, nil
}

func validMySQLBootstrapCredential(credential MySQLBootstrapCredential, expected MySQLBootstrapBinding) bool {
	if _, err := expected.Digest(); err != nil || credential.Binding != expected ||
		len(credential.Ciphertext) == 0 || len(credential.Ciphertext) > maximumMySQLBootstrapCiphertextBytes {
		return false
	}
	digest := sha256.Sum256(credential.Ciphertext)
	return credential.CiphertextSHA256 == hex.EncodeToString(digest[:])
}
