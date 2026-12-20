package executionplan

import (
	"encoding/base64"
	"fmt"
	"math"
	"path"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backupformat"
	"github.com/AlanD20/groundplane/internal/common/mysql84protocol"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

const (
	MySQLShutdownIntent = agentpb.BackingChangeMySQLHandoffStage_BACKING_CHANGE_MYSQL_HANDOFF_STAGE_SHUTDOWN_INTENT
	MySQLCleanStop      = agentpb.BackingChangeMySQLHandoffStage_BACKING_CHANGE_MYSQL_HANDOFF_STAGE_CLEAN_STOP
	MySQLTransferIntent = agentpb.BackingChangeMySQLHandoffStage_BACKING_CHANGE_MYSQL_HANDOFF_STAGE_TRANSFER_INTENT
	MySQLTransferred    = agentpb.BackingChangeMySQLHandoffStage_BACKING_CHANGE_MYSQL_HANDOFF_STAGE_TRANSFERRED

	MaximumMySQLHandoffLog      = 8 * 1024 * 1024
	MaximumMySQLTransferEntries = 1_000_000
)

func MySQLHandoffEvidence(
	stage agentpb.BackingChangeMySQLHandoffStage,
	value *agentpb.BackingChangeMySQLHandoffObservation,
) (string, error) {
	if !IsMySQLHandoffStage(stage) || value == nil || RejectUnknown(value) != nil {
		return "", invalidMySQLHandoff()
	}
	switch stage {
	case MySQLShutdownIntent:
		intent := value.GetShutdownIntent()
		created := intent.GetSourceVolumeCreatedAt()
		if !backupCheckpointHexID(intent.GetCandidateId()) || !backupCheckpointHexID(intent.GetLoaderId()) ||
			intent.GetCandidateId() == intent.GetLoaderId() || !nonzeroMySQLDigest(intent.GetCatalogSha256()) ||
			intent.GetSourceVolume() == "" || len(intent.GetSourceVolume()) > 128 ||
			!path.IsAbs(
				intent.GetSourceMountpoint(),
			) || path.Clean(intent.GetSourceMountpoint()) != intent.GetSourceMountpoint() ||
			path.Base(intent.GetSourceMountpoint()) != "_data" || len(intent.GetSourceMountpoint()) > 240 ||
			strings.ContainsAny(intent.GetSourceMountpoint(), "\x00\r\n") || intent.GetSourceInode() == 0 ||
			intent.GetSourceUid() == 0 || intent.GetSourceUid() > math.MaxUint32 || intent.GetSourceGid() == 0 ||
			intent.GetSourceGid() > math.MaxUint32 || intent.GetSourceMode() < 0o700 || intent.GetSourceMode() > 0o777 ||
			intent.GetLogPrefixSize() == 0 || intent.GetLogPrefixSize() > MaximumMySQLHandoffLog ||
			!nonzeroMySQLDigest(intent.GetLogPrefixSha256()) {
			return "", invalidMySQLHandoff()
		}
		if _, err := time.Parse(time.RFC3339Nano, created); err != nil {
			return "", invalidMySQLHandoff()
		}
	case MySQLCleanStop:
		if stop := value.GetCleanStop(); stop.GetFinishedAtUnixNano() <= 0 ||
			!nonzeroMySQLDigest(stop.GetShutdownLogSha256()) {
			return "", invalidMySQLHandoff()
		}
	case MySQLTransferIntent:
		if value.GetTransferIntent().GetInode() == 0 {
			return "", invalidMySQLHandoff()
		}
	case MySQLTransferred:
		transfer := value.GetTransferred()
		if transfer.GetDockerVolume() == "" || len(transfer.GetDockerVolume()) > 128 ||
			!mysql84protocol.ValidInstanceUUID(transfer.GetServerUuid()) ||
			!nonzeroMySQLDigest(
				transfer.GetTreeSha256(),
			) || transfer.GetBytes() == 0 || transfer.GetBytes() > backupformat.MaxStoredBytes ||
			transfer.GetEntries() == 0 || transfer.GetEntries() > MaximumMySQLTransferEntries || transfer.GetTargetInode() == 0 {
			return "", invalidMySQLHandoff()
		}
	}
	encoded, err := (proto.MarshalOptions{Deterministic: true}).Marshal(value)
	if err != nil {
		return "", invalidMySQLHandoff()
	}
	return base64.RawStdEncoding.EncodeToString(encoded), nil
}

func OpenMySQLHandoffEvidence(
	stage agentpb.BackingChangeMySQLHandoffStage,
	encoded string,
) (*agentpb.BackingChangeMySQLHandoffObservation, error) {
	wire := &agentpb.BackingChangeMySQLHandoffObservation{}
	raw, err := base64.RawStdEncoding.Strict().DecodeString(encoded)
	if err != nil || proto.Unmarshal(raw, wire) != nil {
		return nil, invalidMySQLHandoff()
	}
	canonical, err := MySQLHandoffEvidence(stage, wire)
	if err != nil || canonical != encoded {
		return nil, invalidMySQLHandoff()
	}
	return wire, nil
}

func IsMySQLHandoffStage(stage agentpb.BackingChangeMySQLHandoffStage) bool {
	return stage >= MySQLShutdownIntent && stage <= MySQLTransferred
}

func MySQLHandoffRoute(lookup bool, grant int64, stage agentpb.BackingChangeMySQLHandoffStage,
	observation *agentpb.BackingChangeMySQLHandoffObservation,
) (string, error) {
	if grant <= 0 || !IsMySQLHandoffStage(stage) {
		return "", invalidMySQLHandoff()
	}
	if lookup {
		return fmt.Sprintf("%d/%d/lookup", grant, stage), nil
	}
	exact, err := MySQLHandoffEvidence(stage, observation)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%d/%d/%s", grant, stage, exact), nil
}

func MySQLCandidateManagedVolume(plan backingchange.Plan) string {
	return "gp_vol_" + strings.ToLower(plan.CandidateVolume)
}

func invalidMySQLHandoff() error {
	return errs.New(errs.KindStateConflict, "MySQL candidate handoff evidence does not match the authorized stage")
}
