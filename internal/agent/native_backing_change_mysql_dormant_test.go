package agent

import (
	"crypto/sha256"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestMySQLDormantCheckpointAcknowledgementBindsOperationAndProof(t *testing.T) {
	volume := ids.New(ids.KindVolume)
	candidate := executionplan.DormantBackingCandidate{
		Input: workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("a", 64)},
		ArtifactID: ids.New(
			ids.KindConfig,
		), ContainerID: strings.Repeat("b", 64), LocalImageID: "sha256:" + strings.Repeat("c", 64),
		ConfigSHA256: sha256.Sum256([]byte("config")), DataVolumeID: volume,
		DataDockerName: "gp_vol_" + strings.ToLower(volume), DataDevice: 1, DataInode: 15,
	}
	wire := executionplan.EncodeDormantBackingCandidate(candidate)
	ack := &agentpb.BackingChangeMySQLDormantAck{GrantRevision: 7, ObservationRevision: 8, Observation: wire}
	recordKind, recordKey, err := mySQLDormantAckRoute(ack)
	if err != nil {
		t.Fatal(err)
	}
	lookup := proto.CloneOf(ack)
	lookup.Lookup = true
	lookupKind, _, err := mySQLDormantAckRoute(lookup)
	if err != nil || recordKind == lookupKind {
		t.Fatal("late record response could complete an unrelated lookup")
	}
	unknown := proto.CloneOf(ack)
	unknown.Observation.DataInode++
	_, key, err := mySQLDormantAckRoute(unknown)
	if err != nil || key == recordKey {
		t.Fatal("a substituted adopted inode could complete the exact pending record")
	}
	missing := &agentpb.BackingChangeMySQLDormantAck{GrantRevision: 7}
	if _, _, err := mySQLDormantAckRoute(missing); err == nil {
		t.Fatal("record reply accepted an ambiguous durable result")
	}
	missing.Lookup = true
	if _, _, err := mySQLDormantAckRoute(missing); err != nil {
		t.Fatal("explicit lookup could not report positive absence")
	}
	ack.ObservationRevision = ack.GrantRevision
	if _, _, err := mySQLDormantAckRoute(ack); err == nil {
		t.Fatal("record did not require a separate committed revision")
	}
}
