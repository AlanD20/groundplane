package executionplan

import (
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestMySQLCandidateStartedAcknowledgementFollowsExactReportedObservation(t *testing.T) {
	bound, attempt, _, candidate := mySQLFenceCandidateWireFixture(t)
	generation, err := candidate.Dormant.Generation()
	if err != nil {
		t.Fatal(err)
	}
	network, err := networkname.New(ids.New(ids.KindNetwork))
	if err != nil {
		t.Fatal(err)
	}
	final := workexecution.Input{ID: bound.Plan.ID, SHA256: strings.Repeat("a", 64)}
	grant := backingchange.Effect{
		Plan:     attempt.Input,
		Step:     backingchange.EnableCandidate,
		Sequence: 4,
		Target:   generation,
		After:    final,
	}
	observation := MySQLCandidateStartedWireObservation{
		Intent: MySQLCandidateStartWireIntent{Grant: grant, GrantRevision: 42, FinalDataProof: final,
			Candidate: MySQLFinalDataObservation{
				Candidate: candidate.Dormant, ConsumerDockerID: strings.Repeat("b", 64),
				Storage: backingchange.MySQLFenceStorage{
					Device:     candidate.Dormant.DataDevice,
					Inode:      candidate.Dormant.DataInode,
					ServerUUID: candidate.Adopted.GetServerUuid(),
				},
				CatalogSHA256: [32]byte(
					bound.Artifact.GetArchive().GetCatalogInventorySha256(),
				), TreeSHA256: [32]byte(candidate.Adopted.GetTreeSha256()),
				Bytes: candidate.Adopted.GetBytes(), Entries: candidate.Adopted.GetEntries(),
			}},
		DispatchRevision: 43, StartedAt: candidate.GrantedAt.Add(time.Second), ObservedAt: candidate.GrantedAt.Add(2 * time.Second),
		Network: network, EndpointID: strings.Repeat("c", 64), Address: "10.1.1.2",
	}
	report, err := EncodeMySQLCandidateStartedReport(attempt, observation)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := DecodeMySQLCandidateStartedReport(report)
	if err != nil || decoded != observation {
		t.Fatalf("the exact started observation did not round-trip: %+v %v", decoded, err)
	}
	receipt := backingchange.Receipt{
		Effect:   grant,
		Observed: grant.Target,
		Proof:    workexecution.Input{ID: bound.Plan.ID, SHA256: strings.Repeat("d", 64)},
	}
	first, err := EncodeMySQLCandidateStartedAck(report, receipt, 44)
	if err != nil {
		t.Fatal(err)
	}
	replayed, err := EncodeMySQLCandidateStartedAck(proto.CloneOf(report), receipt, 44)
	if err != nil || !proto.Equal(first, replayed) {
		t.Fatalf("the same immutable report changed its acknowledgement: %+v %v", replayed, err)
	}
	got, err := DecodeMySQLCandidateStartedAck(replayed, report)
	if err != nil || got != receipt {
		t.Fatalf("the matching native receipt did not round-trip: %+v %v", got, err)
	}
	for _, edit := range []func(*agentpb.BackingChangeMySQLCandidateStartedReport){
		func(value *agentpb.BackingChangeMySQLCandidateStartedReport) {
			value.Intent.Attempt.AttemptId = ids.New(ids.KindAttempt)
		},
		func(value *agentpb.BackingChangeMySQLCandidateStartedReport) { value.DispatchRevision++ },
		func(value *agentpb.BackingChangeMySQLCandidateStartedReport) {
			value.EndpointId = strings.Repeat("e", 64)
		},
		func(value *agentpb.BackingChangeMySQLCandidateStartedReport) { value.Address = "10.1.1.3" },
		func(value *agentpb.BackingChangeMySQLCandidateStartedReport) {
			value.Intent.Action = MySQLCandidateStartLookup
		},
	} {
		changed := proto.CloneOf(report)
		edit(changed)
		if got, err := DecodeMySQLCandidateStartedAck(first, changed); err == nil || got != (backingchange.Receipt{}) {
			t.Fatal("foreign report acquired the original started receipt")
		}
	}
	if _, err := EncodeMySQLCandidateStartedAck(report, receipt, observation.DispatchRevision); err == nil {
		t.Fatal("a dispatch revision was accepted as an independently committed receipt")
	}
}
