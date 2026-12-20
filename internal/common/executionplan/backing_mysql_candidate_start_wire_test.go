package executionplan

import (
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestMySQLCandidateStartWireBindsResultsToOneExactRequest(t *testing.T) {
	bound, attempt, _, candidate := mySQLFenceCandidateWireFixture(t)
	generation, err := candidate.Dormant.Generation()
	if err != nil {
		t.Fatal(err)
	}
	final := workexecution.Input{ID: bound.Plan.ID, SHA256: strings.Repeat("a", 64)}
	intent := MySQLCandidateStartWireIntent{
		Grant: backingchange.Effect{
			Plan:     attempt.Input,
			Step:     backingchange.EnableCandidate,
			Sequence: 4,
			Target:   generation,
			After:    final,
		},
		GrantRevision: 42, FinalDataProof: final,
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
		},
	}
	lookup, err := EncodeMySQLCandidateStartRequest(attempt, MySQLCandidateStartLookup, intent)
	if err != nil {
		t.Fatal(err)
	}
	admit, err := EncodeMySQLCandidateStartRequest(attempt, MySQLCandidateStartAdmit, intent)
	if err != nil {
		t.Fatal(err)
	}
	proof, err := DecodeMySQLCandidateStartRequest(admit)
	if err != nil || proof != intent {
		t.Fatalf("the request did not preserve the candidate, final data and grant: %+v %v", proof, err)
	}
	absence, err := EncodeMySQLCandidateStartAck(lookup, nil)
	if err != nil {
		t.Fatal(err)
	}
	if result, err := DecodeMySQLCandidateStartAck(absence, lookup); err != nil || result != nil {
		t.Fatalf("the explicit lookup absence did not round-trip: %+v %v", result, err)
	}
	recorded := MySQLCandidateStartWireProof{
		Revision:    43,
		AdmittedAt:  candidate.GrantedAt.Add(time.Second),
		MayDispatch: true,
	}
	first, err := EncodeMySQLCandidateStartAck(admit, &recorded)
	if err != nil {
		t.Fatal(err)
	}
	if result, err := DecodeMySQLCandidateStartAck(first, admit); err != nil || result == nil || *result != recorded {
		t.Fatalf("the exact first admitting request did not receive dispatch proof: %+v %v", result, err)
	}
	if _, err := EncodeMySQLCandidateStartAck(admit, nil); err == nil {
		t.Fatal("an admit accepted an absent acknowledgement")
	}
	if _, err := EncodeMySQLCandidateStartAck(lookup, &recorded); err == nil {
		t.Fatal("a lookup was able to gain first-dispatch authority")
	}
	for _, edit := range []func(*agentpb.BackingChangeMySQLCandidateStartRequest){
		func(value *agentpb.BackingChangeMySQLCandidateStartRequest) {
			value.Attempt.AttemptId = ids.New(ids.KindAttempt)
		},
		func(value *agentpb.BackingChangeMySQLCandidateStartRequest) {
			value.TreeSha256 = make([]byte, 32)
			value.TreeSha256[0] = 9
		},
		func(value *agentpb.BackingChangeMySQLCandidateStartRequest) { value.GrantRevision++ },
		func(value *agentpb.BackingChangeMySQLCandidateStartRequest) { value.Action = MySQLCandidateStartLookup },
	} {
		foreign := proto.CloneOf(admit)
		edit(foreign)
		if result, err := DecodeMySQLCandidateStartAck(first, foreign); err == nil || result != nil {
			t.Fatal("changed request acquired another intent's authority")
		}
	}
	recorded.MayDispatch = false
	for _, request := range []*agentpb.BackingChangeMySQLCandidateStartRequest{lookup, admit} {
		ack, err := EncodeMySQLCandidateStartAck(request, &recorded)
		if err != nil {
			t.Fatal(err)
		}
		readback, err := DecodeMySQLCandidateStartAck(ack, request)
		if err != nil || readback == nil || *readback != recorded {
			t.Fatalf("replayed admission changed its original readback: %+v %v", readback, err)
		}
	}
}
