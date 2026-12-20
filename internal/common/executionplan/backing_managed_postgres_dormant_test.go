package executionplan

import (
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestManagedPostgresDormantGrantDistinguishesFreshReplayAndAbsent(t *testing.T) {
	attempt, _, _, _ := postgresRollbackWireFixture(t)
	started := *attempt.StartedAt
	authority := workexecution.Input{ID: attempt.Input.ID, SHA256: strings.Repeat("d", 64)}
	effect := backingchange.Effect{Plan: attempt.Input, Step: backingchange.VerifyCandidate, Sequence: 1,
		Target:         backingchange.RuntimeGeneration{VolumeID: ids.New(ids.KindVolume)},
		CandidateInput: workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("b", 64)}}
	preflight := backingchange.ManagedPostgresDormantCandidatePreflight{Plan: attempt.Input, Authority: authority,
		Storage: backingchange.PostgresStorageIdentity{Device: 5, Inode: 6},
		Address: backingchange.ManagedPostgresCandidateAddressObservation{ProxyContainerID: strings.Repeat("1", 64),
			ProxyStartedAt: started.Add(
				-time.Hour,
			), UpstreamDockerID: strings.Repeat("2", 64), UpstreamSubnet: netip.MustParsePrefix("10.91.1.0/29"),
			CandidateIP: netip.MustParseAddr(
				"10.91.1.4",
			), ServingEpoch: 5, ConfigSHA256: strings.Repeat("a", 64), ObservedAt: started.Add(time.Second)}}
	admission := backingchange.ManagedPostgresDormantAdmission{
		Effect:           effect,
		AuthorityInput:   authority,
		Preflight:        preflight,
		GrantRevision:    11,
		RecoveryRevision: 12,
		ShutdownRevision: 13,
		Revision:         14,
		AdmittedAt:       started.Add(2 * time.Second),
	}
	request, err := EncodeManagedPostgresDormantRequest(attempt, admission.GrantRevision, authority, &preflight)
	if err != nil {
		t.Fatal(err)
	}
	foreign := attempt.Executor
	foreign.Generation++
	if _, _, _, err := DecodeManagedPostgresDormantRequest(request, foreign); err == nil {
		t.Fatal("foreign Agent generation accepted")
	}
	wire, err := EncodeManagedPostgresDormantGrant(request, admission)
	if err != nil {
		t.Fatal(err)
	}
	if opened, err := OpenManagedPostgresDormantGrant(wire, request); err != nil || opened != admission {
		t.Fatalf("exact fresh disposition changed: %+v, %v", opened, err)
	}
	lookup, err := EncodeManagedPostgresDormantRequest(attempt, admission.GrantRevision, authority, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := EncodeManagedPostgresDormantGrant(lookup, admission); err == nil {
		t.Fatal("lookup acquired fresh placement authority")
	}
	replay := admission
	replay.Replay = true
	if _, err := EncodeManagedPostgresDormantGrant(lookup, replay); err != nil {
		t.Fatalf("lookup could not reopen exact prior grant: %v", err)
	}
	absent := backingchange.ManagedPostgresDormantAdmission{
		Effect:           effect,
		AuthorityInput:   authority,
		GrantRevision:    11,
		RecoveryRevision: 12,
		ShutdownRevision: 13,
		Absent:           true,
	}
	missing, err := EncodeManagedPostgresDormantGrant(lookup, absent)
	if err != nil {
		t.Fatal(err)
	}
	if opened, err := OpenManagedPostgresDormantGrant(missing, lookup); err != nil || opened != absent {
		t.Fatalf("absent lookup carried effect authority: %+v, %v", opened, err)
	}
	transfer, err := EncodeManagedPostgresCandidateTransferRequest(attempt, admission.GrantRevision, authority)
	if err != nil {
		t.Fatal(err)
	}
	transferred := absent
	transferred.Absent, transferred.TransferRevision = false, 14
	transferReply, err := EncodeManagedPostgresDormantGrant(transfer, transferred)
	if err != nil {
		t.Fatal(err)
	}
	if opened, err := OpenManagedPostgresDormantGrant(transferReply, transfer); err != nil || opened != transferred {
		t.Fatalf("transfer acknowledgment changed its exact authority: %+v, %v", opened, err)
	}
	if _, err := EncodeManagedPostgresDormantGrant(lookup, transferred); err == nil {
		t.Fatal("lookup authorized a storage transfer")
	}
	if _, err := EncodeManagedPostgresDormantGrant(transfer, admission); err == nil {
		t.Fatal("storage transfer authorized Docker placement")
	}
	staleTransfer := proto.CloneOf(transferReply)
	staleTransfer.TransferRevision = staleTransfer.ShutdownRevision
	if _, err := OpenManagedPostgresDormantGrant(staleTransfer, transfer); err == nil {
		t.Fatal("transfer admission predated private shutdown")
	}
	for name, mutate := range map[string]func(*agentpb.BackingChangeManagedPostgresDormantGrant){
		"dispatch before shutdown": func(value *agentpb.BackingChangeManagedPostgresDormantGrant) {
			value.DispatchRevision = value.ShutdownRevision
		},
		"changed request echo": func(value *agentpb.BackingChangeManagedPostgresDormantGrant) { value.Accepted.GrantRevision++ },
		"record marked absent": func(value *agentpb.BackingChangeManagedPostgresDormantGrant) { value.Absent = true },
	} {
		t.Run(name, func(t *testing.T) {
			changed := proto.CloneOf(wire)
			mutate(changed)
			if _, err := OpenManagedPostgresDormantGrant(changed, request); err == nil {
				t.Fatal("inconsistent dormant placement grant accepted")
			}
		})
	}
}
