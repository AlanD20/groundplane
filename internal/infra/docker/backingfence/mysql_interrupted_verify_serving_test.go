package backingfence

import (
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestMySQLInterruptedVerifyServingSeparatesEndpointAndServingLeases(t *testing.T) {
	endpoint, _ := mySQLDirectEndpointFixture(t)
	forward := endpoint.Start.FinalData.Fence.Attempt
	actor := forward.Executor
	actor.Generation++
	endpointAt := forward.Deadline.Add(time.Minute)
	started, err := executionplan.DecodeMySQLCandidateStartedReport(endpoint.StartedReport)
	if err != nil {
		t.Fatal(err)
	}
	scope := &agentpb.BackingChangeMySQLEndpointReadbackScope{
		Started: &agentpb.BackingChangeMySQLCommittedStarted{
			Report: endpoint.StartedReport,
			Ack:    endpoint.StartedAck,
		},
		ForwardStartedAtUnixNano: forward.StartedAt.UnixNano(), ReplacementHostId: actor.HostID,
		ReplacementAgentId: actor.AgentID, ReplacementGeneration: actor.Generation,
		GrantRevision: endpoint.GrantRevision, LeaseRevision: endpoint.GrantRevision + 1,
		AdmittedAtUnixNano: endpointAt.UnixNano(), ExpiresAtUnixNano: endpointAt.Add(executionplan.MySQLReplacementReadbackTTL).UnixNano(),
	}
	report, err := executionplan.EncodeMySQLEndpointReadbackReport(scope, started,
		backingendpoint.New(endpoint.Start.FinalData.Fence.Plan.Service), endpointAt.Add(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	native, err := executionplan.EncodeRecoveredMySQLDirectEndpoint(report)
	if err != nil {
		t.Fatal(err)
	}
	committed := backingchange.Receipt{Effect: endpoint.Grant, Observed: endpoint.Grant.Target,
		Proof: workexecution.Input{ID: endpoint.Grant.Plan.ID, SHA256: strings.Repeat("a", 64)}}
	ack, err := executionplan.EncodeMySQLDirectEndpointAck(native, committed, scope.GetLeaseRevision()+1)
	if err != nil {
		t.Fatal(err)
	}
	evidence, err := executionplan.DecodeMySQLDirectEndpointReport(native)
	if err != nil {
		t.Fatal(err)
	}
	input := MySQLVerifyServingInput{Endpoint: endpoint, EndpointReport: native, EndpointAck: ack,
		Grant: backingchange.Effect{Plan: endpoint.Grant.Plan, Step: backingchange.VerifyServing, Sequence: 6,
			Target: committed.Observed, After: committed.Proof}, GrantRevision: ack.GetReceiptRevision() + 1}
	admitted := endpointAt.Add(2 * time.Second)
	recovery := MySQLInterruptedEndpointRecovery{Replacement: actor, Revision: input.GrantRevision + 1,
		AdmittedAt: admitted, ExpiresAt: admitted.Add(executionplan.MySQLReplacementReadbackTTL)}
	now := admitted.Add(time.Second)
	if !recovery.validServingLease(input, evidence, now) || !now.After(forward.Deadline) {
		t.Fatal("late endpoint was not available to the bounded serving readback")
	}
	for _, trial := range []struct {
		name string
		edit func(*MySQLInterruptedEndpointRecovery, *executionplan.MySQLDirectEndpointWireObservation)
	}{
		{"endpoint observed after serving admission", func(_ *MySQLInterruptedEndpointRecovery, value *executionplan.MySQLDirectEndpointWireObservation) {
			value.ObservedAt = now
		}},
		{"start outside original deadline", func(_ *MySQLInterruptedEndpointRecovery, value *executionplan.MySQLDirectEndpointWireObservation) {
			value.Started.StartedAt = forward.Deadline
		}},
		{"lease older than grant", func(value *MySQLInterruptedEndpointRecovery, _ *executionplan.MySQLDirectEndpointWireObservation) {
			value.Revision = input.GrantRevision
		}},
		{"expired lease", func(value *MySQLInterruptedEndpointRecovery, _ *executionplan.MySQLDirectEndpointWireObservation) {
			value.ExpiresAt = now
		}},
		{"unexpected certificate", func(value *MySQLInterruptedEndpointRecovery, _ *executionplan.MySQLDirectEndpointWireObservation) {
			value.CertificateSHA256[0] = 1
		}},
	} {
		t.Run(trial.name, func(t *testing.T) {
			lease, observation := recovery, evidence
			trial.edit(&lease, &observation)
			if lease.validServingLease(input, observation, now) {
				t.Fatal("invalid history or lease authorized serving readback")
			}
		})
	}
	t.Run("committed late serving receipt can be reopened", func(t *testing.T) {
		wire := &agentpb.BackingChangeMySQLVerifyServingReadbackScope{
			Endpoint: &agentpb.BackingChangeMySQLCommittedEndpoint{
				Report: native,
				Ack:    ack,
			}, ForwardStartedAtUnixNano: forward.StartedAt.UnixNano(),
			ReplacementHostId: actor.HostID, ReplacementAgentId: actor.AgentID, ReplacementGeneration: actor.Generation,
			GrantRevision: input.GrantRevision, LeaseRevision: recovery.Revision,
			AdmittedAtUnixNano: admitted.UnixNano(), ExpiresAtUnixNano: recovery.ExpiresAt.UnixNano(),
		}
		report, err := executionplan.EncodeMySQLVerifyServingReadbackReport(
			wire,
			executionplan.MySQLServingWireObservation{
				Grant: input.Grant, GrantRevision: input.GrantRevision, ObservedAt: now,
				ServerVersion: "8.4.4", ServerUUID: started.Intent.Candidate.Storage.ServerUUID,
				Source:    workexecution.Input{ID: endpoint.Grant.Plan.ID, SHA256: strings.Repeat("b", 64)},
				Consumers: workexecution.Input{ID: endpoint.Grant.Plan.ID, SHA256: strings.Repeat("c", 64)},
			},
		)
		if err != nil {
			t.Fatal(err)
		}
		servingAck, err := executionplan.EncodeMySQLServingAck(report.GetObserved(), backingchange.Receipt{
			Effect: input.Grant, Observed: input.Grant.Target,
			Proof: workexecution.Input{ID: endpoint.Grant.Plan.ID, SHA256: strings.Repeat("d", 64)},
		}, recovery.Revision+1)
		if err != nil {
			t.Fatal(err)
		}
		fresh := now.Add(time.Second)
		retained := MySQLCommittedServingRecovery{Replacement: actor, Revision: servingAck.GetReceiptRevision() + 1,
			AdmittedAt: fresh, ExpiresAt: fresh.Add(time.Minute), ServingReport: report.GetObserved(), ServingAck: servingAck}
		if !retained.validReceiptLease(input, now, fresh) {
			t.Fatal("late recovered serving receipt could not be reopened under a fresh lease")
		}
		newer := retained
		newer.Replacement.Generation++
		if !newer.validReceiptLease(input, now, fresh) {
			t.Fatal("a newer same-host process could not reopen the committed receipt")
		}
		foreign := retained
		foreign.Replacement.AgentID = ids.New(ids.KindAgent)
		if foreign.validReceiptLease(input, now, fresh) {
			t.Fatal("another process at the same generation adopted the receipt")
		}
		input.EndpointAck = proto.CloneOf(input.EndpointAck)
		input.EndpointAck.ReceiptRevision++
		if retained.validReceiptLease(input, now, fresh) {
			t.Fatal("a substituted endpoint receipt could reopen the late serving evidence")
		}
	})
}
