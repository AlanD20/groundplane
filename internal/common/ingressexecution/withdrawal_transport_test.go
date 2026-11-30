package ingressexecution

import (
	"net/netip"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
)

func TestWithdrawalUsesClosedEmptyConfigurationTransport(t *testing.T) {
	predecessor := Receipt{RuntimeID: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", Revision: 2,
		Digest: "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}
	plan := Plan{
		HostID: ids.New(ids.KindHost), TaskID: ids.New(ids.KindTask), Revision: 3, Digest: WithdrawalDigest,
		Addresses: []netip.Addr{netip.MustParseAddr("192.0.2.20")}, Predecessor: &predecessor, Withdraw: true,
	}
	attempt := privateEdgeWireAttempt(t, plan)
	message, err := EncodeAssignment(attempt, plan)
	if err != nil {
		t.Fatal(err)
	}
	if message.Configuration != nil || message.Digest != WithdrawalDigest {
		t.Fatal("withdrawal leaked a synthetic Caddy document into the existing transport")
	}
	_, decoded, err := DecodeAssignment(message, attempt.Executor)
	if err != nil || !decoded.Withdraw || len(decoded.Configuration) != 0 || decoded.Predecessor == nil ||
		*decoded.Predecessor != predecessor {
		t.Fatalf("withdrawal transport did not retain exact predecessor: %+v, %v", decoded, err)
	}
}
