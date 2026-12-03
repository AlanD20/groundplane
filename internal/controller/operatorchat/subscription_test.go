package operatorchat

import (
	"crypto/sha256"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func TestWorkstationPreflightChecksLiveHandoffWithoutConsumingIt(t *testing.T) {
	auth := &testAuthorization{}
	auth.authority.Store(&Authority{OperatorID: "operator", Revision: "current"})
	links := NewSubscriptionLinks(auth, nil, "https://console.example.internal")
	ctx := t.Context()
	start := func() api.OperatorChatLinkStart {
		t.Helper()
		handoff, err := links.Start(ctx, "browser-session")
		if err != nil {
			t.Fatal(err)
		}
		return handoff
	}
	denied := func(err error) {
		t.Helper()
		if kind, ok := errs.KindOf(err); !ok || kind != errs.KindRequestForbidden {
			t.Fatalf("expected handoff to be denied, got %v", err)
		}
	}

	first := start()
	for range 2 {
		if err := links.Check(ctx, first.Code); err != nil {
			t.Fatalf("checking a live handoff failed: %v", err)
		}
	}
	next := start()
	denied(links.Check(ctx, first.Code))

	// An unrelated authenticated operator cannot take over a handoff, even
	// when its exact code was presented by a workstation. No provider exists.
	auth.authority.Store(&Authority{OperatorID: "different-operator", Revision: "current"})
	denied(links.Check(ctx, next.Code))
	_, err := links.Complete(ctx, api.OperatorChatLinkComplete{Code: next.Code})
	denied(err)
	auth.authority.Store(&Authority{OperatorID: "operator", Revision: "current"})
	denied(links.Check(ctx, next.Code))

	expired := start()
	digest := sha256.Sum256([]byte(expired.Code))
	record := links.transfers[digest]
	record.expires = time.Now().Add(-time.Second)
	links.transfers[digest] = record
	denied(links.Check(ctx, expired.Code))
}
