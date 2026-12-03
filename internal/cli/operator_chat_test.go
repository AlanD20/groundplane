package cli

import (
	"context"
	"io"
	"slices"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/operatorchatadmin"
)

func TestOperatorChatInviteParsesNamedTenantGrant(t *testing.T) {
	t.Parallel()

	var granted operatorchatadmin.InviteRequest
	root := NewRootCmd(Dependencies{
		IssueOperatorChatInvite: func(_ context.Context, request operatorchatadmin.InviteRequest) (operatorchatadmin.Invite, error) {
			granted = request
			return operatorchatadmin.Invite{}, nil
		},
	})
	root.SetOut(io.Discard)
	root.SetErr(io.Discard)
	root.SetArgs([]string{
		"operator-chat", "invite", "Operator", "--allow-resources",
		"--tenant", "alpha", "--tenant", "beta", "--agent-host", "controller",
	})
	if err := root.ExecuteContext(t.Context()); err != nil {
		t.Fatal(err)
	}
	if granted.Label != "Operator" ||
		!slices.Equal(granted.TenantSlugs, []string{"alpha", "beta"}) ||
		!slices.Equal(granted.AgentIDs, []string{"controller"}) {
		t.Fatalf("wrong invitation grant: %#v", granted)
	}
}
