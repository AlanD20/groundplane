package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"slices"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/operatorchatadmin"
)

func TestOperatorChatInviteParsesNamedTenantGrant(t *testing.T) {
	t.Parallel()

	var granted operatorchatadmin.InviteRequest
	issued := operatorchatadmin.Invite{
		Origin: "https://console.example.internal", Secret: "bGB2f_7gFOCBe67k9oMrSyDuZC9S4OlXF2Vdl0q_8kA",
	}
	var output bytes.Buffer
	root := NewRootCmd(Dependencies{
		IssueOperatorChatInvite: func(_ context.Context, request operatorchatadmin.InviteRequest) (operatorchatadmin.Invite, error) {
			granted = request
			return issued, nil
		},
	})
	root.SetOut(&output)
	root.SetErr(io.Discard)
	root.SetArgs([]string{
		"--output", "json", "operator-chat", "invite", "Operator", "--allow-resources",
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
	var response struct {
		SetupURL string `json:"setup_url"`
	}
	if err := json.Unmarshal(output.Bytes(), &response); err != nil {
		t.Fatal(err)
	}
	if response.SetupURL != issued.Origin+"/#ai-chat-invite="+issued.Secret {
		t.Fatal("setup link did not preserve the private Console and one-time invitation")
	}
}
