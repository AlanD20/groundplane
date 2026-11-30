package agentchannel

import (
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type MaintenanceWork interface {
	WorkStarter
	WorkDispatcher
	EnvironmentProvisionReporter
}

// NewMaintenance uses the native local authentication and session machinery
// with only the Environment owner and its maintenance dispatch authority.
func NewMaintenance(auth Authenticator, registry *Registry, identities WorkIdentityResolver,
	work MaintenanceWork,
) (*Server, error) {
	if auth == nil || identities == nil || work == nil {
		return nil, errs.New(errs.KindInternal, "maintenance Agent channel requires local execution authority")
	}
	server := New(auth, registry, nil, nil, nil)
	server.maintenance = true
	server.workIdentities = identities
	server.workStarts = work
	server.workDispatch = work
	server.environmentProvision = work
	return server, nil
}

// The Agent sends startup staging inventory independently of execution. Leave
// it untouched for the ordinary Controller, without sending a plan or receipt.
func maintenanceMessage(message *agentpb.AgentMessage) (deferInventory bool, err error) {
	if executionplan.RejectUnknown(message) != nil {
		return false, status.Error(codes.InvalidArgument, "maintenance Agent message is malformed")
	}
	switch {
	case message.GetBackupStagingInventory() != nil:
		return true, nil
	case message.GetWorkJournalReplayRequest() != nil,
		message.GetReady() != nil,
		message.GetWorkStartRequest() != nil,
		message.GetEnvironmentProvisionResultRequest() != nil:
		return false, nil
	default:
		return false, status.Error(codes.PermissionDenied, "Agent message is outside the maintenance operation")
	}
}
