package agentchannel

import (
	"context"
	"errors"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/backup"
	"github.com/AlanD20/groundplane/internal/controller/secretvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func TestBackupSecretRequestsSelectPersistedWorkOwner(t *testing.T) {
	denied := errs.New(errs.KindStateConflict, "injected credential grant refusal")
	for _, test := range []struct {
		name        string
		operation   workexecution.Operation
		configured  bool
		maintenance bool
		wantBackup  int
		wantBacking int
	}{
		{name: "capture", operation: workexecution.Backup, wantBackup: 1},
		{name: "restore", operation: workexecution.Restore, wantBackup: 1},
		{name: "prune", operation: workexecution.BackupPrune, wantBackup: 1},
		{name: "unconfigured backing", operation: workexecution.BackingChange},
		{name: "maintenance backing", operation: workexecution.BackingChange, configured: true, maintenance: true},
		{name: "backing never falls back", operation: workexecution.BackingChange, configured: true, wantBacking: 1},
		{name: "unrelated work", operation: workexecution.Script, configured: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			resolver := &credentialRoutingResolver{operation: test.operation, err: denied}
			server := &Server{backupWorkSecrets: resolver, maintenance: test.maintenance}
			if test.configured {
				server.backingChangeGrants = &unusedCredentialRoutingGrantOwner{}
			}
			err := server.deliverAuthorizedBackupWorkSecrets(t.Context(), nil, agentregistration.WorkAuthorization{},
				&agentpb.BackupWorkSecretRequest{Attempt: &agentpb.WorkAttemptIdentity{}})
			if resolver.backupCalls != test.wantBackup || resolver.backingCalls != test.wantBacking {
				t.Fatalf(
					"credential authorities called: Backup = %d, Backing = %d",
					resolver.backupCalls,
					resolver.backingCalls,
				)
			}
			if !errors.Is(err, denied) {
				t.Fatalf("credential delivery unexpectedly escaped the refusal: %v", err)
			}
			if test.wantBackup+test.wantBacking != 0 && err != denied {
				t.Fatalf("credential grant refusal was replaced: %v", err)
			}
		})
	}
}

type credentialRoutingResolver struct {
	operation    workexecution.Operation
	err          error
	backupCalls  int
	backingCalls int
}

func (resolver *credentialRoutingResolver) WorkSecretOperation(context.Context, agentregistration.WorkAuthorization,
	*agentpb.WorkAttemptIdentity,
) (workexecution.Operation, error) {
	return resolver.operation, nil
}

func (resolver *credentialRoutingResolver) ResolveWorkSecretSlots(context.Context, agentregistration.WorkAuthorization,
	*agentpb.WorkAttemptIdentity, uint32,
) (*agentpb.BackupWorkInput, map[agentpb.BackupSecretSlotPurpose][]byte, error) {
	resolver.backupCalls++
	return nil, nil, resolver.err
}

func (resolver *credentialRoutingResolver) ResolveInstanceRestoreWorkSecretSlots(context.Context,
	agentregistration.WorkAuthorization, *agentpb.WorkAttemptIdentity, uint32,
) (backup.InstanceRestoreSecretDelivery, error) {
	resolver.backingCalls++
	return backup.InstanceRestoreSecretDelivery{}, resolver.err
}

type unusedCredentialRoutingGrantOwner struct{ BackingChangeGrantOwner }

func (resolver *credentialRoutingResolver) UseMySQLCandidateBootstrap(
	context.Context,
	agentregistration.WorkAuthorization,
	*agentpb.BackingChangeMySQLBootstrapRequest,
	secretvalue.PlaintextConsumer,
) error {
	return resolver.err
}

func (resolver *credentialRoutingResolver) UseMySQLCandidateServingRoot(
	context.Context,
	agentregistration.WorkAuthorization,
	*agentpb.BackingChangeMySQLServingRootRequest,
	secretvalue.PlaintextConsumer,
) error {
	return resolver.err
}
