package agentchannel

import (
	"bytes"
	"context"
	"encoding/base64"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/controller/secretvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestMySQLBootstrapSenderDetachesBorrowedPasswordOnSuccessAndError(t *testing.T) {
	request := &agentpb.BackingChangeMySQLBootstrapRequest{Scope: &agentpb.BackingChangeLaunchRequest{
		Attempt: &agentpb.WorkAttemptIdentity{Deadline: timestamppb.New(time.Now().Add(time.Minute))},
	}}
	for _, tcase := range []struct {
		name   string
		failAt int
	}{{"sent", 0}, {"send failed", 1}} {
		t.Run(tcase.name, func(t *testing.T) {
			owner := &mysqlBootstrapRouteTestOwner{password: []byte(base64.RawURLEncoding.EncodeToString(
				make([]byte, executionplan.MySQLBootstrapEntropyBytes)))}
			server := &Server{backupWorkSecrets: owner}
			stream := &backupSecretSendStream{ctx: t.Context(), failAt: tcase.failAt}
			err := server.deliverAuthorizedMySQLBootstrap(
				t.Context(),
				stream,
				agentregistration.WorkAuthorization{},
				request,
			)
			if (err != nil) != (tcase.failAt != 0) || stream.calls != 1 {
				t.Fatalf("bootstrap delivery got error %v and %d sends", err, stream.calls)
			}
			if stream.retained[0].GetBackingChangeMysqlBootstrapDelivery().Password != nil ||
				!bytes.Equal(owner.password, make([]byte, len(owner.password))) {
				t.Fatal("sender retained its borrowed plaintext")
			}
			if len(stream.sent) > 0 {
				delivered := stream.sent[0].GetBackingChangeMysqlBootstrapDelivery()
				defer executionplan.ClearMySQLBootstrapDelivery(delivered)
				if !proto.Equal(delivered.Request, request) ||
					!executionplan.ValidMySQLBootstrapPassword(delivered.Password) {
					t.Fatal("serialized delivery lost its request or bootstrap password")
				}
			}
		})
	}
}

type mysqlBootstrapRouteTestOwner struct {
	BackupWorkSecretResolver
	password []byte
}

func (owner *mysqlBootstrapRouteTestOwner) UseMySQLCandidateBootstrap(
	_ context.Context,
	_ agentregistration.WorkAuthorization,
	_ *agentpb.BackingChangeMySQLBootstrapRequest,
	use secretvalue.PlaintextConsumer,
) error {
	defer clear(owner.password)
	return use(owner.password)
}
