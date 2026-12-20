package attachremoval

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/attachments"
	backingrecords "github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/services"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestManagedPostgresDetachPreservesCapturedPrimary(t *testing.T) {
	input := newPostgresDetachPrimaryInput()
	primary := &agentpb.ManagedPostgresCommandPrimary{
		HostId: ids.New(ids.KindHost), ContainerId: strings.Repeat("a", 64),
		ServiceId: ids.New(ids.KindService), ImageId: "sha256:" + strings.Repeat("b", 64),
		ProjectId: input.Attach.BackingProjectID, EnvironmentId: input.Attach.BackingEnvironmentID,
		PlanId: ids.New(ids.KindPlan), RenderGeneration: 2, StartedAt: timestamppb.New(time.Now().UTC()),
	}
	input.ManagedPrimaryRevision = 12
	input.ManagedPrimary = marshalDetachPrimary(t, primary)
	actual, err := input.ManagedCommandPrimary()
	if err != nil || !proto.Equal(actual, primary) {
		t.Fatalf("the exact captured primary did not reopen: %v", err)
	}
	key := backingrecords.ManagedPostgresInstallationKey(input.Attach.BackingProjectID)
	read := detachPrimaryReader{&keyvalue.KeyValue{Key: key, ModRevision: 12}}
	conditions, err := ManagedPostgresPrimaryConditions(t.Context(), read, input, 25)
	if err != nil || len(conditions) != 1 || conditions[0] != (keyvalue.Condition{Key: key, ModRevision: 12}) {
		t.Fatalf("Detach did not seal the installation revision: %v, %v", conditions, err)
	}
	read.value.ModRevision = 21
	conditions, err = ManagedPostgresPrimaryConditions(t.Context(), read, input, 25)
	if kind, _ := errs.KindOf(err); kind != errs.KindStateConflict || len(conditions) != 0 {
		t.Fatalf("a promoted primary was accepted for the frozen input: %v, %v", conditions, err)
	}
	primary.EnvironmentId = ids.New(ids.KindEnvironment)
	input.ManagedPrimary = marshalDetachPrimary(t, primary)
	if _, err := input.ManagedCommandPrimary(); err == nil {
		t.Fatal("a foreign Backing Environment opened as the captured primary")
	}
}

func TestDirectPostgresDetachRequiresNoManagedInstallation(t *testing.T) {
	input := newPostgresDetachPrimaryInput()
	key := backingrecords.ManagedPostgresInstallationKey(input.Attach.BackingProjectID)
	conditions, err := ManagedPostgresPrimaryConditions(t.Context(), detachPrimaryReader{}, input, 20)
	if err != nil || len(conditions) != 1 || conditions[0] != (keyvalue.Condition{Key: key}) {
		t.Fatalf("Direct capture lost its absent installation guard: %v, %v", conditions, err)
	}
	read := detachPrimaryReader{&keyvalue.KeyValue{Key: key, ModRevision: 20}}
	conditions, err = ManagedPostgresPrimaryConditions(t.Context(), read, input, 20)
	if kind, _ := errs.KindOf(err); kind != errs.KindStateConflict || len(conditions) != 0 {
		t.Fatalf("a former Direct capture was accepted after Managed installation: %v, %v", conditions, err)
	}
}

type detachPrimaryReader struct{ value *keyvalue.KeyValue }

func (reader detachPrimaryReader) GetMany(
	_ context.Context,
	req keyvalue.GetManyRequest,
) (*keyvalue.GetManyResult, error) {
	return &keyvalue.GetManyResult{ReadRevision: req.Revision, Values: []*keyvalue.KeyValue{reader.value}}, nil
}

func newPostgresDetachPrimaryInput() Input {
	attachID := ids.New(ids.KindAttach)
	return Input{SnapshotRevision: 20, Attach: attachments.Record{
		ID: attachID, CredentialAttachID: attachID, Status: core.AttachReady,
		BackingProjectID: ids.New(ids.KindProject), BackingEnvironmentID: ids.New(ids.KindEnvironment),
		BackingServiceID: ids.New(ids.KindService),
	}, Backing: services.ServiceRecord{Desired: core.Service{
		Adapter: "postgres", Authentication: core.BackingAuthenticationUsernamePassword,
	}}}
}

func marshalDetachPrimary(t *testing.T, primary *agentpb.ManagedPostgresCommandPrimary) []byte {
	t.Helper()
	raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(primary)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}
