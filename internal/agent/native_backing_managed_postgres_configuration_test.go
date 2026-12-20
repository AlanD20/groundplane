package agent

import (
	"bytes"
	"context"
	"io"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/entrymaterialization"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestManagedRestoreGeneratedFileOpensOnlyExactCapturedContent(t *testing.T) {
	expected := []byte("CONFIG=value\n")
	env, service := ids.New(ids.KindEnvironment), ids.New(ids.KindService)
	const name = "gp-db-instance-candidate"
	path, err := entrymaterialization.GeneratedEnvDestination(env, name)
	if err != nil {
		t.Fatal(err)
	}
	digest := entrymaterialization.DigestBytes(expected)
	header, err := entrymaterialization.NewHeader(entrymaterialization.HeaderSpec{
		TaskID: ids.New(ids.KindTask), StepID: ids.New(ids.KindStep), EnvironmentID: env,
		Generation: 7, Destination: path, ServiceID: service, ServiceName: name,
		OutputKind: entrymaterialization.OutputGeneratedEnv, Mode: entrymaterialization.ModePrivate,
		Length: uint64(len(expected)), Digest: digest,
	})
	if err != nil {
		t.Fatal(err)
	}
	request := &agentpb.BackingProvisionFileRequest{
		Attempt:     &agentpb.WorkAttemptIdentity{TaskId: header.TaskID(), AttemptId: ids.New(ids.KindAttempt)},
		StageId:     header.StepID(),
		Destination: header.Destination(),
	}
	reference := &agentpb.WorkConfigurationReference{ConfigurationId: ids.New(ids.KindPlan), EnvironmentId: env,
		Generation: header.Generation(), Sha256: digest[:]}
	file := &agentpb.MaterializeFile{ArtifactId: ids.New(ids.KindConfig), MaterializationId: ids.New(ids.KindConfig),
		EnvironmentId: env, Destination: path, ServiceId: service, ServiceName: name, Mode: uint32(header.Mode()),
		Length: header.Length(), Sha256: digest[:], OutputKind: agentpb.MaterializationOutputKind_MATERIALIZATION_OUTPUT_KIND_GENERATED_ENV}
	for _, trial := range []struct {
		name   string
		change func(*agentpb.BackingProvisionFileDelivery)
		cancel bool
	}{
		{name: "exact reviewed file"},
		{name: "another attempt", change: func(delivery *agentpb.BackingProvisionFileDelivery) {
			delivery.Attempt.AttemptId = ids.New(ids.KindAttempt)
		}},
		{name: "another stage", change: func(delivery *agentpb.BackingProvisionFileDelivery) { delivery.StageId = ids.New(ids.KindStep) }},
		{name: "other captured configuration", change: func(delivery *agentpb.BackingProvisionFileDelivery) {
			delivery.Configuration.Generation++
		}},
		{name: "changed descriptor", change: func(delivery *agentpb.BackingProvisionFileDelivery) { delivery.File.Mode = 0644 }},
		{name: "wrong content with the same length", change: func(delivery *agentpb.BackingProvisionFileDelivery) {
			delivery.Content[0] ^= 1
		}},
		{name: "already cancelled", cancel: true},
	} {
		t.Run(trial.name, func(t *testing.T) {
			raw := bytes.Clone(expected)
			delivery := &agentpb.BackingProvisionFileDelivery{
				Attempt:       proto.CloneOf(request.Attempt),
				StageId:       request.StageId,
				Configuration: proto.CloneOf(reference),
				File:          proto.CloneOf(file),
				Content:       raw,
			}
			if trial.change != nil {
				trial.change(delivery)
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if trial.cancel {
				cancel()
			}
			source, err := openManagedPostgresGeneratedFile(ctx, request, header, reference, file, delivery)
			if trial.change == nil && !trial.cancel {
				if err != nil {
					t.Fatal(err)
				}
				prefix := make([]byte, 3)
				if _, err := io.ReadFull(source, prefix); err != nil || !bytes.Equal(prefix, expected[:3]) {
					t.Fatalf("read returned different approved content: %v", err)
				}
				if err := source.Close(); err != nil {
					t.Fatal(err)
				}
			} else if err == nil || source != nil {
				t.Fatal("foreign or cancelled delivery transferred content")
			}
			if delivery.Content != nil || !bytes.Equal(raw, make([]byte, len(raw))) {
				t.Fatal("transient file buffer was not cleared")
			}
		})
	}
}
