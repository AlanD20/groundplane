package backingchange

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/entrymaterialization"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/taskmaterialization"
	"github.com/AlanD20/groundplane/internal/infra/etcd/runtimeconfiguration"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func TestManagedPostgresConfigurationSelectsOnlyTheReviewedRetainedSource(t *testing.T) {
	at := time.Unix(1_800_000_000, 0).UTC()
	identifier := func(kind ids.Kind, name string) string { return ids.DeriveAt(kind, at, "managed-config", name) }
	environment, oldService := identifier(ids.KindEnvironment, "environment"), identifier(ids.KindService, "old")
	candidate := identifier(ids.KindService, "candidate")
	candidateName := "gp-db-instance-" + strings.ToLower(candidate)
	destination, err := entrymaterialization.GeneratedEnvDestination(environment, candidateName)
	if err != nil {
		t.Fatal(err)
	}
	content := []byte("example configuration marker")
	digest := sha256.Sum256(content)
	header, err := entrymaterialization.NewHeader(entrymaterialization.HeaderSpec{
		TaskID: identifier(
			ids.KindTask,
			"new task",
		), StepID: identifier(ids.KindStep, "managed restore file"), EnvironmentID: environment,
		Generation: 2, Destination: destination, ServiceID: candidate, ServiceName: candidateName,
		OutputKind: entrymaterialization.OutputGeneratedEnv, Mode: entrymaterialization.ModePrivate, Length: uint64(len(content)), Digest: digest,
	})
	if err != nil {
		t.Fatal(err)
	}
	oldName := "gp-db-instance-" + strings.ToLower(oldService)
	oldDestination, err := entrymaterialization.GeneratedEnvDestination(environment, oldName)
	if err != nil {
		t.Fatal(err)
	}
	materializationID := identifier(ids.KindConfig, "retained file")
	value := taskmaterialization.EntryValueReference{EntryID: identifier(ids.KindEnvEntry, "password"),
		ValueGenerationID: identifier(
			ids.KindConfig,
			"password generation",
		), Storage: taskmaterialization.EntryValueStorageSecret}
	initial := taskmaterialization.Record{
		StepID:            identifier(ids.KindStep, "old provision file"),
		MaterializationID: materializationID,
		EnvironmentID:     environment,
		Destination:       oldDestination,
		ServiceID:         oldService,
		ServiceName:       oldName,
		OutputKind:        taskmaterialization.OutputGeneratedEnvironment,
		Mode:              uint32(header.Mode()),
		Length:            header.Length(),
		SHA256:            hex.EncodeToString(digest[:]),
		Source: taskmaterialization.Source{Kind: taskmaterialization.SourceGeneratedEnvironment,
			GeneratedEnvironment: &taskmaterialization.GeneratedEnvironmentValueReference{FormatVersion: 1,
				Values: []taskmaterialization.GeneratedEnvironmentEntryReference{
					{Name: "POSTGRES_PASSWORD", Value: value},
				}}},
	}
	review := &agentpb.MaterializeFile{MaterializationId: materializationID}
	snapshot := runtimeconfiguration.Snapshot{
		EnvironmentID: environment,
		Generation:    1,
		Files:         []taskmaterialization.Record{initial},
	}
	selected, err := selectManagedPostgresConfiguration(snapshot, header, review)
	if err != nil || selected.StepID != header.StepID() || selected.Destination != destination ||
		selected.ServiceID != candidate ||
		selected.Source.GeneratedEnvironment.Values[0].Value != value {
		t.Fatalf("exact retained source did not rebind to the reviewed candidate: %+v, %v", selected, err)
	}
	for name, alteration := range map[string]func(*runtimeconfiguration.Snapshot){
		"hash changed":     func(s *runtimeconfiguration.Snapshot) { s.Files[0].SHA256 = strings.Repeat("1", 64) },
		"wrong path":       func(s *runtimeconfiguration.Snapshot) { s.Files[0].Destination = destination },
		"duplicate source": func(s *runtimeconfiguration.Snapshot) { s.Files = append(s.Files, s.Files[0]) },
		"generation raced": func(s *runtimeconfiguration.Snapshot) { s.Generation = header.Generation() },
	} {
		t.Run(name, func(t *testing.T) {
			altered := snapshot
			altered.Files = []taskmaterialization.Record{initial}
			alteration(&altered)
			if result, err := selectManagedPostgresConfiguration(altered, header, review); err == nil ||
				result.Source.GeneratedEnvironment != nil {
				t.Fatalf("unsafe source was selected: %v", err)
			}
		})
	}
}
