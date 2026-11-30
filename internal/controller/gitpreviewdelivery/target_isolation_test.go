package gitpreviewdelivery

import (
	"testing"

	"github.com/AlanD20/groundplane/internal/common/entrymaterialization"
	"github.com/AlanD20/groundplane/internal/controller/previewruntime"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/taskmaterialization"
	"github.com/AlanD20/groundplane/internal/controller/environmentfile"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	composetypes "github.com/compose-spec/compose-go/v2/types"
)

func TestPreviewRuntimeRejectsForeignConfiguration(t *testing.T) {
	env := ids.New(ids.KindEnvironment)
	generated := environmentfile.EnvFileName(env)
	file := taskmaterialization.Record{
		EnvironmentID: env, Destination: generated, OutputKind: taskmaterialization.OutputGeneratedEnvironment,
		Mode: uint32(entrymaterialization.ModePrivate),
		Source: taskmaterialization.Source{Kind: taskmaterialization.SourceGeneratedEnvironment,
			GeneratedEnvironment: &taskmaterialization.GeneratedEnvironmentValueReference{FormatVersion: 1}},
	}
	if previewruntime.ValidatePriorFiles(t.Context(), nil, []taskmaterialization.Record{file}, env, "", 1, nil) != nil {
		t.Fatal("native empty environment file was rejected")
	}
	file.Source.GeneratedEnvironment.Values = []taskmaterialization.GeneratedEnvironmentEntryReference{{
		Name: "FOREIGN", Secret: &taskmaterialization.SecretValueReference{SecretID: ids.New(ids.KindSecret)},
	}}
	if previewruntime.ValidatePriorFiles(t.Context(), nil, []taskmaterialization.Record{file}, env, "", 1, nil) == nil {
		t.Fatal("preview capture admitted an unapproved runtime value")
	}
	service := composetypes.ServiceConfig{
		Name:     "preview",
		Networks: map[string]*composetypes.ServiceNetworkConfig{"preview": nil},
	}
	project := &composetypes.Project{Services: composetypes.Services{"preview": service},
		Networks: composetypes.Networks{"preview": {Internal: true}}}
	if !isolatedComposeProject(project, "", "") {
		t.Fatal("isolated Compose was rejected")
	}
	service.EnvFiles = []composetypes.EnvFile{{Path: "foreign.env", Required: true}}
	project.Services["preview"] = service
	if isolatedComposeProject(project, generated, "") {
		t.Fatal("preview capture admitted a foreign env file")
	}
}

func TestPreviewCaptureDoesNotMergeConflictingAuthority(t *testing.T) {
	good := keyvalue.Condition{Key: "/target", ModRevision: 4}
	if guards, err := uniqueTargetGuards([]keyvalue.Condition{good, good}); err != nil || len(guards) != 1 {
		t.Fatalf("equivalent guard comparison did not deduplicate: %v %v", guards, err)
	}
	if guards, err := uniqueTargetGuards([]keyvalue.Condition{good, {Key: good.Key, ModRevision: 5}}); err == nil ||
		len(guards) != 0 {
		t.Fatalf("conflicting guard accepted: %v %v", guards, err)
	}
}
