package composehelper

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
)

func TestPostgresRollbackOriginalReadbackRequiresLocalConfigAndLocalImage(t *testing.T) {
	for _, variant := range []string{"exact", "stale configuration", "changed image", "missing image"} {
		t.Run(variant, func(t *testing.T) {
			spec, expected, configHash := dormantPostgresFixture()
			spec.artifact.Services = append(spec.artifact.Services, spec.service)
			labelHash, localImage := hex.EncodeToString(configHash[:]), spec.image
			if variant == "stale configuration" {
				labelHash = strings.Repeat("d", 64)
			}
			if variant == "changed image" {
				localImage = "sha256:" + strings.Repeat("a", 64)
			}
			commands := runner.NewFake()
			commands.RunFunc = func(_ context.Context, options runner.RunCmdOpts) (runner.Result, error) {
				if options.Dir != "/" || options.Name != DockerExecutable || !options.ReplaceEnv {
					t.Fatalf("unconfined command: %+v", options)
				}
				switch options.Args[0] {
				case "compose":
					args := strings.Join(options.Args, " ")
					if strings.HasSuffix(args, "config --format json") {
						return runner.Result{Stdout: []byte(`{"services":{}}`)}, nil
					}
					if strings.HasSuffix(args, "config --hash "+spec.service.ComposeName) {
						return runner.Result{
							Stdout: []byte(spec.service.ComposeName + " " + hex.EncodeToString(configHash[:])),
						}, nil
					}
				case "container":
					if options.Args[1] == "inspect" && options.Args[len(options.Args)-1] == expected.ID {
						return runner.Result{
							Stdout: []byte(
								fmt.Sprintf(`{"id":%q,"image":%q,"hash":%q}`, expected.ID, localImage, labelHash),
							),
						}, nil
					}
				case "image":
					if options.Args[1] == "inspect" && options.Args[len(options.Args)-1] == spec.image {
						if variant == "missing image" {
							return runner.Result{ExitCode: 1}, nil
						}
						return runner.Result{Stdout: []byte(spec.image + "\n")}, nil
					}
				}
				t.Fatalf("unexpected command: %v", options.Args)
				return runner.Result{}, nil
			}
			image, err := readPostgresRollbackOriginalImage(t.Context(), postgresRollbackAgentRunner{commands},
				backingchange.FenceTarget{ContainerID: expected.ID, ImageID: spec.image}, spec.artifact)
			if variant == "exact" && (err != nil || image != spec.image) ||
				variant != "exact" && (err == nil || image != "") {
				t.Fatalf("image proof = %q, %v", image, err)
			}
		})
	}
}

func TestPostgresRollbackOriginalReadsBothFencesAroundConfiguration(t *testing.T) {
	at := time.Now().UTC()
	fenced := PostgresRollbackFencedPair{
		Original: backingfence.Observation{ContainerID: strings.Repeat("a", 64), Status: backingfence.Exited,
			StartedAt: at, FinishedAt: at.Add(time.Second), RestartDisabled: true},
		Candidate: backingfence.Observation{ContainerID: strings.Repeat("b", 64), Status: backingfence.Exited,
			StartedAt: at.Add(time.Minute), FinishedAt: at.Add(2 * time.Minute), RestartDisabled: true},
		OriginalData: backingchange.PostgresStorageIdentity{
			Device: 1,
			Inode:  2,
		},
		CandidateData: backingchange.PostgresStorageIdentity{Device: 1, Inode: 3},
	}
	for _, changesDuringRead := range []bool{false, true} {
		actual := fenced
		reads := 0
		proof, err := reinspectPostgresRollbackOriginal(t.Context(), fenced, postgresRollbackOriginalReadbacks{
			pair: func(context.Context) (PostgresRollbackFencedPair, error) { reads++; return actual, nil },
			image: func(context.Context) (string, error) {
				if reads != 1 {
					t.Fatal("configuration read was not bracketed by the runtime observations")
				}
				if changesDuringRead {
					actual.OriginalData.Inode++
				}
				return "sha256:" + strings.Repeat("c", 64), nil
			},
			topology: func(context.Context) error { return nil },
		}, strings.Repeat("d", 64))
		if changesDuringRead && (err == nil || proof.OriginalImageID != "") ||
			!changesDuringRead &&
				(err != nil || proof.PostgresRollbackFencedPair != fenced || proof.OriginalArtifactSHA256 == "") || reads != 2 {
			t.Fatalf("mixed generations or lost observation: %+v, %v, %d reads", proof, err, reads)
		}
	}
}

func TestPostgresRollbackOriginalTopologyRejectsThirdWriterAndVolumeAliases(t *testing.T) {
	oldID, newID, agentID := strings.Repeat("a", 64), strings.Repeat("b", 64), strings.Repeat("c", 64)
	oldVolume := postgresRollbackVolume{Name: "old", Device: "/gp/vol/env/old", Mountpoint: "/docker/volumes/old/_data"}
	newVolume := postgresRollbackVolume{Name: "new", Device: "/gp/vol/env/new", Mountpoint: "/docker/volumes/new/_data"}
	original := backingchange.FenceTarget{
		ContainerID:   oldID,
		ProjectID:     "backing-project",
		EnvironmentID: "backing-env",
		ServiceID:     "backing-service",
	}
	candidate := StartedPostgresRestore{
		Prepared:  DormantPostgresRestore{ContainerID: newID},
		NetworkID: "backing-network",
	}
	observer := postgresRollbackObserver{
		ContainerID: agentID,
		AgentID:     "agent-id",
		Hostname:    agentID[:12],
		Image:       "pinned-agent",
		VolumeRoot:  "/gp/vol",
	}
	agentRecord := fmt.Sprintf(
		`{"ID":%q,"Name":"/groundplane-agent","AgentID":"agent-id","Hostname":%q,"Image":"pinned-agent",
	"Mode":"host","Kind":"agent","Managed":"true","Running":true,"Mounts":[{"Source":"/gp/vol","Destination":"/gp/vol","Type":"bind","RW":true}]}`,
		agentID,
		observer.Hostname,
	)
	for _, test := range []struct{ name, attributes string }{
		{"unrelated consumer", `"Name":"/application","Networks":{"zone":{"NetworkID":"backing-network"}}`},
		{"unexpected owned sibling", `"EnvironmentID":"backing-env"`},
		{"stable alias collision", `"Networks":{"zone":{"Aliases":["` + backingendpoint.New(original.ServiceID) + `"]}}`},
		{"writable original path", `"Mounts":[{"Source":"/gp/vol/env/old/data","RW":true}]`},
		{"candidate Docker bind alias", `"Mounts":[{"Source":"/docker/volumes/new/_data","RW":true}]`},
	} {
		t.Run(test.name, func(t *testing.T) {
			thirdID := strings.Repeat("d", 64)
			var other, agent postgresRollbackTopologyMember
			if err := json.Unmarshal([]byte(fmt.Sprintf(`{"ID":%q,%s}`, thirdID, test.attributes)), &other); err != nil {
				t.Fatal(err)
			}
			if err := json.Unmarshal([]byte(agentRecord), &agent); err != nil {
				t.Fatal(err)
			}
			members := []postgresRollbackTopologyMember{{ID: oldID}, {ID: newID}, agent, other}
			err := validatePostgresRollbackTopology(
				[]string{oldID, newID, agentID, thirdID},
				members,
				original,
				candidate,
				"zone",
				oldVolume,
				newVolume,
				observer,
				nil,
			)
			if (err == nil) != (test.name == "unrelated consumer") {
				t.Fatalf("topology read result = %v", err)
			}
		})
	}
}
