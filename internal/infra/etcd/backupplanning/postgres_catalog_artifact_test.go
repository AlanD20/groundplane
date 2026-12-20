package backupplanning

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingpostgresruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/serviceruntimerecord"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestPostgresCatalogArtifactUsesExactAcknowledgedBytesAndServingHost(t *testing.T) {
	_, _, target, _ := postgresReplacementFixture(t)
	raw := []byte("the stored exact private artifact")
	digest := sha256.Sum256(raw)
	target.Predecessor.AppliedArtifactSHA256 = hex.EncodeToString(digest[:])
	serving := target.Predecessor.Target
	host := target.Predecessor.HostID
	record := backingpostgresruntime.Record{
		EnvironmentID: serving.EnvironmentID,
		ServiceID:     serving.ServiceID,
		LocalImageID:  serving.ImageID,
		Artifact:      raw,
		Deployment:    &serviceruntimerecord.Acknowledgement{Executor: workexecution.Identity{HostID: host}},
	}
	request := executionplan.PostgresRecoveryCatalogRequest{Target: target}
	artifact, err := exactAcknowledgedPostgresCatalogBytes(record, host, request)
	if err != nil || !bytes.Equal(artifact, raw) {
		t.Fatalf("the exact native bytes did not reopen: %v", err)
	}
	clear(artifact)
	if bytes.Equal(raw, artifact) {
		t.Fatal("the opened private bytes aliased the acknowledged record")
	}
	if _, err := exactAcknowledgedPostgresCatalogBytes(record, ids.New(ids.KindHost), request); err == nil {
		t.Fatal("another Host opened the acknowledged artifact")
	}
	record.Artifact = []byte("same owner but another acknowledged artifact")
	if _, err := exactAcknowledgedPostgresCatalogBytes(record, host, request); err == nil {
		t.Fatal("another artifact for the same owner was accepted")
	}
}

func TestPostgresCatalogArtifactUsesPublishedRuntimeChangeBootAndVolume(t *testing.T) {
	_, _, target, _ := postgresReplacementFixture(t)
	prior := target.Predecessor
	serving := prior.Target
	serving.RestartPolicy = backingchange.RestartPolicy{Name: "unless-stopped"}
	dockerVolume := "gp_vol_" + strings.ToLower(serving.DataVolumeID)
	applied := &agentpb.ComposeArtifact{
		ArtifactId:          prior.AppliedArtifactID,
		AuthorizedVolumeDir: prior.AuthorizedVolumeDirectory,
		Services: []*agentpb.ComposeService{
			{ServiceId: serving.ServiceID, ComposeName: serving.ComposeName},
		},
		Volumes: []*agentpb.ComposeVolume{
			{VolumeId: serving.DataVolumeID, ComposeName: serving.DataVolumeKey, DockerName: dockerVolume},
		},
	}
	raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(applied)
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(raw)
	prior.AppliedArtifactSHA256, prior.Target = hex.EncodeToString(digest[:]), serving
	proof := &environmentprojection.BackingPostgresRuntimeChangeReceipt{
		Plan: backingchange.Plan{
			ID:              serving.AppliedPlanID,
			Mode:            backingchange.Direct,
			Operation:       backingchange.ChangeRuntime,
			BackingProject:  serving.ProjectID,
			Environment:     serving.EnvironmentID,
			Service:         serving.ServiceID,
			CandidateVolume: serving.DataVolumeID,
		},
		Restarted: executionplan.PostgresReplicationReplacementRestarted{Policy: serving.RestartPolicy,
			Serving: executionplan.PostgresServingObservation{Candidate: executionplan.StartedBackingPostgresCandidate{
				StartedAt: serving.StartedAt,
				Prepared: executionplan.DormantBackingCandidate{
					ContainerID:    serving.ContainerID,
					LocalImageID:   serving.ImageID,
					ArtifactID:     prior.AppliedArtifactID,
					DataVolumeID:   serving.DataVolumeID,
					DataDockerName: dockerVolume,
				},
			}}},
	}
	proof.RestartGrant.OriginalGrant.Basis.Fence.Intent.Binding.Serving.Network = prior.ConsumerNetworkID
	record := backingpostgresruntime.Record{
		EnvironmentID: serving.EnvironmentID,
		ServiceID:     serving.ServiceID,
		LocalImageID:  serving.ImageID,
		Artifact:      raw,
		RuntimeChange: &environmentprojection.BackingRuntimeReceipt{
			Attempt:          workexecution.Attempt{Executor: workexecution.Identity{HostID: prior.HostID}},
			RenderGeneration: serving.RenderGeneration, ArtifactSHA256: prior.AppliedArtifactSHA256, RuntimeChange: proof,
		},
	}
	request := executionplan.PostgresRecoveryCatalogRequest{
		Target: executionplan.PostgresRecoveryCatalogTarget{Predecessor: prior},
	}
	opened, err := exactAcknowledgedPostgresCatalogBytes(record, prior.HostID, request)
	if err != nil || !bytes.Equal(opened, raw) {
		t.Fatalf("the acknowledged replacement did not reopen: %v", err)
	}
	if _, err := exactAcknowledgedPostgresCatalogBytes(record, ids.New(ids.KindHost), request); err == nil {
		t.Fatal("another Host opened the replacement's exact artifact")
	}
	for _, trial := range []struct {
		name   string
		change func(*backingchange.DirectPredecessor)
	}{
		{"previous boot", func(value *backingchange.DirectPredecessor) {
			value.Target.StartedAt = value.Target.StartedAt.Add(-time.Second)
		}},
		{"another container", func(value *backingchange.DirectPredecessor) { value.Target.ContainerID = strings.Repeat("c", 64) }},
		{"another local image", func(value *backingchange.DirectPredecessor) {
			value.Target.ImageID = "sha256:" + strings.Repeat("c", 64)
		}},
		{"another artifact", func(value *backingchange.DirectPredecessor) { value.AppliedArtifactID = ids.New(ids.KindConfig) }},
		{"another retained directory", func(value *backingchange.DirectPredecessor) { value.AuthorizedVolumeDirectory += "-other" }},
		{"another volume key", func(value *backingchange.DirectPredecessor) { value.Target.DataVolumeKey = "other" }},
		{"staged restart policy", func(value *backingchange.DirectPredecessor) { value.Target.RestartPolicy.Name = "no" }},
	} {
		t.Run(trial.name, func(t *testing.T) {
			changed := request
			trial.change(&changed.Target.Predecessor)
			if _, err := exactAcknowledgedPostgresCatalogBytes(record, prior.HostID, changed); err == nil {
				t.Fatal("foreign process or retained artifact provenance was accepted")
			}
		})
	}
	restoredStart := serving.StartedAt.Add(time.Minute)
	record.Restoral = &backingpostgresruntime.Restoral{Predecessor: prior,
		Original: executionplan.PostgresRollbackStartedRuntime{
			ContainerID: serving.ContainerID,
			StartedAt:   restoredStart,
		}}
	if _, err := exactAcknowledgedPostgresCatalogBytes(record, prior.HostID, request); err == nil {
		t.Fatal("the boot superseded by Restoral still received the catalog artifact")
	}
	request.Target.Predecessor.Target.StartedAt = restoredStart
	if _, err := exactAcknowledgedPostgresCatalogBytes(record, prior.HostID, request); err != nil {
		t.Fatalf("the current Restoral boot did not reopen its retained runtime-change artifact: %v", err)
	}
}
