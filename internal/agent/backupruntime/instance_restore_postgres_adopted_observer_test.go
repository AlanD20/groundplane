package backupruntime

import (
	"context"
	"crypto/sha256"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/pginstancebackup"
)

func TestInterruptedAdoptedReadbackRejectsRacingStorageAndRuntime(t *testing.T) {
	for _, variant := range []string{"exact", "prior changed", "adoption changed", "helper is candidate", "mounted prior"} {
		t.Run(variant, func(t *testing.T) {
			const original, helper = "original", "helper"
			prior := workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("d", 64)}
			volume := ids.New(ids.KindVolume)
			adopted := pginstancebackup.RestoreCandidateTransfer{
				VolumeID:     volume,
				DockerVolume: "gp_vol_" + strings.ToLower(volume),
				DataDevice:   1,
				DataInode:    20,
			}
			dormant := executionplan.DormantBackingCandidate{
				Input:       prior,
				ArtifactID:  ids.New(ids.KindConfig),
				ContainerID: strings.Repeat("a", 64),
				LocalImageID: "sha256:" + strings.Repeat(
					"b",
					64,
				),
				ConfigSHA256:   sha256.Sum256([]byte("fixture Compose hash")),
				DataVolumeID:   adopted.VolumeID,
				DataDockerName: adopted.DockerVolume,
				DataDevice:     adopted.DataDevice,
				DataInode:      adopted.DataInode,
			}
			helperID := helper
			if variant == "helper is candidate" {
				helperID = dormant.ContainerID
			}
			priorData := backingchange.PostgresStorageIdentity{Device: 1, Inode: 21}
			if variant == "mounted prior" {
				priorData.Inode = adopted.DataInode
			}
			var priorReads, transferReads int
			got, err := confirmInterruptedAdoptedPostgresCandidate(t.Context(), prior, original, helperID,
				func(context.Context) (backingchange.PostgresStorageIdentity, error) {
					priorReads++
					current := priorData
					if priorReads == 2 && variant == "prior changed" {
						current.Inode++
					}
					return current, nil
				}, func(context.Context) (pginstancebackup.RestoreCandidateTransfer, error) {
					transferReads++
					current := adopted
					if transferReads == 2 && variant == "adoption changed" {
						current.DataInode++
					}
					return current, nil
				}, func(context.Context, pginstancebackup.RestoreCandidateTransfer) (executionplan.DormantBackingCandidate, error) {
					return dormant, nil
				})
			if variant == "exact" {
				if err != nil || got.Dormant != dormant || got.PriorData != priorData || got.PriorReference != prior ||
					got.Unadopted ||
					priorReads != 2 ||
					transferReads != 2 {
					t.Fatalf("expected exact adoption readback, got %+v: %v", got, err)
				}
			} else if err == nil || got != (InterruptedAdoptedPostgresObservation{}) {
				t.Fatalf("unsafe partial adoption yielded a result: %+v: %v", got, err)
			}
		})
	}
}
