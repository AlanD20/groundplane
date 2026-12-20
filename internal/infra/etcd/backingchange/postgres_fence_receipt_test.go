package backingchange

import (
	"slices"
	"strings"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
)

func TestPostgresMissingPredecessorCensusExemptsOnlyTheVerifiedDormantCandidate(t *testing.T) {
	t.Parallel()
	candidate := executionplan.DormantBackingCandidate{
		ContainerID: strings.Repeat("a", 64), DataVolumeID: ids.New(ids.KindVolume),
	}
	absence := &change.DirectPredecessorAbsence{
		ProjectID: ids.New(
			ids.KindProject,
		), EnvironmentID: ids.New(ids.KindEnvironment), ServiceID: ids.New(ids.KindService),
		ConsumerNetworkID: ids.New(ids.KindNetwork), ConsumerDockerID: strings.Repeat("f", 64),
		PriorRuntime:   &change.AbsentRuntimeLineage{ContainerID: strings.Repeat("d", 64)},
		RetainedVolume: &change.RetainedPredecessorVolume{ID: ids.New(ids.KindVolume)},
	}
	prior := executionplan.BackingInstancePriorProof{Absence: absence}
	volumes := []string{candidate.DataVolumeID, absence.RetainedVolume.ID}
	slices.Sort(volumes)
	proof := PostgresFenceAbsence{
		ProjectID: absence.ProjectID, EnvironmentID: absence.EnvironmentID, ServiceID: absence.ServiceID,
		PriorContainerID: absence.PriorRuntime.ContainerID, ConsumerNetworkID: absence.ConsumerNetworkID,
		ConsumerDockerID: absence.ConsumerDockerID, DormantCandidateID: candidate.ContainerID,
		CheckedConsumerIDs: []string{strings.Repeat("b", 64), strings.Repeat("c", 64)},
		ObservedVolumeIDs:  volumes,
	}
	request := PostgresFenceReceiptRequest{Absence: &proof}
	if err := validatePostgresFenceObservation(request, prior, candidate, postgresFenceActions{}, time.Time{}); err != nil {
		t.Fatal(err)
	}
	for _, invalid := range []struct {
		name   string
		change func(*PostgresFenceAbsence)
	}{
		{"bare container absence", func(proof *PostgresFenceAbsence) {
			*proof = PostgresFenceAbsence{PriorContainerID: proof.PriorContainerID}
		}},
		{"absent scoped bridge with reported members", func(proof *PostgresFenceAbsence) { proof.ConsumerDockerID = "" }},
		{"wrong dormant candidate", func(proof *PostgresFenceAbsence) { proof.DormantCandidateID = strings.Repeat("e", 64) }},
		{"former primary as a consumer", func(proof *PostgresFenceAbsence) { proof.CheckedConsumerIDs = []string{proof.PriorContainerID} }},
		{"dormant candidate as active bridge consumer", func(proof *PostgresFenceAbsence) { proof.CheckedConsumerIDs = []string{candidate.ContainerID} }},
		{"unknown data volume", func(proof *PostgresFenceAbsence) {
			proof.ObservedVolumeIDs = []string{candidate.DataVolumeID, ids.New(ids.KindVolume)}
			slices.Sort(proof.ObservedVolumeIDs)
		}},
		{"missing dormant candidate volume", func(proof *PostgresFenceAbsence) { proof.ObservedVolumeIDs = []string{absence.RetainedVolume.ID} }},
	} {
		t.Run(invalid.name, func(t *testing.T) {
			altered := proof
			invalid.change(&altered)
			if err := validatePostgresFenceObservation(PostgresFenceReceiptRequest{Absence: &altered}, prior, candidate,
				postgresFenceActions{}, time.Time{}); err == nil {
				t.Fatal("census accepted incomplete or conflicting identity")
			}
		})
	}
}
