package backingaccess

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/postgrescandidateaccess"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

func TestPostgresRestoreProbeRequiresCompleteReviewedAccessAndUnchangedEndpoint(t *testing.T) {
	expected := restoreProbeObservation(t)
	makeCredential := func(prefix string) postgrescandidateaccess.Credential {
		id := ids.New(ids.KindAttach)
		name := prefix + "_" + strings.ToLower(strings.TrimPrefix(id, "att_")[10:16])
		return postgrescandidateaccess.Credential{
			Generation: postgrescandidateaccess.Generation{AttachID: id, Revision: 9,
				CiphertextSHA256: strings.Repeat("a", 64)},
			Role:     name,
			Database: name,
		}
	}
	first, second := makeCredential("api"), makeCredential("worker")
	sorted := []postgrescandidateaccess.Credential{first, second}
	slices.SortFunc(sorted, func(a, b postgrescandidateaccess.Credential) int {
		return strings.Compare(a.Generation.AttachID, b.Generation.AttachID)
	})
	first, second = sorted[0], sorted[1]
	first.GrantAttachIDs = []string{second.Generation.AttachID}
	alias := ids.New(ids.KindAttach)
	review := postgrescandidateaccess.Review{Closure: expected.Candidate.Prepared.Input,
		Credentials: []postgrescandidateaccess.Credential{first, second},
		Consumers: []postgrescandidateaccess.Consumer{
			{AttachID: first.Generation.AttachID, CredentialAttachID: first.Generation.AttachID},
			{AttachID: second.Generation.AttachID, CredentialAttachID: second.Generation.AttachID},
			{AttachID: alias, CredentialAttachID: first.Generation.AttachID},
		}}
	slices.SortFunc(
		review.Consumers,
		func(a, b postgrescandidateaccess.Consumer) int { return strings.Compare(a.AttachID, b.AttachID) },
	)
	reviewRef, err := postgrescandidateaccess.CaptureReview(ids.New(ids.KindPlan), review)
	if err != nil {
		t.Fatal(err)
	}
	password := []byte(base64.RawURLEncoding.EncodeToString(make([]byte, 32)))
	for _, mode := range []string{"exact", "changed endpoint", "missing access"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			observations := 0
			observe := func(context.Context) (executionplan.PostgresServingObservation, error) {
				observations++
				next := expected
				next.ObservedAt = expected.ObservedAt.Add(time.Duration(observations) * time.Millisecond)
				if mode == "changed endpoint" && observations == 2 {
					next.Candidate.EndpointID = strings.Repeat("9", 64)
				}
				return next, nil
			}
			var requested []postgrescandidateaccess.Generation
			use := func(_ context.Context, generation postgrescandidateaccess.Generation, consume func([]byte) error) error {
				requested = append(requested, generation)
				// Exercise a misbehaving source that drops a probe failure.
				_ = consume(password)
				return nil
			}
			var observed []postgrescandidateaccess.ServingTarget
			probe := func(_ context.Context, serving executionplan.PostgresServingObservation, check postgrescandidateaccess.ServingTarget,
				_ []byte,
			) error {
				if serving.Candidate != expected.Candidate {
					t.Fatal("probe changed the serving candidate")
				}
				observed = append(observed, check)
				if mode == "missing access" && check.Role == first.Role && check.Database == second.Database {
					return errors.New("reviewed grant did not authenticate")
				}
				return nil
			}
			result, err := observePostgresRestoreAccess(ctx, expected, reviewRef, review, observe, use, probe)
			if mode != "exact" {
				if err == nil || result.CheckCount != 0 {
					t.Fatalf("changed or incomplete access produced serving evidence: %#v, %v", result, err)
				}
				return
			}
			want := []postgrescandidateaccess.ServingTarget{
				{Generation: first.Generation, Role: first.Role, Database: first.Database},
				{Generation: first.Generation, Role: first.Role, Database: second.Database},
				{Generation: second.Generation, Role: second.Role, Database: second.Database},
			}
			if err != nil || result.CheckCount != len(want) || !slices.Equal(observed, want) ||
				!slices.Equal(requested, []postgrescandidateaccess.Generation{first.Generation, second.Generation}) {
				t.Fatalf("complete reviewed access was not checked once per credential owner: %#v, %v", result, err)
			}
		})
	}
}

func TestPostgresRestoreProbeRejectsSubstitutedSQLIdentity(t *testing.T) {
	expected := restoreProbeObservation(t)
	check := postgrescandidateaccess.ServingTarget{Role: "api_5d3f9a", Database: "worker_tsv4rr"}
	exact := [][]byte{[]byte(expected.Candidate.Address), []byte("5432"), []byte("160013"),
		[]byte(
			expected.PostmasterStartedAt.Format(time.RFC3339Nano),
		), []byte(check.Role), []byte(check.Role), []byte(check.Database)}
	if !matchesPostgresRestoreAccessRow(expected, check, exact) {
		t.Fatal("exact serving SQL identity was rejected")
	}
	for index := range exact {
		foreign := slices.Clone(exact)
		foreign[index] = []byte("foreign")
		if matchesPostgresRestoreAccessRow(expected, check, foreign) {
			t.Fatalf("probe accepted a substituted SQL identity field %d", index)
		}
	}
}

func restoreProbeObservation(t *testing.T) executionplan.PostgresServingObservation {
	t.Helper()
	started := time.Now().UTC().Truncate(time.Microsecond)
	network, err := networkname.New(ids.New(ids.KindNetwork))
	if err != nil {
		t.Fatal(err)
	}
	volume := ids.New(ids.KindVolume)
	return executionplan.PostgresServingObservation{ServerVersion: "16.13", ObservedAt: started.Add(time.Second),
		PostmasterStartedAt: started, Candidate: executionplan.StartedBackingPostgresCandidate{StartedAt: started, Network: network,
			NetworkID: strings.Repeat("a", 64), EndpointID: strings.Repeat("b", 64), Address: "172.20.0.2",
			Prepared: executionplan.DormantBackingCandidate{
				Input: workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("c", 64)},
				ArtifactID: ids.New(
					ids.KindConfig,
				), ContainerID: strings.Repeat("d", 64), LocalImageID: "sha256:" + strings.Repeat("e", 64),
				ConfigSHA256: sha256.Sum256([]byte("exact config")), DataVolumeID: volume,
				DataDockerName: "gp_vol_" + strings.ToLower(volume), DataDevice: 1, DataInode: 2,
			}}}
}
