package backup

import (
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/postgrescandidateaccess"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

func TestPostgresServingProbeMatrixRequiresEveryCurrentCredentialAndGrant(t *testing.T) {
	first, second := ids.New(ids.KindAttach), ids.New(ids.KindAttach)
	makeCredential := func(id, service string) postgrescandidateaccess.Credential {
		role := service + "_" + strings.ToLower(strings.TrimPrefix(id, "att_")[10:16])
		return postgrescandidateaccess.Credential{
			Generation: postgrescandidateaccess.Generation{
				AttachID:         id,
				Revision:         8,
				CiphertextSHA256: strings.Repeat("a", 64),
			},
			Role: role, Database: role,
		}
	}
	review := PostgresCandidateCredentialReview{Review: postgrescandidateaccess.Review{
		Closure: workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("b", 64)},
		Consumers: []postgrescandidateaccess.Consumer{
			{AttachID: first, CredentialAttachID: first}, {AttachID: second, CredentialAttachID: second},
		},
		Credentials: []postgrescandidateaccess.Credential{
			makeCredential(first, "app"),
			makeCredential(second, "worker"),
		},
	}}
	review.Review.Credentials[0].GrantAttachIDs = []string{second}
	scope, err := postgrescandidateaccess.CaptureReview(ids.New(ids.KindPlan), review.Review)
	if err != nil {
		t.Fatal(err)
	}
	review.Scope.Review = scope
	targets, err := postgrescandidateaccess.ServingTargets(review.Review)
	if err != nil || len(targets) != 3 {
		t.Fatalf("wanted owner and grant checks for both database credentials: %v", err)
	}
	digest, err := postgrescandidateaccess.ServingTargetsDigest(targets)
	if err != nil {
		t.Fatal(err)
	}
	exact := postgrescandidateaccess.ServingAccessProof{Review: scope, ChecksSHA256: digest, CheckCount: len(targets)}
	if err := verifyPostgresServingProbeMatrix(review.Review, review.Scope.Review, exact); err != nil {
		t.Fatalf("complete current probe matrix refused: %v", err)
	}
	for _, changed := range []func(*postgrescandidateaccess.ServingAccessProof){
		func(proof *postgrescandidateaccess.ServingAccessProof) { proof.CheckCount-- },
		func(proof *postgrescandidateaccess.ServingAccessProof) { proof.ChecksSHA256 = strings.Repeat("e", 64) },
		func(proof *postgrescandidateaccess.ServingAccessProof) { proof.Review.ID = ids.New(ids.KindPlan) },
	} {
		foreign := exact
		changed(&foreign)
		if err := verifyPostgresServingProbeMatrix(review.Review, review.Scope.Review, foreign); err == nil {
			t.Fatal("omitted or substituted credential proof accepted")
		}
	}
}
