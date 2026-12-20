package agent

import (
	"context"
	"crypto/sha256"
	"slices"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/internal/infra/docker/mysql84execution"
)

func TestMySQLServingAccessRechecksCertificateBeforeNextConsumer(t *testing.T) {
	first := composehelper.MySQLRestoreCredentialGeneration{AttachID: "first"}
	second := composehelper.MySQLRestoreCredentialGeneration{AttachID: "second"}
	review := composehelper.MySQLRestoreAccessReview{Credentials: []composehelper.MySQLRestoreCredential{
		{Generation: first, Account: "owner", Database: "owner", GrantAttachIDs: []string{"second"}},
		{Generation: second, Account: "peer", Database: "peer"},
	}}
	endpoint := backingfence.MySQLDirectEndpointObservation{
		Started: backingfence.MySQLStartedCandidate{Address: "10.1.1.8"},
	}
	serving := executionplan.MySQLServingWireObservation{ServerUUID: "serving", ServerVersion: "8.4.3"}
	for _, drift := range []string{"none", "after login", "before first credential"} {
		pin := sha256.Sum256([]byte("exact endpoint leaf"))
		current := pin
		if drift == "before first credential" {
			current = sha256.Sum256([]byte("different initial certificate"))
		}
		var borrowed []string
		observed := func(context.Context) error { return nil }
		certificate := func(context.Context) ([sha256.Size]byte, error) { return current, nil }
		use := func(_ context.Context, generation composehelper.MySQLRestoreCredentialGeneration, consume func([]byte) error) error {
			borrowed = append(borrowed, generation.AttachID)
			return consume([]byte(generation.AttachID))
		}
		check := func(_ context.Context, input mysql84execution.ServingConsumerProbe, password []byte) error {
			if input.ServerUUID != serving.ServerUUID || input.ServerVersion != serving.ServerVersion ||
				input.CertificateSHA256 != pin || input.Address.String() != endpoint.Started.Address {
				t.Fatal("probe received a different serving target")
			}
			switch string(password) {
			case "first":
				if input.Account != "owner" || !slices.Equal(input.Databases, []string{"owner", "peer"}) {
					t.Fatal("first credential did not receive its exact cross-grants")
				}
				if drift == "after login" {
					current = sha256.Sum256([]byte("new certificate"))
				}
			case "second":
				if input.Account != "peer" || !slices.Equal(input.Databases, []string{"peer"}) {
					t.Fatal("second credential received an unrelated grant")
				}
			default:
				t.Fatal("unexpected credential delivered to SQL")
			}
			return nil
		}
		err := probeMySQLServingAccess(t.Context(), endpoint, serving, review, pin, observed, certificate, use, check)
		want := []string{"first", "second"}
		if drift == "after login" {
			want = []string{"first"}
		} else if drift == "before first credential" {
			want = nil
		}
		if (err != nil) != (drift != "none") || !slices.Equal(borrowed, want) {
			t.Fatalf("borrowed %v, want %v, error %v", borrowed, want, err)
		}
	}
}
