package cli

import (
	"context"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/operatorchatlink"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func TestPrepareChatSignInModelCleansUpOnlyFailedSetup(t *testing.T) {
	t.Parallel()

	for _, test := range []struct {
		name        string
		requested   string
		cancelSetup bool
		failRevoke  bool
		wantError   string
	}{
		{name: "eligible model", requested: "example"},
		{name: "unavailable model", requested: "missing", wantError: "requested model is unavailable"},
		{name: "cancelled lookup", cancelSetup: true, wantError: "context canceled"},
		{
			name: "unconfirmed revocation", requested: "missing", failRevoke: true,
			wantError: "revocation could not be confirmed",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if test.cancelSetup {
				cancel()
			}
			credentials := operatorchatlink.Credentials{AccessToken: "fixture-access", RefreshToken: "fixture-refresh"}
			provider := &chatSetupFixture{t: t, credentials: credentials, failRevoke: test.failRevoke}
			model, err := prepareChatSignInModel(ctx, provider, credentials, test.requested)
			if test.wantError == "" {
				if err != nil || model.Slug != "example" || provider.revocations != 0 {
					t.Fatalf("eligible grant was not retained: model %q, err %v, revocations %d",
						model.Slug, err, provider.revocations)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), test.wantError) || model.Slug != "" ||
				provider.revocations != 1 {
				t.Fatalf(
					"failed grant cleanup: model %q, err %v, revocations %d",
					model.Slug,
					err,
					provider.revocations,
				)
			}
		})
	}
}

type chatSetupFixture struct {
	t           *testing.T
	credentials operatorchatlink.Credentials
	failRevoke  bool
	revocations int
}

func (fixture *chatSetupFixture) Models(ctx context.Context, access string) ([]operatorchatlink.Model, error) {
	if access != fixture.credentials.AccessToken {
		fixture.t.Fatal("wrong model lookup credential")
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	return []operatorchatlink.Model{{Slug: "example"}}, nil
}

func (fixture *chatSetupFixture) Revoke(ctx context.Context, credentials operatorchatlink.Credentials) error {
	fixture.revocations++
	_, bounded := ctx.Deadline()
	if !bounded || ctx.Err() != nil || credentials.RefreshToken != fixture.credentials.RefreshToken {
		fixture.t.Fatal("cleanup did not get a fresh deadline and the new grant")
	}
	if fixture.failRevoke {
		return errs.New(errs.KindRequestUnavailable, "provider unavailable")
	}
	return nil
}
