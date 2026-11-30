package buildcredentials

import (
	"context"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/runnercredential"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func TestRegistryJobAuthorizationDistinguishesUnavailableCredentialStorageFromMissingCredential(t *testing.T) {
	store := &credentialLookupStore{}
	credentials, err := runnercredential.New(store)
	if err != nil {
		t.Fatal(err)
	}
	service := &Service{credentials: credentials}
	job := ids.New(ids.KindOperation)
	password, _, err := mintPassword()
	if err != nil {
		t.Fatal(err)
	}
	for _, failure := range []error{errs.New(errs.KindStorageUnavailable, "store unavailable"), context.DeadlineExceeded} {
		store.failure = failure
		grant, err := service.AuthorizeRegistryJob(t.Context(), job, password)
		if grant.Actions != 0 || !errs.IsRetryable(err) {
			t.Fatalf("credential storage failed without a retryable denial: %v", err)
		}
	}
	store.failure = nil
	grant, err := service.AuthorizeRegistryJob(t.Context(), job, password)
	if kind, _ := errs.KindOf(err); grant.Actions != 0 || kind != errs.KindRequestForbidden {
		t.Fatalf("missing credential did not receive an authorization denial: %v", err)
	}
}

type credentialLookupStore struct {
	keyvalue.Store
	failure error
}

func (store *credentialLookupStore) Get(context.Context, string) (*keyvalue.GetResult, error) {
	if store.failure != nil {
		return nil, store.failure
	}
	return &keyvalue.GetResult{ReadRevision: 1}, nil
}
