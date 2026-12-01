package gitdeliveryoperator

import (
	"context"
	"encoding/json"

	"github.com/AlanD20/groundplane/internal/infra/etcd/githubconnection"
	"github.com/AlanD20/groundplane/internal/infra/githubapp"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const (
	githubRegistrationEnvelopeKind = "groundplane.github-app-registration.v1"
	maxRegistrationPrivateKey      = 16 << 10
	maxRegistrationEnvelope        = 32 << 10
)

type registrationCredentialEnvelope struct {
	Kind       string                                         `json:"kind"`
	Binding    githubconnection.RegistrationCredentialBinding `json:"binding"`
	PrivateKey []byte                                         `json:"private_key"`
}

func sealRegistrationCredentials(
	ctx context.Context,
	cipher githubconnection.Cipher,
	binding githubconnection.RegistrationCredentialBinding,
	credentials githubapp.ManifestCredentials,
) (githubconnection.ProtectedRegistrationCredentials, error) {
	if len(credentials.PrivateKeyPEM) == 0 || len(credentials.PrivateKeyPEM) > maxRegistrationPrivateKey {
		return githubconnection.ProtectedRegistrationCredentials{}, invalidRegistrationCredentials()
	}
	// The guided registration is polling-only. Do not retain the unused secret
	// GitHub returns for installing a webhook later.
	plaintext, err := json.Marshal(registrationCredentialEnvelope{
		Kind: githubRegistrationEnvelopeKind, Binding: binding, PrivateKey: credentials.PrivateKeyPEM,
	})
	defer clear(plaintext)
	if err != nil || len(plaintext) > maxRegistrationEnvelope {
		return githubconnection.ProtectedRegistrationCredentials{}, invalidRegistrationCredentials()
	}
	ciphertext, err := cipher.Seal(ctx, plaintext)
	if err != nil {
		clear(ciphertext)
		return githubconnection.ProtectedRegistrationCredentials{}, err
	}
	return githubconnection.ProtectedRegistrationCredentials{Binding: binding, Ciphertext: ciphertext}, nil
}

func openRegistrationCredentials(
	ctx context.Context,
	cipher githubconnection.Cipher,
	identity githubconnection.RegistrationIdentity,
	protected githubconnection.ProtectedRegistrationCredentials,
) (githubconnection.Credentials, error) {
	if protected.Binding.Registration != identity || len(protected.Ciphertext) == 0 ||
		len(protected.Ciphertext) > 2*maxRegistrationEnvelope {
		return githubconnection.Credentials{}, invalidRegistrationCredentials()
	}
	plaintext, err := cipher.Open(ctx, protected.Ciphertext)
	defer clear(plaintext)
	if err != nil {
		return githubconnection.Credentials{}, err
	}
	var envelope registrationCredentialEnvelope
	if len(plaintext) > maxRegistrationEnvelope || json.Unmarshal(plaintext, &envelope) != nil ||
		envelope.Kind != githubRegistrationEnvelopeKind || envelope.Binding != protected.Binding ||
		len(envelope.PrivateKey) == 0 || len(envelope.PrivateKey) > maxRegistrationPrivateKey {
		clear(envelope.PrivateKey)
		return githubconnection.Credentials{}, invalidRegistrationCredentials()
	}
	return githubconnection.Credentials{PrivateKeyPEM: envelope.PrivateKey}, nil
}

func invalidRegistrationCredentials() error {
	return errs.New(errs.KindStateConflict, "Protected GitHub registration credentials are invalid")
}
