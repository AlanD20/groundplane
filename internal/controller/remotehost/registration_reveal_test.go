package remotehost

import (
	"bytes"
	"context"
	"crypto/sha256"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	record "github.com/AlanD20/groundplane/internal/common/remotehost"
	"github.com/AlanD20/groundplane/internal/common/remoteregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/remoteregistrations"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// Revealing a registration may recover exactly one existing credential without
// consuming it or refreshing its expiry. Stale or spent records cannot reveal it.
func TestOperatorRevealsOnlyExactUsableRegistration(t *testing.T) {
	now := time.Now().UTC()
	hostID := ids.New(ids.KindHost)
	current := record.VersionedHost{Host: record.Host{ID: hostID, Name: "agent"}, Revision: 5}
	var token EnrollmentToken
	token.raw[0] = 1
	command := "printf '%s\\n' '" + token.BootstrapValue() +
		"' | ( (command -v curl >/dev/null && test -s /etc/ssl/certs/ca-certificates.crt || " +
		"(sudo apt-get update && sudo apt-get install -y curl ca-certificates) </dev/null) && " +
		"gp_installer=$(mktemp) && trap 'rm -f -- \"$gp_installer\"' 0 && " +
		"curl -fsSL --proto '=https' --proto-redir '=https' --connect-timeout 15 --max-time 60 " +
		"-o \"$gp_installer\" https://gp.aland20.com/install.sh && " +
		"sudo sh \"$gp_installer\" --agent-only --registration-secret-stdin " +
		"--bootstrap-url 'https://controller.test:8444' --controller-pin 'test-pin' --host-id '" + hostID + "')"
	original := remoteregistration.Ticket{
		ID: ids.NewULID(), HostID: hostID, HostRevision: current.Revision,
		IssuedAt: now, ExpiresAt: now.Add(registrationLifetime),
		IssueKeyDigest: sha256.Sum256([]byte("test issue")), TokenDigest: sha256.Sum256(token.raw[:]),
		ProtectedReplay: []byte("test ciphertext"),
	}
	for _, test := range []struct {
		name        string
		change      func(*registrationRevealRecords, *time.Time)
		wantError   errs.Kind
		opensSecret bool
	}{
		{name: "active", opensSecret: true},
		{
			name: "replaced", wantError: errs.KindStateConflict,
			change: func(records *registrationRevealRecords, _ *time.Time) { records.ticket.ID = ids.NewULID() },
		},
		{
			name: "expired", wantError: errs.KindStateConflict,
			change: func(records *registrationRevealRecords, clock *time.Time) { *clock = records.ticket.ExpiresAt },
		},
		{
			name: "canceled", wantError: errs.KindStateConflict,
			change: func(records *registrationRevealRecords, clock *time.Time) {
				records.ticket.CancelledAt = clock
				records.ticket.TokenDigest = [32]byte{}
				records.ticket.ProtectedReplay = nil
			},
		},
		{
			name: "redeemed", wantError: errs.KindStateConflict,
			change: func(records *registrationRevealRecords, _ *time.Time) {
				records.ticket.ProtectedReplay = nil
				records.ticket.Redemption = &remoteregistration.Redemption{
					Identity:    record.Identity{HostID: hostID, AgentID: ids.New(ids.KindAgent), Generation: 1},
					CSRDigest:   sha256.Sum256([]byte("test request")),
					Certificate: "test certificate",
				}
			},
		},
		{
			name: "different host revision", wantError: errs.KindStateConflict,
			change: func(records *registrationRevealRecords, _ *time.Time) { records.host.Revision++ },
		},
		{
			name: "different host generation", wantError: errs.KindStateConflict,
			change: func(records *registrationRevealRecords, _ *time.Time) { records.host.Host.Generation++ },
		},
		{
			name: "bad protected credential", wantError: errs.KindInternal, opensSecret: true,
			change: func(records *registrationRevealRecords, _ *time.Time) {
				records.ticket.TokenDigest = sha256.Sum256([]byte("different test token"))
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			records := &registrationRevealRecords{host: current, ticket: original}
			clock := now
			if test.change != nil {
				test.change(records, &clock)
			}
			cipher := &registrationRevealCipher{plaintext: token.raw[:]}
			service := &RegistrationService{
				hosts:   &Service{repository: records, now: func() time.Time { return clock }},
				tickets: remoteregistrations.NewRepository(records),
				cipher:  cipher,
				ready:   func(context.Context) error { return nil },
			}
			operator := &Operator{registration: &operatorRegistration{
				service: service, origin: "https://controller.test:8444", pin: "test-pin",
			}}
			for range 2 {
				got, err := operator.RevealRemoteHostRegistration(t.Context(), hostID, original.ID)
				if test.wantError != 0 {
					if kind, _ := errs.KindOf(err); kind != test.wantError || got.Secret != "" ||
						got.InstallCommand != "" {
						t.Fatalf("reveal error = %v, want kind %v without install details", err, test.wantError)
					}
					continue
				}
				if err != nil {
					t.Fatal(err)
				}
				if got.Secret != token.BootstrapValue() || got.RegistrationID != original.ID ||
					!got.ExpiresAt.Equal(original.ExpiresAt) || got.Host.ID != hostID ||
					got.InstallCommand != command || got.Host.Registration == nil ||
					got.Host.Registration.ID != original.ID {
					t.Fatal("reveal did not return the existing registration and its unchanged expiration")
				}
			}
			if (cipher.opens != 0) != test.opensSecret {
				t.Fatal("unexpected access to the protected credential")
			}
		})
	}
}

type registrationRevealRecords struct {
	Repository
	host   record.VersionedHost
	ticket remoteregistration.Ticket
}

func (records *registrationRevealRecords) ReadHost(context.Context, string) (record.VersionedHost, error) {
	return records.host, nil
}

func (records *registrationRevealRecords) GetMany(
	_ context.Context,
	request keyvalue.GetManyRequest,
) (*keyvalue.GetManyResult, error) {
	value, err := recordcodec.Encode("remote-registration", records.ticket)
	if err != nil {
		return nil, err
	}
	return &keyvalue.GetManyResult{
		Values:       []*keyvalue.KeyValue{{Key: request.Keys[0], ModRevision: 7, Value: value}},
		ReadRevision: 7,
	}, nil
}

type registrationRevealCipher struct {
	RegistrationCipher
	plaintext []byte
	opens     int
}

func (cipher *registrationRevealCipher) Open(context.Context, []byte) ([]byte, error) {
	cipher.opens++
	return bytes.Clone(cipher.plaintext), nil
}
