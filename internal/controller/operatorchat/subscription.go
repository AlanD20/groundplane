package operatorchat

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/AlanD20/groundplane/internal/common/operatorchatlink"
	"github.com/AlanD20/groundplane/internal/common/operatorchatmodel"
	"github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const transferLifetime = 10 * time.Minute

type SubscriptionLinks struct {
	auth        Authorization
	connections *Connections
	origin      func() string
	mu          sync.Mutex
	transfers   map[[sha256.Size]byte]subscriptionTransfer
}

type subscriptionTransfer struct {
	owner, credential string
	expires           time.Time
}

func NewSubscriptionLinks(auth Authorization, connections *Connections, origin func() string) *SubscriptionLinks {
	return &SubscriptionLinks{
		auth: auth, connections: connections, origin: origin,
		transfers: make(map[[sha256.Size]byte]subscriptionTransfer),
	}
}

func (links *SubscriptionLinks) Start(ctx context.Context, credential string) (api.OperatorChatLinkStart, error) {
	actor, err := links.auth.Authorize(ctx, credential)
	if err != nil {
		return api.OperatorChatLinkStart{}, err
	}
	now := time.Now()
	links.mu.Lock()
	defer links.mu.Unlock()
	for id, transfer := range links.transfers {
		if !now.Before(transfer.expires) || transfer.owner == actor.OperatorID {
			delete(links.transfers, id)
		}
	}
	if len(links.transfers) >= 64 {
		return api.OperatorChatLinkStart{}, errs.New(
			errs.KindRequestUnavailable,
			"chat connection transfer capacity reached",
		)
	}
	var random [32]byte
	_, _ = rand.Read(random[:])
	code := base64.RawURLEncoding.EncodeToString(random[:])
	digest := sha256.Sum256([]byte(code))
	expires := now.Add(transferLifetime)
	links.transfers[digest] = subscriptionTransfer{owner: actor.OperatorID, credential: credential, expires: expires}
	return api.OperatorChatLinkStart{
		Origin: links.origin(), Code: code, ExpiresAt: expires, ConnectionID: connectionID(actor.OperatorID, code),
	}, nil
}

func (links *SubscriptionLinks) handoff(ctx context.Context, code string, consume bool) (subscriptionTransfer, error) {
	digest := sha256.Sum256([]byte(code))
	links.mu.Lock()
	transfer, ok := links.transfers[digest]
	if consume {
		delete(links.transfers, digest)
	}
	links.mu.Unlock()
	if !ok || !time.Now().Before(transfer.expires) {
		return subscriptionTransfer{}, errs.New(errs.KindRequestForbidden, "chat connection code is unavailable")
	}
	if err := links.authorizeHandoff(ctx, transfer); err != nil {
		return subscriptionTransfer{}, err
	}
	return transfer, nil
}

func (links *SubscriptionLinks) authorizeHandoff(ctx context.Context, transfer subscriptionTransfer) error {
	actor, err := links.auth.Authorize(ctx, transfer.credential)
	if err != nil {
		return err
	}
	if actor.OperatorID != transfer.owner {
		return errs.New(errs.KindRequestForbidden, "chat connection code has no active operator")
	}
	return nil
}

// Check verifies the Console handoff before the workstation opens OpenAI.
// Only completion consumes the handoff, and it rechecks the operator grant.
func (links *SubscriptionLinks) Check(ctx context.Context, code string) error {
	_, err := links.handoff(ctx, code, false)
	return err
}

func (links *SubscriptionLinks) Complete(
	ctx context.Context, input api.OperatorChatLinkComplete,
) (api.OperatorChatConnection, error) {
	transfer, err := links.handoff(ctx, input.Code, true)
	if err != nil {
		return api.OperatorChatConnection{}, err
	}
	if err := links.connections.signIn.ValidateTransfer(ctx, input.Credentials); err != nil {
		return api.OperatorChatConnection{}, err
	}
	models, err := links.connections.signIn.Models(ctx, input.Credentials.AccessToken)
	if err != nil {
		return api.OperatorChatConnection{}, err
	}
	if !slices.ContainsFunc(models, func(model operatorchatlink.Model) bool { return model.Slug == input.Model }) {
		return api.OperatorChatConnection{}, errs.New(
			errs.KindMalformedRequest,
			"selected model is unavailable for this account",
		)
	}
	if err := links.authorizeHandoff(ctx, transfer); err != nil {
		return api.OperatorChatConnection{}, err
	}
	raw, err := json.Marshal(input.Credentials)
	defer clear(raw)
	if err != nil || len(raw) > 48<<10 {
		return api.OperatorChatConnection{}, errs.New(errs.KindMalformedRequest, "ChatGPT credential record is invalid")
	}
	label := "ChatGPT subscription"
	if email := strings.TrimSpace(input.Credentials.Email); email != "" {
		label += " · " + bounded(email, 85)
	}
	view := api.OperatorChatConnection{
		ID: connectionID(
			transfer.owner,
			input.Code,
		), Provider: operatorchatmodel.ChatGPT, Label: label, Model: input.Model,
	}
	return links.connections.create(ctx, transfer.owner, view, string(raw))
}

func (connections *Connections) subscriptionInference(
	ctx context.Context, owner, id string,
) (operatorchatmodel.Request, error) {
	connections.rotation.Lock()
	defer connections.rotation.Unlock()
	records, revision, err := connections.load(ctx, owner)
	if err != nil {
		return operatorchatmodel.Request{}, err
	}
	for index, record := range records {
		if record.View.ID != id || record.View.Provider != operatorchatmodel.ChatGPT {
			continue
		}
		credentials, err := connections.readSubscription(ctx, owner, record)
		if err != nil {
			return operatorchatmodel.Request{}, err
		}
		if time.Until(credentials.ExpiresAt) <= 3*time.Minute {
			credentials, err = connections.signIn.Refresh(ctx, credentials)
			if err != nil {
				return operatorchatmodel.Request{}, err
			}
			if err := connections.storeRotation(ctx, owner, record.View, credentials, revision, records, index); err != nil {
				return operatorchatmodel.Request{}, err
			}
		}
		return operatorchatmodel.Request{
			Provider: operatorchatmodel.ChatGPT, Model: record.View.Model, Secret: credentials.AccessToken,
		}, nil
	}
	return operatorchatmodel.Request{}, errs.New(errs.KindRequestNotFound, "ChatGPT connection is unavailable")
}

func (connections *Connections) storeRotation(
	ctx context.Context, owner string, view api.OperatorChatConnection,
	credentials operatorchatlink.Credentials, revision int64, records []connectionRecord, index int,
) error {
	raw, err := json.Marshal(credentials)
	defer clear(raw)
	if err != nil || len(raw) > 48<<10 {
		return errs.New(errs.KindInternal, "rotated ChatGPT credential record is invalid")
	}
	current := records[index]
	replacement, err := connections.seal(ctx, owner, view, string(raw))
	if err != nil {
		return err
	}
	for range 3 {
		records[index] = replacement
		applied, err := connections.replace(ctx, owner, revision, records)
		if err != nil || applied {
			return err
		}
		records, revision, err = connections.load(ctx, owner)
		if err != nil {
			return err
		}
		index = slices.IndexFunc(records, func(record connectionRecord) bool {
			return record.View == current.View && slices.Equal(record.Ciphertext, current.Ciphertext)
		})
		if index < 0 {
			return errs.New(errs.KindStateConflict, "ChatGPT connection changed during refresh")
		}
	}
	return errs.New(errs.KindStateConflict, "could not save rotated ChatGPT credentials")
}

func (connections *Connections) readSubscription(
	ctx context.Context, owner string, record connectionRecord,
) (operatorchatlink.Credentials, error) {
	envelope, err := connections.open(ctx, owner, record)
	if err != nil {
		return operatorchatlink.Credentials{}, err
	}
	defer clear(envelope.Key)
	var credentials operatorchatlink.Credentials
	if err := json.Unmarshal(envelope.Key, &credentials); err != nil {
		return operatorchatlink.Credentials{}, errs.New(errs.KindStateConflict, "ChatGPT credential record is invalid")
	}
	return credentials, nil
}

func (connections *Connections) revokeSubscription(ctx context.Context, owner string, record connectionRecord) error {
	credentials, err := connections.readSubscription(ctx, owner, record)
	if err != nil {
		return err
	}
	if err := connections.signIn.Revoke(ctx, credentials); err != nil {
		return errs.New(
			errs.KindRequestUnavailable,
			"ChatGPT connection removed locally but provider revocation could not be confirmed",
		)
	}
	return nil
}
