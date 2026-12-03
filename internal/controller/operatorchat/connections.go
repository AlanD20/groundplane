package operatorchat

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"slices"
	"strings"
	"sync"

	"github.com/AlanD20/groundplane/internal/common/operatorchatlink"
	"github.com/AlanD20/groundplane/internal/common/operatorchatmodel"
	"github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const maxConnections = 12

type ConnectionStore interface {
	Get(context.Context, string) ([]byte, int64, error)
	Apply(context.Context, map[string]int64, map[string][]byte) (bool, error)
}

type ConnectionCipher interface {
	Seal(context.Context, []byte) ([]byte, error)
	Open(context.Context, []byte) ([]byte, error)
}

type Connections struct {
	store    ConnectionStore
	cipher   ConnectionCipher
	signIn   *operatorchatlink.Client
	rotation sync.Mutex
}

type connectionRecord struct {
	View       api.OperatorChatConnection `json:"view"`
	Ciphertext []byte                     `json:"ciphertext"`
}

type connectionEnvelope struct {
	Owner string                     `json:"owner"`
	View  api.OperatorChatConnection `json:"view"`
	Key   []byte                     `json:"key"`
}

func NewConnections(store ConnectionStore, cipher ConnectionCipher) *Connections {
	return &Connections{store: store, cipher: cipher, signIn: operatorchatlink.NewClient(nil)}
}

func (connections *Connections) List(ctx context.Context, owner string) ([]api.OperatorChatConnection, error) {
	records, _, err := connections.load(ctx, owner)
	if err != nil {
		return nil, err
	}
	views := make([]api.OperatorChatConnection, 0, len(records))
	for _, record := range records {
		views = append(views, record.View)
	}
	return views, nil
}

func (connections *Connections) Create(
	ctx context.Context, owner, key string, input api.OperatorChatCreateConnection,
) (api.OperatorChatConnection, error) {
	view, err := connectionView(owner, key, input)
	if err != nil {
		return api.OperatorChatConnection{}, err
	}
	return connections.create(ctx, owner, view, input.Secret)
}

func (connections *Connections) create(
	ctx context.Context, owner string, view api.OperatorChatConnection, secret string,
) (api.OperatorChatConnection, error) {
	for attempt := 0; attempt < 3; attempt++ {
		records, revision, err := connections.load(ctx, owner)
		if err != nil {
			return api.OperatorChatConnection{}, err
		}
		for _, record := range records {
			if record.View.ID == view.ID {
				envelope, err := connections.open(ctx, owner, record)
				if err != nil {
					return api.OperatorChatConnection{}, err
				}
				matches := envelope.View == view && subtle.ConstantTimeCompare(envelope.Key, []byte(secret)) == 1
				clear(envelope.Key)
				if !matches {
					return api.OperatorChatConnection{}, errs.New(
						errs.KindStateConflict,
						"connection request key already used",
					)
				}
				return view, nil
			}
		}
		if len(records) >= maxConnections {
			return api.OperatorChatConnection{}, errs.New(errs.KindStateConflict, "too many model connections")
		}
		sealed, err := connections.seal(ctx, owner, view, secret)
		if err != nil {
			return api.OperatorChatConnection{}, err
		}
		applied, err := connections.replace(ctx, owner, revision, append(records, sealed))
		if err != nil {
			return api.OperatorChatConnection{}, err
		}
		if applied {
			return view, nil
		}
	}
	return api.OperatorChatConnection{}, errs.New(errs.KindStateConflict, "model connections changed")
}

func (connections *Connections) Delete(ctx context.Context, owner, id string) error {
	connections.rotation.Lock()
	defer connections.rotation.Unlock()
	for attempt := 0; attempt < 3; attempt++ {
		records, revision, err := connections.load(ctx, owner)
		if err != nil {
			return err
		}
		index := slices.IndexFunc(records, func(record connectionRecord) bool { return record.View.ID == id })
		if index < 0 {
			return nil
		}
		removed := records[index]
		applied, err := connections.replace(ctx, owner, revision, slices.Delete(records, index, index+1))
		if applied && removed.View.Provider == operatorchatmodel.ChatGPT {
			return connections.revokeSubscription(ctx, owner, removed)
		}
		if applied || err != nil {
			return err
		}
	}
	return errs.New(errs.KindStateConflict, "model connections changed")
}

func (connections *Connections) Inference(ctx context.Context, owner, id string) (operatorchatmodel.Request, error) {
	records, _, err := connections.load(ctx, owner)
	if err != nil {
		return operatorchatmodel.Request{}, err
	}
	for _, record := range records {
		if record.View.ID == id {
			if record.View.Provider == operatorchatmodel.ChatGPT {
				return connections.subscriptionInference(ctx, owner, id)
			}
			envelope, err := connections.open(ctx, owner, record)
			if err != nil {
				return operatorchatmodel.Request{}, err
			}
			defer clear(envelope.Key)
			return operatorchatmodel.Request{
				Provider: envelope.View.Provider, Model: envelope.View.Model, Secret: string(envelope.Key),
			}, nil
		}
	}
	return operatorchatmodel.Request{}, errs.New(errs.KindRequestNotFound, "model connection is unavailable")
}

// Models returns the owning account's visible ChatGPT catalog. API-key
// connections use only their configured model.
func (connections *Connections) Models(ctx context.Context, owner, id string) ([]api.OperatorChatModel, error) {
	request, err := connections.Inference(ctx, owner, id)
	if err != nil {
		return nil, err
	}
	if request.Provider != operatorchatmodel.ChatGPT {
		return []api.OperatorChatModel{{Slug: request.Model, DisplayName: request.Model}}, nil
	}
	models, err := connections.signIn.Models(ctx, request.Secret)
	if err != nil {
		return nil, err
	}
	result := make([]api.OperatorChatModel, 0, len(models))
	for _, model := range models {
		result = append(result, api.OperatorChatModel{Slug: model.Slug, DisplayName: model.DisplayName})
	}
	return result, nil
}

func (connections *Connections) ResolveModel(ctx context.Context, owner, id, selected string) (string, error) {
	request, err := connections.Inference(ctx, owner, id)
	if err != nil {
		return "", err
	}
	if selected == "" {
		return request.Model, nil
	}
	if request.Provider != operatorchatmodel.ChatGPT {
		if selected == request.Model {
			return selected, nil
		}
		return "", errs.New(errs.KindMalformedRequest, "this connection uses its configured model")
	}
	models, err := connections.signIn.Models(ctx, request.Secret)
	if err != nil {
		return "", err
	}
	if !slices.ContainsFunc(models, func(model operatorchatlink.Model) bool { return model.Slug == selected }) {
		return "", errs.New(errs.KindMalformedRequest, "selected model is unavailable for this ChatGPT account")
	}
	return selected, nil
}

func (connections *Connections) load(ctx context.Context, owner string) ([]connectionRecord, int64, error) {
	if owner == "" {
		return nil, 0, errs.New(errs.KindRequestForbidden, "operator authentication required")
	}
	raw, revision, err := connections.store.Get(ctx, connectionsKey(owner))
	if err != nil || len(raw) == 0 {
		return nil, revision, err
	}
	defer clear(raw)
	var records []connectionRecord
	if err := json.Unmarshal(raw, &records); err != nil || len(records) > maxConnections {
		return nil, 0, errs.New(errs.KindStateConflict, "model connection records are invalid")
	}
	return records, revision, nil
}

func (connections *Connections) replace(
	ctx context.Context, owner string, revision int64, records []connectionRecord,
) (bool, error) {
	key := connectionsKey(owner)
	raw, err := json.Marshal(records)
	if err != nil {
		return false, errs.Wrap(errs.KindInternal, err)
	}
	defer clear(raw)
	return connections.store.Apply(ctx, map[string]int64{key: revision}, map[string][]byte{key: raw})
}

func (connections *Connections) seal(
	ctx context.Context, owner string, view api.OperatorChatConnection, secret string,
) (connectionRecord, error) {
	key := []byte(secret)
	defer clear(key)
	raw, err := json.Marshal(connectionEnvelope{Owner: owner, View: view, Key: key})
	if err != nil {
		return connectionRecord{}, errs.Wrap(errs.KindInternal, err)
	}
	defer clear(raw)
	sealed, err := connections.cipher.Seal(ctx, raw)
	return connectionRecord{View: view, Ciphertext: sealed}, err
}

func (connections *Connections) open(
	ctx context.Context, owner string, record connectionRecord,
) (connectionEnvelope, error) {
	raw, err := connections.cipher.Open(ctx, record.Ciphertext)
	if err != nil {
		return connectionEnvelope{}, err
	}
	defer clear(raw)
	var envelope connectionEnvelope
	if json.Unmarshal(raw, &envelope) != nil || envelope.Owner != owner || envelope.View != record.View ||
		len(envelope.Key) == 0 || len(envelope.Key) > 48<<10 {
		clear(envelope.Key)
		return connectionEnvelope{}, errs.New(errs.KindStateConflict, "model connection credentials are invalid")
	}
	return envelope, nil
}

func connectionView(owner, key string, input api.OperatorChatCreateConnection) (api.OperatorChatConnection, error) {
	label, model := strings.TrimSpace(input.Label), strings.TrimSpace(input.Model)
	if owner == "" || len(key) < 16 || len(key) > 128 ||
		(input.Provider != operatorchatmodel.OpenAI && input.Provider != operatorchatmodel.Anthropic) ||
		label == "" || len(label) > 120 || model == "" || len(model) > 100 ||
		input.Secret == "" || len(input.Secret) > 2_048 || strings.ContainsAny(input.Secret, " \t\r\n") {
		return api.OperatorChatConnection{}, errs.New(errs.KindMalformedRequest, "invalid model connection")
	}
	return api.OperatorChatConnection{
		ID: connectionID(owner, key), Provider: input.Provider, Label: label, Model: model,
	}, nil
}

func connectionID(owner, key string) string {
	digest := sha256.Sum256([]byte(owner + "\x00" + key))
	return hex.EncodeToString(digest[:16])
}

func connectionsKey(owner string) string { return "connections/" + owner }
