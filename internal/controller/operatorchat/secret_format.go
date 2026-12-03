package operatorchat

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/operatorchatmodel"
	"github.com/AlanD20/groundplane/internal/controller/operatorchatsecret"
	"github.com/AlanD20/groundplane/internal/controller/secretvalue"
	"github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const (
	localSecretTool    = "check_secret_format"
	providerSecretTool = "share_secret_for_format_check"
)

type secretCheckInput struct {
	ID     string                         `json:"secret_id"`
	Format operatorchatmodel.SecretFormat `json:"format"`
}

type secretResolver interface {
	Resolve(context.Context, operatorchatsecret.Scope, string) (operatorchatsecret.Reference, error)
	Use(context.Context, operatorchatsecret.Scope, operatorchatsecret.Reference, secretvalue.PlaintextConsumer) error
}

type secretProvider interface {
	CheckApprovedSecretFormat(
		context.Context,
		operatorchatmodel.Request,
		operatorchatmodel.SecretFormat,
		[]byte,
	) (bool, error)
}

type secretDestinationSource interface {
	secretDestination(context.Context, string, string, string) (secretDestination, error)
}

type secretDestination struct {
	view     api.OperatorChatConnection
	model    string
	revision int64
}

func (connections *Connections) secretDestination(
	ctx context.Context, owner, id, selection string,
) (secretDestination, error) {
	records, revision, err := connections.load(ctx, owner)
	if err != nil {
		return secretDestination{}, err
	}
	found := slices.IndexFunc(records, func(record connectionRecord) bool { return record.View.ID == id })
	if found == -1 || revision <= 0 || selection == "" {
		return secretDestination{}, errs.New(errs.KindRequestUnavailable, "approved model destination is unavailable")
	}
	view := records[found].View
	if view.Provider != operatorchatmodel.ChatGPT && view.Model != selection {
		return secretDestination{}, errs.New(errs.KindStateConflict, "approved model destination changed")
	}
	return secretDestination{view: view, model: selection, revision: revision}, nil
}

type approvedSecretCheck struct {
	resolver    secretResolver
	reference   operatorchatsecret.Reference
	format      operatorchatmodel.SecretFormat
	disclose    bool
	destination secretDestination
}

func SecretFormatTools(resolver secretResolver) []Tool {
	return []Tool{
		secretFormatTool(resolver, false),
		secretFormatTool(resolver, true),
	}
}

func secretFormatTool(resolver secretResolver, disclose bool) Tool {
	name := localSecretTool
	description := "Check a named Secret's format on the Controller after a separate one-use approval. " +
		"Use this first. Only the match status is shown. No value is sent to the model."
	if disclose {
		name = providerSecretTool
		description = "Request separate approval to share one named Secret with the active model provider " +
			"for a one-time format check. Use only if the operator asks to use the provider. " +
			"The chat receives only the match status."
	}
	return Tool{
		Tool: operatorchatmodel.Tool{
			Name: name, Description: description,
			Schema: json.RawMessage(`{"type":"object","properties":{
				"secret_id":{"type":"string","maxLength":30},
				"format":{"type":"string","enum":["json","pem","hex","base64"]}
			},"required":["secret_id","format"],"additionalProperties":false}`),
		},
		Writes: true, TenantSafe: true,
		Plan: func(ctx context.Context, actor Authority, raw json.RawMessage) (Action, error) {
			var input secretCheckInput
			if err := DecodeToolInput(raw, &input); err != nil {
				return Action{}, err
			}
			if ids.Validate(ids.KindSecret, input.ID) != nil || !input.Format.Valid() {
				return Action{}, invalidToolInput()
			}
			reference, err := resolver.Resolve(ctx, secretScope(actor), input.ID)
			if err != nil {
				return Action{}, err
			}
			meta := reference.Metadata()
			owner := string(meta.Scope)
			if meta.ProjectID != "" {
				owner = meta.ProjectID
			}
			if meta.TenantID != "" {
				owner = meta.TenantID + " / " + owner
			}
			target := fmt.Sprintf("%s · %s · %s", meta.Key, meta.ID, owner)
			encoded, err := json.Marshal(input)
			if err != nil {
				return Action{}, errs.Wrap(errs.KindInternal, err)
			}
			return Action{
				ResourceID: meta.ID, Target: target, Input: encoded, Revision: "secret-format-v1",
				Title: fmt.Sprintf("Check once on the Controller whether this Secret is valid %s data.", input.Format),
				secretCheck: &approvedSecretCheck{
					resolver: resolver, reference: reference, format: input.Format, disclose: disclose,
				},
			}, nil
		},
		Execute: func(context.Context, Authority, Action, string) (Outcome, error) {
			return Outcome{}, errs.New(errs.KindRequestForbidden, "a separate Secret approval is required")
		},
	}
}

func secretScope(actor Authority) operatorchatsecret.Scope {
	return operatorchatsecret.Scope{
		TenantIDs: actor.TenantIDs, AllTenants: actor.GlobalResources(), AllowPlatform: actor.GlobalResources(),
	}
}

func (service *Service) bindSecretDestination(ctx context.Context, work turn, actor Authority, action *Action) error {
	if !action.secretCheck.disclose {
		return nil
	}
	bindings, ok := service.connections.(secretDestinationSource)
	if !ok {
		return errs.New(errs.KindRequestUnavailable, "approved model destination is unavailable")
	}
	if _, ok := service.model.(secretProvider); !ok {
		return errs.New(errs.KindRequestUnavailable, "the current provider cannot perform a secret format check")
	}
	destination, err := bindings.secretDestination(ctx, actor.OperatorID, work.connectionID, work.model)
	if err != nil {
		return err
	}
	action.secretCheck.destination = destination
	action.Title = fmt.Sprintf(
		"Share this Secret once with %s (%s · %s), using %s, to check its %s format.",
		destination.view.Label,
		destination.view.Provider,
		destination.view.ID,
		destination.model,
		action.secretCheck.format,
	)
	if len(action.Title) > 500 {
		return errs.New(errs.KindValidationFailed, "secret disclosure details exceed the approval display limit")
	}
	return nil
}

func (service *Service) executeSecretCheck(
	ctx context.Context, work turn, actor Authority, previous, fresh Action,
) (Outcome, error) {
	plan, current := previous.secretCheck, fresh.secretCheck
	if plan == nil || current == nil || plan.reference != current.reference ||
		plan.disclose != current.disclose || plan.format != current.format {
		return Outcome{}, errs.New(errs.KindStateConflict, "Secret changed after approval")
	}
	var use secretvalue.PlaintextConsumer
	var matched bool
	if plan.disclose {
		request, err := service.approvedSecretProvider(ctx, work, actor, plan.destination)
		if err != nil {
			return Outcome{}, err
		}
		provider := service.model.(secretProvider)
		use = func(value []byte) error {
			if _, err := service.liveAuthority(ctx, work, true, ""); err != nil {
				return err
			}
			if err := service.checkSecretDestination(ctx, actor, plan.destination); err != nil {
				return err
			}
			matched, err = provider.CheckApprovedSecretFormat(ctx, request, plan.format, value)
			return err
		}
	} else {
		use = func(value []byte) error {
			if _, err := service.liveAuthority(ctx, work, true, ""); err != nil {
				return err
			}
			matched = matchesSecretFormat(plan.format, value)
			return nil
		}
	}
	if err := plan.resolver.Use(ctx, secretScope(actor), plan.reference, use); err != nil {
		return Outcome{}, err
	}
	if _, err := service.liveAuthority(ctx, work, true, ""); err != nil {
		return Outcome{}, err
	}
	status := "does not match"
	if matched {
		status = "matches"
	}
	return Outcome{Text: fmt.Sprintf("The Secret %s the %s format.", status, plan.format)}, nil
}

func (service *Service) checkSecretDestination(ctx context.Context, actor Authority, expected secretDestination) error {
	bindings, ok := service.connections.(secretDestinationSource)
	if !ok {
		return errs.New(errs.KindRequestUnavailable, "approved model destination is unavailable")
	}
	current, err := bindings.secretDestination(ctx, actor.OperatorID, expected.view.ID, expected.model)
	if err != nil {
		return err
	}
	if current != expected {
		return errs.New(errs.KindStateConflict, "approved model destination changed")
	}
	return nil
}

func (service *Service) approvedSecretProvider(
	ctx context.Context, work turn, actor Authority, destination secretDestination,
) (operatorchatmodel.Request, error) {
	if work.connectionID != destination.view.ID || work.model != destination.model {
		return operatorchatmodel.Request{}, errs.New(errs.KindStateConflict, "approved model destination changed")
	}
	if _, ok := service.model.(secretProvider); !ok {
		return operatorchatmodel.Request{}, errs.New(
			errs.KindRequestUnavailable,
			"approved model destination is unavailable",
		)
	}
	if err := service.checkSecretDestination(ctx, actor, destination); err != nil {
		return operatorchatmodel.Request{}, err
	}
	request, err := service.connections.Inference(ctx, actor.OperatorID, destination.view.ID)
	if err != nil {
		return operatorchatmodel.Request{}, err
	}
	if request.Provider != destination.view.Provider {
		return operatorchatmodel.Request{}, errs.New(errs.KindStateConflict, "approved model provider changed")
	}
	request.Model = destination.model
	return request, service.checkSecretDestination(ctx, actor, destination)
}

func matchesSecretFormat(format operatorchatmodel.SecretFormat, value []byte) bool {
	if len(value) == 0 {
		return false
	}
	switch format {
	case operatorchatmodel.SecretJSON:
		return json.Valid(value)
	case operatorchatmodel.SecretPEM:
		// Decode returns the remainder after the first complete block.
		if !bytes.HasPrefix(bytes.TrimSpace(value), []byte("-----BEGIN ")) {
			return false
		}
		block, rest := pem.Decode(value)
		if block == nil {
			return false
		}
		clear(block.Bytes)
		return len(bytes.TrimSpace(rest)) == 0
	case operatorchatmodel.SecretHex:
		dst := make([]byte, hex.DecodedLen(len(value)))
		defer clear(dst)
		_, err := hex.Decode(dst, value)
		return err == nil
	case operatorchatmodel.SecretBase64:
		dst := make([]byte, base64.StdEncoding.DecodedLen(len(value)))
		defer clear(dst)
		_, err := base64.StdEncoding.Strict().Decode(dst, value)
		return err == nil
	}
	return false
}

func safeSecretCheckFailure(err error) string {
	if kind, _ := errs.KindOf(err); kind == errs.KindStateConflict || kind == errs.KindRequestNotFound ||
		kind == errs.KindRequestForbidden {
		return "Secret, model destination, or access changed. Request a new approval."
	}
	return "The Secret format check could not finish."
}
