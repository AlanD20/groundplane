// Package operatorchatlogs exposes bounded, normalized Service log diagnostics.
package operatorchatlogs

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/operatorchatmodel"
	"github.com/AlanD20/groundplane/internal/controller/operatorchat"
	"github.com/AlanD20/groundplane/internal/controller/servicelogs"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

const (
	linesLimit = 100
	window     = 15 * time.Minute
	timeout    = 6 * time.Second
)

type subscription interface {
	Events() <-chan *agentpb.LogEvent
	Cancel(context.Context)
}

type opener func(context.Context, string, uint32, bool) (subscription, error)
type servingOpener func(context.Context, servicelogs.ServingDiagnostic, uint64, uint32) (subscription, error)
type servingReviewer func(context.Context, string) (servicelogs.ServingDiagnostic, error)

type input struct {
	ServiceID string `json:"service_id"`
}

type selectedSource struct {
	Source     servicelogs.ServingDiagnostic `json:"source"`
	Generation uint64                        `json:"enrollment_generation"`
}

func Tool(logs *servicelogs.Service) operatorchat.Tool {
	return diagnosticTool(logs.ReviewServingDiagnostic, func(
		ctx context.Context, source servicelogs.ServingDiagnostic, generation uint64, tail uint32,
	) (subscription, error) {
		stream, err := logs.OpenServingDiagnostic(ctx, source, generation, tail)
		if err != nil {
			return nil, err
		}
		return stream, nil
	})
}

func diagnosticTool(review servingReviewer, open servingOpener) operatorchat.Tool {
	return operatorchat.Tool{
		Tool: operatorchatmodel.Tool{
			Name: "inspect_service_logs",
			Description: "Read a bounded recent log sample from the acknowledged serving Release of a Service on a granted Host. " +
				"Counts common diagnostic indicators " +
				"such as readiness timeouts, refused connections, and memory errors. " +
				"Returns categories and counts only. No raw log lines are exposed.",
			Schema: json.RawMessage(
				`{"type":"object","properties":{"service_id":{"type":"string","maxLength":30}},` +
					`"required":["service_id"],"additionalProperties":false}`,
			),
		},
		Host: true,
		Plan: func(ctx context.Context, actor operatorchat.Authority, raw json.RawMessage) (operatorchat.Action, error) {
			if actor.OperatorID == "" {
				return operatorchat.Action{}, unauthorized()
			}
			selection, err := decodeInput(raw)
			if err != nil {
				return operatorchat.Action{}, err
			}
			source, err := review(ctx, selection.ServiceID)
			if err != nil {
				return operatorchat.Action{}, err
			}
			host, err := grantedHost(actor, source)
			if err != nil {
				return operatorchat.Action{}, err
			}
			if source.ServiceID != selection.ServiceID {
				return operatorchat.Action{}, errs.New(errs.KindStateConflict, "Service log target changed")
			}
			encoded, err := json.Marshal(selectedSource{Source: source, Generation: host.Generation})
			return operatorchat.Action{
				HostID: host.ID, Target: "Service " + selection.ServiceID + " on " + host.Name, Input: encoded,
			}, err
		},
		Execute: func(ctx context.Context, actor operatorchat.Authority, action operatorchat.Action, _ string) (operatorchat.Outcome, error) {
			if actor.OperatorID == "" {
				return operatorchat.Outcome{}, unauthorized()
			}
			var selected selectedSource
			if err := json.Unmarshal(action.Input, &selected); err != nil {
				return operatorchat.Outcome{}, errs.Wrap(errs.KindInternal, err)
			}
			host, err := grantedHost(actor, selected.Source)
			if err != nil || action.HostID != host.ID || selected.Generation != host.Generation {
				return operatorchat.Outcome{}, unauthorized()
			}
			opened := func(ctx context.Context, _ string, tail uint32, _ bool) (subscription, error) {
				return open(ctx, selected.Source, selected.Generation, tail)
			}
			result, err := readRecent(ctx, opened, selected.Source.ServiceID, time.Now(), timeout)
			if err != nil {
				return operatorchat.Outcome{}, err
			}
			encoded, err := json.Marshal(result)
			return operatorchat.Outcome{Text: string(encoded)}, err
		},
	}
}

func grantedHost(actor operatorchat.Authority, source servicelogs.ServingDiagnostic) (operatorchat.Host, error) {
	if ids.Validate(ids.KindHost, source.HostID) == nil && ids.Validate(ids.KindAgent, source.AgentID) == nil {
		for _, host := range actor.Hosts {
			if host.MatchesAgentPlacement(source.HostID, source.AgentID) &&
				(host.Kind == operatorchat.Control && host.Generation == 0 || host.Kind == "agent" && host.Generation > 0) {
				return host, nil
			}
		}
	}
	return operatorchat.Host{}, errs.New(errs.KindRequestForbidden, "Service log Host is outside the chat grant")
}

func unauthorized() error {
	return errs.New(errs.KindRequestForbidden, "Service log diagnostics require an authenticated operator")
}

func decodeInput(raw []byte) (input, error) {
	var selection input
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&selection) != nil || decoder.Decode(&struct{}{}) != io.EOF ||
		ids.Validate(ids.KindService, selection.ServiceID) != nil {
		return input{}, errs.New(errs.KindMalformedRequest, "A Service ID is required for log diagnostics")
	}
	return selection, nil
}
