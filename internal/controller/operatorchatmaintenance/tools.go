// Package operatorchatmaintenance exposes reviewed native infrastructure work
// to operator chat without giving the model access to arbitrary operations.
package operatorchatmaintenance

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/operatorchatmodel"
	"github.com/AlanD20/groundplane/internal/controller/operatorchat"
	"github.com/AlanD20/groundplane/internal/controller/operatorchatworkloads"
	"github.com/AlanD20/groundplane/internal/controller/releaseoperation"
	"github.com/AlanD20/groundplane/internal/controller/softwareactivation"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/services"
	preparation "github.com/AlanD20/groundplane/internal/infra/etcd/softwarepreparation"
	"github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type PreparationReader interface {
	List(context.Context, keyvalue.PageRequest) (keyvalue.Page[preparation.Record], error)
}

type MoveContext interface {
	ReviewServiceMove(context.Context, keyvalue.Versioned[services.ServiceRecord]) (*api.ServiceMoveContext, error)
}

const softwareSchema = `{"type":"object","properties":{"preparation_task_id":{"type":"string","maxLength":31}},"required":["preparation_task_id"],"additionalProperties":false}`

func SoftwareTools(reader PreparationReader, activator *softwareactivation.Service) []operatorchat.Tool {
	if reader == nil || activator == nil {
		return nil
	}
	return []operatorchat.Tool{
		{
			Tool: operatorchatmodel.Tool{
				Name:        "list_software_preparations",
				Description: "List recent Groundplane software preparations and find a verified preparation Task ID.",
				Schema:      json.RawMessage(`{"type":"object","properties":{},"additionalProperties":false}`),
			},
			Plan: func(_ context.Context, _ operatorchat.Authority, raw json.RawMessage) (operatorchat.Action, error) {
				if err := operatorchat.DecodeToolInput(raw, &struct{}{}); err != nil {
					return operatorchat.Action{}, err
				}
				return operatorchat.Action{Target: "Groundplane software"}, nil
			},
			Execute: func(ctx context.Context, _ operatorchat.Authority, _ operatorchat.Action, _ string) (operatorchat.Outcome, error) {
				page, err := reader.List(ctx, keyvalue.PageRequest{Limit: 12, Descending: true})
				if err != nil {
					return operatorchat.Outcome{}, err
				}
				type row struct {
					TaskID, Selection, Release, Status string
				}
				rows := make([]row, 0, len(page.Items))
				for _, item := range page.Items {
					record := item.Record
					rows = append(rows, row{
						TaskID: record.TaskID, Selection: string(record.Source.Selection),
						Release: record.Source.OriginalRef, Status: string(record.Progress.Phase),
					})
				}
				return encodeOutcome(rows)
			},
		},
		softwareTool(
			"review_software_activation",
			"Review a verified Groundplane software preparation.",
			false,
			activator,
		),
		softwareTool(
			"activate_prepared_software",
			"Propose activating one verified Groundplane software preparation.",
			true,
			activator,
		),
	}
}

func softwareTool(name, description string, writes bool, activator *softwareactivation.Service) operatorchat.Tool {
	return operatorchat.Tool{
		Tool:   operatorchatmodel.Tool{Name: name, Description: description, Schema: json.RawMessage(softwareSchema)},
		Writes: writes,
		Plan: func(ctx context.Context, _ operatorchat.Authority, raw json.RawMessage) (operatorchat.Action, error) {
			var request struct {
				TaskID string `json:"preparation_task_id"`
			}
			if err := operatorchat.DecodeToolInput(raw, &request); err != nil {
				return operatorchat.Action{}, err
			}
			if ids.Validate(ids.KindTask, request.TaskID) != nil {
				return operatorchat.Action{}, errs.New(
					errs.KindMalformedRequest,
					"invalid software preparation Task ID",
				)
			}
			review, err := activator.Review(ctx, request.TaskID)
			if err != nil {
				return operatorchat.Action{}, err
			}
			plan := struct {
				TaskID string
				Review softwareactivation.Review
			}{request.TaskID, review}
			data, err := json.Marshal(plan)
			return operatorchat.Action{
				Target: "Groundplane " + review.Selection + " software",
				Title:  "Apply verified software preparation",
				Command: fmt.Sprintf("Preparation %s\nRelease %s\nSource %s\nController %s\nAgent %s\nConsole %s",
					request.TaskID, review.Ref, review.Source, review.Controller, review.Agent, review.Console),
				Revision: review.Revision, Input: data,
			}, err
		},
		Execute: func(ctx context.Context, _ operatorchat.Authority, action operatorchat.Action, key string) (operatorchat.Outcome, error) {
			if !writes {
				return operatorchat.Outcome{Text: action.Command}, nil
			}
			var input struct{ TaskID string }
			if err := json.Unmarshal(action.Input, &input); err != nil {
				return operatorchat.Outcome{}, errs.Wrap(errs.KindInternal, err)
			}
			result, err := activator.StartReviewed(ctx, input.TaskID, action.Revision, key)
			return operatorchat.Outcome{TaskID: result.TaskID, Text: "Software activation Task accepted"}, err
		},
	}
}

type moveRequest struct {
	ServiceID   string `json:"service_id"`
	Destination string `json:"destination_host_id"`
}

type movePlan struct {
	ServiceID string
	Revision  int64
	Input     releaseoperation.ServiceMoveInput
}

func MoveTool(
	reader operatorchatworkloads.ServiceReader,
	reviewer MoveContext,
	releases *releaseoperation.Service,
) operatorchat.Tool {
	return operatorchat.Tool{
		Tool: operatorchatmodel.Tool{
			Name:        "move_service",
			Description: "Propose a native Service Move to a specific Host. Groundplane validates the serving release and edge. Only eligible stateless Services can move.",
			Schema: json.RawMessage(
				`{"type":"object","properties":{"service_id":{"type":"string"},"destination_host_id":{"type":"string"}},"required":["service_id","destination_host_id"],"additionalProperties":false}`,
			),
		},
		Writes: true,
		Plan: func(ctx context.Context, _ operatorchat.Authority, raw json.RawMessage) (operatorchat.Action, error) {
			var request moveRequest
			if err := operatorchat.DecodeToolInput(raw, &request); err != nil {
				return operatorchat.Action{}, err
			}
			if ids.Validate(ids.KindService, request.ServiceID) != nil ||
				ids.Validate(ids.KindHost, request.Destination) != nil {
				return operatorchat.Action{}, errs.New(
					errs.KindMalformedRequest,
					"invalid Service or destination Host ID",
				)
			}
			service, err := reader.GetService(ctx, request.ServiceID)
			if err != nil {
				return operatorchat.Action{}, err
			}
			move, err := reviewer.ReviewServiceMove(ctx, service)
			if err != nil {
				return operatorchat.Action{}, err
			}
			if move == nil || request.Destination == move.SourceHostID || request.Destination == move.EdgeHostID {
				return operatorchat.Action{}, errs.New(
					errs.KindStateConflict,
					"the current Service or destination is not eligible for Move",
				)
			}
			input := movePlan{
				ServiceID: request.ServiceID, Revision: service.Revision,
				Input: releaseoperation.ServiceMoveInput{
					DestinationHostID: request.Destination, SourceReleaseID: move.SourceReleaseID, EdgeHostID: move.EdgeHostID,
				},
			}
			data, err := json.Marshal(input)
			return operatorchat.Action{
				Target: service.Record.Desired.Name + " (" + request.ServiceID + ")", Title: "Move serving Service",
				Command: fmt.Sprintf("Serving Release %s\nSource Host %s\nDestination Host %s\nEdge Host %s",
					move.SourceReleaseID, move.SourceHostID, request.Destination, move.EdgeHostID),
				Revision: strconv.FormatInt(service.Revision, 10), Input: data,
			}, err
		},
		Execute: func(ctx context.Context, _ operatorchat.Authority, action operatorchat.Action, key string) (operatorchat.Outcome, error) {
			var input movePlan
			if err := json.Unmarshal(action.Input, &input); err != nil {
				return operatorchat.Outcome{}, errs.Wrap(errs.KindInternal, err)
			}
			accepted, err := releases.MoveServiceReviewed(ctx, input.ServiceID, input.Input, key, input.Revision)
			if err != nil {
				return operatorchat.Outcome{}, err
			}
			var receipt api.TaskAccepted
			if err := json.Unmarshal(accepted.Body, &receipt); err != nil || receipt.TaskID == "" {
				return operatorchat.Outcome{}, errs.New(errs.KindInternal, "native Service Move response is invalid")
			}
			return operatorchat.Outcome{TaskID: receipt.TaskID, Text: "Service Move Task accepted"}, nil
		},
	}
}

func encodeOutcome[T any](value T) (operatorchat.Outcome, error) {
	raw, err := json.Marshal(value)
	return operatorchat.Outcome{Text: string(raw)}, err
}
