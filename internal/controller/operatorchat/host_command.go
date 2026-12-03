package operatorchat

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"unicode"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/operatorchatmodel"
	"github.com/AlanD20/groundplane/internal/common/operatorhostpolicy"
	"github.com/AlanD20/groundplane/internal/infra/docker/operatorhostexec"
	"github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const maxReviewCommandBytes = 2_500

type hostCommandPlan struct {
	host  Host
	entry operatorhostpolicy.Entry
}

type RestrictedHostExecutor func(context.Context, Host, operatorhostpolicy.Command) (operatorhostexec.Result, error)

func RestrictedHostCommandTool(execute RestrictedHostExecutor) Tool {
	return Tool{
		Tool: operatorchatmodel.Tool{
			Name: "run_restricted_host_command",
			Description: "Run an executable or a shell script in the restricted workspace on one selected Linux host. " +
				"The workspace has no host files, sockets, secrets, or external network access. " +
				"Groundplane applies the operator's command review policy.",
			Schema: json.RawMessage(`{"type":"object","properties":{
				"host_id":{"type":"string","maxLength":31},
				"executable":{"type":"string","maxLength":2048},
				"args":{"type":"array","maxItems":32,"items":{"type":"string","maxLength":2048}},
				"script":{"type":"string","maxLength":2048}
			},"required":["host_id"],"additionalProperties":false}`),
		},
		Writes: true, Host: true, TenantSafe: true, restrictedCommand: true,
		Plan: planHostCommand,
		Execute: func(ctx context.Context, actor Authority, action Action, _ string) (Outcome, error) {
			plan := action.command
			if plan == nil || !slices.Contains(actor.Hosts, plan.host) || execute == nil {
				return Outcome{}, errs.New(errs.KindRequestForbidden, "restricted command target is not authorized")
			}
			result, err := execute(ctx, plan.host, plan.entry.Command)
			if err != nil {
				return Outcome{}, err
			}
			output, err := json.Marshal(result)
			if err != nil {
				return Outcome{}, errs.Wrap(errs.KindInternal, err)
			}
			if len(output) > maxToolOutput {
				result.Stdout, result.Stderr = bounded(result.Stdout, 900), bounded(result.Stderr, 900)
				result.Truncated = true
				output, err = json.Marshal(result)
			}
			return Outcome{Text: string(output)}, err
		},
	}
}

func planHostCommand(_ context.Context, actor Authority, raw json.RawMessage) (Action, error) {
	var input api.OperatorChatHostCommandRule
	if err := DecodeToolInput(raw, &input); err != nil {
		return Action{}, err
	}
	command := operatorhostpolicy.Command{Executable: input.Executable, Args: input.Args, Script: input.Script}
	if err := command.Validate(); err != nil {
		return Action{}, err
	}
	index := slices.IndexFunc(actor.Hosts, func(host Host) bool { return host.ID == input.HostID })
	if index == -1 || ids.Validate(ids.KindHost, actor.Hosts[index].commandTargetID()) != nil {
		return Action{}, errs.New(errs.KindRequestForbidden, "restricted command target is not authorized")
	}
	host := actor.Hosts[index]
	encoded, err := json.Marshal(input)
	if err != nil {
		return Action{}, errs.Wrap(errs.KindInternal, err)
	}
	// Review the exact command rather than a shell-like rendering of argv.
	var review any = append([]string{command.Executable}, command.Args...)
	if command.Script != "" {
		review = command.Script
	}
	visible, err := json.MarshalIndent(review, "", "  ")
	if err != nil {
		return Action{}, errs.Wrap(errs.KindInternal, err)
	}
	if len(visible) > maxReviewCommandBytes || strings.ContainsFunc(string(visible), func(r rune) bool {
		return unicode.Is(unicode.Cf, r)
	}) {
		return Action{}, errs.New(errs.KindValidationFailed, "restricted command exceeds the review display boundary")
	}
	return Action{
		HostID: host.ID, ResourceID: host.commandTargetID(), Target: host.Name + " · " + host.commandTargetID(),
		Title: "Run in the restricted workspace on " + host.Name, Command: string(visible),
		Revision: fmt.Sprintf("%s:%d", host.commandTargetID(), host.Generation), Input: encoded,
		command: &hostCommandPlan{
			host: host, entry: operatorhostpolicy.Entry{HostID: host.commandTargetID(), Command: command},
		},
	}, nil
}

func (service *Service) executeRestrictedCommand(
	ctx context.Context, work turn, actor Authority, tool Tool, plan Action, approvalID string,
) (Outcome, error) {
	service.audit.Info("operator chat restricted command dispatch", "operator", actor.OperatorID,
		"conversation", work.id, "host", plan.ResourceID, "approval", approvalID, "automatic", approvalID == "")
	result, err := tool.Execute(ctx, actor, plan, ids.NewULID())
	if _, authorityErr := service.liveAuthority(ctx, work, true, plan.HostID); authorityErr != nil {
		return Outcome{}, authorityErr
	}
	return result, err
}

func (service *Service) dispatchAutomaticCommand(
	ctx context.Context, work turn, actor Authority, tool Tool, plan Action,
) (string, error) {
	if err := service.emit(work, api.OperatorChatEvent{
		Kind: "tool_started", Tool: tool.Name, Target: plan.Target, Status: "automatic",
	}); err != nil {
		return "", err
	}
	outcome, err := service.executeRestrictedCommand(ctx, work, actor, tool, plan, "")
	if ctx.Err() != nil {
		return "", ctx.Err()
	}
	if err != nil {
		return service.denied(work, tool.Name, restrictedCommandFailure(err))
	}
	return outcome.Text, service.emit(work, api.OperatorChatEvent{
		Kind: "tool_result", Tool: tool.Name, Target: plan.Target, Text: outcome.Text, Status: "completed",
	})
}

func restrictedCommandFailure(err error) string {
	var problem *errs.Error
	if errors.As(err, &problem) {
		switch detail := problem.ToProblem().Detail; detail {
		case "restricted host command image is unavailable":
			return "The pinned shell image is unavailable on the selected host."
		case "restricted command is unavailable on the selected Agent":
			return "The selected Agent could not run the restricted command. Check its connection and installed version."
		case "restricted host command isolation could not be verified":
			return "Groundplane could not verify command isolation on the selected host."
		}
	}
	return safeFailure(err)
}
