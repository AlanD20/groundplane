package operatorchat

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strconv"

	"github.com/AlanD20/groundplane/internal/common/operatorchatmodel"
	"github.com/AlanD20/groundplane/internal/infra/operatorchatknowledge"
	"github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type HostDiagnostics interface {
	Status(ctx context.Context, host Host) (string, error)
	RootDisk(ctx context.Context, host Host) (string, error)
}

func BuiltinTools(reference *operatorchatknowledge.Reference, diagnostics HostDiagnostics) []Tool {
	return []Tool{
		{
			TenantSafe: true,
			Tool: operatorchatmodel.Tool{
				Name: "search_groundplane_reference", Description: "Search the installed Groundplane API, CLI, Console and Blueprint documentation.",
				Schema: json.RawMessage(
					`{"type":"object","properties":{"query":{"type":"string","maxLength":300}},"required":["query"],"additionalProperties":false}`,
				),
			},
			Plan: func(_ context.Context, _ Authority, raw json.RawMessage) (Action, error) {
				var input struct {
					Query string `json:"query"`
				}
				if err := DecodeToolInput(raw, &input); err != nil {
					return Action{}, err
				}
				if input.Query == "" || len(input.Query) > 300 {
					return Action{}, invalidToolInput()
				}
				encoded, err := json.Marshal(input.Query)
				if err != nil {
					return Action{}, errs.Wrap(errs.KindInternal, err)
				}
				return Action{Target: "Installed Groundplane reference", Input: encoded}, nil
			},
			Execute: func(_ context.Context, _ Authority, action Action, _ string) (Outcome, error) {
				var query string
				if err := json.Unmarshal(action.Input, &query); err != nil {
					return Outcome{}, errs.Wrap(errs.KindInternal, err)
				}
				results, err := json.Marshal(reference.Search(query))
				return Outcome{Text: string(results)}, err
			},
		},
		referenceReader(reference),
		{
			TenantSafe: true,
			Tool: operatorchatmodel.Tool{
				Name:        "list_authorized_hosts",
				Description: "List the exact Linux hosts selected for the chat. The list excludes other hosts.",
				Schema:      json.RawMessage(`{"type":"object","properties":{},"additionalProperties":false}`),
			},
			Host: false,
			Plan: func(_ context.Context, _ Authority, raw json.RawMessage) (Action, error) {
				if err := DecodeToolInput(raw, &struct{}{}); err != nil {
					return Action{}, err
				}
				return Action{Target: "Chat host grant"}, nil
			},
			Execute: func(_ context.Context, actor Authority, _ Action, _ string) (Outcome, error) {
				hosts := make([]api.OperatorChatHost, 0, len(actor.Hosts))
				for _, host := range actor.Hosts {
					hosts = append(hosts, host.OperatorChatHost)
				}
				encoded, err := json.Marshal(hosts)
				return Outcome{Text: string(encoded)}, err
			},
		},
		hostTool(
			"inspect_host",
			"Inspect health of an explicitly selected Controller or Agent host.",
			nil,
			diagnostics.Status,
		),
		hostTool(
			"run_root_disk_check",
			"Propose a root filesystem capacity check on an authorized Linux host.",
			func(host Host) string {
				if host.Kind == Control {
					return "/usr/bin/df -h -- /\nRuns as UID/GID 65534 with no additional privileges."
				}
				return "/usr/local/bin/groundplane-agent operator-root-disk\nRuns as UID/GID 65534 in a temporary network-isolated container and reads the root filesystem capacity."
			},
			diagnostics.RootDisk,
		),
	}
}

func referenceReader(reference *operatorchatknowledge.Reference) Tool {
	return Tool{
		TenantSafe: true,
		Tool: operatorchatmodel.Tool{
			Name: "read_groundplane_reference", Description: "Read a documentation section returned by reference search. Follow next_offset for long sections.",
			Schema: json.RawMessage(
				`{"type":"object","properties":{"path":{"type":"string","maxLength":160},"heading":{"type":"string","maxLength":240},"offset":{"type":"integer","minimum":0}},"required":["path","heading","offset"],"additionalProperties":false}`,
			),
		},
		Plan: func(_ context.Context, _ Authority, raw json.RawMessage) (Action, error) {
			var input struct {
				Path    string `json:"path"`
				Heading string `json:"heading"`
				Offset  int    `json:"offset"`
			}
			if err := DecodeToolInput(raw, &input); err != nil {
				return Action{}, err
			}
			if len(input.Path) > 160 || len(input.Heading) > 240 {
				return Action{}, invalidToolInput()
			}
			passage, ok := reference.Read(input.Path, input.Heading, input.Offset)
			if !ok {
				return Action{}, errs.New(errs.KindRequestNotFound, "reference section was not found")
			}
			encoded, err := json.Marshal(passage)
			if err != nil {
				return Action{}, errs.Wrap(errs.KindInternal, err)
			}
			return Action{Target: "Installed Groundplane reference", Input: encoded}, nil
		},
		Execute: func(_ context.Context, _ Authority, action Action, _ string) (Outcome, error) {
			return Outcome{Text: string(action.Input)}, nil
		},
	}
}

func hostTool(
	name, description string,
	command func(Host) string,
	run func(context.Context, Host) (string, error),
) Tool {
	return Tool{
		TenantSafe: true,
		Tool: operatorchatmodel.Tool{
			Name: name, Description: description,
			Schema: json.RawMessage(
				`{"type":"object","properties":{"host_id":{"type":"string","maxLength":80}},"required":["host_id"],"additionalProperties":false}`,
			),
		},
		Host: true, Writes: command != nil,
		Plan: func(_ context.Context, actor Authority, raw json.RawMessage) (Action, error) {
			var input struct {
				HostID string `json:"host_id"`
			}
			if err := DecodeToolInput(raw, &input); err != nil {
				return Action{}, err
			}
			host, err := findHost(actor, input.HostID)
			if err != nil {
				return Action{}, err
			}
			action := Action{
				HostID: host.ID, Target: host.Name + " (" + host.ID + ")",
				Title: description, Revision: strconv.FormatUint(host.Generation, 10),
			}
			if command != nil {
				action.Command = command(host)
			}
			return action, nil
		},
		Execute: func(ctx context.Context, actor Authority, action Action, _ string) (Outcome, error) {
			host, err := findHost(actor, action.HostID)
			if err != nil {
				return Outcome{}, err
			}
			if strconv.FormatUint(host.Generation, 10) != action.Revision {
				return Outcome{}, errs.New(errs.KindStateConflict, "host enrollment changed")
			}
			output, err := run(ctx, host)
			return Outcome{Text: output}, err
		},
	}
}

func findHost(actor Authority, id string) (Host, error) {
	for _, host := range actor.Hosts {
		if host.ID == id {
			return host, nil
		}
	}
	return Host{}, errs.New(errs.KindRequestForbidden, "host is outside the chat grant")
}

func DecodeToolInput[T any](raw []byte, target *T) error {
	if !bytes.HasPrefix(bytes.TrimSpace(raw), []byte("{")) {
		return invalidToolInput()
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return invalidToolInput()
	}
	if err := decoder.Decode(&struct{}{}); err != io.EOF {
		return invalidToolInput()
	}
	return nil
}

func invalidToolInput() error { return errs.New(errs.KindMalformedRequest, "invalid tool input") }

func HostStatusText(status api.Host) string {
	return fmt.Sprintf(
		"Controller: %s (%s)\nAgent: %s\nStorage: %s used of %s\nMemory: %s used of %s\nCPU: %d cores",
		status.Controller.Status, status.Controller.Version, status.Agent.Status,
		status.Disk.Used, status.Disk.Total, status.Memory.Used, status.Memory.Total, status.CPU.Cores,
	)
}
