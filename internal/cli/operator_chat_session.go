package cli

import (
	"encoding/json"
	"io"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/cli/apiclient"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/spf13/cobra"
)

func addOperatorChatSessionCommands(root *cobra.Command) {
	var credentialFile string
	root.PersistentFlags().
		StringVar(&credentialFile, "session-file", "", "Read a Console-issued CLI credential from an owner-only file")
	command := func(use, description string, count int, run func(*cobra.Command, apiclient.OperatorChatClient, []string) error) *cobra.Command {
		return &cobra.Command{
			Use: use, Short: description, Args: cobra.ExactArgs(count),
			RunE: func(cmd *cobra.Command, args []string) error {
				credential, err := chatCLICredential(credentialFile)
				if err != nil {
					return err
				}
				return run(cmd, fromContext(cmd).Client.OperatorChat(credential), args)
			},
		}
	}
	var access api.OperatorChatAccess
	var hostCommandPolicyFile string
	var after uint64
	var streamID string
	var selectedModel string
	var historyLimit, historyOffset int
	history := command("history", "List saved chats", 0,
		func(cmd *cobra.Command, client apiclient.OperatorChatClient, _ []string) error {
			entries, err := client.History(cmd.Context(), historyLimit, historyOffset)
			if err != nil {
				return err
			}
			rows := make([][]string, 0, len(entries))
			for _, entry := range entries {
				rows = append(
					rows,
					[]string{entry.ID, entry.Title, entry.Model, entry.UpdatedAt.UTC().Format(time.RFC3339)},
				)
			}
			return fromContext(cmd).Out.Render([]string{"CHAT ID", "TITLE", "MODEL", "UPDATED"}, rows, entries)
		})
	history.Flags().IntVar(&historyLimit, "limit", 25, "Maximum saved chats to return (1–100)")
	history.Flags().IntVar(&historyOffset, "offset", 0, "Number of saved chats to skip")
	start := command("start <connection-id>", "Start a read-only chat", 1,
		func(cmd *cobra.Command, client apiclient.OperatorChatClient, args []string) error {
			session, err := client.Start(cmd.Context(), api.OperatorChatCreateSession{
				OperatorChatAccess: api.OperatorChatAccess{Mode: "read_only", Hosts: "agents", AgentIDs: []string{}},
				ConnectionID:       args[0],
				Model:              selectedModel,
			})
			if err != nil {
				return err
			}
			return renderChatSession(cmd, session)
		})
	start.Flags().StringVar(&selectedModel, "model", "", "Model slug from the connection's catalog")
	models := command("models <connection-id>", "List available models for a connection", 1,
		func(cmd *cobra.Command, client apiclient.OperatorChatClient, args []string) error {
			catalog, err := client.Models(cmd.Context(), args[0])
			if err != nil {
				return err
			}
			rows := make([][]string, 0, len(catalog))
			for _, model := range catalog {
				rows = append(rows, []string{model.Slug, model.DisplayName})
			}
			return fromContext(cmd).Out.Render([]string{"MODEL", "DISPLAY NAME"}, rows, catalog)
		})
	update := command("access <chat-id>", "Set the chat's mode and host access", 1,
		func(cmd *cobra.Command, client apiclient.OperatorChatClient, args []string) error {
			request := access
			if hostCommandPolicyFile != "" {
				if access.Mode != "read_write" {
					return errs.New(errs.KindValidationFailed, "host command policy requires read_write chat access")
				}
				policy, err := loadChatHostCommandPolicy(cmd, hostCommandPolicyFile)
				if err != nil {
					return err
				}
				request.HostCommandPolicy = policy
			}
			session, err := client.Access(cmd.Context(), args[0], request)
			if err != nil {
				return err
			}
			return renderChatSession(cmd, session)
		})
	update.Flags().StringVar(&access.Mode, "mode", "read_only", "read_only or read_write")
	update.Flags().StringVar(&access.Hosts, "hosts", "agents", "all, controller, or agents")
	update.Flags().StringSliceVar(&access.AgentIDs, "agent-host", []string{}, "Agent host IDs when hosts=agents")
	update.Flags().
		StringVar(&hostCommandPolicyFile, "host-command-policy-file", "", "Read restricted-command review policy from a JSON file (or - for stdin); mode is ask, auto, or no_approval")
	events := command("events <chat-id>", "Replay and follow chat events", 1,
		func(cmd *cobra.Command, client apiclient.OperatorChatClient, args []string) error {
			stream := streamID
			if stream == "" {
				if after != 0 {
					return errs.New(errs.KindValidationFailed, "--stream-id is required with a nonzero --after")
				}
				session, err := client.OpenHistory(cmd.Context(), args[0])
				if err != nil {
					return err
				}
				stream = session.StreamID
			}
			encoder := json.NewEncoder(cmd.OutOrStdout())
			return client.Events(cmd.Context(), args[0], stream, after, func(event api.OperatorChatEvent) error {
				return encoder.Encode(event)
			})
		})
	events.Flags().Uint64Var(&after, "after", 0, "Resume after this sequence")
	events.Flags().StringVar(&streamID, "stream-id", "", "Stream ID returned by start or open")
	var approved bool
	decide := command("decide <chat-id> <approval-id>", "Reject or explicitly approve a proposed action", 2,
		func(cmd *cobra.Command, client apiclient.OperatorChatClient, args []string) error {
			return client.Decide(cmd.Context(), args[0], args[1], approved)
		})
	decide.Flags().BoolVar(&approved, "approve", false, "Approve the exact proposal")
	var provider, model string
	connect := command("connect-key <name>", "Connect a provider API key from standard input", 1,
		func(cmd *cobra.Command, client apiclient.OperatorChatClient, args []string) error {
			secret, err := readChatSecret(cmd, "Provider API key: ", 2_048)
			if err != nil {
				return err
			}
			connection, err := client.Connect(cmd.Context(), api.OperatorChatCreateConnection{
				Provider: provider, Model: model, Label: args[0], Secret: secret,
			})
			if err != nil {
				return err
			}
			return fromContext(cmd).Out.RenderOne(
				[]string{
					"ID",
					"CONNECTION",
					"MODEL",
				},
				[]string{connection.ID, connection.Label, connection.Model},
				connection,
			)
		})
	connect.Flags().StringVar(&provider, "provider", "", "openai or anthropic")
	connect.Flags().StringVar(&model, "model", "", "Provider model identifier")
	var taskID string
	send := command("send <chat-id> <message>", "Send a message to the chat", 2,
		func(cmd *cobra.Command, client apiclient.OperatorChatClient, args []string) error {
			if cmd.Flags().Changed("task-id") {
				if err := ids.Validate(ids.KindTask, taskID); err != nil {
					return err
				}
			}
			return client.Send(cmd.Context(), args[0], api.OperatorChatMessage{Text: args[1], TaskID: taskID})
		})
	send.Flags().StringVar(&taskID, "task-id", "", "Attach a Task ID to this turn for server-side verification")
	root.AddCommand(
		start, models, update, events, decide, connect, history, send,
		command("open <chat-id>", "Reopen a saved chat", 1,
			func(cmd *cobra.Command, client apiclient.OperatorChatClient, args []string) error {
				session, err := client.OpenHistory(cmd.Context(), args[0])
				if err != nil {
					return err
				}
				return renderChatSession(cmd, session)
			}),
		command("status", "Show chat access, host inventory, and model connections", 0, renderChatStatus),
		command("stop <chat-id>", "Stop an active turn and invalidate pending proposals", 1,
			func(cmd *cobra.Command, client apiclient.OperatorChatClient, args []string) error {
				return client.Stop(cmd.Context(), args[0])
			}),
		command("delete <chat-id>", "Delete a saved chat and invalidate pending proposals", 1,
			func(cmd *cobra.Command, client apiclient.OperatorChatClient, args []string) error {
				return client.Delete(cmd.Context(), args[0])
			}),
		command("disconnect <connection-id>", "Disconnect a provider account", 1,
			func(cmd *cobra.Command, client apiclient.OperatorChatClient, args []string) error {
				return client.Disconnect(cmd.Context(), args[0])
			}),
		command("logout", "Revoke the current CLI session credential", 0,
			func(cmd *cobra.Command, client apiclient.OperatorChatClient, _ []string) error {
				return client.Logout(cmd.Context())
			}),
	)
}

func loadChatHostCommandPolicy(cmd *cobra.Command, path string) (*api.OperatorChatHostCommandPolicy, error) {
	// This accommodates 32 exact rules with each command fully JSON-escaped.
	const maximumPolicyFileBytes = 512 << 10
	content, err := readValueFile(path, cmd.InOrStdin(), maximumPolicyFileBytes, "Host command policy")
	if err != nil {
		return nil, err
	}
	decoder := json.NewDecoder(strings.NewReader(content))
	decoder.DisallowUnknownFields()
	var policy *api.OperatorChatHostCommandPolicy
	if decoder.Decode(&policy) != nil || policy == nil || decoder.Decode(&struct{}{}) != io.EOF {
		return nil, errs.New(errs.KindValidationFailed, "host command policy file must contain one policy JSON object")
	}
	return policy, nil
}

func chatCLICredential(file string) (string, error) {
	credential := strings.TrimSpace(os.Getenv("GROUNDPLANE_OPERATOR_CHAT_SESSION"))
	if file != "" {
		info, err := os.Lstat(file)
		if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0o077 != 0 || info.Size() > 128 {
			return "", errs.New(
				errs.KindRequestForbidden,
				"operator chat credential file must be a small owner-only regular file",
			)
		}
		raw, err := os.ReadFile(file)
		if err != nil {
			return "", errs.New(errs.KindRequestFailed, "could not read operator chat session credential")
		}
		defer clear(raw)
		credential = strings.TrimSpace(string(raw))
	}
	if len(credential) != 43 || strings.ContainsAny(credential, " \t\r\n") {
		return "", errs.New(
			errs.KindRequestForbidden,
			"use a Console-issued CLI credential through --session-file or GROUNDPLANE_OPERATOR_CHAT_SESSION",
		)
	}
	return credential, nil
}

func renderChatStatus(cmd *cobra.Command, client apiclient.OperatorChatClient, _ []string) error {
	status, err := client.Status(cmd.Context())
	if err != nil {
		return err
	}
	if !status.Authenticated {
		return errs.New(errs.KindRequestForbidden, "operator chat CLI credential is unavailable")
	}
	return fromContext(cmd).Out.RenderOne(
		[]string{
			"HOSTS",
			"MODEL CONNECTIONS",
		},
		[]string{strconv.Itoa(len(status.Hosts)), strconv.Itoa(len(status.Connections))},
		status,
	)
}

func renderChatSession(cmd *cobra.Command, session api.OperatorChatSession) error {
	commandReview := "ask"
	if session.Mode == "read_only" {
		commandReview = "—"
	} else if policy := session.HostCommandPolicy; policy != nil && policy.Mode != "" {
		commandReview = policy.Mode
	}
	return fromContext(cmd).Out.RenderOne(
		[]string{
			"CHAT ID",
			"MODEL",
			"MODE",
			"HOST ACCESS",
			"COMMAND REVIEW",
			"STREAM ID",
		},
		[]string{session.ID, session.Model, session.Mode, session.Hosts, commandReview, session.StreamID},
		session,
	)
}
