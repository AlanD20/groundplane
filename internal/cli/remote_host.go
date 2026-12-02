package cli

import (
	"fmt"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/spf13/cobra"
)

func newRemoteHostCmd() *cobra.Command {
	cmd := &cobra.Command{Use: "remote-host", Short: "Manage remote Host enrollment"}
	cmd.AddCommand(
		newRemoteHostListCmd(),
		newRemoteHostShowCmd(),
		newRemoteHostCreateCmd(),
		newRemoteHostRemoveCmd(),
		newRemoteHostRevokeCmd(),
		newRemoteHostFetchImageCmd(),
		newRemoteHostInstallCmd(),
		newRemoteHostRecoverCmd(),
		newRemoteHostIssueRegistrationCmd(),
		newRemoteHostRevealRegistrationCmd(),
		newRemoteHostCancelRegistrationCmd(),
	)
	return withExecutionClass(cmd, executionAPI)
}

func newRemoteHostListCmd() *cobra.Command {
	var limit int
	var cursor string
	cmd := &cobra.Command{Use: "list", Short: "List registered remote Hosts", Args: cobra.NoArgs}
	cmd.Flags().IntVar(&limit, "limit", 0, "limit the response page to this many Hosts")
	cmd.Flags().StringVar(&cursor, "cursor", "", "continue at the returned page cursor")
	cmd.RunE = func(cmd *cobra.Command, _ []string) error {
		app := fromContext(cmd)
		page, err := app.Client.ListRemoteHosts(cmd.Context(), limit, cursor)
		if err != nil {
			return err
		}
		rows := make([][]string, 0, len(page.Items))
		for _, host := range page.Items {
			rows = append(rows, []string{host.ID, host.Name, host.State, host.AgentID, fmt.Sprint(host.Generation)})
		}
		return app.Out.Render([]string{"ID", "NAME", "STATE", "AGENT", "GENERATION"}, rows, page)
	}
	return cmd
}

func newRemoteHostShowCmd() *cobra.Command {
	return &cobra.Command{
		Use: "show <host>", Short: "Show current remote Host enrollment", Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			id, err := resolveRemoteHost(cmd, args[0])
			if err != nil {
				return err
			}
			view, err := fromContext(cmd).Client.ShowRemoteHost(cmd.Context(), id)
			return renderRemoteHost(cmd, view, err)
		},
	}
}

func newRemoteHostCreateCmd() *cobra.Command {
	var key string
	cmd := &cobra.Command{
		Use: "create <name>", Short: "Register a remote Host before enrolling its Agent", Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			view, err := fromContext(cmd).Client.CreateRemoteHost(cmd.Context(), args[0], key)
			return renderRemoteHost(cmd, view, err)
		},
	}
	remoteHostKeyFlag(cmd, &key)
	return cmd
}

func newRemoteHostRemoveCmd() *cobra.Command {
	var key string
	cmd := &cobra.Command{
		Use: "remove <host>", Short: "Remove a never-enrolled remote Host and its registration",
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			id, err := resolveRemoteHost(cmd, args[0])
			if err != nil {
				return err
			}
			return fromContext(cmd).Client.RemoveRemoteHost(cmd.Context(), id, key)
		},
	}
	remoteHostKeyFlag(cmd, &key)
	return cmd
}

func newRemoteHostRevokeCmd() *cobra.Command {
	var generation uint64
	var key string
	cmd := &cobra.Command{
		Use: "revoke-enrollment <host>", Short: "Revoke the specified Agent generation", Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			id, err := resolveRemoteHost(cmd, args[0])
			if err != nil {
				return err
			}
			return fromContext(cmd).Client.RevokeRemoteHostEnrollment(cmd.Context(), id, generation, key)
		},
	}
	cmd.Flags().Uint64Var(&generation, "generation", 0, "exact Agent generation to revoke")
	_ = cmd.MarkFlagRequired("generation")
	remoteHostKeyFlag(cmd, &key)
	return cmd
}

func resolveRemoteHost(cmd *cobra.Command, name string) (string, error) {
	app := fromContext(cmd)
	if app.Scope.AsID {
		return name, ids.Validate(ids.KindHost, name)
	}
	var cursor, found string
	for {
		page, err := app.Client.ListRemoteHosts(cmd.Context(), 100, cursor)
		if err != nil {
			return "", err
		}
		for _, host := range page.Items {
			if host.Name != name {
				continue
			}
			if found != "" {
				return "", errs.New(
					errs.KindStateConflict,
					"Multiple remote Hosts use that name. Select the Host with --id",
				)
			}
			found = host.ID
		}
		if page.NextCursor == "" {
			break
		}
		if page.NextCursor == cursor {
			return "", errs.New(errs.KindInternal, "Remote Host listing did not advance")
		}
		cursor = page.NextCursor
	}
	if found == "" {
		return "", errs.New(errs.KindRequestNotFound, "Remote Host was not found")
	}
	return found, nil
}

func renderRemoteHost(cmd *cobra.Command, view api.RemoteHost, err error) error {
	if err != nil {
		return err
	}
	fields, values := fieldsOfVia(map[string]any{
		"id": view.ID, "name": view.Name, "state": view.State, "agent_id": view.AgentID, "generation": view.Generation,
		"credential_expiry": view.CredentialExpiry, "connected": view.Connected, "registration": view.Registration,
	})
	return fromContext(cmd).Out.RenderOne(fields, values, view)
}

func remoteHostKeyFlag(cmd *cobra.Command, key *string) {
	cmd.Flags().StringVar(key, "idempotency-key", "", "reuse this key to retry the same request")
}
