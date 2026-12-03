package cli

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/operatorchatlink"
	"github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/spf13/cobra"
	"golang.org/x/term"
)

func newOperatorChatConnectCmd() *cobra.Command {
	var model string
	command := &cobra.Command{
		Use: "connect-chatgpt", Short: "Connect a ChatGPT subscription using a Console handoff",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			client := fromContext(cmd).Client
			if _, err := client.OperatorChatHTTPSOrigin(); err != nil {
				return err
			}
			code, err := readChatHandoffCode(cmd)
			if err != nil {
				return err
			}
			if err := client.CheckOperatorChatLink(cmd.Context(), code); err != nil {
				return err
			}
			oauth := operatorchatlink.NewClient(nil)
			credentials, err := signInChatGPT(cmd.Context(), cmd.ErrOrStderr(), oauth)
			if err != nil {
				return err
			}
			selected, err := prepareChatSignInModel(cmd.Context(), oauth, credentials, model)
			if err != nil {
				return err
			}
			connection, err := client.CompleteOperatorChatLink(cmd.Context(), api.OperatorChatLinkComplete{
				Code: code, Model: selected.Slug, Credentials: credentials,
			})
			if err != nil {
				// The Controller may have stored the connection before the
				// reply was lost. Keep the grant available for reconciliation.
				return err
			}
			return fromContext(cmd).Out.RenderOne(
				[]string{"CONNECTION", "MODEL"}, []string{connection.Label, connection.Model}, connection,
			)
		},
	}
	command.Flags().StringVar(&model, "model", "", "Choose an eligible model by slug")
	return command
}

type chatSignInProvider interface {
	Models(context.Context, string) ([]operatorchatlink.Model, error)
	Revoke(context.Context, operatorchatlink.Credentials) error
}

const chatSignInRevocationNotice = ". ChatGPT grant revocation could not be confirmed. Revoke the grant in your OpenAI account."

func prepareChatSignInModel(
	ctx context.Context,
	provider chatSignInProvider,
	credentials operatorchatlink.Credentials,
	requested string,
) (operatorchatlink.Model, error) {
	models, err := provider.Models(ctx, credentials.AccessToken)
	var selected operatorchatlink.Model
	if err == nil {
		selected, err = chatSignInModel(models, requested)
	}
	if err == nil {
		return selected, nil
	}
	// No handoff has been sent, so Groundplane cannot own this grant yet.
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
	defer cancel()
	if revokeErr := provider.Revoke(cleanupCtx, credentials); revokeErr != nil {
		kind, detail := errs.KindRequestFailed, "ChatGPT model setup failed"
		var failure *errs.Error
		if errors.As(err, &failure) {
			kind, detail = failure.Kind(), failure.ToProblem().Detail
		}
		return operatorchatlink.Model{}, errs.New(kind, detail+chatSignInRevocationNotice)
	}
	return operatorchatlink.Model{}, err
}

func readChatHandoffCode(cmd *cobra.Command) (string, error) {
	code, err := readChatSecret(cmd, "One-time code from the Groundplane Console: ", 43)
	if err != nil {
		return "", err
	}
	if len(code) != 43 || strings.ContainsAny(code, " \t\r\n") {
		return "", errs.New(errs.KindMalformedRequest, "invalid Groundplane handoff code")
	}
	return code, nil
}

func readChatSecret(cmd *cobra.Command, prompt string, limit int) (string, error) {
	if _, err := fmt.Fprint(cmd.ErrOrStderr(), prompt); err != nil {
		return "", errs.Wrap(errs.KindRequestFailed, err)
	}
	in := cmd.InOrStdin()
	var raw []byte
	var err error
	if file, ok := in.(*os.File); ok && term.IsTerminal(int(file.Fd())) {
		raw, err = term.ReadPassword(int(file.Fd()))
		_, _ = fmt.Fprintln(cmd.ErrOrStderr())
	} else {
		raw, err = bufio.NewReaderSize(io.LimitReader(in, int64(limit+3)), limit+3).ReadBytes('\n')
	}
	defer clear(raw)
	if err != nil && err != io.EOF {
		return "", errs.New(errs.KindRequestFailed, "could not read the credential")
	}
	secret := strings.TrimSpace(string(raw))
	if len(secret) == 0 || len(secret) > limit {
		return "", errs.New(errs.KindMalformedRequest, "credential length is invalid")
	}
	return secret, nil
}

func chatSignInModel(models []operatorchatlink.Model, requested string) (operatorchatlink.Model, error) {
	if len(models) == 0 {
		return operatorchatlink.Model{}, errs.New(
			errs.KindRequestUnavailable,
			"this ChatGPT account has no available models",
		)
	}
	if requested == "" {
		return models[0], nil
	}
	index := slices.IndexFunc(models, func(model operatorchatlink.Model) bool { return model.Slug == requested })
	if index < 0 {
		return operatorchatlink.Model{}, errs.New(
			errs.KindMalformedRequest,
			"requested model is unavailable for this ChatGPT account",
		)
	}
	return models[index], nil
}

func signInChatGPT(
	ctx context.Context, out io.Writer, client *operatorchatlink.Client,
) (operatorchatlink.Credentials, error) {
	hostID, err := chatSignInHostID()
	if err != nil {
		return operatorchatlink.Credentials{}, err
	}
	config := net.ListenConfig{}
	listener, err := config.Listen(ctx, "tcp4", "127.0.0.1:0")
	if err != nil {
		return operatorchatlink.Credentials{}, errs.New(
			errs.KindRequestUnavailable,
			"could not listen for the local ChatGPT sign-in",
		)
	}
	defer listener.Close()
	host := listener.Addr().String()
	attempt, browserURL, err := operatorchatlink.Begin(hostID, "http://"+host+operatorchatlink.CallbackPath, nil)
	if err != nil {
		return operatorchatlink.Credentials{}, err
	}
	parsed, err := url.Parse(browserURL)
	if err != nil {
		return operatorchatlink.Credentials{}, errs.New(errs.KindInternal, "ChatGPT sign-in URL is invalid")
	}
	timeout, cancel := context.WithTimeout(ctx, 10*time.Minute)
	defer cancel()
	callbacks := make(chan url.Values, 1)
	mux := http.NewServeMux()
	mux.HandleFunc("GET "+operatorchatlink.CallbackPath, func(w http.ResponseWriter, request *http.Request) {
		if request.Host != host || request.URL.Query().Get("state") != parsed.Query().Get("state") {
			http.Error(w, "This sign-in attempt is unavailable.", http.StatusBadRequest)
			return
		}
		select {
		case callbacks <- request.URL.Query():
			w.Header().Set("Cache-Control", "no-store")
			w.Header().Set("Referrer-Policy", "no-referrer")
			_, _ = fmt.Fprint(
				w,
				"ChatGPT authorization returned. Go back to your terminal to finish connecting Groundplane.",
			)
		default:
			http.Error(w, "This sign-in attempt was already returned.", http.StatusConflict)
		}
	})
	server := &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		WriteTimeout:      5 * time.Second,
		MaxHeaderBytes:    16 << 10,
	}
	defer server.Close()
	serving := make(chan error, 1)
	go func() { serving <- server.Serve(listener) }()
	if _, err := fmt.Fprintf(out, "Open this URL to authorize ChatGPT:\n%s\n", browserURL); err != nil {
		return operatorchatlink.Credentials{}, errs.Wrap(errs.KindRequestFailed, err)
	}
	select {
	case callback := <-callbacks:
		return client.Complete(timeout, attempt, callback)
	case <-timeout.Done():
		return operatorchatlink.Credentials{}, errs.New(
			errs.KindRequestFailed,
			"the local ChatGPT sign-in timed out or was cancelled",
		)
	case <-serving:
		return operatorchatlink.Credentials{}, errs.New(
			errs.KindRequestUnavailable,
			"the local ChatGPT callback listener stopped",
		)
	}
}

func chatSignInHostID() (string, error) {
	base, err := os.UserConfigDir()
	if err != nil {
		return "", errs.Wrap(errs.KindRequestFailed, err)
	}
	dir := filepath.Join(base, "groundplane")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", errs.Wrap(errs.KindRequestFailed, err)
	}
	path := filepath.Join(dir, "chatgpt-host-id")
	for range 2 {
		info, err := os.Lstat(path)
		if err == nil {
			if !info.Mode().IsRegular() || info.Size() > 128 {
				return "", errs.New(errs.KindRequestForbidden, "the saved ChatGPT host identifier is invalid")
			}
			identifier, err := os.ReadFile(path)
			if err != nil {
				return "", errs.Wrap(errs.KindRequestFailed, err)
			}
			return strings.TrimSpace(string(identifier)), nil
		}
		if !os.IsNotExist(err) {
			return "", errs.Wrap(errs.KindRequestFailed, err)
		}
		identifier := operatorchatlink.NewHostID()
		file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
		if os.IsExist(err) {
			continue
		}
		if err != nil {
			return "", errs.Wrap(errs.KindRequestFailed, err)
		}
		_, writeErr := file.WriteString(identifier + "\n")
		closeErr := file.Close()
		if writeErr != nil || closeErr != nil {
			return "", errs.New(errs.KindRequestFailed, "could not save the ChatGPT host identifier")
		}
		return identifier, nil
	}
	return "", errs.New(errs.KindStateConflict, "the ChatGPT host identifier changed")
}
