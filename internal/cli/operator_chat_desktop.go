package cli

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"mime"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/AlanD20/groundplane/internal/common/operatorchatlink"
	"github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/spf13/cobra"
)

const (
	chatDesktopAddress = "127.0.0.1:14557"
	chatDesktopOrigin  = "http://" + chatDesktopAddress
	chatDesktopCookie  = "groundplane-chatgpt-result"
	chatDesktopTimeout = 10 * time.Minute
)

func newOperatorChatDesktopCmd() *cobra.Command {
	var model string
	cmd := &cobra.Command{
		Use: "desktop", Short: "Receive ChatGPT sign-in from Groundplane in this browser",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			client := fromContext(cmd).Client
			origin, err := client.OperatorChatHTTPSOrigin()
			if err != nil {
				return err
			}
			hostID, err := chatSignInHostID()
			if err != nil {
				return err
			}
			ctx, cancel := context.WithCancel(cmd.Context())
			defer cancel()
			return serveChatDesktop(ctx, cancel, cmd.ErrOrStderr(), &chatDesktop{
				ctx: ctx, origin: origin, hostID: hostID, model: model,
				controller: client, provider: operatorchatlink.NewClient(nil),
			})
		},
	}
	cmd.Flags().StringVar(&model, "model", "", "Choose an eligible model by slug")
	return cmd
}

func serveChatDesktop(ctx context.Context, cancel context.CancelFunc, output io.Writer, desktop *chatDesktop) error {
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp4", chatDesktopAddress)
	if err != nil {
		return errs.New(errs.KindRequestUnavailable, "Could not listen on "+chatDesktopAddress+" for ChatGPT sign-in")
	}
	defer listener.Close()
	if _, err := fmt.Fprintln(output, "Ready for ChatGPT sign-in. Choose Continue with ChatGPT in the Groundplane Console. Press Ctrl+C to stop."); err != nil {
		return errs.Wrap(errs.KindRequestFailed, err)
	}
	server := &http.Server{
		Handler: desktop, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 8 * time.Second,
		WriteTimeout: 15 * time.Second, IdleTimeout: 15 * time.Second, MaxHeaderBytes: 16 << 10,
		BaseContext: func(net.Listener) context.Context { return ctx },
		ErrorLog:    log.New(io.Discard, "", 0),
	}
	served := make(chan error, 1)
	go func() { served <- server.Serve(listener) }()
	select {
	case <-ctx.Done():
	case err = <-served:
	}
	cancel()
	shutdown, done := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer done()
	if server.Shutdown(shutdown) != nil {
		_ = server.Close()
	}
	desktop.workers.Wait()
	if err != nil && !errors.Is(err, http.ErrServerClosed) {
		return errs.New(errs.KindRequestUnavailable, "The local ChatGPT sign-in listener stopped")
	}
	return nil
}

type chatDesktopController interface {
	CheckOperatorChatLink(context.Context, string) error
	CompleteOperatorChatLink(context.Context, api.OperatorChatLinkComplete) (api.OperatorChatConnection, error)
}

type chatDesktopProvider interface {
	chatSignInProvider
	Complete(context.Context, *operatorchatlink.Attempt, url.Values) (operatorchatlink.Credentials, error)
}

type chatDesktopAttempt struct {
	ctx       context.Context
	cancel    context.CancelFunc
	code      string
	oauth     *operatorchatlink.Attempt
	state     string
	resultID  string
	finishing bool
	done      bool
	failure   string
}

type chatDesktop struct {
	ctx        context.Context
	origin     string
	hostID     string
	model      string
	controller chatDesktopController
	provider   chatDesktopProvider

	mu       sync.Mutex
	checking bool
	current  *chatDesktopAttempt
	workers  sync.WaitGroup
}

func (desktop *chatDesktop) ServeHTTP(w http.ResponseWriter, request *http.Request) {
	setChatDesktopHeaders(w.Header())
	host, _, err := net.SplitHostPort(request.RemoteAddr)
	if err != nil || host != "127.0.0.1" || request.Host != chatDesktopAddress || request.URL.IsAbs() ||
		request.URL.EscapedPath() != request.URL.Path {
		desktop.page(
			w,
			http.StatusBadRequest,
			"ChatGPT sign-in is unavailable",
			"Open the setup link from Groundplane.",
		)
		return
	}
	if request.URL.Path != operatorchatlink.CallbackPath && (request.URL.RawQuery != "" || request.URL.ForceQuery) {
		desktop.page(
			w,
			http.StatusBadRequest,
			"ChatGPT sign-in is unavailable",
			"Open the setup link from Groundplane.",
		)
		return
	}
	switch {
	case request.Method == http.MethodGet && request.URL.Path == "/connect":
		renderChatDesktopPage(w, http.StatusOK, chatDesktopPage{
			Title: "Connect ChatGPT", Detail: "Waiting for a connection request from Groundplane.",
			ReturnURL: desktop.origin + "/#ai-chat", Connect: true,
		})
	case request.Method == http.MethodGet && request.URL.Path == "/connect.js":
		w.Header().Set("Content-Type", "application/javascript; charset=utf-8")
		_, _ = io.WriteString(w, chatDesktopScript)
	case request.Method == http.MethodPost && request.URL.Path == "/connect":
		desktop.connect(w, request)
	case request.Method == http.MethodGet && request.URL.Path == operatorchatlink.CallbackPath:
		desktop.callback(w, request)
	case request.Method == http.MethodGet && request.URL.Path == "/result":
		desktop.result(w, request)
	default:
		desktop.page(w, http.StatusNotFound, "ChatGPT sign-in is unavailable", "Open the setup link from Groundplane.")
	}
}

func (desktop *chatDesktop) connect(w http.ResponseWriter, request *http.Request) {
	origins := request.Header.Values("Origin")
	if len(origins) != 1 || origins[0] != chatDesktopOrigin {
		desktop.page(
			w,
			http.StatusForbidden,
			"Open setup from Groundplane",
			"This helper accepts requests from its own local page.",
		)
		return
	}
	code, valid := chatDesktopHandoff(w, request)
	if !valid {
		desktop.page(
			w,
			http.StatusBadRequest,
			"The setup link is invalid",
			"Return to Groundplane and start connecting again.",
		)
		return
	}
	if !desktop.beginCheck(code) {
		desktop.page(
			w,
			http.StatusConflict,
			"A connection is already in progress",
			"Finish the open ChatGPT sign-in first.",
		)
		return
	}
	defer desktop.endCheck()
	check, done := context.WithTimeout(request.Context(), 5*time.Second)
	err := desktop.controller.CheckOperatorChatLink(check, code)
	done()
	if err != nil {
		desktop.page(
			w,
			http.StatusForbidden,
			"The setup link is unavailable",
			"Check that the helper points to this Console, then start again.",
		)
		return
	}
	oauth, authorization, err := operatorchatlink.Begin(
		desktop.hostID,
		chatDesktopOrigin+operatorchatlink.CallbackPath,
		nil,
	)
	if err != nil {
		desktop.page(
			w,
			http.StatusServiceUnavailable,
			"ChatGPT sign-in could not start",
			"Restart the helper and try again.",
		)
		return
	}
	parsed, err := url.Parse(authorization)
	if err != nil || parsed.Scheme != "https" || parsed.Host != "auth.openai.com" || parsed.User != nil ||
		parsed.Path != "/api/accounts/authorize" || !validChatDesktopToken(parsed.Query().Get("state")) {
		desktop.page(
			w,
			http.StatusServiceUnavailable,
			"ChatGPT sign-in could not start",
			"Restart the helper and try again.",
		)
		return
	}
	if !desktop.begin(code, oauth, parsed.Query().Get("state")) {
		desktop.page(
			w,
			http.StatusConflict,
			"The setup link is unavailable",
			"Return to Groundplane and start connecting again.",
		)
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	_ = json.NewEncoder(w).Encode(struct {
		Authorization string `json:"authorization"`
	}{authorization})
}

func chatDesktopHandoff(w http.ResponseWriter, request *http.Request) (string, bool) {
	media, _, err := mime.ParseMediaType(request.Header.Get("Content-Type"))
	if err != nil || media != "application/x-www-form-urlencoded" {
		return "", false
	}
	request.Body = http.MaxBytesReader(w, request.Body, 128)
	if err := request.ParseForm(); err != nil || len(request.PostForm) != 1 || len(request.PostForm["code"]) != 1 {
		return "", false
	}
	code := request.PostForm.Get("code")
	return code, validChatDesktopToken(code)
}

func validChatDesktopToken(code string) bool {
	if len(code) != base64.RawURLEncoding.EncodedLen(sha256.Size) {
		return false
	}
	raw, err := base64.RawURLEncoding.Strict().DecodeString(code)
	defer clear(raw)
	return err == nil && len(raw) == sha256.Size &&
		base64.RawURLEncoding.EncodeToString(raw) == code
}

func (desktop *chatDesktop) beginCheck(code string) bool {
	desktop.mu.Lock()
	defer desktop.mu.Unlock()
	if desktop.ctx.Err() != nil || desktop.checking || desktop.linkBusy(code) {
		return false
	}
	desktop.checking = true
	return true
}

func (desktop *chatDesktop) endCheck() {
	desktop.mu.Lock()
	desktop.checking = false
	desktop.mu.Unlock()
}

// linkBusy is called with desktop.mu held. A different valid Console handoff
// may replace a waiting browser authorization, but never a credential transfer.
func (desktop *chatDesktop) linkBusy(code string) bool {
	current := desktop.current
	return current != nil && !current.done &&
		(current.finishing || current.ctx.Err() == nil && current.code == code)
}

func (desktop *chatDesktop) begin(code string, oauth *operatorchatlink.Attempt, state string) bool {
	desktop.mu.Lock()
	defer desktop.mu.Unlock()
	if desktop.ctx.Err() != nil || desktop.linkBusy(code) {
		return false
	}
	if current := desktop.current; current != nil {
		current.cancel()
	}
	ctx, cancel := context.WithTimeout(desktop.ctx, chatDesktopTimeout)
	attempt := &chatDesktopAttempt{ctx: ctx, cancel: cancel, code: code, oauth: oauth, state: state}
	desktop.current = attempt
	context.AfterFunc(ctx, func() {
		desktop.mu.Lock()
		defer desktop.mu.Unlock()
		if !attempt.finishing {
			attempt.code, attempt.state, attempt.oauth = "", "", nil
			if desktop.current == attempt {
				desktop.current = nil
			}
		}
	})
	return true
}

func (desktop *chatDesktop) callback(w http.ResponseWriter, request *http.Request) {
	if len(request.URL.RawQuery) > 12<<10 {
		desktop.page(
			w,
			http.StatusBadRequest,
			"The ChatGPT callback is invalid",
			"Return to Groundplane and start connecting again.",
		)
		return
	}
	callback, err := url.ParseQuery(request.URL.RawQuery)
	if err != nil || len(callback["state"]) != 1 || !validChatDesktopToken(callback.Get("state")) {
		desktop.page(
			w,
			http.StatusBadRequest,
			"The ChatGPT callback is invalid",
			"Return to Groundplane and start connecting again.",
		)
		return
	}
	desktop.mu.Lock()
	attempt := desktop.current
	if attempt == nil || attempt.ctx.Err() != nil || attempt.oauth == nil || attempt.finishing || attempt.done ||
		subtle.ConstantTimeCompare([]byte(attempt.state), []byte(callback.Get("state"))) != 1 {
		desktop.mu.Unlock()
		desktop.page(
			w,
			http.StatusBadRequest,
			"The ChatGPT callback is invalid",
			"Return to Groundplane and start connecting again.",
		)
		return
	}
	attempt.finishing = true
	attempt.resultID = rand.Text()
	resultID := attempt.resultID
	desktop.workers.Add(1)
	desktop.mu.Unlock()

	http.SetCookie(w, &http.Cookie{
		Name: chatDesktopCookie, Value: resultID, Path: "/result", HttpOnly: true,
		SameSite: http.SameSiteLaxMode, MaxAge: int(chatDesktopTimeout.Seconds()),
	})
	w.Header().Set("Location", "/result")
	w.WriteHeader(http.StatusSeeOther)
	go desktop.finish(attempt, callback)
}

func (desktop *chatDesktop) finish(attempt *chatDesktopAttempt, callback url.Values) {
	defer desktop.workers.Done()
	defer attempt.cancel()
	failure := desktop.transfer(attempt, callback)
	desktop.mu.Lock()
	attempt.code, attempt.state, attempt.oauth = "", "", nil
	attempt.failure, attempt.done = failure, true
	desktop.mu.Unlock()
}

func (desktop *chatDesktop) transfer(attempt *chatDesktopAttempt, callback url.Values) string {
	credentials, err := desktop.provider.Complete(attempt.ctx, attempt.oauth, callback)
	if err != nil {
		if callback.Get("error") == "access_denied" {
			return "OpenAI authorization was declined."
		}
		return chatDesktopProviderFailure(err, "The Desktop Helper could not verify the OpenAI sign-in.")
	}
	model, err := prepareChatSignInModel(attempt.ctx, desktop.provider, credentials, desktop.model)
	if err != nil {
		return chatDesktopProviderFailure(err, "The Desktop Helper could not select a model for this ChatGPT account.")
	}
	_, err = desktop.controller.CompleteOperatorChatLink(attempt.ctx, api.OperatorChatLinkComplete{
		Code: attempt.code, Model: model.Slug, Credentials: credentials,
	})
	// A failed response may follow a successful durable delivery. An ambiguous
	// transfer cannot revoke credentials the Controller may already own.
	if err != nil {
		var problem *errs.Error
		if errors.As(err, &problem) {
			return fmt.Sprintf(
				"The Controller did not confirm that it saved the connection (%s).",
				problem.ToProblem().Code,
			)
		}
		return "The Controller did not confirm that it saved the connection."
	}
	return ""
}

func chatDesktopProviderFailure(err error, fallback string) string {
	var problem *errs.Error
	if !errors.As(err, &problem) {
		return fallback
	}
	detail, cleanupFailed := strings.CutSuffix(problem.ToProblem().Detail, chatSignInRevocationNotice)
	switch detail {
	case "ChatGPT plan usage was not granted", "OpenAI denied access to ChatGPT plan usage",
		"OpenAI rejected the registered ChatGPT client", "Could not connect to OpenAI",
		"OpenAI usage or request limit was reached", "OpenAI is temporarily unavailable",
		"OpenAI returned an unexpected response", "OpenAI's response did not include a ChatGPT model catalog",
		"The OpenAI model catalog exceeded the response size limit",
		"this ChatGPT account has no available models", "requested model is unavailable for this ChatGPT account":
		fallback += " " + detail + "."
	default:
		if number, ok := strings.CutPrefix(detail, "OpenAI returned HTTP "); ok && len(number) == 3 {
			if status, err := strconv.Atoi(number); err == nil && status >= 100 && status <= 599 {
				fallback += fmt.Sprintf(" OpenAI returned HTTP %d.", status)
			}
		}
	}
	if cleanupFailed {
		return fallback + " ChatGPT grant revocation could not be confirmed."
	}
	return fallback
}

func (desktop *chatDesktop) result(w http.ResponseWriter, request *http.Request) {
	cookie, err := request.Cookie(chatDesktopCookie)
	desktop.mu.Lock()
	attempt := desktop.current
	var pending bool
	var failure string
	valid := err == nil && attempt != nil && attempt.resultID != "" &&
		subtle.ConstantTimeCompare([]byte(cookie.Value), []byte(attempt.resultID)) == 1
	if valid {
		pending, failure = !attempt.done, attempt.failure
	}
	desktop.mu.Unlock()
	switch {
	case !valid:
		desktop.page(w, http.StatusNotFound, "No connection result", "Return to Groundplane to connect ChatGPT.")
	case pending:
		w.Header().Set("Refresh", "1")
		desktop.page(
			w,
			http.StatusOK,
			"Connecting ChatGPT",
			"Keep this tab open while Groundplane finishes the connection.",
		)
	case failure == "":
		desktop.page(w, http.StatusOK, "ChatGPT connected", "Return to Groundplane to use this connection in AI Chat.")
	default:
		desktop.page(
			w,
			http.StatusOK,
			"The connection could not be confirmed",
			failure+" Check Model connections in Groundplane before trying again.",
		)
	}
}

func (desktop *chatDesktop) page(w http.ResponseWriter, code int, title, detail string) {
	renderChatDesktopPage(
		w,
		code,
		chatDesktopPage{Title: title, Detail: detail, ReturnURL: desktop.origin + "/#ai-chat"},
	)
}
