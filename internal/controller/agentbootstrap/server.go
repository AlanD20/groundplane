// Package agentbootstrap owns the registration-only remote Agent listener.
package agentbootstrap

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"time"

	"github.com/AlanD20/groundplane/internal/common/config"
	"github.com/AlanD20/groundplane/internal/infra/remotetls"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type Server struct {
	listen   string
	origin   string
	pin      string
	http     *http.Server
	listener net.Listener
}

// Redeem binds one issued secret and a signed CSR to the requested Host.
// The listener takes runtime endpoint and image policy from startup settings.
type Redeem func(ctx context.Context, hostID, secret, csr string) (Response, error)

type Response struct {
	HostID                  string `json:"host_id"`
	AgentID                 string `json:"agent_id"`
	Generation              uint64 `json:"generation"`
	Certificate             string `json:"certificate"`
	ControllerEndpoint      string `json:"controller_endpoint"`
	ControllerServerName    string `json:"controller_server_name"`
	ControllerCACertificate string `json:"controller_ca_certificate"`
	EnrollmentCACertificate string `json:"enrollment_ca_certificate"`
	AgentImage              string `json:"agent_image"`
	VolumeRoot              string `json:"volume_root"`
}

func New(ctx context.Context, cfg config.RemoteAgentBootstrapConfig, redeem Redeem) (*Server, error) {
	if redeem == nil {
		return nil, errs.New(errs.KindInternal, "remote Agent bootstrap requires a registration service")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	bound, err := cfg.ListenAddress()
	if err != nil {
		return nil, errs.Wrap(errs.KindValidationFailed, err)
	}
	hostname, err := cfg.OriginHostname()
	if err != nil {
		return nil, errs.Wrap(errs.KindValidationFailed, err)
	}
	pair, err := remotetls.KeyPair(cfg.Certificate, cfg.PrivateKey)
	if err != nil {
		return nil, err
	}
	pin, err := serverPin(pair.Leaf, hostname)
	if err != nil {
		return nil, err
	}
	controllerCA, err := readControllerCA(ctx, cfg.ControllerCACertificate)
	if err != nil {
		return nil, err
	}
	handler := redeemHandler(cfg, controllerCA, redeem)
	server := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 3 * time.Second,
		ReadTimeout:       8 * time.Second,
		WriteTimeout:      12 * time.Second,
		IdleTimeout:       8 * time.Second,
		MaxHeaderBytes:    4 << 10,
		TLSConfig: &tls.Config{
			MinVersion:   tls.VersionTLS13,
			Certificates: []tls.Certificate{pair},
		},
		// The standard server logger can include malformed input on TLS failures.
		ErrorLog: log.New(io.Discard, "", 0),
	}
	return &Server{listen: bound.String(), origin: cfg.Origin, pin: pin, http: server}, nil
}

func (server *Server) Origin() string {
	if server == nil {
		return ""
	}
	return server.origin
}

func (server *Server) ControllerPin() string {
	if server == nil {
		return ""
	}
	return server.pin
}

// Bind reserves the bootstrap socket before Controller HTTP readiness.
func (server *Server) Bind(ctx context.Context) error {
	if server.listener != nil {
		return errs.New(errs.KindInternal, "remote Agent bootstrap listener is already bound")
	}
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", server.listen)
	if err != nil {
		return errs.Wrap(errs.KindInternal, err)
	}
	server.listener = listener
	return nil
}

func (server *Server) Run(ctx context.Context) error {
	if server.listener == nil {
		return errs.New(errs.KindInternal, "remote Agent bootstrap listener is not bound")
	}
	defer server.listener.Close()
	closed := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		defer close(closed)
		shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer cancel()
		_ = server.Stop(shutdownCtx)
	})
	defer func() {
		if !stop() {
			<-closed
		}
	}()
	err := server.http.ServeTLS(server.listener, "", "")
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return errs.Wrap(errs.KindInternal, err)
}

func (server *Server) Stop(ctx context.Context) error {
	if err := server.http.Shutdown(ctx); err != nil {
		return errs.Wrap(errs.KindInternal, errors.Join(err, server.http.Close()))
	}
	return nil
}

func serverPin(leaf *x509.Certificate, hostname string) (string, error) {
	if leaf == nil || leaf.IsCA {
		return "", errs.New(errs.KindValidationFailed, "remote Agent bootstrap TLS certificate must be a leaf")
	}
	pinned := x509.NewCertPool()
	pinned.AddCert(leaf)
	if _, err := leaf.Verify(x509.VerifyOptions{DNSName: hostname, Roots: pinned}); err != nil {
		return "", errs.New(
			errs.KindValidationFailed,
			"remote Agent bootstrap TLS certificate does not match its origin",
		)
	}
	digest := sha256.Sum256(leaf.RawSubjectPublicKeyInfo)
	return "sha256:" + hex.EncodeToString(digest[:]), nil
}
