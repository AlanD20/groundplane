package remoteagentsetup

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// Activate is owned by a separate native unit. It can recover a trial that
// interrupted its own worker, independent of the Controller API process.
func (s Setup) Activate(ctx context.Context, id string) error {
	if ids.Validate(ids.KindTask, id) != nil {
		return errs.New(errs.KindValidationFailed, "Invalid native Remote Agent setup invocation")
	}
	unlock, err := s.lock()
	if err != nil {
		return err
	}
	defer unlock()
	item, published, err := readReceipt(s.directory())
	if err != nil {
		return err
	}
	if published {
		if item.ID != id {
			return errs.New(errs.KindStateConflict, "Remote Agent setup identity changed")
		}
		if _, err := os.Stat(filepath.Join(s.directory(), "confirmed")); err == nil {
			return nil
		}
		if !item.active() {
			return errs.New(errs.KindStateConflict, "The Remote Agent setup trial has expired")
		}
		if err := s.BeforeRestart(ctx, nil); err != nil {
			return err
		}
		return s.rollback(ctx)
	}
	item, found, err := readReceipt(s.pending())
	if err != nil {
		return err
	}
	if !found {
		failed, exists, err := readReceipt(s.directory() + ".failed")
		if err != nil {
			return err
		}
		if exists && failed.ID == id && failed.active() {
			if err := s.BeforeRestart(ctx, nil); err != nil {
				return err
			}
			return s.restore(ctx)
		}
	}
	if !found || item.ID != id || !item.active() {
		return errs.New(errs.KindStateConflict, "Remote Agent setup receipt is missing or expired")
	}
	if err := s.rejectManualConfiguration(); err != nil {
		return err
	}
	if err := s.BeforeRestart(ctx, nil); err != nil {
		return err
	}
	if err := s.Native.VerifyBootstrap(ctx); err != nil {
		return err
	}
	if err := s.apply(ctx, item); err != nil {
		return errors.Join(err, s.rollback(context.WithoutCancel(ctx)))
	}
	return nil
}

func (s Setup) apply(ctx context.Context, item receipt) error {
	// Publish before stopping the Controller so a terminated worker always has
	// an exact trial directory identifying the restart and recovery work.
	if err := renameNew(s.pending(), s.directory()); err != nil {
		return err
	}
	if err := syncDirectory(filepath.Dir(s.Path)); err != nil {
		return err
	}
	if err := s.Native.Stop(ctx); err != nil {
		return err
	}
	if err := s.Native.Start(ctx); err != nil {
		return err
	}
	probe, cancel := context.WithTimeout(ctx, 55*time.Second)
	defer cancel()
	if err := waitForReadiness(probe, func(ctx context.Context) error { return s.checkListeners(ctx, item) }); err != nil {
		return err
	}
	if err := writeSynced(filepath.Join(s.directory(), "confirmed"), nil); err != nil {
		return err
	}
	return syncDirectory(s.directory())
}

func (s Setup) rollback(ctx context.Context) error {
	trial := s.directory()
	if _, err := os.Lstat(trial); errors.Is(err, fs.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	if err := s.markFailed(trial); err != nil {
		return err
	}
	return s.restore(ctx)
}

func (s Setup) markFailed(source string) error {
	failed := s.directory() + ".failed"
	if err := os.RemoveAll(failed); err != nil {
		return err
	}
	if err := renameNew(source, failed); err != nil {
		return err
	}
	return syncDirectory(filepath.Dir(s.Path))
}

func (s Setup) restore(ctx context.Context) error {
	failed := s.directory() + ".failed"
	marker := filepath.Join(failed, "recovered")
	if _, err := os.Stat(marker); !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	stopErr := s.Native.Stop(ctx)
	if err := s.Native.Start(ctx); err != nil {
		return errors.Join(stopErr, err)
	}
	probe, cancel := context.WithTimeout(ctx, 40*time.Second)
	defer cancel()
	if err := waitForReadiness(probe, func(ctx context.Context) error {
		observed, err := s.readControllerSetup(ctx)
		if err != nil {
			return err
		}
		if observed.State != "applying" && observed.State != "failed" {
			return fmt.Errorf("restored Controller did not report the failed setup")
		}
		return nil
	}); err != nil {
		return errors.Join(stopErr, err)
	}
	if err := writeSynced(marker, nil); err != nil {
		return errors.Join(stopErr, err)
	}
	return errors.Join(stopErr, syncDirectory(failed))
}

func waitForReadiness(ctx context.Context, probe func(context.Context) error) error {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		check, cancel := context.WithTimeout(ctx, 2*time.Second)
		err := probe(check)
		cancel()
		if err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("remote Agent setup readiness did not pass: %w", err)
		case <-ticker.C:
		}
	}
}

func (s Setup) checkListeners(ctx context.Context, item receipt) error {
	req := item.Request
	registration, err := s.probeTLSConfig(req.ServerName, "registration.pem")
	if err != nil {
		return err
	}
	registrationURL := "https://" + net.JoinHostPort(req.ListenAddress, registrationPort) +
		"/api/v1/agent-bootstrap/redeem"
	method, err := http.NewRequestWithContext(ctx, http.MethodGet, registrationURL, nil)
	if err != nil {
		return err
	}
	client := &http.Client{Transport: &http.Transport{TLSClientConfig: registration, DisableKeepAlives: true}}
	result, err := client.Do(method)
	if err != nil {
		return fmt.Errorf("remote Agent registration listener: %w", err)
	}
	_ = result.Body.Close()
	if result.StatusCode != http.StatusMethodNotAllowed || result.Header.Get("Allow") != http.MethodPost {
		return fmt.Errorf("remote Agent registration listener did not serve its enrollment route")
	}
	if err := s.checkRuntimeTLS(ctx, req.ServerName, net.JoinHostPort(req.ListenAddress, runtimePort)); err != nil {
		return err
	}
	observed, err := s.readControllerSetup(ctx)
	if err != nil {
		return err
	}
	if observed.State != "applying" || observed.ListenAddress != req.ListenAddress ||
		observed.ServerName != req.ServerName {
		return fmt.Errorf("controller API does not report the expected Remote Agent setup")
	}
	return nil
}

func (s Setup) readControllerSetup(ctx context.Context) (Status, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet,
		"http://"+s.Config.InternalAPI()+"/api/v1/controller/remote-agent-setup", nil)
	if err != nil {
		return Status{}, err
	}
	res, err := (&http.Client{Transport: &http.Transport{DisableKeepAlives: true}}).Do(request)
	if err != nil {
		return Status{}, err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return Status{}, fmt.Errorf("controller API readiness returned HTTP %d", res.StatusCode)
	}
	var observed Status
	err = json.NewDecoder(io.LimitReader(res.Body, 4096)).Decode(&observed)
	return observed, err
}

func (s Setup) probeTLSConfig(serverName, anchor string) (*tls.Config, error) {
	cert, err := os.ReadFile(filepath.Join(s.directory(), anchor))
	if err != nil {
		return nil, err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(cert) {
		return nil, fmt.Errorf("remote Agent setup certificate is invalid")
	}
	return &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: roots, ServerName: serverName}, nil
}

func (s Setup) checkRuntimeTLS(ctx context.Context, serverName, address string) error {
	config, err := s.probeTLSConfig(serverName, "runtime-ca.pem")
	if err != nil {
		return err
	}
	config.NextProtos = []string{"h2"}
	dialer := tls.Dialer{Config: config}
	connection, err := dialer.DialContext(ctx, "tcp", address)
	if err != nil {
		return fmt.Errorf("remote Agent runtime listener: %w", err)
	}
	defer connection.Close()
	if connection.(*tls.Conn).ConnectionState().NegotiatedProtocol != "h2" {
		return fmt.Errorf("remote Agent runtime listener did not negotiate HTTP/2")
	}
	deadline, _ := ctx.Deadline()
	if err := connection.SetReadDeadline(deadline); err != nil {
		return err
	}
	// TLS 1.3 lets the client finish its handshake before the server processes
	// the client's empty certificate. Read the expected server rejection.
	if _, err := connection.Read(make([]byte, 1)); err != nil {
		var rejected *net.OpError
		if errors.As(err, &rejected) && rejected.Op == "remote error" &&
			rejected.Err.Error() == "tls: certificate required" {
			return nil
		}
		return fmt.Errorf("remote Agent runtime listener did not reject missing credentials: %w", err)
	}
	return fmt.Errorf("remote Agent runtime listener accepted missing credentials")
}
