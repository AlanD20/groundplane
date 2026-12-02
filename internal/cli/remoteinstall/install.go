// Package remoteinstall installs and recovers an Agent on its enrolled Host.
package remoteinstall

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/imageref"
	"github.com/AlanD20/groundplane/internal/common/jcs"
	"github.com/AlanD20/groundplane/internal/common/remotehost"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/pkg/errs"
	"golang.org/x/term"
	"gopkg.in/yaml.v3"
)

const configDirectory = "/etc/groundplane/remote-agent"

type Options struct {
	URL                     string
	Pin                     string
	HostID                  string
	Installer               string
	RegistrationSecretInput io.Reader
}

type receipt struct {
	URL      string   `json:"url"`
	Pin      string   `json:"pin"`
	Response response `json:"response"`
}

func Install(ctx context.Context, opts Options) (remotehost.Identity, error) {
	if os.Geteuid() != 0 {
		return remotehost.Identity{}, errs.New(
			errs.KindRequestForbidden,
			"Run Agent installation as root on the destination Host",
		)
	}
	if err := ids.Validate(ids.KindHost, opts.HostID); err != nil {
		return remotehost.Identity{}, errs.New(
			errs.KindValidationFailed,
			"Use the Host ID issued with the registration command",
		)
	}
	server, err := parseBootstrap(opts.URL, opts.Pin)
	if err != nil {
		return remotehost.Identity{}, err
	}
	installer, err := validateInstaller(opts.Installer)
	if err != nil {
		return remotehost.Identity{}, err
	}
	directory, err := openConfig(configDirectory)
	if err != nil {
		return remotehost.Identity{}, err
	}
	defer directory.Close()
	if err := bindAttempt(directory, server, opts); err != nil {
		return remotehost.Identity{}, errs.Wrap(errs.KindValidationFailed, err)
	}
	csr, public, err := localRequest(directory)
	if err != nil {
		return remotehost.Identity{}, errs.Wrap(errs.KindValidationFailed, err)
	}
	registered, err := resumeOrRedeem(ctx, server, opts, directory, csr, public)
	if err != nil {
		return remotehost.Identity{}, err
	}
	if err := writeCredentials(directory, registered); err != nil {
		return remotehost.Identity{}, errs.Wrap(errs.KindValidationFailed, err)
	}
	if err := runInstaller(ctx, installer, registered, false); err != nil {
		return remotehost.Identity{}, errs.New(
			errs.KindRequestFailed,
			"Agent installation failed. The registration was saved. Check Docker and retry the same command.",
		)
	}
	return registered.Identity, nil
}

func runInstaller(ctx context.Context, installer string, registered response, recoverRuntime bool) error {
	args := []string{"-E", "-s", installer, "--image", registered.AgentImage, "--remote-config-dir",
		configDirectory, "--host-id", registered.HostID, "--agent-id", registered.AgentID,
		"--generation", strconv.FormatUint(registered.Generation, 10)}
	if recoverRuntime {
		args = append(args, "--recover")
	}
	_, err := runner.New(nil).Run(ctx, runner.RunCmdOpts{
		Name: "/usr/bin/python3", Args: args,
		Dir: filepath.Dir(installer), ReplaceEnv: true, Env: []string{"PATH=/usr/sbin:/usr/bin:/sbin:/bin", "LANG=C"},
		Timeout: 12 * time.Minute, CaptureLimitBytes: 16 << 10,
	})
	return err
}

func validateInstaller(path string) (string, error) {
	path, err := filepath.Abs(path)
	if err != nil || filepath.Base(path) != "install_agent.py" {
		return "", errs.New(errs.KindValidationFailed, "Use install_agent.py from a verified Agent release bundle")
	}
	parent := filepath.Dir(path)
	if err := trustedParents(parent); err != nil {
		return "", err
	}
	for _, name := range []string{"install_agent.py", "controller_update.py", "controller_release.py"} {
		info, err := os.Lstat(filepath.Join(parent, name))
		if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0022 != 0 ||
			!isRootOwned(info) {
			return "", errs.New(
				errs.KindValidationFailed,
				"The Agent release installer and its modules must be protected root-owned regular files",
			)
		}
	}
	return path, nil
}

func resumeOrRedeem(ctx context.Context, server bootstrap, opts Options, directory *os.File,
	csr []byte, public ed25519.PublicKey,
) (response, error) {
	path := filepath.Join(directory.Name(), ".registration.json")
	raw, err := readPrivate(path, maximumReply)
	if err == nil {
		saved, err := jcs.Decode[receipt](raw)
		if err != nil || saved.URL != server.endpoint.String() || saved.Pin != opts.Pin {
			return response{}, errs.New(
				errs.KindStateConflict,
				"The saved registration belongs to a different install command",
			)
		}
		if err := saved.Response.validate(opts.HostID, public); err != nil {
			return response{}, err
		}
		return saved.Response, nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return response{}, errs.Wrap(errs.KindValidationFailed, err)
	}
	token, err := readRegistrationSecret(opts.RegistrationSecretInput)
	if err != nil {
		return response{}, err
	}
	defer clear(token)
	result, err := server.redeem(ctx, opts.HostID, csr, token)
	if err != nil {
		return response{}, err
	}
	if err := result.validate(opts.HostID, public); err != nil {
		return response{}, err
	}
	raw, err = json.Marshal(receipt{URL: server.endpoint.String(), Pin: opts.Pin, Response: result})
	if err != nil || len(raw) > maximumReply {
		return response{}, errs.New(errs.KindRequestFailed, "The registration receipt exceeds its storage bound")
	}
	canonical, err := jcs.Canonicalize(raw)
	if err != nil {
		return response{}, errs.Wrap(errs.KindInternal, err)
	}
	if err := persistPrivate(directory, path, canonical); err != nil {
		return response{}, errs.Wrap(errs.KindValidationFailed, err)
	}
	return result, nil
}

func bindAttempt(directory *os.File, server bootstrap, opts Options) error {
	// Bind even an incomplete attempt before redeeming the token. A recovered
	// private key never goes to a different Host or Controller registration.
	path := filepath.Join(directory.Name(), ".registration-request.json")
	if _, err := os.Lstat(path); errors.Is(err, os.ErrNotExist) {
		for _, name := range []string{"agent.yaml", "agent.yaml.remote-agent.yaml", "agent.pem", "agent-key.pem"} {
			if _, err := os.Lstat(filepath.Join(directory.Name(), name)); !errors.Is(err, os.ErrNotExist) {
				return errs.New(errs.KindStateConflict, "This Host already has Agent configuration")
			}
		}
	}
	raw, err := json.Marshal(struct {
		URL    string `json:"url"`
		Pin    string `json:"pin"`
		HostID string `json:"host_id"`
	}{server.endpoint.String(), opts.Pin, opts.HostID})
	if err != nil {
		return err
	}
	return persistPrivate(directory, path, raw)
}

func readRegistrationSecret(input io.Reader) ([]byte, error) {
	if input == nil {
		return promptSecret()
	}

	// Reserve space for an optional CRLF and one byte to detect excess input.
	buffer := make([]byte, maximumRegistrationToken+3)
	n, err := io.ReadFull(input, buffer)
	if !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
		clear(buffer)
		return nil, errs.New(errs.KindValidationFailed, "Could not read one registration secret from standard input")
	}
	secret, ended := bytes.CutSuffix(buffer[:n], []byte("\n"))
	if ended {
		secret = bytes.TrimSuffix(secret, []byte("\r"))
	}
	if len(secret) == 0 || len(secret) > maximumRegistrationToken || bytes.IndexAny(secret, "\r\n") != -1 {
		clear(buffer)
		return nil, errs.New(errs.KindValidationFailed, "Provide one registration secret on standard input")
	}
	return secret, nil
}

func promptSecret() ([]byte, error) {
	tty, err := os.OpenFile("/dev/tty", os.O_RDWR, 0)
	if err != nil {
		return nil, errs.New(errs.KindValidationFailed, "Enter the registration secret on an interactive terminal")
	}
	defer tty.Close()
	if _, err := io.WriteString(tty, "Agent registration secret: "); err != nil {
		return nil, errs.Wrap(errs.KindInternal, err)
	}
	secret, err := term.ReadPassword(int(tty.Fd()))
	_, _ = io.WriteString(tty, "\n")
	if err != nil {
		clear(secret)
		return nil, errs.New(errs.KindValidationFailed, "Could not read the registration secret from the terminal")
	}
	return secret, nil
}

func (registered response) validate(host string, public ed25519.PublicKey) error {
	if !registered.Identity.Valid() || registered.HostID != host || !imageref.IsDigestPinned(registered.AgentImage) {
		return invalidCredentials()
	}
	endpoint, port, err := net.SplitHostPort(registered.ControllerEndpoint)
	number, parseErr := strconv.ParseUint(port, 10, 16)
	if err != nil || parseErr != nil || number == 0 || !validHost(endpoint) ||
		!validHost(registered.ControllerServerName) {
		return invalidCredentials()
	}
	if registered.VolumeRoot != "" && environmentpath.ValidateRoot(registered.VolumeRoot) != nil {
		return invalidCredentials()
	}
	controllerRoots, enrollmentRoots := x509.NewCertPool(), x509.NewCertPool()
	if !controllerRoots.AppendCertsFromPEM([]byte(registered.ControllerCACertificate)) ||
		!enrollmentRoots.AppendCertsFromPEM([]byte(registered.EnrollmentCACertificate)) {
		return invalidCredentials()
	}
	block, rest := pem.Decode([]byte(registered.Certificate))
	if block == nil || block.Type != "CERTIFICATE" || len(bytes.TrimSpace(rest)) != 0 {
		return invalidCredentials()
	}
	certificate, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		return invalidCredentials()
	}
	identity, valid := remotehost.CertificateIdentity(certificate)
	if !valid || identity != registered.Identity || !public.Equal(certificate.PublicKey) {
		return invalidCredentials()
	}
	if _, err := certificate.Verify(x509.VerifyOptions{Roots: enrollmentRoots,
		KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}); err != nil {
		return invalidCredentials()
	}
	return nil
}

func validHost(value string) bool {
	if net.ParseIP(value) != nil {
		return true
	}
	if len(value) == 0 || len(value) > 253 {
		return false
	}
	for _, label := range strings.Split(strings.TrimSuffix(value, "."), ".") {
		if len(label) == 0 || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' ||
			strings.IndexFunc(label, func(c rune) bool {
				return !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-')
			}) != -1 {
			return false
		}
	}
	return true
}

func writeCredentials(directory *os.File, registered response) error {
	primary := struct {
		Agent   string `yaml:"agent_id"`
		Storage struct {
			VolumeRoot string `yaml:"volume_root"`
		} `yaml:"storage,omitempty"`
	}{Agent: registered.AgentID}
	primary.Storage.VolumeRoot = registered.VolumeRoot
	main, err := yaml.Marshal(primary)
	if err != nil {
		return err
	}
	const mount = "/run/groundplane/remote-agent/"
	companion, err := yaml.Marshal(struct {
		Endpoint     string `yaml:"endpoint"`
		ServerName   string `yaml:"controller_server_name"`
		ControllerCA string `yaml:"controller_ca_certificate"`
		EnrollmentCA string `yaml:"enrollment_ca_certificate"`
		Certificate  string `yaml:"certificate"`
		Key          string `yaml:"private_key"`
		Host         string `yaml:"host_id"`
		Generation   uint64 `yaml:"generation"`
	}{registered.ControllerEndpoint, registered.ControllerServerName, mount + "controller-ca.pem",
		mount + "agent-ca.pem", mount + "agent.pem", mount + "agent-key.pem", registered.HostID, registered.Generation})
	if err != nil {
		return err
	}
	files := []struct {
		name string
		raw  []byte
	}{
		{"agent.pem", []byte(registered.Certificate)},
		{"controller-ca.pem", []byte(registered.ControllerCACertificate)},
		{"agent-ca.pem", []byte(registered.EnrollmentCACertificate)},
		{"agent.yaml.remote-agent.yaml", companion},
		{"agent.yaml", main},
	}
	for _, file := range files {
		if err := persistPrivate(directory, filepath.Join(directory.Name(), file.name), file.raw); err != nil {
			return err
		}
	}
	return nil
}
