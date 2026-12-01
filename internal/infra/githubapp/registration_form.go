package githubapp

import (
	"encoding/json"
	"net/netip"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/AlanD20/groundplane/internal/common/controllerendpoint"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const (
	RegistrationCallbackPath = "/github/app-registration/return"
	githubWebURL             = "https://github.com"
)

type RegistrationAccount string

const (
	PersonalRegistration     RegistrationAccount = "personal"
	OrganizationRegistration RegistrationAccount = "organization"
)

var organizationLoginPattern = regexp.MustCompile(`^[A-Za-z0-9]+(?:-[A-Za-z0-9]+)*$`)

type RegistrationFormInput struct {
	AppName       string
	ConsoleOrigin string
	Account       RegistrationAccount
	Organization  string
	Previews      bool
}

// RegistrationForm carries the fixed GitHub POST destination and its
// manifest field value. The registration owner binds state to this form.
type RegistrationForm struct {
	ActionURL    string
	ManifestJSON string
}

type registrationManifest struct {
	Name                  string            `json:"name"`
	URL                   string            `json:"url"`
	RedirectURL           string            `json:"redirect_url"`
	Public                bool              `json:"public"`
	RequestOAuthOnInstall bool              `json:"request_oauth_on_install"`
	DefaultPermissions    map[string]string `json:"default_permissions"`
}

func registrationPermissions(previews bool) map[string]string {
	permissions := map[string]string{
		"actions": "write", "contents": "read", "administration": "read", "metadata": "read",
	}
	if previews {
		permissions["pull_requests"] = "read"
	}
	return permissions
}

// BuildRegistrationForm creates a private, polling-only GitHub App manifest.
// ConsoleOrigin must come from the trusted operator configuration.
func BuildRegistrationForm(input RegistrationFormInput) (RegistrationForm, error) {
	if !validRegistrationAppName(input.AppName) {
		return RegistrationForm{}, errs.New(
			errs.KindValidationFailed,
			"GitHub App name must contain 1 to 34 characters",
		)
	}
	origin, err := RegistrationOrigin(input.ConsoleOrigin)
	if err != nil {
		return RegistrationForm{}, err
	}
	action, err := registrationDestination(input.Account, input.Organization)
	if err != nil {
		return RegistrationForm{}, err
	}
	manifest, err := json.Marshal(registrationManifest{
		Name: input.AppName, URL: origin, RedirectURL: origin + RegistrationCallbackPath,
		DefaultPermissions: registrationPermissions(input.Previews),
	})
	if err != nil {
		return RegistrationForm{}, errs.New(errs.KindInternal, "Could not encode GitHub App manifest")
	}
	return RegistrationForm{ActionURL: action, ManifestJSON: string(manifest)}, nil
}

func validRegistrationAppName(name string) bool {
	return name != "" && len(name) <= 34*utf8.UTFMax && utf8.ValidString(name) && utf8.RuneCountInString(name) <= 34 &&
		strings.TrimSpace(name) == name && strings.IndexFunc(name, unicode.IsControl) < 0
}

func registrationDestination(account RegistrationAccount, organization string) (string, error) {
	switch account {
	case PersonalRegistration:
		if organization == "" {
			return githubWebURL + "/settings/apps/new", nil
		}
	case OrganizationRegistration:
		if len(organization) <= 39 && organizationLoginPattern.MatchString(organization) {
			return githubWebURL + "/organizations/" + organization + "/settings/apps/new", nil
		}
	}
	return "", errs.New(
		errs.KindValidationFailed,
		"Choose a personal account or provide a valid GitHub organization login",
	)
}

// RegistrationOrigin canonicalizes an explicitly configured private Console origin.
func RegistrationOrigin(raw string) (string, error) {
	invalid := errs.New(errs.KindValidationFailed, "Use a private Console HTTP or HTTPS origin without a path or query")
	if len(raw) > 256 || strings.ContainsAny(raw, "#\\") {
		return "", invalid
	}
	origin, err := url.Parse(raw)
	if err != nil || (origin.Scheme != "http" && origin.Scheme != "https") ||
		origin.User != nil || origin.Opaque != "" || origin.RawQuery != "" || origin.ForceQuery ||
		origin.RawPath != "" || (origin.Path != "" && origin.Path != "/") {
		return "", invalid
	}
	host := origin.Hostname()
	if host != "localhost" {
		address, err := netip.ParseAddr(host)
		if err != nil || !address.Is4() ||
			(!address.IsLoopback() && !address.IsPrivate() && !controllerendpoint.IsTailnet(address)) {
			return "", invalid
		}
	}
	port := origin.Port()
	if port != "" {
		number, err := strconv.ParseUint(port, 10, 16)
		if err != nil || number == 0 || strconv.FormatUint(number, 10) != port {
			return "", invalid
		}
		host += ":" + port
	}
	if origin.Host != host {
		return "", invalid
	}
	if (origin.Scheme == "http" && port == "80") || (origin.Scheme == "https" && port == "443") {
		host = origin.Hostname()
	}
	return origin.Scheme + "://" + host, nil
}
