package gitdeliveryoperator

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"net/http"
	"net/url"
	"time"

	"github.com/AlanD20/groundplane/internal/infra/githubapp"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const registrationChallengeBytes = 32

type registrationBrowserChallenge struct {
	state   string
	browser string
}

func newRegistrationToken() (string, error) {
	var entropy [registrationChallengeBytes]byte
	if _, err := rand.Read(entropy[:]); err != nil {
		return "", errs.New(errs.KindInternal, "Could not create a GitHub registration challenge")
	}
	defer clear(entropy[:])
	return base64.RawURLEncoding.EncodeToString(entropy[:]), nil
}

func newRegistrationBrowserChallenge() (registrationBrowserChallenge, error) {
	var entropy [2 * registrationChallengeBytes]byte
	if _, err := rand.Read(entropy[:]); err != nil {
		return registrationBrowserChallenge{}, errs.New(
			errs.KindInternal,
			"Could not create a GitHub registration challenge",
		)
	}
	defer clear(entropy[:])
	return registrationBrowserChallenge{
		state:   base64.RawURLEncoding.EncodeToString(entropy[:registrationChallengeBytes]),
		browser: base64.RawURLEncoding.EncodeToString(entropy[registrationChallengeBytes:]),
	}, nil
}

func (challenge registrationBrowserChallenge) formAction(form githubapp.RegistrationForm) string {
	// The provider form builder supplies a fixed GitHub registration URL with no query.
	return form.ActionURL + "?state=" + url.QueryEscape(challenge.state)
}

func (challenge registrationBrowserChallenge) cookie(secure bool, expiresAt time.Time) *http.Cookie {
	return &http.Cookie{
		Name: registrationCookieName(challenge.state), Value: challenge.browser,
		Path: githubapp.RegistrationCallbackPath, Expires: expiresAt,
		HttpOnly: true, Secure: secure, SameSite: http.SameSiteLaxMode,
	}
}

func registrationCookieName(state string) string {
	digest := sha256.Sum256([]byte(state))
	return "gp_github_registration_" + hex.EncodeToString(digest[:16])
}

type registrationBrowserReturn struct {
	code        string
	stateHash   [sha256.Size]byte
	browserHash [sha256.Size]byte
}

func readRegistrationBrowserReturn(request *http.Request, origin string) (registrationBrowserReturn, error) {
	invalid := errs.New(
		errs.KindValidationFailed,
		"GitHub registration return is invalid or missing its browser challenge",
	)
	if request.Method != http.MethodGet || request.URL.EscapedPath() != githubapp.RegistrationCallbackPath ||
		len(request.URL.RawQuery) > 4096 {
		return registrationBrowserReturn{}, invalid
	}
	query, err := url.ParseQuery(request.URL.RawQuery)
	if err != nil || len(query) != 2 || len(query["state"]) != 1 || len(query["code"]) != 1 {
		return registrationBrowserReturn{}, invalid
	}
	state, code := query.Get("state"), query.Get("code")
	if !validRegistrationChallenge(state) || !githubapp.ValidManifestCode(code) {
		return registrationBrowserReturn{}, invalid
	}
	name := registrationCookieName(state)
	cookies := request.CookiesNamed(name)
	if len(cookies) != 1 || !validRegistrationChallenge(cookies[0].Value) {
		return registrationBrowserReturn{}, invalid
	}
	return registrationBrowserReturn{
		code: code, stateHash: sha256.Sum256([]byte(state)),
		browserHash: registrationBrowserProof(origin, cookies[0].Value),
	}, nil
}

// Bind the host-only cookie proof to the exact origin, including its port.
func registrationBrowserProof(origin, cookie string) [sha256.Size]byte {
	return sha256.Sum256([]byte(origin + "\x00" + cookie))
}

func validRegistrationChallenge(value string) bool {
	if len(value) != base64.RawURLEncoding.EncodedLen(registrationChallengeBytes) {
		return false
	}
	decoded, err := base64.RawURLEncoding.Strict().DecodeString(value)
	defer clear(decoded)
	return err == nil && len(decoded) == registrationChallengeBytes
}

func setRegistrationReturnHeaders(header http.Header) {
	header.Set("Cache-Control", "no-store")
	header.Set("Referrer-Policy", "no-referrer")
	header.Set("Content-Security-Policy", "default-src 'none'; frame-ancestors 'none'; base-uri 'none'")
}
