package githubapp

import (
	"context"
	"net/http"
	"regexp"

	"github.com/AlanD20/groundplane/pkg/errs"
)

const (
	maxManifestCodeBytes     = 1024
	maxManifestResponseBytes = 128 << 10
)

var (
	manifestCodePattern = regexp.MustCompile(`^[A-Za-z0-9_-]+$`)
	appSlugPattern      = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,99}$`)
)

type AppAccount struct {
	ID    int64  `json:"id"`
	Login string `json:"login"`
	Type  string `json:"type"`
}

type AppIdentity struct {
	ID    int64      `json:"id"`
	Slug  string     `json:"slug"`
	Owner AppAccount `json:"owner"`
}

// ManifestCredentials belongs to the caller and should be cleared after use.
// WebhookSecret may be empty where the approved manifest does not use webhooks.
type ManifestCredentials struct {
	PrivateKeyPEM []byte `json:"-"`
	WebhookSecret []byte `json:"-"`
}

func (ManifestCredentials) String() string   { return "[GitHub App credentials redacted]" }
func (ManifestCredentials) GoString() string { return "[GitHub App credentials redacted]" }

func (credentials *ManifestCredentials) Clear() {
	clear(credentials.PrivateKeyPEM)
	clear(credentials.WebhookSecret)
	*credentials = ManifestCredentials{}
}

// ConvertManifest exchanges one validated GitHub callback code. A failed request
// can have consumed the code. The caller owns the one-attempt registration fence.
func ConvertManifest(ctx context.Context, code string) (AppIdentity, ManifestCredentials, error) {
	client := &Client{http: newHTTPClient()}
	return client.convertManifest(ctx, code)
}

func (client *Client) convertManifest(ctx context.Context, code string) (AppIdentity, ManifestCredentials, error) {
	if !ValidManifestCode(code) {
		return AppIdentity{}, ManifestCredentials{}, errs.New(
			errs.KindValidationFailed,
			"GitHub registration code is invalid",
		)
	}
	response, err := client.request(ctx, http.MethodPost, "/app-manifests/"+code+"/conversions", "", nil)
	if err != nil {
		return AppIdentity{}, ManifestCredentials{}, err
	}
	defer response.Body.Close()
	switch response.StatusCode {
	case http.StatusCreated:
		return decodeManifestResponse(response)
	case http.StatusNotFound:
		err = errs.New(errs.KindRequestNotFound, "GitHub registration code was unavailable")
	case http.StatusUnprocessableEntity:
		err = errs.New(errs.KindValidationFailed, "GitHub rejected the registration code")
	default:
		err = responseError(response)
	}
	return AppIdentity{}, ManifestCredentials{}, err
}

// ValidManifestCode lets the private browser return reject malformed input
// before claiming the one-use provider exchange.
func ValidManifestCode(code string) bool {
	return len(code) <= maxManifestCodeBytes && manifestCodePattern.MatchString(code)
}

func decodeManifestResponse(response *http.Response) (AppIdentity, ManifestCredentials, error) {
	var result struct {
		AppIdentity
		PrivateKeyPEM string `json:"pem"`
		WebhookSecret string `json:"webhook_secret"`
	}
	if err := decodeBoundedJSON(response.Body, maxManifestResponseBytes, &result); err != nil {
		return AppIdentity{}, ManifestCredentials{}, err
	}
	if !result.AppIdentity.valid() || len(result.PrivateKeyPEM) > maxPrivateBytes ||
		(result.WebhookSecret != "" && !validToken(result.WebhookSecret)) {
		return AppIdentity{}, ManifestCredentials{}, errs.New(
			errs.KindStateConflict,
			"GitHub returned invalid App registration metadata",
		)
	}
	privateKey := []byte(result.PrivateKeyPEM)
	if _, err := parsePrivateKey(privateKey); err != nil {
		clear(privateKey)
		return AppIdentity{}, ManifestCredentials{}, errs.New(
			errs.KindStateConflict,
			"GitHub returned an invalid App private key",
		)
	}
	return result.AppIdentity, ManifestCredentials{
		PrivateKeyPEM: privateKey,
		WebhookSecret: []byte(result.WebhookSecret),
	}, nil
}

func (app AppIdentity) valid() bool {
	return app.ID > 0 && appSlugPattern.MatchString(app.Slug) && app.Owner.valid()
}

func (account AppAccount) valid() bool {
	return account.ID > 0 && ownerPattern.MatchString(account.Login) &&
		(account.Type == "User" || account.Type == "Organization")
}
