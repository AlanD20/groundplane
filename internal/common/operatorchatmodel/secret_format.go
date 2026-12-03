package operatorchatmodel

// SecretFormat is the closed output of a one-use secret format check. A
// caller may not request arbitrary text from a model holding secret bytes.
type SecretFormat string

const (
	SecretJSON   SecretFormat = "json"
	SecretPEM    SecretFormat = "pem"
	SecretHex    SecretFormat = "hex"
	SecretBase64 SecretFormat = "base64"
)

func (format SecretFormat) Valid() bool {
	switch format {
	case SecretJSON, SecretPEM, SecretHex, SecretBase64:
		return true
	default:
		return false
	}
}
