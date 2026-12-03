package operatorchatlink

import (
	"context"
	"crypto"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"math/big"
	"net/http"
	"slices"
	"strings"
	"time"
)

type identityClaims struct {
	Issuer          string          `json:"iss"`
	Subject         string          `json:"sub"`
	Audience        json.RawMessage `json:"aud"`
	AuthorizedParty string          `json:"azp"`
	Email           string          `json:"email"`
	EmailVerified   bool            `json:"email_verified"`
	Nonce           string          `json:"nonce"`
	AccessHash      string          `json:"at_hash"`
	IssuedAt        int64           `json:"iat"`
	Expires         int64           `json:"exp"`
	NotBefore       int64           `json:"nbf"`
}

func (claims identityClaims) verifiedEmail() string {
	if claims.EmailVerified && validOpaque(claims.Email, 320) {
		return claims.Email
	}
	return ""
}

func (claims identityClaims) validFor(clientID, nonce, accessToken string, now time.Time) bool {
	if claims.Issuer != issuer || !validOpaque(claims.Subject, 1024) ||
		claims.IssuedAt <= 0 || claims.IssuedAt > now.Add(30*time.Second).Unix() ||
		claims.Expires <= claims.IssuedAt || claims.Expires <= now.Unix() ||
		claims.NotBefore > now.Add(30*time.Second).Unix() {
		return false
	}
	var audiences []string
	if json.Unmarshal(claims.Audience, &audiences) != nil {
		var audience string
		if json.Unmarshal(claims.Audience, &audience) != nil {
			return false
		}
		audiences = []string{audience}
	}
	if !slices.Contains(audiences, clientID) ||
		(len(audiences) > 1 || claims.AuthorizedParty != "") && claims.AuthorizedParty != clientID {
		return false
	}
	if nonce != "" && subtle.ConstantTimeCompare([]byte(claims.Nonce), []byte(nonce)) != 1 {
		return false
	}
	if claims.AccessHash != "" {
		digest := sha256.Sum256([]byte(accessToken))
		hash := base64.RawURLEncoding.EncodeToString(digest[:sha256.Size/2])
		if accessToken == "" || subtle.ConstantTimeCompare([]byte(claims.AccessHash), []byte(hash)) != 1 {
			return false
		}
	}
	return true
}

func (client *Client) verifyIdentity(
	ctx context.Context,
	raw, clientID, nonce, accessToken string,
) (identityClaims, error) {
	if !validOpaque(raw, maxTokenBytes) {
		return identityClaims{}, invalidSignIn()
	}
	parts := strings.SplitN(raw, ".", 4)
	if len(parts) != 3 {
		return identityClaims{}, invalidSignIn()
	}
	encoding := base64.RawURLEncoding.Strict()
	header, err := encoding.DecodeString(parts[0])
	if err != nil || len(header) > 2048 {
		return identityClaims{}, invalidSignIn()
	}
	var protected struct {
		KeyID     string          `json:"kid"`
		Algorithm string          `json:"alg"`
		Critical  json.RawMessage `json:"crit"`
	}
	if json.Unmarshal(header, &protected) != nil || protected.Algorithm != "RS256" ||
		!validOpaque(protected.KeyID, 256) || len(protected.Critical) != 0 {
		return identityClaims{}, invalidSignIn()
	}
	body, err := encoding.DecodeString(parts[1])
	var claims identityClaims
	if err != nil || json.Unmarshal(body, &claims) != nil ||
		!claims.validFor(clientID, nonce, accessToken, time.Now()) {
		return identityClaims{}, invalidSignIn()
	}
	signature, err := encoding.DecodeString(parts[2])
	if err != nil || len(signature) < 256 || len(signature) > 1024 {
		return identityClaims{}, invalidSignIn()
	}
	key, err := client.signingKey(ctx, protected.KeyID)
	if err != nil {
		return identityClaims{}, err
	}
	digest := sha256.Sum256([]byte(parts[0] + "." + parts[1]))
	if rsa.VerifyPKCS1v15(key, crypto.SHA256, digest[:], signature) != nil || time.Now().Unix() >= claims.Expires {
		return identityClaims{}, invalidSignIn()
	}
	return claims, nil
}

type signingKey struct {
	ID        string `json:"kid"`
	Type      string `json:"kty"`
	Use       string `json:"use"`
	Algorithm string `json:"alg"`
	Modulus   string `json:"n"`
	Exponent  string `json:"e"`
}

func (client *Client) signingKey(ctx context.Context, id string) (*rsa.PublicKey, error) {
	var response struct {
		Keys []signingKey `json:"keys"`
	}
	if err := client.request(ctx, http.MethodGet, jwksURL, nil, "", &response); err != nil {
		return nil, err
	}
	var selected *rsa.PublicKey
	for _, current := range response.Keys {
		if current.ID != id {
			continue
		}
		if selected != nil || current.Type != "RSA" || (current.Use != "" && current.Use != "sig") ||
			(current.Algorithm != "" && current.Algorithm != "RS256") {
			return nil, invalidSignIn()
		}
		encoding := base64.RawURLEncoding.Strict()
		modulus, modulusErr := encoding.DecodeString(current.Modulus)
		exponent, exponentErr := encoding.DecodeString(current.Exponent)
		if modulusErr != nil || exponentErr != nil || len(modulus) > 1024 || len(exponent) > 4 {
			return nil, invalidSignIn()
		}
		n := new(big.Int).SetBytes(modulus)
		e := new(big.Int).SetBytes(exponent).Int64()
		if n.BitLen() < 2048 || n.Bit(0) == 0 || e < 3 || e > 1<<31-1 || e%2 == 0 {
			return nil, invalidSignIn()
		}
		selected = &rsa.PublicKey{N: n, E: int(e)}
	}
	if selected == nil {
		return nil, invalidSignIn()
	}
	return selected, nil
}
