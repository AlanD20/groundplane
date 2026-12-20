package backingchange

import "time"

// PostgresReplicationTLSProof identifies the approved access recipe and
// public certificates. Private keys remain with the protected host file owner.
type PostgresReplicationTLSProof struct {
	RecipeSHA256  string    `json:"recipe_sha256"`
	CASHA256      string    `json:"ca_sha256"`
	SourceSHA256  string    `json:"source_sha256"`
	StandbySHA256 string    `json:"standby_sha256"`
	ExpiresAt     time.Time `json:"expires_at"`
}

func (proof PostgresReplicationTLSProof) Validate() error {
	if !validFenceDigest(proof.RecipeSHA256) || !validFenceDigest(proof.CASHA256) ||
		!validFenceDigest(proof.SourceSHA256) || !validFenceDigest(proof.StandbySHA256) ||
		proof.CASHA256 == proof.SourceSHA256 || proof.CASHA256 == proof.StandbySHA256 ||
		proof.SourceSHA256 == proof.StandbySHA256 || proof.ExpiresAt.IsZero() {
		return invalidPostgresReplication()
	}
	return nil
}
