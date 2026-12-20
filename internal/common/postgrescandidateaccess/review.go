// Package postgrescandidateaccess plans PostgreSQL access changes for an
// isolated restore candidate. It carries credential references, never passwords.
package postgrescandidateaccess

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/postgresidentity"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const (
	maximumConsumers = 12
	maximumGrants    = 8
)

// Review is the protected projection of the approved current consumer rows
// and their encrypted resource-owned identities. The grant owner must derive
// it from the exact selected envelopes and attach its digest to authorization.
type Review struct {
	Closure     workexecution.Input
	Consumers   []Consumer
	Credentials []Credential
	// SelectedDatabase is set only for a logical replacement. The other
	// roles retain grants to this database without recreating their own.
	SelectedDatabase string `json:",omitempty"`
}

type Consumer struct {
	AttachID           string
	CredentialAttachID string
}

// Credential identifies one current owner and its approved grant destinations.
// PostgreSQL Attach provisioning gives the role and owned database the same
// generated name. The encrypted password is consumed through Generation only.
type Credential struct {
	Generation        Generation
	Role              string
	Database          string
	GrantAttachIDs    []string
	GrantOnlyDatabase string `json:",omitempty"`
}

type Generation struct {
	AttachID         string
	Revision         int64
	CiphertextSHA256 string
}

// CaptureReview returns the reference to the canonical credential projection.
// The canonical projection contains no password bytes or connection URLs.
func CaptureReview(id string, review Review) (workexecution.Input, error) {
	if err := validateReview(review); err != nil {
		return workexecution.Input{}, err
	}
	encoded, err := json.Marshal(review)
	if err != nil {
		return workexecution.Input{}, errs.Wrap(errs.KindInternal, err)
	}
	digest := sha256.Sum256(encoded)
	ref := workexecution.Input{ID: id, SHA256: hex.EncodeToString(digest[:])}
	return ref, ref.Validate()
}

func validateReview(review Review) error {
	if review.Closure.Validate() != nil || len(review.Consumers) > maximumConsumers ||
		len(review.Credentials) > len(review.Consumers) {
		return invalidReview()
	}
	credentials := make(map[string]Credential, len(review.Credentials))
	roles := make(map[string]bool, len(review.Credentials))
	var selectedOwner string
	previous := ""
	for _, credential := range review.Credentials {
		id := credential.Generation.AttachID
		if !validGeneration(credential.Generation) || id <= previous || roles[credential.Role] ||
			!validOwnedIdentity(
				id,
				credential.Role,
			) || len(credential.GrantAttachIDs) > maximumGrants {
			return invalidReview()
		}
		if credential.GrantOnlyDatabase == "" && credential.Role != credential.Database ||
			credential.GrantOnlyDatabase != "" &&
				(credential.Database != "" || !postgresidentity.ValidGenerated(credential.GrantOnlyDatabase) ||
					credential.GrantOnlyDatabase == credential.Role || len(credential.GrantAttachIDs) != 1) {
			return invalidReview()
		}
		previous = id
		credentials[id], roles[credential.Role] = credential, true
		if review.SelectedDatabase != "" && credential.Database == review.SelectedDatabase {
			selectedOwner = id
		}
	}
	owners := make(map[string]bool, len(review.Credentials))
	previous = ""
	for _, consumer := range review.Consumers {
		if ids.Validate(ids.KindAttach, consumer.AttachID) != nil || consumer.AttachID <= previous ||
			credentials[consumer.CredentialAttachID].Generation.AttachID == "" {
			return invalidReview()
		}
		if review.SelectedDatabase != "" || consumer.AttachID == consumer.CredentialAttachID {
			owners[consumer.CredentialAttachID] = true
		}
		previous = consumer.AttachID
	}
	if len(owners) != len(credentials) {
		return invalidReview()
	}
	if review.SelectedDatabase != "" {
		if selectedOwner == "" {
			return invalidReview()
		}
		for _, credential := range review.Credentials {
			grants := credential.GrantAttachIDs
			if credential.Generation.AttachID == selectedOwner {
				if len(grants) != 0 {
					return invalidReview()
				}
			} else if len(grants) != 1 || grants[0] != selectedOwner {
				return invalidReview()
			}
		}
	}
	for _, credential := range review.Credentials {
		previous := ""
		for _, destination := range credential.GrantAttachIDs {
			target := credentials[destination]
			if destination <= previous || destination == credential.Generation.AttachID || !owners[destination] ||
				target.Database == "" ||
				credential.GrantOnlyDatabase != "" && credential.GrantOnlyDatabase != target.Database {
				return invalidReview()
			}
			previous = destination
		}
	}
	return nil
}

func validGeneration(generation Generation) bool {
	var hash [sha256.Size]byte
	if ids.Validate(ids.KindAttach, generation.AttachID) != nil || generation.Revision <= 0 ||
		len(generation.CiphertextSHA256) != hex.EncodedLen(len(hash)) {
		return false
	}
	count, err := hex.Decode(hash[:], []byte(generation.CiphertextSHA256))
	return err == nil && count == len(hash) && hash != ([sha256.Size]byte{}) &&
		generation.CiphertextSHA256 == strings.ToLower(generation.CiphertextSHA256)
}

func validOwnedIdentity(attachID, role string) bool {
	body, _ := strings.CutPrefix(attachID, string(ids.KindAttach)+"_")
	return len(body) == 26 && postgresidentity.ValidGenerated(role) &&
		strings.HasSuffix(role, "_"+strings.ToLower(body[10:16]))
}

func invalidReview() error {
	return errs.New(errs.KindStateConflict, "PostgreSQL candidate access differs from the reviewed credential closure")
}
