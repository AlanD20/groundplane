package api

import (
	"bytes"
	"encoding/json"
	"io"

	"github.com/AlanD20/groundplane/pkg/errs"
)

// BackingBackupPolicyReplacementRequest owns the policy for one managed database instance.
// A disabled request without configuration clears the policy.
type BackingBackupPolicyReplacementRequest struct {
	Enabled     bool             `json:"enabled"`
	Frequency   string           `json:"frequency,omitempty" maxLength:"256" doc:"Five-field UTC cron expression."`
	Keep        int64            `json:"keep,omitempty" minimum:"1" maximum:"9007199254740991"`
	Encryption  BackupEncryption `json:"encryption,omitempty" enum:"age"`
	ConnectorID string           `json:"connector_id,omitempty" pattern:"^con_[0-9A-HJKMNP-TV-Z]{26}$"`
}

type BackingBackupPolicy struct {
	Enabled      bool             `json:"enabled"`
	Frequency    string           `json:"frequency,omitempty" maxLength:"256" doc:"Five-field UTC cron expression."`
	Keep         int64            `json:"keep,omitempty" minimum:"1" maximum:"9007199254740991"`
	Encryption   BackupEncryption `json:"encryption,omitempty" enum:"age"`
	ConnectorID  string           `json:"connector_id,omitempty" pattern:"^con_[0-9A-HJKMNP-TV-Z]{26}$"`
	SourceID     string           `json:"source_id,omitempty" pattern:"^spt_[0-9A-HJKMNP-TV-Z]{26}$"`
	AgeRecipient string           `json:"age_recipient,omitempty"`
	KeyEra       int              `json:"key_era,omitempty"`
	KeyCreatedAt string           `json:"key_created_at,omitempty" format:"date-time"`
	KeyRotatedAt string           `json:"key_rotated_at,omitempty" format:"date-time"`
	NextRunAt    *string          `json:"next_run_at" format:"date-time"`
}

type BackingBackupPolicyMutationResult struct {
	Policy         BackingBackupPolicy
	Representation []byte
}

type backingBackupPolicyReplacementWire struct {
	Enabled     *bool           `json:"enabled"`
	Frequency   json.RawMessage `json:"frequency"`
	Keep        json.RawMessage `json:"keep"`
	Encryption  json.RawMessage `json:"encryption"`
	ConnectorID json.RawMessage `json:"connector_id"`
}

func (request *BackingBackupPolicyReplacementRequest) UnmarshalJSON(value []byte) error {
	if request == nil {
		return errs.New(errs.KindMalformedRequest, "Backing Service backup policy request is nil")
	}
	if err := rejectDuplicateJSONMembers(value); err != nil {
		return err
	}
	decoder := json.NewDecoder(bytes.NewReader(value))
	decoder.DisallowUnknownFields()
	var wire backingBackupPolicyReplacementWire
	if err := decoder.Decode(&wire); err != nil || wire.Enabled == nil {
		return errs.New(
			errs.KindMalformedRequest,
			"Backing Service backup policy request must include enabled and may only configure its own instance",
		)
	}
	if err := decoder.Decode(&struct{}{}); err != io.EOF {
		return errs.New(
			errs.KindMalformedRequest,
			"Backing Service backup policy request must contain one JSON document",
		)
	}
	decoded := BackingBackupPolicyReplacementRequest{Enabled: *wire.Enabled}
	if err := decodeOptionalBackupPolicyField(wire.Frequency, &decoded.Frequency, "frequency"); err != nil {
		return err
	}
	if err := decodeOptionalBackupPolicyField(wire.Keep, &decoded.Keep, "keep"); err != nil {
		return err
	}
	if err := decodeOptionalBackupPolicyField(wire.Encryption, &decoded.Encryption, "encryption"); err != nil {
		return err
	}
	if err := decodeOptionalBackupPolicyField(wire.ConnectorID, &decoded.ConnectorID, "connector_id"); err != nil {
		return err
	}
	*request = decoded
	return nil
}
