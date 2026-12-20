package apiclient

import (
	"bytes"
	"context"
	"net/http"
	"time"

	"github.com/AlanD20/groundplane/internal/cli/apiclient/generated"
	"github.com/AlanD20/groundplane/internal/common/ids"
	apiTypes "github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func (c *Client) ShowBackingBackupPolicy(ctx context.Context, projectID string) (apiTypes.BackingBackupPolicy, error) {
	client, err := c.generatedHumanClient()
	if err != nil {
		return apiTypes.BackingBackupPolicy{}, err
	}
	path := "/api/v1/backing-services/" + projectID + "/backup-policy"
	response, err := client.BackingServiceBackupPolicyShowWithResponse(ctx, projectID)
	if err != nil {
		return apiTypes.BackingBackupPolicy{}, generatedCallError(ctx, http.MethodGet, path, err)
	}
	return backingBackupPolicyResponse(http.MethodGet, path, response.HTTPResponse, response.Body, response.JSON200)
}

func (c *Client) SetBackingBackupPolicy(
	ctx context.Context,
	projectID string,
	input apiTypes.BackingBackupPolicyReplacementRequest,
	key string,
) (apiTypes.BackingBackupPolicy, error) {
	if key == "" {
		key = ids.NewULID()
	}
	if !idempotencyKeyPattern.MatchString(key) {
		return apiTypes.BackingBackupPolicy{}, errs.New(
			errs.KindValidationFailed,
			"invalid Backing Service backup policy idempotency key",
		)
	}
	client, err := c.generatedHumanClient()
	if err != nil {
		return apiTypes.BackingBackupPolicy{}, err
	}
	path := "/api/v1/backing-services/" + projectID + "/backup-policy"
	body := generated.BackingBackupPolicyReplacementRequest{Enabled: input.Enabled}
	if input.Frequency != "" {
		body.Frequency = &input.Frequency
	}
	if input.Keep != 0 {
		body.Keep = &input.Keep
	}
	if input.Encryption != "" {
		encryption := generated.BackingBackupPolicyReplacementRequestEncryption(input.Encryption)
		body.Encryption = &encryption
	}
	if input.ConnectorID != "" {
		body.ConnectorId = &input.ConnectorID
	}
	params := &generated.BackingServiceBackupPolicySetParams{IdempotencyKey: key}
	response, err := client.BackingServiceBackupPolicySetWithResponse(ctx, projectID, params, body)
	if err != nil {
		return apiTypes.BackingBackupPolicy{}, generatedCallError(ctx, http.MethodPut, path, err)
	}
	return backingBackupPolicyResponse(http.MethodPut, path, response.HTTPResponse, response.Body, response.JSON200)
}

func backingBackupPolicyResponse(
	method, path string,
	response *http.Response,
	body []byte,
	parsed *generated.BackingBackupPolicy,
) (apiTypes.BackingBackupPolicy, error) {
	if err := generatedResponseError(method, path, response, body, http.StatusOK); err != nil {
		return apiTypes.BackingBackupPolicy{}, err
	}
	if parsed == nil {
		parsed = &generated.BackingBackupPolicy{}
		if err := decodeSingleJSON(method, path, bytes.NewReader(body), parsed); err != nil {
			return apiTypes.BackingBackupPolicy{}, err
		}
	}
	policy := apiTypes.BackingBackupPolicy{Enabled: parsed.Enabled}
	if parsed.Frequency != nil {
		policy.Frequency = *parsed.Frequency
	}
	if parsed.Keep != nil {
		policy.Keep = *parsed.Keep
	}
	if parsed.Encryption != nil {
		policy.Encryption = apiTypes.BackupEncryption(*parsed.Encryption)
	}
	if parsed.ConnectorId != nil {
		policy.ConnectorID = *parsed.ConnectorId
	}
	if parsed.SourceId != nil {
		policy.SourceID = *parsed.SourceId
	}
	if parsed.AgeRecipient != nil {
		policy.AgeRecipient = *parsed.AgeRecipient
	}
	if parsed.KeyEra != nil {
		policy.KeyEra = int(*parsed.KeyEra)
	}
	if parsed.KeyCreatedAt != nil {
		policy.KeyCreatedAt = parsed.KeyCreatedAt.Format(time.RFC3339)
	}
	if parsed.KeyRotatedAt != nil {
		policy.KeyRotatedAt = parsed.KeyRotatedAt.Format(time.RFC3339)
	}
	if parsed.NextRunAt != nil {
		formatted := parsed.NextRunAt.UTC().Format(time.RFC3339)
		policy.NextRunAt = &formatted
	}
	return policy, nil
}
