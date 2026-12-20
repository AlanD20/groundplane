package apiclient

import (
	"bytes"
	"context"
	"net/http"
	"time"

	"github.com/AlanD20/groundplane/internal/cli/apiclient/generated"
	apiTypes "github.com/AlanD20/groundplane/pkg/api"
)

func (c *Client) ListBackingRecoveryPoints(
	ctx context.Context,
	projectID string,
	cursor string,
) (apiTypes.BackingRecoveryPointPage, error) {
	client, err := c.generatedHumanClient()
	if err != nil {
		return apiTypes.BackingRecoveryPointPage{}, err
	}
	params := &generated.BackingServiceBackupPointsListParams{}
	if cursor != "" {
		params.Cursor = &cursor
	}
	path := "/api/v1/backing-services/" + projectID + "/recovery-points"
	response, err := client.BackingServiceBackupPointsListWithResponse(ctx, projectID, params)
	if err != nil {
		return apiTypes.BackingRecoveryPointPage{}, generatedCallError(ctx, http.MethodGet, path, err)
	}
	if err := generatedResponseError(http.MethodGet, path, response.HTTPResponse, response.Body, http.StatusOK); err != nil {
		return apiTypes.BackingRecoveryPointPage{}, err
	}
	parsed := response.JSON200
	if parsed == nil {
		parsed = &generated.BackingRecoveryPointPage{}
		if err := decodeSingleJSON(http.MethodGet, path, bytes.NewReader(response.Body), parsed); err != nil {
			return apiTypes.BackingRecoveryPointPage{}, err
		}
	}
	items := []generated.BackingRecoveryPoint(nil)
	if parsed.Items != nil {
		items = *parsed.Items
	}
	page := apiTypes.BackingRecoveryPointPage{Items: make([]apiTypes.BackingRecoveryPoint, len(items))}
	if parsed.NextCursor != nil {
		page.NextCursor = *parsed.NextCursor
	}
	for index, point := range items {
		page.Items[index] = backingRecoveryPointFromGenerated(point)
	}
	return page, nil
}

func backingRecoveryPointFromGenerated(point generated.BackingRecoveryPoint) apiTypes.BackingRecoveryPoint {
	converted := apiTypes.BackingRecoveryPoint{
		ID:                point.Id,
		ConnectorID:       point.ConnectorId,
		ConnectorEndpoint: point.ConnectorEndpoint,
		ConnectorBucket:   point.ConnectorBucket,
		ConnectorPrefix:   point.ConnectorPrefix,
		SourceID:          point.SourceId,
		SourceKind:        string(point.SourceKind),
		TargetID:          point.TargetId,
		CreatedAt:         point.CreatedAt.UTC().Format(time.RFC3339),
		SizeBytes:         point.SizeBytes,
		Encrypted:         point.Encrypted,
		Status:            apiTypes.RecoveryPointStatus(point.Status),
		Database: apiTypes.RecoveryPointDatabase{
			Family:              string(point.Database.Family),
			SourceServerVersion: point.Database.SourceServerVersion,
			BackupToolVersion:   point.Database.BackupToolVersion,
			ArtifactFormat:      point.Database.ArtifactFormat,
		},
	}
	if point.Capture != nil {
		converted.Capture = &apiTypes.RecoveryPointCapture{
			TaskID: point.Capture.TaskId, CreatedAt: point.Capture.CreatedAt.UTC().Format(time.RFC3339),
			SourceCount: int(point.Capture.SourceCount),
		}
	}
	if point.KeyEra != nil {
		converted.KeyEra = int(*point.KeyEra)
	}
	return converted
}
