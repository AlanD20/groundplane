package handlers

import (
	"context"
	"net/http"

	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	etcdstore "github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	apiTypes "github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/danielgtaylor/huma/v2"
)

type BackingRecoveryPointReader interface {
	ListBackingRecoveryPoints(
		context.Context,
		string,
		string,
	) (etcdstore.Page[backupruntime.BackupRecoveryPointRecord], error)
}

type backingRecoveryPointListInput struct {
	ProjectID string `path:"project_id" pattern:"^prj_[0-9A-HJKMNP-TV-Z]{26}$"`
	Cursor    string `query:"cursor" required:"false" maxLength:"2048"`
}

type backingRecoveryPointPageOutput struct {
	Body apiTypes.BackingRecoveryPointPage
}

func (s *Server) registerBackingRecoveryPoints() {
	registry := s.API.OpenAPI().Components.Schemas
	pageSchema := openAPISchema[apiTypes.BackingRecoveryPointPage](registry, "BackingRecoveryPointPage")
	pageDefinition := registry.Map()["BackingRecoveryPointPage"]
	if pageSchema == nil || pageDefinition == nil {
		return
	}
	// The public page carries the read revision inside its opaque cursor.
	pageDefinition.Properties["$schema"] = &huma.Schema{Type: huma.TypeString}
	huma.Register(s.API, huma.Operation{
		OperationID: "backing-service.backup.points.list",
		Method:      http.MethodGet,
		Path:        "/backing-services/{project_id}/recovery-points",
		Summary:     "List verified Backing Service recovery points",
		Tags:        []string{"Backing service"},
		Responses: map[string]*huma.Response{
			"200": {
				Description: http.StatusText(http.StatusOK),
				Content:     map[string]*huma.MediaType{"application/json": {Schema: pageSchema}},
			},
		},
	}, s.listBackingRecoveryPoints)
	delete(pageDefinition.Properties, "$schema")
}

func (s *Server) listBackingRecoveryPoints(
	ctx context.Context,
	request *backingRecoveryPointListInput,
) (*backingRecoveryPointPageOutput, error) {
	if s.backingRecoveryPoints == nil {
		return nil, errs.New(errs.KindInternal, "Backing Service recovery point reader is not configured")
	}
	page, err := s.backingRecoveryPoints.ListBackingRecoveryPoints(ctx, request.ProjectID, request.Cursor)
	if err != nil {
		return nil, normalizeProjectError(err)
	}
	response := apiTypes.BackingRecoveryPointPage{
		Items: make([]apiTypes.BackingRecoveryPoint, len(page.Items)), NextCursor: page.NextCursor,
	}
	for index, item := range page.Items {
		point, err := backingRecoveryPointResponse(item.Record)
		if err != nil {
			return nil, err
		}
		response.Items[index] = point
	}
	return &backingRecoveryPointPageOutput{Body: response}, nil
}

func backingRecoveryPointResponse(
	record backupruntime.BackupRecoveryPointRecord,
) (apiTypes.BackingRecoveryPoint, error) {
	if record.SourceKind != backupruntime.BackupRuntimeSourceInstance ||
		record.Encryption != backupruntime.BackupRuntimeEncryptionAge {
		return apiTypes.BackingRecoveryPoint{}, errs.New(
			errs.KindInternal,
			"Backing Service recovery point scope is invalid",
		)
	}
	var family string
	switch record.SourceFormat {
	case backupruntime.BackupRuntimeFormatPostgresInstance:
		family = "postgres"
	case backupruntime.BackupRuntimeFormatMySQLInstance:
		family = "mysql"
	default:
		return apiTypes.BackingRecoveryPoint{}, errs.New(
			errs.KindInternal,
			"Backing Service recovery point format is invalid",
		)
	}
	point := recoveryPointResponse(record)
	return apiTypes.BackingRecoveryPoint{
		ID: point.ID, ConnectorID: point.ConnectorID, ConnectorEndpoint: point.ConnectorEndpoint,
		ConnectorBucket: point.ConnectorBucket, ConnectorPrefix: point.ConnectorPrefix,
		SourceID: point.SourceID, SourceKind: string(point.SourceKind), TargetID: point.TargetID,
		CreatedAt: point.CreatedAt, SizeBytes: point.SizeBytes, Encrypted: point.Encrypted, KeyEra: point.KeyEra,
		Status: point.Status, Capture: point.Capture,
		Database: apiTypes.RecoveryPointDatabase{
			Family: family, ArtifactFormat: string(record.SourceFormat),
			SourceServerVersion: record.InstanceArchive.SourceServerVersion,
			BackupToolVersion:   record.InstanceArchive.BackupToolVersion,
		},
	}, nil
}
