package backup

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	backupruntime "github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	hierarchyrecord "github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	etcdstore "github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"io"

	"github.com/AlanD20/groundplane/internal/common/ids"

	"github.com/AlanD20/groundplane/pkg/errs"
)

const (
	recoveryPointPageLimit     = 50
	recoveryPointCursorVersion = 1
	recoveryPointCursorOrder   = "recovery_point_id_desc"
	recoveryPointMaximumCursor = 2048
)

type recoveryPointEnvironmentReader interface {
	GetEnvironment(context.Context, string) (etcdstore.Versioned[hierarchyrecord.EnvironmentRecord], error)
}

type recoveryPointRepository interface {
	ListVerifiedRecoveryPointsByEnvironment(
		context.Context,
		string,
		backupruntime.BackupRecoveryPointPageRequest,
	) (backupruntime.BackupRecoveryPointPage, error)
	ListVerifiedBackingRecoveryPoints(
		context.Context,
		string,
		backupruntime.BackupRecoveryPointPageRequest,
	) (backupruntime.BackupRecoveryPointPage, error)
}

type recoveryPointCursorCipher interface {
	Seal(context.Context, []byte) ([]byte, error)
	Open(context.Context, []byte) ([]byte, error)
}

// RecoveryPointReadService owns the verified-only public collection and its
// authenticated fixed-revision pagination contract.
type RecoveryPointReadService struct {
	environments recoveryPointEnvironmentReader
	points       recoveryPointRepository
	cursorCipher recoveryPointCursorCipher
}

type recoveryPointCursor struct {
	Version          int    `json:"v"`
	EnvironmentID    string `json:"e,omitempty"`
	BackingProjectID string `json:"p,omitempty"`
	Limit            int    `json:"l"`
	AfterID          string `json:"a"`
	Revision         int64  `json:"r"`
	Order            string `json:"o"`
}

func NewRecoveryPointReadService(
	environments recoveryPointEnvironmentReader,
	points recoveryPointRepository,
	cursorCipher recoveryPointCursorCipher,
) (*RecoveryPointReadService, error) {
	if environments == nil || points == nil || cursorCipher == nil {
		return nil, errs.New(errs.KindInternal, "recovery point read dependencies are not configured")
	}
	return &RecoveryPointReadService{
		environments: environments,
		points:       points,
		cursorCipher: cursorCipher,
	}, nil
}

func (service *RecoveryPointReadService) ListRecoveryPoints(
	ctx context.Context,
	environmentID string,
	encodedCursor string,
) (etcdstore.Page[backupruntime.BackupRecoveryPointRecord], error) {
	if ctx == nil {
		return etcdstore.Page[backupruntime.BackupRecoveryPointRecord]{}, errs.New(
			errs.KindInternal,
			"recovery point list context is required",
		)
	}
	if ids.Validate(ids.KindEnvironment, environmentID) != nil {
		return etcdstore.Page[backupruntime.BackupRecoveryPointRecord]{}, errs.New(
			errs.KindValidationFailed,
			"recovery point list requires a stable environment id",
		)
	}
	if _, err := service.environments.GetEnvironment(ctx, environmentID); err != nil {
		return etcdstore.Page[backupruntime.BackupRecoveryPointRecord]{}, err
	}
	return service.listRecoveryPoints(
		ctx,
		recoveryPointCursor{EnvironmentID: environmentID},
		encodedCursor,
		func(ctx context.Context, request backupruntime.BackupRecoveryPointPageRequest) (backupruntime.BackupRecoveryPointPage, error) {
			return service.points.ListVerifiedRecoveryPointsByEnvironment(ctx, environmentID, request)
		},
	)
}

// ListBackingRecoveryPoints returns whole-instance recovery history scoped to
// a stable Backing Project. Ownership is verified by the native repository at
// the same revision as the selected page.
func (service *RecoveryPointReadService) ListBackingRecoveryPoints(
	ctx context.Context,
	projectID string,
	encodedCursor string,
) (etcdstore.Page[backupruntime.BackupRecoveryPointRecord], error) {
	if ctx == nil {
		return etcdstore.Page[backupruntime.BackupRecoveryPointRecord]{}, errs.New(
			errs.KindInternal,
			"recovery point list context is required",
		)
	}
	if ids.Validate(ids.KindProject, projectID) != nil {
		return etcdstore.Page[backupruntime.BackupRecoveryPointRecord]{}, errs.New(
			errs.KindValidationFailed,
			"Backing Service recovery point list requires a stable project id",
		)
	}
	return service.listRecoveryPoints(
		ctx,
		recoveryPointCursor{BackingProjectID: projectID},
		encodedCursor,
		func(ctx context.Context, request backupruntime.BackupRecoveryPointPageRequest) (backupruntime.BackupRecoveryPointPage, error) {
			return service.points.ListVerifiedBackingRecoveryPoints(ctx, projectID, request)
		},
	)
}

func (service *RecoveryPointReadService) listRecoveryPoints(
	ctx context.Context,
	scope recoveryPointCursor,
	encodedCursor string,
	read func(context.Context, backupruntime.BackupRecoveryPointPageRequest) (backupruntime.BackupRecoveryPointPage, error),
) (etcdstore.Page[backupruntime.BackupRecoveryPointRecord], error) {
	request := backupruntime.BackupRecoveryPointPageRequest{Limit: recoveryPointPageLimit}
	if encodedCursor != "" {
		cursor, err := decodeRecoveryPointCursor(ctx, service.cursorCipher, encodedCursor)
		if err != nil {
			return etcdstore.Page[backupruntime.BackupRecoveryPointRecord]{}, err
		}
		if cursor.EnvironmentID != scope.EnvironmentID || cursor.BackingProjectID != scope.BackingProjectID {
			return etcdstore.Page[backupruntime.BackupRecoveryPointRecord]{}, invalidRecoveryPointCursor()
		}
		request.AfterID = cursor.AfterID
		request.Revision = cursor.Revision
	}
	page, err := read(ctx, request)
	if err != nil {
		return etcdstore.Page[backupruntime.BackupRecoveryPointRecord]{}, err
	}
	if page.Revision <= 0 || (request.Revision > 0 && page.Revision != request.Revision) {
		return etcdstore.Page[backupruntime.BackupRecoveryPointRecord]{}, errs.New(
			errs.KindInternal,
			"recovery point list returned no fixed revision",
		)
	}
	response := etcdstore.Page[backupruntime.BackupRecoveryPointRecord]{
		Items:    page.Items,
		Revision: page.Revision,
	}
	if page.NextID != "" {
		scope.Version, scope.Limit, scope.Order = recoveryPointCursorVersion, recoveryPointPageLimit, recoveryPointCursorOrder
		scope.AfterID, scope.Revision = page.NextID, page.Revision
		response.NextCursor, err = encodeRecoveryPointCursor(ctx, service.cursorCipher, scope)
		if err != nil {
			return etcdstore.Page[backupruntime.BackupRecoveryPointRecord]{}, err
		}
	}
	return response, nil
}

func encodeRecoveryPointCursor(
	ctx context.Context,
	cipher recoveryPointCursorCipher,
	cursor recoveryPointCursor,
) (string, error) {
	if !validRecoveryPointCursor(cursor) {
		return "", errs.New(errs.KindInternal, "recovery point cursor is invalid")
	}
	plaintext, err := json.Marshal(cursor)
	if err != nil {
		return "", errs.Wrap(errs.KindInternal, err)
	}
	defer clear(plaintext)
	ciphertext, err := cipher.Seal(ctx, plaintext)
	if err != nil {
		if contextErr := ctx.Err(); contextErr != nil {
			return "", contextErr
		}
		return "", errs.New(errs.KindInternal, "recovery point cursor encryption failed")
	}
	defer clear(ciphertext)
	encoded := base64.RawURLEncoding.EncodeToString(ciphertext)
	if len(encoded) > recoveryPointMaximumCursor {
		return "", errs.New(errs.KindInternal, "recovery point cursor exceeds the public size limit")
	}
	return encoded, nil
}

func decodeRecoveryPointCursor(
	ctx context.Context,
	cipher recoveryPointCursorCipher,
	encoded string,
) (recoveryPointCursor, error) {
	if len(encoded) == 0 || len(encoded) > recoveryPointMaximumCursor {
		return recoveryPointCursor{}, invalidRecoveryPointCursor()
	}
	ciphertext, err := base64.RawURLEncoding.Strict().DecodeString(encoded)
	if err != nil || base64.RawURLEncoding.EncodeToString(ciphertext) != encoded {
		clear(ciphertext)
		return recoveryPointCursor{}, invalidRecoveryPointCursor()
	}
	defer clear(ciphertext)
	plaintext, err := cipher.Open(ctx, ciphertext)
	if err != nil {
		clear(plaintext)
		if contextErr := ctx.Err(); contextErr != nil {
			return recoveryPointCursor{}, contextErr
		}
		return recoveryPointCursor{}, invalidRecoveryPointCursor()
	}
	defer clear(plaintext)

	decoder := json.NewDecoder(bytes.NewReader(plaintext))
	decoder.DisallowUnknownFields()
	var cursor recoveryPointCursor
	if err := decoder.Decode(&cursor); err != nil || decoder.Decode(&struct{}{}) != io.EOF ||
		!validRecoveryPointCursor(cursor) {
		return recoveryPointCursor{}, invalidRecoveryPointCursor()
	}
	canonical, err := json.Marshal(cursor)
	if err != nil {
		return recoveryPointCursor{}, errs.Wrap(errs.KindInternal, err)
	}
	defer clear(canonical)
	if !bytes.Equal(canonical, plaintext) {
		return recoveryPointCursor{}, invalidRecoveryPointCursor()
	}
	return cursor, nil
}

func validRecoveryPointCursor(cursor recoveryPointCursor) bool {
	validScope := cursor.BackingProjectID == "" && ids.Validate(ids.KindEnvironment, cursor.EnvironmentID) == nil ||
		cursor.EnvironmentID == "" && ids.Validate(ids.KindProject, cursor.BackingProjectID) == nil
	return cursor.Version == recoveryPointCursorVersion &&
		validScope &&
		cursor.Limit == recoveryPointPageLimit &&
		ids.Validate(ids.KindRecoveryPoint, cursor.AfterID) == nil &&
		cursor.Revision > 0 && cursor.Order == recoveryPointCursorOrder
}

func invalidRecoveryPointCursor() error {
	return errs.New(errs.KindMalformedRequest, "recovery point cursor is invalid")
}
