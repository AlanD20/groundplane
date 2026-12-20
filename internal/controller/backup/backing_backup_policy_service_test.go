package backup

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"testing"
	"time"

	testintent "github.com/AlanD20/groundplane/internal/controller/idempotency"
	"github.com/AlanD20/groundplane/internal/core"
	testbackuppolicy "github.com/AlanD20/groundplane/internal/infra/etcd/backuppolicy"
	testbackuppolicymutations "github.com/AlanD20/groundplane/internal/infra/etcd/backuppolicymutations"
	testbackupqueries "github.com/AlanD20/groundplane/internal/infra/etcd/backupqueries"
	testidempotency "github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	apiTypes "github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const (
	testBackingProjectID   = "prj_01AAAAAAAAAAAAAAAAAAAAAAAA"
	testBackingSourceID    = "spt_01BBBBBBBBBBBBBBBBBBBBBBBB"
	testBackingConnectorID = "con_01CCCCCCCCCCCCCCCCCCCCCCCC"
)

func (*backupPolicyTestRepository) GetBackingBackupPolicyProjection(
	context.Context, string,
) (testbackupqueries.BackupPolicyProjection, error) {
	return testbackupqueries.BackupPolicyProjection{}, nil
}

func (*backupPolicyTestRepository) PrepareBackingBackupPolicyReplacement(
	context.Context, string, testbackuppolicy.BackupPolicyReplacementInput,
) (testbackuppolicymutations.PreparedBackupPolicyReplacement, bool, error) {
	return testbackuppolicymutations.PreparedBackupPolicyReplacement{}, false, errors.New(
		"unexpected Backing Service preparation",
	)
}

type backingBackupPolicyTestRepository struct {
	backupPolicyTestRepository
	projectID string
	input     testbackuppolicy.BackupPolicyReplacementInput
}

func (repository *backingBackupPolicyTestRepository) PrepareBackingBackupPolicyReplacement(
	_ context.Context, projectID string, input testbackuppolicy.BackupPolicyReplacementInput,
) (testbackuppolicymutations.PreparedBackupPolicyReplacement, bool, error) {
	repository.prepareCalls++
	repository.projectID, repository.input = projectID, input
	return testbackuppolicymutations.PreparedBackupPolicyReplacement{}, input.Enabled, nil
}

func (repository *backingBackupPolicyTestRepository) FinalizeBackupPolicySchedule(
	prepared testbackuppolicymutations.PreparedBackupPolicyReplacement, _ time.Time,
) (testbackuppolicymutations.PreparedBackupPolicyReplacement, testbackupqueries.BackupPolicyProjection, error) {
	return prepared, repository.projection(), nil
}

func (repository *backingBackupPolicyTestRepository) GetBackingBackupPolicyProjection(
	_ context.Context, projectID string,
) (testbackupqueries.BackupPolicyProjection, error) {
	repository.projectID = projectID
	return repository.projection(), nil
}

func (repository *backingBackupPolicyTestRepository) projection() testbackupqueries.BackupPolicyProjection {
	projection := testbackupqueries.BackupPolicyProjection{
		Enabled: repository.input.Enabled, Frequency: repository.input.Frequency, Keep: repository.input.Keep,
		Encryption: repository.input.Encryption, ConnectorID: repository.input.ConnectorID,
	}
	if projection.Encryption != "" {
		projection.Sources = []testbackupqueries.BackupPolicySourceProjection{
			{ID: testBackingSourceID, Kind: core.BackupSourceInstance},
		}
	}
	return projection
}

func TestBackingBackupPolicyProtectsInstanceAndSupportsClear(t *testing.T) {
	repository := &backingBackupPolicyTestRepository{}
	keys := &backupPolicyTestKeys{}
	idempotency := &backupPolicyTestIdempotency{}
	service := backupPolicyTestService(t, repository, keys, idempotency)
	ctx := context.Background()
	input := apiTypes.BackingBackupPolicyReplacementRequest{
		Enabled: true, Frequency: "30 3 * * *", Keep: 3,
		Encryption: apiTypes.BackupEncryptionNone, ConnectorID: testBackingConnectorID,
	}
	if _, err := service.SetBackingBackupPolicy(ctx, testBackingProjectID, input, testIdempotencyKey); !errors.Is(
		err,
		errs.New(errs.KindValidationFailed, ""),
	) {
		t.Fatalf("SetBackingBackupPolicy(unencrypted) error = %v", err)
	}
	if idempotency.prepareCalls != 0 || repository.prepareCalls != 0 || keys.calls != 0 {
		t.Fatal("unencrypted instance policy reached preparation")
	}
	input.Encryption = apiTypes.BackupEncryptionAge
	result, err := service.SetBackingBackupPolicy(ctx, testBackingProjectID, input, testIdempotencyKey)
	if err != nil || result.Policy.SourceID != testBackingSourceID || !result.Policy.Enabled {
		t.Fatalf("SetBackingBackupPolicy(configured) = %#v, %v", result, err)
	}
	if repository.projectID != testBackingProjectID || repository.input.EnvironmentID != "" ||
		len(repository.input.Sources) != 0 {
		t.Fatalf(
			"Backing Service instance must be resolved from its project: %s, %#v",
			repository.projectID,
			repository.input,
		)
	}
	if keys.calls != 1 || repository.supplyCalls != 1 || repository.replaceCalls != 1 {
		t.Fatal("enabled instance policy did not provision and publish its initial encryption key")
	}
	loaded, err := service.GetBackingBackupPolicy(ctx, testBackingProjectID)
	if err != nil || loaded.SourceID != result.Policy.SourceID {
		t.Fatalf("GetBackingBackupPolicy() = %#v, %v", loaded, err)
	}
	cleared, err := service.SetBackingBackupPolicy(
		ctx,
		testBackingProjectID,
		apiTypes.BackingBackupPolicyReplacementRequest{},
		testIdempotencyKey,
	)
	if err != nil || cleared.Policy.Enabled || cleared.Policy.SourceID != "" || keys.calls != 1 ||
		repository.replaceCalls != 2 {
		t.Fatalf("SetBackingBackupPolicy(clear) = %#v, %v", cleared, err)
	}
}

func TestBackingBackupPolicyReplayUsesExactProjectScope(t *testing.T) {
	body := []byte(`{ "enabled" : false, "next_run_at":null }`)
	idempotency := &backupPolicyTestIdempotency{
		existing: true,
		response: testidempotency.IdempotencyResponse{
			Status:      http.StatusOK,
			ContentKind: "application/json",
			Body:        body,
		},
	}
	repository := &backingBackupPolicyTestRepository{}
	keys := &backupPolicyTestKeys{}
	service := backupPolicyTestService(t, repository, keys, idempotency)
	result, err := service.SetBackingBackupPolicy(
		context.Background(),
		testBackingProjectID,
		apiTypes.BackingBackupPolicyReplacementRequest{},
		testIdempotencyKey,
	)
	if err != nil || !bytes.Equal(result.Representation, body) || repository.prepareCalls != 0 || keys.calls != 0 {
		t.Fatalf(
			"SetBackingBackupPolicy(replay) = %#v, %v, prepare = %d, keys = %d",
			result,
			err,
			repository.prepareCalls,
			keys.calls,
		)
	}
	if idempotency.locator.ScopeKind != testidempotency.IdempotencyScopeProject ||
		idempotency.locator.ScopeID != testBackingProjectID ||
		idempotency.locator.Method != http.MethodPut ||
		idempotency.locator.Route != "/backing-services/{project_id}/backup-policy" ||
		idempotency.intent.Scope != (testintent.Scope{Kind: testintent.ScopeProject, ID: testBackingProjectID}) ||
		len(idempotency.intent.Path) != 1 ||
		idempotency.intent.Path[0] != (testintent.PathBinding{Name: "project_id", Value: testBackingProjectID}) ||
		idempotency.intent.Method != idempotency.locator.Method ||
		idempotency.intent.Route != idempotency.locator.Route {
		t.Fatalf(
			"Backing Service policy replay bound to locator %#v and intent path %#v",
			idempotency.locator,
			idempotency.intent.Path,
		)
	}
	if _, digest, err := testintent.Canonicalize(context.Background(), idempotency.intent); err != nil {
		t.Fatalf("canonical Backing Service policy intent: %v", err)
	} else {
		digest.Destroy()
	}
	result.Representation[0] = 'x'
	if body[0] != '{' {
		t.Fatal("caller can mutate retained response bytes")
	}
}

func TestBackingBackupPolicyJSONCannotSelectAConsumerSource(t *testing.T) {
	var input apiTypes.BackingBackupPolicyReplacementRequest
	if err := json.Unmarshal([]byte(`{"enabled":false}`), &input); err != nil {
		t.Fatalf("clearing Backing Service policy: %v", err)
	}
	for _, raw := range []string{
		`{"enabled":false,"sources":[{"kind":"attach","target_id":"att_01BBBBBBBBBBBBBBBBBBBBBBBB"}]}`,
		`{"enabled":false,"enabled":true}`,
		`{"enabled":null}`,
	} {
		if err := json.Unmarshal([]byte(raw), &input); !errors.Is(err, errs.New(errs.KindMalformedRequest, "")) {
			t.Errorf("decode %s error = %v, want malformed request", raw, err)
		}
	}
}
