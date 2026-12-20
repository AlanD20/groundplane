package backuppolicy

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/core"
	etcdstore "github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// BackupPolicySourceSelection is the stable-id form accepted by the human API
// after label resolution. It carries no persistence revisions or indexes.
type BackupPolicySourceSelection struct {
	Kind     core.BackupSourceKind
	TargetID string
}

// BackupPolicyReplacementInput is one complete desired singleton document.
type BackupPolicyReplacementInput struct {
	EnvironmentID string
	Enabled       bool
	Frequency     string
	Keep          int64
	Encryption    string
	ConnectorID   string
	Sources       []BackupPolicySourceSelection
}

func ValidateReplacementInput(
	ctx context.Context,
	input BackupPolicyReplacementInput,
) error {
	return validateReplacementInput(ctx, input, "")
}

// ValidateBackingReplacementInput accepts the managed database instance as the
// sole source. The caller resolves the Backing Service's Environment, Service,
// and adapter from its preparation snapshot and fences them at publication.
func ValidateBackingReplacementInput(
	ctx context.Context,
	input BackupPolicyReplacementInput,
	serviceID string,
) error {
	if err := recordcodec.ValidateID(ids.KindService, serviceID); err != nil {
		return err
	}
	return validateReplacementInput(ctx, input, serviceID)
}

func validateReplacementInput(
	ctx context.Context,
	input BackupPolicyReplacementInput,
	backingServiceID string,
) error {
	if err := etcdstore.ValidateContext(ctx); err != nil {
		return err
	}
	if err := recordcodec.ValidateID(ids.KindEnvironment, input.EnvironmentID); err != nil {
		return err
	}
	if len(input.Sources) > MaximumBackupPolicySources {
		return errs.New(
			errs.KindValidationFailed,
			"backup policy may select at most 12 sources",
		)
	}
	if backingServiceID != "" && len(input.Sources) > 1 {
		return errs.New(errs.KindValidationFailed, "backing service backup policy may select only its instance")
	}
	configured := input.Frequency != "" || input.Keep != 0 || input.Encryption != "" ||
		input.ConnectorID != "" || len(input.Sources) != 0
	if input.Enabled || configured {
		if input.Frequency == "" || input.Keep <= 0 || input.Keep > MaximumBackupPolicyKeep ||
			(input.Encryption != "age" && input.Encryption != "none") ||
			input.Enabled && (len(input.Sources) == 0 || input.ConnectorID == "") {
			return errs.New(errs.KindValidationFailed, "configured backup policy is incomplete")
		}
		if err := ValidateFrequency(input.Frequency); err != nil {
			return err
		}
		if err := recordcodec.ValidateID(ids.KindConnector, input.ConnectorID); err != nil {
			return err
		}
	}
	seen := make(map[struct {
		kind     core.BackupSourceKind
		targetID string
	}]struct{}, len(input.Sources))
	for _, source := range input.Sources {
		switch {
		case backingServiceID == "" && source.Kind == core.BackupSourceInstance:
			return errs.New(errs.KindValidationFailed, "instance backup source requires a Backing Service policy")
		case backingServiceID != "" && source.Kind != core.BackupSourceInstance:
			return errs.New(errs.KindValidationFailed, "backing service backup policy may select only its instance")
		case backingServiceID != "" && source.TargetID != backingServiceID:
			return errs.New(errs.KindScopeUnauthorized, "instance backup source belongs to another Backing Service")
		}
		probe := BackupSourceRecord{
			ID:            ids.New(ids.KindBackupSource),
			EnvironmentID: input.EnvironmentID,
			Kind:          source.Kind,
			TargetID:      source.TargetID,
			CreatedAt:     time.Now().UTC(),
		}
		if err := ValidateBackupSourceRecord(probe); err != nil {
			return err
		}
		identity := struct {
			kind     core.BackupSourceKind
			targetID string
		}{kind: source.Kind, targetID: source.TargetID}
		if _, duplicate := seen[identity]; duplicate {
			return errs.New(errs.KindValidationFailed, "backup policy source identities must be unique")
		}
		seen[identity] = struct{}{}
		if source.Kind == core.BackupSourceConfig && input.Encryption != "age" {
			return errs.New(errs.KindValidationFailed, "config backup source requires age encryption")
		}
	}
	return nil
}
