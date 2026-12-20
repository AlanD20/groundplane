package backuppolicy

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func TestReplacementInputProtectsConfigEncryptionAndSourceIdentity(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 8, 23, 16, 0, 0, 0, time.UTC)
	environmentID := ids.NewAt(ids.KindEnvironment, now, 1)
	connectorID := ids.NewAt(ids.KindConnector, now, 2)
	config := BackupPolicySourceSelection{Kind: core.BackupSourceConfig, TargetID: environmentID}
	valid := BackupPolicyReplacementInput{
		EnvironmentID: environmentID,
		Frequency:     "0 3 * * *",
		Keep:          7,
		Encryption:    "age",
		ConnectorID:   connectorID,
		Sources:       []BackupPolicySourceSelection{config},
	}
	if err := ValidateReplacementInput(context.Background(), valid); err != nil {
		t.Fatalf("ValidateReplacementInput(disabled age config) error = %v", err)
	}
	for _, test := range []struct {
		name  string
		input BackupPolicyReplacementInput
	}{
		{name: "config with none", input: func() BackupPolicyReplacementInput {
			input := valid
			input.Encryption = "none"
			return input
		}()},
		{name: "duplicate source identity", input: func() BackupPolicyReplacementInput {
			input := valid
			input.Sources = []BackupPolicySourceSelection{config, config}
			return input
		}()},
	} {
		t.Run(test.name, func(t *testing.T) {
			if err := ValidateReplacementInput(context.Background(), test.input); !errors.Is(
				err, errs.New(errs.KindValidationFailed, ""),
			) {
				t.Fatalf("ValidateReplacementInput() error = %v", err)
			}
		})
	}
}

// BAK-01, BAK-02: an instance selection has one resolved Backing Service
// owner and must never be accepted by the consumer Environment policy path.
func TestInstanceBackupPolicyIsConfinedToTheBackingService(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	now := time.Date(2026, 8, 23, 16, 0, 0, 0, time.UTC)
	serviceID := ids.NewAt(ids.KindService, now, 1)
	environmentID := ids.NewAt(ids.KindEnvironment, now, 1)
	instance := BackupPolicySourceSelection{Kind: core.BackupSourceInstance, TargetID: serviceID}
	input := BackupPolicyReplacementInput{
		EnvironmentID: environmentID,
		Enabled:       true,
		Frequency:     "0 3 * * *",
		Keep:          7,
		Encryption:    "age",
		ConnectorID:   ids.NewAt(ids.KindConnector, now, 1),
		Sources:       []BackupPolicySourceSelection{instance},
	}
	if err := ValidateBackingReplacementInput(ctx, input, serviceID); err != nil {
		t.Fatalf("validate backing policy: %v", err)
	}
	if err := ValidateReplacementInput(ctx, input); !errors.Is(err, errs.New(errs.KindValidationFailed, "")) {
		t.Fatalf("validate consumer policy with instance source: %v", err)
	}
	if err := ValidateBackingReplacementInput(ctx, input, ids.NewAt(ids.KindService, now, 2)); !errors.Is(
		err, errs.New(errs.KindScopeUnauthorized, ""),
	) {
		t.Fatalf("validate backing policy with foreign instance: %v", err)
	}
	input.Sources = []BackupPolicySourceSelection{{Kind: core.BackupSourceConfig, TargetID: environmentID}}
	if err := ValidateBackingReplacementInput(ctx, input, serviceID); !errors.Is(
		err, errs.New(errs.KindValidationFailed, ""),
	) {
		t.Fatalf("validate backing policy with consumer Config source: %v", err)
	}
	input.Sources = []BackupPolicySourceSelection{instance, instance}
	if err := ValidateBackingReplacementInput(ctx, input, serviceID); !errors.Is(
		err, errs.New(errs.KindValidationFailed, ""),
	) {
		t.Fatalf("validate backing policy with multiple sources: %v", err)
	}
}
