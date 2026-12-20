package composehelper

import (
	"context"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingprovision"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func cleanupManagedProvisionNetworks(ctx context.Context, commands runner.Runner, spec managedPostgresDormantSpec,
	recovery backingprovision.ManagedPostgresRecovery, upper time.Time,
) error {
	targets := []struct {
		stage   backingprovision.ManagedPostgresStage
		network ensuredNetwork
	}{
		{backingprovision.ManagedUpstreamBridge, spec.upstream},
		{backingprovision.ManagedConsumerBridge, spec.consumer},
	}
	type retiredBridge struct {
		network      ensuredNetwork
		id           string
		lower, upper time.Time
	}
	bridges := make([]retiredBridge, 0, len(targets))
	for _, target := range targets {
		bridge := retiredBridge{network: target.network, lower: upper, upper: upper}
		allowed := false
		if receipt, exists := recovery.Boundary.Receipt(target.stage); exists {
			allowed = true
			bridge.id, bridge.lower = receipt.Observation.Object, receipt.Grant.AdmittedAt
			if receipt.Observation.ObservedAt.Before(bridge.upper) {
				bridge.upper = receipt.Observation.ObservedAt
			}
		} else if pending := recovery.Boundary.Pending; pending != nil && pending.Stage == target.stage {
			allowed, bridge.lower = true, pending.AdmittedAt
		}
		physical, err := inspectDormantManagedBridgeWithin(ctx, commands, bridge.network, bridge.lower, bridge.upper)
		if err != nil {
			return err
		}
		if physical == "" {
			if err := requireManagedProvisionBridgeAbsent(ctx, commands, bridge.id); err != nil {
				return err
			}
			continue
		}
		if !allowed || bridge.id != "" && bridge.id != physical {
			return invalidManagedPostgresProvisionCleanup()
		}
		bridge.id = physical
		bridges = append(bridges, bridge)
	}
	for _, bridge := range bridges {
		physical, err := inspectDormantManagedBridgeWithin(ctx, commands, bridge.network, bridge.lower, bridge.upper)
		if err != nil {
			return err
		}
		if physical == "" {
			if err := requireManagedProvisionBridgeAbsent(ctx, commands, bridge.id); err != nil {
				return err
			}
			continue
		}
		if physical != bridge.id {
			return invalidManagedPostgresProvisionCleanup()
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		result, removeErr := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable,
			Args: []string{"network", "rm", "--", bridge.id}})
		clear(result.Stdout)
		if err := requireManagedProvisionBridgeAbsent(ctx, commands, bridge.id); err != nil {
			return errs.WrapJoined(errs.KindStateConflict, err, removeErr)
		}
		if physical, err := inspectDormantManagedBridgeWithin(ctx, commands, bridge.network, bridge.lower, bridge.upper); err != nil ||
			physical != "" {
			return errs.WrapJoined(errs.KindStateConflict, invalidManagedPostgresProvisionCleanup(), err)
		}
	}
	return ctx.Err()
}

func requireManagedProvisionBridgeAbsent(ctx context.Context, commands runner.Runner, id string) error {
	if id == "" {
		return nil
	}
	result, err := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable,
		Args: []string{"network", "ls", "--no-trunc", "--quiet", "--filter", "id=" + id}})
	if err != nil {
		return err
	}
	defer clear(result.Stdout)
	if strings.TrimSpace(string(result.Stdout)) != "" {
		return invalidManagedPostgresProvisionCleanup()
	}
	return nil
}
