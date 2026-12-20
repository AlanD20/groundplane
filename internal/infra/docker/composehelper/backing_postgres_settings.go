package composehelper

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/pgtuning"
	"github.com/AlanD20/groundplane/internal/infra/docker/postgresruntime"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"github.com/moby/moby/client"
)

// Protected replication rewrites the selected cluster's HBA and auto-conf.
// The fixed overlay preserves those files and includes the original config.
const postgresReplicationSourceConfigMatchesSQL = `(
	pg_catalog.current_setting('config_file') = pg_catalog.current_setting('data_directory') || '/postgresql.conf'
	OR (pg_catalog.current_setting('config_file') = '` + pgtuning.ConfigPath + `'
	AND (pg_catalog.split_part(
		pg_catalog.pg_read_file('` + pgtuning.ConfigPath + `', 0, 128, true), pg_catalog.chr(10), 1) =
		'include ''` + postgresReplicationSourcePGData + `/postgresql.conf''') IS TRUE))`

func verifyPostgresRuntimeSettings(ctx context.Context, artifact *agentpb.ComposeArtifact,
	service *agentpb.ComposeService, id string,
) (resultErr error) {
	expected, err := executionplan.OpenBackingPostgresTuning(artifact, service)
	if err != nil {
		return err
	}
	if !postgresruntime.RequiresInspection(expected) {
		return nil
	}
	docker, err := client.New(client.WithHost("unix:///var/run/docker.sock"))
	if err != nil {
		return errs.Wrap(errs.KindInternal, err)
	}
	defer func() { resultErr = errors.Join(resultErr, docker.Close()) }()
	actual, err := docker.ContainerInspect(ctx, id, client.ContainerInspectOptions{})
	if err != nil {
		return errs.Wrap(errs.KindRequestFailed, err)
	}
	return postgresruntime.Confirm(ctx, id, actual.Container, expected)
}

func installNewDormantPostgresConfig(ctx context.Context, spec dormantPostgresSpec, id string,
	hash [sha256.Size]byte, dispatchedAt time.Time,
) (resultErr error) {
	expected, err := executionplan.OpenBackingPostgresTuning(spec.artifact, spec.service)
	if err != nil || expected.ConfigContent == "" {
		return err
	}
	docker, err := client.New(client.WithHost("unix:///var/run/docker.sock"))
	if err != nil {
		return errs.Wrap(errs.KindInternal, err)
	}
	defer func() { resultErr = errors.Join(resultErr, docker.Close()) }()
	inspection, err := docker.ContainerInspect(ctx, id, client.ContainerInspectOptions{})
	if err != nil {
		return errs.Wrap(errs.KindRequestFailed, err)
	}
	actual := inspection.Container
	created, err := time.Parse(time.RFC3339Nano, actual.Created)
	if err != nil || created.Before(dispatchedAt) || created.After(time.Now()) || actual.ID != id ||
		actual.Image != spec.image || actual.Config == nil || actual.Config.Image != spec.service.GetImageReference() {
		return foreignDormantPostgresRestore()
	}
	labels := actual.Config.Labels
	if labels["com.docker.compose.config-hash"] != hex.EncodeToString(hash[:]) ||
		labels["com.docker.compose.project"] != spec.artifact.GetProjectName() ||
		labels["com.docker.compose.service"] != spec.service.GetComposeName() ||
		!hasAllExpectedLabels(labels, spec.service.GetExpectedLabels()) {
		return foreignDormantPostgresRestore()
	}
	return postgresruntime.InstallDormantConfig(ctx, docker, id, actual, expected)
}
