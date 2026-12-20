package composehelper

import (
	"context"
	"errors"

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
