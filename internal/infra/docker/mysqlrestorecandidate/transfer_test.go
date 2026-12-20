package mysqlrestorecandidate

import (
	"context"

	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/client"
)

func (engine *fakeDocker) ContainerList(
	context.Context,
	client.ContainerListOptions,
) (client.ContainerListResult, error) {
	return client.ContainerListResult{Items: []container.Summary{{ID: engine.containerID}}}, nil
}
