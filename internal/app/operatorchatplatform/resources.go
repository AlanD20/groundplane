package operatorchatplatform

import (
	"context"
	"errors"
	"fmt"

	"github.com/AlanD20/groundplane/internal/controller/handlers"
	"github.com/AlanD20/groundplane/internal/infra/controllerlocalstore"
	"github.com/AlanD20/groundplane/internal/infra/docker/operatorhostexec"
	"github.com/AlanD20/groundplane/internal/infra/operatorchatknowledge"
)

type Resources struct {
	history      *controllerlocalstore.Store
	hostCommands *operatorhostexec.Executor
}

func Open(
	ctx context.Context, dependencies Dependencies, remote RemoteCommands,
) (handlers.OperatorChatOptions, *operatorchatknowledge.Reference, *Resources, error) {
	if dependencies.Origin == "" {
		return handlers.OperatorChatOptions{}, nil, nil, nil
	}
	resources := &Resources{}
	history, err := controllerlocalstore.Open(ctx, "/var/lib/groundplane/controller/state.sqlite")
	if err != nil {
		return handlers.OperatorChatOptions{}, nil, nil, fmt.Errorf("open local history: %w", err)
	}
	resources.history = history
	resources.hostCommands, err = operatorhostexec.OpenLocal()
	if err != nil {
		return handlers.OperatorChatOptions{}, nil, nil, errors.Join(err, resources.Close())
	}
	dependencies.History = history
	dependencies.Commands = HostCommands(resources.hostCommands, remote)
	options, reference, err := New(dependencies)
	if err != nil {
		return handlers.OperatorChatOptions{}, nil, nil, errors.Join(err, resources.Close())
	}
	return options, reference, resources, nil
}

func (resources *Resources) Close() error {
	if resources == nil {
		return nil
	}
	return errors.Join(resources.hostCommands.Close(), resources.history.Close())
}
