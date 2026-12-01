package hostplatform

import (
	"context"

	"github.com/AlanD20/groundplane/internal/app/gitdeliveryplatform"
	"github.com/AlanD20/groundplane/internal/app/publicingressplatform"
	"github.com/AlanD20/groundplane/internal/app/remoteagentplatform"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	channeltransport "github.com/AlanD20/groundplane/internal/controller/agentchannel/transport"
	"github.com/AlanD20/groundplane/internal/controller/gitdelivery"
	"github.com/AlanD20/groundplane/internal/controller/operationretention"
	"github.com/AlanD20/groundplane/internal/controller/privateorigin"
	"github.com/AlanD20/groundplane/internal/controller/publicingress"
	"github.com/AlanD20/groundplane/internal/controller/publicingressoperator"
	"github.com/AlanD20/groundplane/internal/controller/releaseoperation"
	"github.com/AlanD20/groundplane/internal/controller/servicelifecycle"
	"github.com/AlanD20/groundplane/internal/controller/taskdependencies"
	"github.com/AlanD20/groundplane/internal/controller/workdispatch"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

type moveInputOwners struct {
	ingress *publicingress.Service
	edge    *publicingressoperator.Work
	origins *privateorigin.Work
	source  privateorigin.MoveSource
}

func (owners moveInputOwners) registrations(queue *workqueue.Repository, ledger *etcd.ReleaseLedger,
	cleanup *servicelifecycle.MoveCleanup,
) ([]workdispatch.InputRegistration, error) {
	if owners.source == nil {
		return nil, nil
	}
	inputs, err := releaseoperation.NewMoveInputs(
		queue,
		ledger,
		owners.ingress,
		owners.edge,
		owners.origins,
		owners.source,
		cleanup,
	)
	if err != nil {
		return nil, err
	}
	return inputs.Registrations(), nil
}

func DeploymentWork(
	git *gitdeliveryplatform.Runtime,
	ingress publicingressplatform.Controller,
	remote remoteagentplatform.ControllerServices,
	channel *channeltransport.Runtime,
	preparations []taskdependencies.Registration,
) ([]taskdependencies.Registration, WorkExtensions) {
	work := WorkExtensions{ControllerReady: git.GroupWriterReady(gitdelivery.GroupAuthorityCoverage{
		GitDelivery: true,
		Connection:  true,
		Runner:      true,
		Environment: true,
		NativeFetch: true,
		Tombstones:  true,
	})}
	if ingress.RemoteReady != nil {
		gitReady := work.ControllerReady
		work.ControllerReady = func(ctx context.Context, identity workexecution.Identity) error {
			if err := gitReady(ctx, identity); err != nil {
				return err
			}
			return ingress.RemoteReady(ctx, identity)
		}
	}
	if remote.Origins != nil && ingress.MoveSource != nil {
		work.moveInputs = moveInputOwners{ingress: ingress.MoveIngress, edge: ingress.Work,
			origins: remote.Origins, source: ingress.MoveSource}
	}
	if ingress.GitRefreshInput != nil {
		work.gitFinish = git.PrepareGitRefreshFinish
		work.gitRestore = ingress.GitRestoreStart
		work.Inputs = append(work.Inputs, workdispatch.InputRegistration{
			Action: workexecution.ActionDeploy, Operation: workexecution.PublicIngress, Owner: ingress.GitRefreshInput,
		})
	}
	if owner := git.RepositoryBuild; owner != nil {
		const operation = workexecution.RepositoryBuild
		preparations = append(preparations, owner.Accepted())
		work.Admission = append(work.Admission, workdispatch.Registration{
			Operation: operation, Executor: workexecution.Controller, Owner: owner,
		})
		work.Controller = append(
			work.Controller,
			workdispatch.ControllerRegistration{Operation: operation, Owner: owner},
		)
		work.Retry = append(work.Retry, workdispatch.RetryRegistration{Operation: operation, Owner: owner})
		work.Completion = append(work.Completion, workdispatch.CompletionRegistration{
			Action: workexecution.ActionBuild, Operation: operation, Owner: owner,
		})
		work.Retention = append(work.Retention, operationretention.WorkRegistration{Operation: operation, Owner: owner})
	}
	if owner := git.RunnerMigrationWork; owner != nil {
		operation := workexecution.RunnerScopedMigration
		preparations = append(preparations, owner.AcceptedPreparation())
		work.Admission = append(
			work.Admission,
			workdispatch.Registration{
				Operation: operation,
				Executor:  workexecution.Controller,
				Owner:     owner,
			},
		)
		work.Controller = append(
			work.Controller,
			workdispatch.ControllerRegistration{Operation: operation, Owner: owner},
		)
		work.Retry = append(
			work.Retry,
			workdispatch.RetryRegistration{Operation: operation, Owner: owner},
		)
		work.Completion = append(
			work.Completion,
			workdispatch.CompletionRegistration{
				Action:    workexecution.ActionUpdate,
				Operation: operation,
				Owner:     owner,
			},
		)
		work.Retention = append(
			work.Retention,
			operationretention.WorkRegistration{Operation: operation, Owner: owner},
		)
	}
	if ingress.Work != nil {
		owner, operation := ingress.Work, workexecution.PublicIngress
		preparations = append(preparations, owner.AcceptedPreparation())
		work.Admission = append(
			work.Admission,
			workdispatch.Registration{
				Operation: operation,
				Executor:  workexecution.Agent,
				Owner:     owner,
			},
		)
		work.AgentStart = append(
			work.AgentStart,
			workdispatch.AgentStartRegistration{Operation: operation, Owner: owner},
		)
		work.Retry = append(
			work.Retry,
			workdispatch.RetryRegistration{Operation: operation, Owner: owner},
		)
		work.Completion = append(
			work.Completion,
			workdispatch.CompletionRegistration{
				Action:    publicingressoperator.TaskAction,
				Operation: operation,
				Owner:     owner,
			},
		)
		work.Retention = append(
			work.Retention,
			operationretention.WorkRegistration{Operation: operation, Owner: owner},
		)
		work.AgentDelivery = func(deliveries *workdispatch.AgentDeliveries) error {
			channel.ConfigurePublicIngress(owner)
			return deliveries.ConfigurePublicIngress(owner)
		}
	}
	if images := remote.Images; images != nil {
		operation := workexecution.RemoteImage
		preparations = append(preparations, images.AcceptedPreparation())
		work.Admission = append(
			work.Admission,
			workdispatch.Registration{
				Operation: operation,
				Executor:  workexecution.Agent,
				Owner:     images,
			},
		)
		work.AgentStart = append(
			work.AgentStart,
			workdispatch.AgentStartRegistration{Operation: operation, Owner: images},
		)
		work.Retry = append(
			work.Retry,
			workdispatch.RetryRegistration{Operation: operation, Owner: images},
		)
		work.Completion = append(
			work.Completion,
			workdispatch.CompletionRegistration{
				Action:    workexecution.ActionFetch,
				Operation: operation,
				Owner:     images,
			},
		)
		work.Retention = append(
			work.Retention,
			operationretention.WorkRegistration{Operation: operation, Owner: images},
		)
		prior := work.AgentDelivery
		work.AgentDelivery = func(deliveries *workdispatch.AgentDeliveries) error {
			if prior != nil {
				if err := prior(deliveries); err != nil {
					return err
				}
			}
			channel.ConfigureRemoteImage(images)
			return deliveries.ConfigureRemoteImage(images)
		}
	}
	if origins := remote.Origins; origins != nil {
		operation := workexecution.PrivateOrigin
		if remote.OriginInputs != nil {
			work.Inputs = append(work.Inputs, workdispatch.InputRegistration{
				Action: workexecution.ActionDeploy, Operation: operation, Owner: remote.OriginInputs,
			})
		}
		work.Admission = append(
			work.Admission,
			workdispatch.Registration{
				Operation: operation,
				Executor:  workexecution.Agent,
				Owner:     origins,
			},
		)
		work.AgentStart = append(
			work.AgentStart,
			workdispatch.AgentStartRegistration{Operation: operation, Owner: origins},
		)
		work.Retry = append(
			work.Retry,
			workdispatch.RetryRegistration{Operation: operation, Owner: origins},
		)
		work.Completion = append(
			work.Completion,
			workdispatch.CompletionRegistration{
				Action:    workexecution.ActionApply,
				Operation: operation,
				Owner:     origins,
			},
		)
		work.Retention = append(
			work.Retention,
			operationretention.WorkRegistration{Operation: operation, Owner: origins},
		)
		prior := work.AgentDelivery
		work.AgentDelivery = func(deliveries *workdispatch.AgentDeliveries) error {
			if prior != nil {
				if err := prior(deliveries); err != nil {
					return err
				}
			}
			channel.ConfigurePrivateOrigin(origins)
			return deliveries.ConfigurePrivateOrigin(origins)
		}
	}
	return preparations, work
}
