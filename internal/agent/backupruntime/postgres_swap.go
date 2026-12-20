package backupruntime

import (
	"context"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/infra/docker/postgres16execution"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// Each helper invocation gets a fresh execution nonce. The original, durably
// acknowledged import identifies the database pair across Agent restarts.
type postgresSwap struct {
	executor  *postgres16execution.Executor
	container postgres16execution.Container
	apply     postgres16protocol.Request
	deadline  uint64
}

func (swap postgresSwap) run(ctx context.Context, op postgres16protocol.Operation) (string, error) {
	nonce, err := newPostgresNonce()
	if err != nil {
		return "", err
	}
	request := postgres16protocol.Request{
		Operation: op, Nonce: nonce, RestoreNonce: swap.apply.Nonce,
		DeadlineUnixNano: swap.deadline, Database: swap.apply.Database, Role: swap.apply.Role,
	}
	result, err := swap.executor.Execute(ctx, swap.container, request, nil, nil)
	if err != nil {
		return "", err
	}
	return string(result.Proof), nil
}

func (swap postgresSwap) expect(ctx context.Context, op postgres16protocol.Operation, proof string) error {
	output, err := swap.run(ctx, op)
	if err != nil {
		return err
	}
	if output != proof+"\n" {
		return errs.New(errs.KindStateConflict, "PostgreSQL replacement database state could not be verified")
	}
	return nil
}

// Call only after a successful import with exact stream and execution proof.
// A lost promotion response must never exchange the two databases again.
func (swap postgresSwap) finish(ctx context.Context, stop func() error) error {
	state, err := swap.run(ctx, postgres16protocol.OperationRestoreStatus)
	if err != nil {
		return err
	}
	switch state {
	case "prepared\n":
		if err := swap.expect(ctx, postgres16protocol.OperationRestoreGrants, "ok"); err != nil {
			return err
		}
		if err := stop(); err != nil {
			return err
		}
		for _, op := range []postgres16protocol.Operation{
			postgres16protocol.OperationTerminateDBConnections, postgres16protocol.OperationAssertZeroDBConnections,
		} {
			nonce, err := newPostgresNonce()
			if err != nil {
				return err
			}
			request := postgres16protocol.Request{
				Operation:        op,
				Nonce:            nonce,
				Database:         swap.apply.Database,
				DeadlineUnixNano: swap.deadline,
			}
			if _, err := swap.executor.Execute(ctx, swap.container, request, nil, nil); err != nil {
				return err
			}
		}
		if err := swap.expect(ctx, postgres16protocol.OperationRestorePromote, "ok"); err != nil {
			return err
		}
		if err := swap.expect(ctx, postgres16protocol.OperationRestoreStatus, "promoted"); err != nil {
			return err
		}
	case "promoted\n", "clean\n":
		// Recheck the acknowledged stop cursor and the observed service state.
		if err := stop(); err != nil {
			return err
		}
	default:
		return errs.New(errs.KindStateConflict, "PostgreSQL replacement database is missing after import")
	}
	return nil
}

// The serving database must pass the normal connection proof before retiring
// the disabled predecessor. Cleanup checks the original OID and swap marker.
func (swap postgresSwap) retire(ctx context.Context) error {
	state, err := swap.run(ctx, postgres16protocol.OperationRestoreStatus)
	if err != nil {
		return err
	}
	if state == "clean\n" {
		return nil
	}
	if state != "promoted\n" {
		return errs.New(errs.KindStateConflict, "PostgreSQL promotion is unproven")
	}
	if err := swap.expect(ctx, postgres16protocol.OperationRestoreCleanup, "ok"); err != nil {
		return err
	}
	return swap.expect(ctx, postgres16protocol.OperationRestoreStatus, "clean")
}
