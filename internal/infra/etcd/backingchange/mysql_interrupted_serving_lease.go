package backingchange

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const (
	mysqlServingReadbackLeaseKind = "mysql-interrupted-serving-readback"
	mysqlServingReadbackLeaseTTL  = executionplan.MySQLReplacementReadbackTTL
)

type mysqlReadbackBasis struct {
	Forward        AttemptRef             `json:"forward"`
	Replacement    workexecution.Identity `json:"replacement"`
	AnchorRevision int64                  `json:"anchor_revision"`
	Proof          workexecution.Input    `json:"proof"`
}

type mysqlReadbackLease struct {
	Basis      mysqlReadbackBasis `json:"basis"`
	AdmittedAt time.Time          `json:"admitted_at"`
	ExpiresAt  time.Time          `json:"expires_at"`
}

type PreparedInterruptedMySQLServing struct {
	Inspection     InterruptedMySQLServingInspection
	Change         workqueue.Change
	AdmittedAt     time.Time
	ExpiresAt      time.Time
	ReplayRevision int64
}

// PrepareInterruptedMySQLServing admits only a readback. The Controller must
// commit Change with the authenticated session guards before delivery.
func (repository *Repository) PrepareInterruptedMySQLServing(ctx context.Context, ref AttemptRef, revision int64,
	replacement workexecution.Identity, at time.Time,
) (PreparedInterruptedMySQLServing, error) {
	inspection, err := repository.readInterruptedMySQLServingInspection(ctx, ref, revision, replacement, at)
	if err != nil {
		return PreparedInterruptedMySQLServing{}, err
	}
	prepared, err := repository.prepareMySQLServingReadbackLease(ctx, ref, revision, replacement, at.UTC(), inspection)
	if err != nil {
		inspection.Clear()
	}
	return prepared, err
}

// ReadInterruptedMySQLServing reopens a committed readback lease to check a
// replacement report. It cannot admit or extend the lease.
func (repository *Repository) ReadInterruptedMySQLServing(ctx context.Context, ref AttemptRef, revision int64,
	replacement workexecution.Identity, leaseRevision int64, at time.Time,
) (PreparedInterruptedMySQLServing, error) {
	inspection, err := repository.readInterruptedMySQLServingInspection(ctx, ref, revision, replacement, at)
	if err != nil {
		return PreparedInterruptedMySQLServing{}, err
	}
	prepared, err := repository.prepareMySQLServingReadbackLease(ctx, ref, revision, replacement, at.UTC(), inspection)
	if err != nil {
		inspection.Clear()
		return PreparedInterruptedMySQLServing{}, err
	}
	if leaseRevision <= inspection.ServingRevision || prepared.ReplayRevision != leaseRevision {
		inspection.Clear()
		keyvalue.ClearMutationValues(prepared.Change.Mutations)
		return PreparedInterruptedMySQLServing{}, invalidInterruptedMySQLServing()
	}
	return prepared, nil
}

// Clear drops the copied runtime and artifact bytes after delivery or rejection.
func (inspection *InterruptedMySQLServingInspection) Clear() {
	if assignment := inspection.Assignment; assignment != nil {
		clear(assignment.GetRestoreArtifact())
		clear(assignment.GetRuntimeInput())
		clear(assignment.GetPriorRuntimeInput())
		clear(assignment.GetPriorAbsenceInput())
		inspection.Assignment = nil
	}
}

func (repository *Repository) prepareMySQLServingReadbackLease(ctx context.Context, ref AttemptRef, revision int64,
	replacement workexecution.Identity, at time.Time, inspection InterruptedMySQLServingInspection,
) (PreparedInterruptedMySQLServing, error) {
	var zero PreparedInterruptedMySQLServing
	retained := inspection.Assignment.GetVerifiedMysqlServing()
	receipt, err := executionplan.DecodeMySQLServingAck(retained.GetAck(), retained.GetReport())
	if err != nil {
		return zero, err
	}
	key := StateKey(ref.WorkID) + "/mysql-serving-readback"
	basis := mysqlReadbackBasis{
		Forward:        ref,
		Replacement:    replacement,
		AnchorRevision: inspection.ServingRevision,
		Proof:          receipt.Proof,
	}
	lease, replay, change, err := repository.prepareMySQLReadbackLease(ctx, revision, inspection.Conditions, basis,
		mysqlServingReadbackLeaseKind, key, at)
	if err != nil {
		return zero, err
	}
	return PreparedInterruptedMySQLServing{
		Inspection:     inspection,
		AdmittedAt:     lease.AdmittedAt,
		ExpiresAt:      lease.ExpiresAt,
		ReplayRevision: replay,
		Change:         change,
	}, nil
}

func (repository *Repository) prepareMySQLReadbackLease(
	ctx context.Context,
	revision int64,
	conditions []keyvalue.Condition,
	basis mysqlReadbackBasis,
	kind, key string,
	at time.Time,
) (mysqlReadbackLease, int64, workqueue.Change, error) {
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return mysqlReadbackLease{}, 0, workqueue.Change{}, err
	}
	defer keyvalue.ClearValues(rows)
	lease, replay, guard, err := prepareMySQLReadbackBasis(basis, rows[0], kind, key, revision, at)
	if err != nil {
		return mysqlReadbackLease{}, 0, workqueue.Change{}, err
	}
	conditions, err = keyvalue.MergeExactGuards(conditions, []keyvalue.Condition{guard})
	if err != nil {
		return mysqlReadbackLease{}, 0, workqueue.Change{}, err
	}
	change := workqueue.Change{Conditions: conditions}
	if replay == 0 {
		raw, err := encode(kind, lease)
		if err != nil {
			return mysqlReadbackLease{}, 0, workqueue.Change{}, err
		}
		change.Mutations = []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}}
	}
	return lease, replay, change, nil
}

func prepareMySQLReadbackBasis(basis mysqlReadbackBasis, row *keyvalue.KeyValue, kind, key string, revision int64,
	at time.Time,
) (mysqlReadbackLease, int64, keyvalue.Condition, error) {
	guard := keyvalue.Condition{Key: key}
	if !recordcodec.IsCanonicalUTC(at) || basis.Forward.validate() != nil ||
		basis.Replacement.Validate() != nil || basis.Replacement.Executor != workexecution.Agent ||
		basis.Replacement.HostID != basis.Forward.Executor.HostID ||
		basis.Replacement.Generation <= basis.Forward.Executor.Generation || basis.Proof.Validate() != nil ||
		basis.AnchorRevision <= 0 || basis.AnchorRevision > revision {
		return mysqlReadbackLease{}, 0, guard, invalidMySQLReadbackLease()
	}
	if row != nil {
		saved, err := decode[mysqlReadbackLease](kind, row, key, revision)
		if err != nil || row.ModRevision <= basis.AnchorRevision || saved.Basis.Forward != basis.Forward ||
			saved.Basis.AnchorRevision != basis.AnchorRevision || saved.Basis.Proof != basis.Proof ||
			saved.Basis.Replacement.Validate() != nil || saved.Basis.Replacement.Executor != workexecution.Agent ||
			saved.Basis.Replacement.HostID != basis.Replacement.HostID ||
			saved.Basis.Replacement.Generation <= basis.Forward.Executor.Generation ||
			saved.Basis.Replacement.Generation > basis.Replacement.Generation ||
			(saved.Basis.Replacement.Generation == basis.Replacement.Generation && saved.Basis.Replacement != basis.Replacement) ||
			!recordcodec.IsCanonicalUTC(saved.AdmittedAt) || !recordcodec.IsCanonicalUTC(saved.ExpiresAt) ||
			!saved.ExpiresAt.Equal(saved.AdmittedAt.Add(mysqlServingReadbackLeaseTTL)) || at.Before(saved.AdmittedAt) {
			return mysqlReadbackLease{}, 0, guard, invalidMySQLReadbackLease()
		}
		guard.ModRevision = row.ModRevision
		if saved.Basis == basis && at.Before(saved.ExpiresAt) {
			return saved, row.ModRevision, guard, nil
		}
	}
	return mysqlReadbackLease{
		Basis:      basis,
		AdmittedAt: at,
		ExpiresAt:  at.Add(mysqlServingReadbackLeaseTTL),
	}, 0, guard, nil
}

func invalidMySQLReadbackLease() error {
	return conflict("MySQL readback lease differs from its original evidence or authenticated replacement")
}
