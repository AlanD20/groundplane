package backingfence

import (
	"strings"
	"testing"
	"time"
)

func TestMySQLInterruptedStartReopensOnlyItsOriginalAdmission(t *testing.T) {
	input, verifiedAt := mySQLCandidateStartFixture(t)
	dispatchAt := verifiedAt.Add(time.Second)
	scope, err := openMySQLCandidateStart(input, dispatchAt)
	if err != nil {
		t.Fatal(err)
	}
	old := scope.intent.Attempt
	dispatch := MySQLCandidateStartAdmission{
		Intent:     scope.intent,
		Revision:   scope.intent.GrantRevision + 1,
		AdmittedAt: dispatchAt,
	}
	leaseAt := old.Deadline.Add(time.Second)
	recovery := MySQLInterruptedStartRecovery{Replacement: old.Executor, Revision: dispatch.Revision + 1,
		AdmittedAt: leaseAt, ExpiresAt: leaseAt.Add(time.Minute)}
	recovery.Replacement.Generation++
	now := leaseAt.Add(time.Second)
	if reopened, err := openInterruptedMySQLStart(input, dispatch, recovery, now); err != nil ||
		reopened.intent != scope.intent {
		t.Fatalf("readback rejected an exact dispatch after the original deadline: %v", err)
	}
	for _, trial := range []struct {
		name   string
		change func(*MySQLCandidateStartAdmission, *MySQLInterruptedStartRecovery)
	}{
		{name: "changed final data", change: func(admission *MySQLCandidateStartAdmission, _ *MySQLInterruptedStartRecovery) {
			admission.Intent.Candidate.Storage.Inode++
		}},
		{name: "changed grant", change: func(admission *MySQLCandidateStartAdmission, _ *MySQLInterruptedStartRecovery) {
			admission.Intent.Grant.After.SHA256 = strings.Repeat("a", 64)
		}},
		{name: "no dispatch", change: func(admission *MySQLCandidateStartAdmission, _ *MySQLInterruptedStartRecovery) {
			admission.Revision = scope.intent.GrantRevision
		}},
		{name: "dispatch outside original authority", change: func(admission *MySQLCandidateStartAdmission, _ *MySQLInterruptedStartRecovery) {
			admission.AdmittedAt = old.Deadline
		}},
		{name: "old process", change: func(_ *MySQLCandidateStartAdmission, lease *MySQLInterruptedStartRecovery) {
			lease.Replacement = old.Executor
		}},
		{name: "lease does not follow dispatch", change: func(_ *MySQLCandidateStartAdmission, lease *MySQLInterruptedStartRecovery) {
			lease.Revision = dispatch.Revision
		}},
		{name: "expired readback", change: func(_ *MySQLCandidateStartAdmission, lease *MySQLInterruptedStartRecovery) {
			lease.ExpiresAt = now
		}},
		{name: "unreviewed certificate", change: func(_ *MySQLCandidateStartAdmission, lease *MySQLInterruptedStartRecovery) {
			lease.CertificateSHA256[0] = 1
		}},
	} {
		t.Run(trial.name, func(t *testing.T) {
			admission, lease := dispatch, recovery
			trial.change(&admission, &lease)
			if _, err := openInterruptedMySQLStart(input, admission, lease, now); err == nil {
				t.Fatal("foreign Start or lease became valid readback authority")
			}
		})
	}
}
