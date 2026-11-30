package publicingress

import (
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
)

func TestActivationCheckKeepsExactCandidateFailureAcrossPredecessorObservation(t *testing.T) {
	candidate := Receipt{Revision: 3, Digest: "candidate"}
	check := activationCheck{revision: candidate.Revision, digest: candidate.Digest}
	check.record(Receipt{Revision: 2, Digest: "prior"}, ingressexecution.FailureOrigin)
	check.record(Receipt{Revision: 3, Digest: "another candidate"}, ingressexecution.FailureTLS)
	if check.failure != "" {
		t.Fatal("a noncandidate receipt supplied diagnostic evidence")
	}
	check.record(candidate, ingressexecution.FailureTLS)
	check.record(candidate, ingressexecution.FailureOrigin)
	check.record(Receipt{Revision: 2, Digest: "prior"}, ingressexecution.FailureListener)
	if check.failure != ingressexecution.FailureTLS {
		t.Fatal("the original candidate failure was displaced")
	}
}
