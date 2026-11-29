package publicingress

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"

	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/jcs"
	"github.com/AlanD20/groundplane/pkg/errs"
	"golang.org/x/sys/unix"
)

func (local *Local) verifiedReport(
	ctx context.Context,
	store *Store,
	plan ingressexecution.Plan,
	receipt Receipt,
) (ingressexecution.Report, error) {
	if plan.PrivateEdge == nil {
		return localReport(plan, receipt)
	}
	// The successful effect released the lock. Reacquire it to pair the
	// settled live Caddy receipt with a durable manifest observation.
	return local.observeReport(ctx, store, plan, receipt)
}

func (local *Local) observeReport(ctx context.Context, store *Store, plan ingressexecution.Plan,
	expected Receipt, alternatives ...Receipt,
) (ingressexecution.Report, error) {
	var observed *ingressexecution.PrivateEdgeObservation
	var witness func(context.Context) error
	if plan.PrivateEdge != nil {
		witness = func(ctx context.Context) error {
			observation, err := local.observeEdgeJournal(ctx)
			observed = &observation
			return err
		}
	}
	receipt, err := store.observe(ctx, witness, expected, alternatives...)
	if err != nil {
		return ingressexecution.Report{}, err
	}
	report, err := localReport(plan, receipt)
	if err != nil {
		return ingressexecution.Report{}, err
	}
	report.PrivateEdge = observed
	if err := report.ValidateFor(plan); err != nil {
		return ingressexecution.Report{}, err
	}
	return report, nil
}

func (local *Local) observeEdgeJournal(
	ctx context.Context,
) (ingressexecution.PrivateEdgeObservation, error) {
	var empty ingressexecution.PrivateEdgeObservation
	policy, err := local.privateEdgePolicy()
	if err != nil {
		return empty, err
	}
	if _, err := privateEdgeStateStat(privateEdgeHostRoot); err != nil {
		return empty, err
	}
	path, err := PrivateEdgeHostStateRoot(policy.HostID)
	if err != nil {
		return empty, err
	}
	directory, err := (&Store{stateRoot: path}).open(ctx)
	if err != nil {
		return empty, err
	}
	defer directory.close()
	var stat unix.Stat_t
	if err := unix.Fstat(int(directory.file.Fd()), &stat); err != nil || stat.Uid != 0 {
		return empty, conflict("private edge activation directory is not owned by root")
	}
	return observePrivateEdgeManifest(directory)
}

func observePrivateEdgeManifest(
	directory *stateDirectory,
) (ingressexecution.PrivateEdgeObservation, error) {
	var empty ingressexecution.PrivateEdgeObservation
	raw, found, err := directory.read(
		privateEdgeManifestFile,
		ingressexecution.MaximumPrivateEdgeBytes,
	)
	if err != nil {
		return empty, err
	}
	// A previous interrupted publication may have renamed the file but failed
	// the final directory sync. Acknowledgement requires durability now.
	if err := directory.file.Sync(); err != nil {
		clear(raw)
		return empty, errs.Wrap(errs.KindInternal, err)
	}
	if !found {
		return empty, nil
	}
	defer clear(raw)
	if isNeutralPrivateEdgeManifest(raw) {
		return empty, nil
	}
	manifest, err := jcs.Decode[PrivateEdgeManifest](raw)
	if err != nil {
		return empty, conflict("private edge staging evidence is invalid")
	}
	canonical, err := encodePrivateEdgeManifest(manifest)
	defer clear(canonical)
	if err != nil || !bytes.Equal(raw, canonical) {
		return empty, conflict("private edge staging evidence is invalid")
	}
	return privateEdgeJournalIdentity(manifest.Generation, raw), nil
}

func privateEdgeJournalIdentity(generation uint64, raw []byte) ingressexecution.PrivateEdgeObservation {
	digest := sha256.Sum256(raw)
	return ingressexecution.PrivateEdgeObservation{
		Generation: generation,
		Digest:     "sha256:" + hex.EncodeToString(digest[:]),
	}
}
