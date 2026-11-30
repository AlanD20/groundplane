package publicingress

import (
	"context"
	"slices"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const (
	remoteApprovalsKey  = "/v1/public-ingress/remote-approvals"
	remoteApprovalsKind = "public-ingress-remote-approvals"
)

type RemoteHostApproval struct {
	HostID       string `json:"host_id"`
	PolicyDigest string `json:"policy_digest"`
}

type remoteApprovals struct {
	Writer workexecution.Identity `json:"writer"`
	Hosts  []RemoteHostApproval   `json:"hosts"`
}

// PublishRemoteApprovals installs one Controller startup's exact approved
// policy digests. A replaced Controller cannot publish or reuse this record.
func (repository *Repository) PublishRemoteApprovals(
	ctx context.Context, writer workexecution.Identity, hosts []RemoteHostApproval,
) error {
	hosts = slices.Clone(hosts)
	slices.SortFunc(hosts, compareRemoteHostApproval)
	next := remoteApprovals{Writer: writer, Hosts: hosts}
	if !next.valid() {
		return errs.New(errs.KindValidationFailed, "remote ingress startup approvals are invalid")
	}
	current, writerGuard, err := repository.readRemoteApprovals(ctx, writer, 0)
	if err != nil {
		return err
	}
	approvalGuard := keyvalue.Condition{Key: remoteApprovalsKey}
	if current != nil {
		defer clear(current.Value)
		previous, err := recordcodec.Decode[remoteApprovals](current.Value, remoteApprovalsKind)
		if err != nil || !previous.valid() {
			return recordcodec.CorruptRecord()
		}
		if previous.Writer == writer && slices.Equal(previous.Hosts, next.Hosts) {
			return nil
		}
		if previous.Writer.Generation >= writer.Generation {
			return remoteApprovalChanged()
		}
		approvalGuard.ModRevision = current.ModRevision
	}
	body, err := recordcodec.Encode(remoteApprovalsKind, next)
	if err != nil {
		return err
	}
	defer clear(body)
	result, err := repository.store.Transact(ctx, []keyvalue.Condition{writerGuard, approvalGuard},
		[]keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: remoteApprovalsKey, Value: body}})
	defer keyvalue.ClearValues(result.FailureReads)
	if err != nil {
		return err
	}
	if !result.Succeeded {
		return remoteApprovalChanged()
	}
	return nil
}

// RemoteApprovalConditions returns comparisons for the enclosing native
// acceptance or Start transaction. It always requires exact startup identity.
func (repository *Repository) RemoteApprovalConditions(
	ctx context.Context, writer workexecution.Identity, hostID, digest string, revision int64,
) ([]keyvalue.Condition, error) {
	if revision <= 0 || ids.Validate(ids.KindHost, hostID) != nil || !validHex(digest) {
		return nil, errs.New(errs.KindValidationFailed, "remote ingress approval lookup identity is invalid")
	}
	value, writerGuard, err := repository.readRemoteApprovals(ctx, writer, revision)
	if err != nil {
		return nil, err
	}
	if value == nil {
		return nil, remoteApprovalChanged()
	}
	defer clear(value.Value)
	record, err := recordcodec.Decode[remoteApprovals](value.Value, remoteApprovalsKind)
	if err != nil || !record.valid() {
		return nil, recordcodec.CorruptRecord()
	}
	if record.Writer != writer {
		return nil, remoteApprovalChanged()
	}
	index, found := slices.BinarySearchFunc(record.Hosts, RemoteHostApproval{HostID: hostID}, compareRemoteHostApproval)
	if !found || record.Hosts[index].PolicyDigest != digest {
		return nil, remoteApprovalChanged()
	}
	return []keyvalue.Condition{writerGuard, {Key: remoteApprovalsKey, ModRevision: value.ModRevision}}, nil
}

func (repository *Repository) readRemoteApprovals(
	ctx context.Context, writer workexecution.Identity, revision int64,
) (*keyvalue.KeyValue, keyvalue.Condition, error) {
	var empty keyvalue.Condition
	if writer.Executor != workexecution.Controller || writer.Validate() != nil {
		return nil, empty, remoteApprovalChanged()
	}
	writerKey := workqueue.ExecutorKey(writer)
	read, err := repository.store.GetMany(ctx, keyvalue.GetManyRequest{
		Keys: []string{writerKey, remoteApprovalsKey}, Revision: revision,
	})
	if err != nil {
		return nil, empty, err
	}
	if read == nil {
		return nil, empty, recordcodec.CorruptRecord()
	}
	if read.ReadRevision <= 0 || revision > 0 && read.ReadRevision != revision || len(read.Values) != 2 {
		keyvalue.ClearValues(read.Values)
		return nil, empty, recordcodec.CorruptRecord()
	}
	executor, approval := read.Values[0], read.Values[1]
	if executor == nil || executor.Key != writerKey || executor.ModRevision <= 0 ||
		executor.ModRevision > read.ReadRevision {
		keyvalue.ClearValues(read.Values)
		return nil, empty, remoteApprovalChanged()
	}
	record, err := workqueue.DecodeExecutor(executor.Value)
	clear(executor.Value)
	if err != nil || record.Identity != writer || !record.Ready {
		keyvalue.ClearValues(read.Values)
		return nil, empty, remoteApprovalChanged()
	}
	if approval != nil && (approval.Key != remoteApprovalsKey || approval.ModRevision <= 0 ||
		approval.ModRevision > read.ReadRevision) {
		clear(approval.Value)
		return nil, empty, recordcodec.CorruptRecord()
	}
	return approval, keyvalue.Condition{Key: writerKey, ModRevision: executor.ModRevision}, nil
}

func (approval remoteApprovals) valid() bool {
	return approval.Writer.Executor == workexecution.Controller && approval.Writer.Validate() == nil &&
		len(
			approval.Hosts,
		) > 0 && ordered(approval.Hosts, compareRemoteHostApproval, func(host RemoteHostApproval) bool {
		return ids.Validate(ids.KindHost, host.HostID) == nil && validHex(host.PolicyDigest)
	})
}

func compareRemoteHostApproval(left, right RemoteHostApproval) int {
	return strings.Compare(left.HostID, right.HostID)
}

func remoteApprovalChanged() error {
	return errs.New(errs.KindStateConflict, "remote ingress Controller approval changed")
}
