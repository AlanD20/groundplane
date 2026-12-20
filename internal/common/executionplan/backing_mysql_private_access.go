package executionplan

import (
	"crypto/sha256"
	"encoding/hex"
	"slices"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/mysql84protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/common/workloadimage"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

const (
	MySQLPrivateAccessExchangeKind      = "backing_change_mysql_private_access"
	MaximumMySQLPrivateAccessCiphertext = 1024
	maximumMySQLPrivateAccessConsumers  = 12
)

func MySQLPrivateAccessReference(wire *agentpb.WorkInputReference) workexecution.Input {
	return workexecution.Input{ID: wire.GetInputId(), SHA256: hex.EncodeToString(wire.GetSha256())}
}

func MySQLPrivateAccessRoute(request *agentpb.BackingChangeMySQLPrivateAccessRequest) (string, error) {
	binding, err := mysqlPrivateAccessRequestDigest(request)
	if err != nil {
		return "", err
	}
	return hex.EncodeToString(binding[:]), nil
}

func MySQLPrivateAccessPasswordBinding(
	request *agentpb.BackingChangeMySQLPrivateAccessRequest,
) ([sha256.Size]byte, error) {
	if request.GetPassword() == nil {
		return [sha256.Size]byte{}, invalidMySQLPrivateAccess()
	}
	return mysqlPrivateAccessRequestDigest(request)
}

func mysqlPrivateAccessRequestDigest(
	request *agentpb.BackingChangeMySQLPrivateAccessRequest,
) ([sha256.Size]byte, error) {
	var zero [sha256.Size]byte
	scope := request.GetScope()
	attempt := scope.GetAttempt()
	if request == nil || proto.Size(request) > 4096 || RejectUnknown(request) != nil ||
		attempt == nil || !scope.GetLookup() || scope.GetEffectSequence() != 1 || scope.GetGrantRevision() <= 0 ||
		request.GetLaunchRevision() <= scope.GetGrantRevision() || request.GetLoaderRevision() <= request.GetLaunchRevision() {
		return zero, invalidMySQLPrivateAccess()
	}
	actor := workexecution.Identity{Executor: workexecution.Agent, HostID: attempt.GetHostId(),
		AgentID: attempt.GetAgentId(), Generation: attempt.GetExecutorGeneration()}
	assigned, err := workexecution.DecodeAgentAttempt(attempt, actor)
	if err != nil || assigned.Direction != workexecution.Forward {
		return zero, invalidMySQLPrivateAccess()
	}
	observed := request.GetObserved()
	if request.GetLookup() {
		if observed != nil {
			return zero, invalidMySQLPrivateAccess()
		}
	} else if !validMySQLPrivateAccessObservation(observed) ||
		observed.GetStartedAtUnixNano() < assigned.AssignedAt.UnixNano() || observed.GetObservedAtUnixNano() >= assigned.Deadline.UnixNano() {
		return zero, invalidMySQLPrivateAccess()
	}
	switch action := request.GetAction().(type) {
	case *agentpb.BackingChangeMySQLPrivateAccessRequest_Lookup:
		if !action.Lookup {
			return zero, invalidMySQLPrivateAccess()
		}
	case *agentpb.BackingChangeMySQLPrivateAccessRequest_Review:
		if !action.Review {
			return zero, invalidMySQLPrivateAccess()
		}
	case *agentpb.BackingChangeMySQLPrivateAccessRequest_Password:
		password := action.Password
		if ids.Validate(ids.KindAttach, password.GetAttachId()) != nil || MySQLPrivateAccessReference(password.GetReview()).Validate() != nil ||
			len(password.GetRecipient()) != 62 || !strings.HasPrefix(password.GetRecipient(), "age1") {
			return zero, invalidMySQLPrivateAccess()
		}
	case *agentpb.BackingChangeMySQLPrivateAccessRequest_Prove:
		if MySQLPrivateAccessReference(action.Prove).Validate() != nil || !nonzeroMySQLDigest(observed.GetCertificateSha256()) {
			return zero, invalidMySQLPrivateAccess()
		}
	default:
		return zero, invalidMySQLPrivateAccess()
	}
	if request.GetProve() == nil && len(observed.GetCertificateSha256()) != 0 {
		return zero, invalidMySQLPrivateAccess()
	}
	return mysqlPrivateAccessDigest("groundplane/mysql-private-access/request/v1", request)
}

func validMySQLPrivateAccessObservation(observed *agentpb.BackingChangeMySQLPrivateAccessObservation) bool {
	container, loader := observed.GetContainerId(), observed.GetLoaderId()
	return observed != nil && workloadimage.LocalIDValid("sha256:"+container) &&
		workloadimage.LocalIDValid("sha256:"+loader) && container != loader &&
		workloadimage.LocalIDValid(
			"sha256:"+observed.GetPrivateNetworkId(),
		) && workloadimage.LocalIDValid(observed.GetLocalImageId()) &&
		strings.HasPrefix(observed.GetDataVolume(), "gp-") && len(observed.GetDataVolume()) <= 255 &&
		mysql84protocol.ValidInstanceUUID(observed.GetServerUuid()) &&
		strings.TrimSpace(observed.GetServerVersion()) == observed.GetServerVersion() &&
		mysql84protocol.ValidateObservedServerVersion(observed.GetServerVersion()) == nil &&
		nonzeroMySQLDigest(
			observed.GetCatalogSha256(),
		) && observed.GetDataDevice() != 0 && observed.GetDataInode() != 0 &&
		observed.GetStartedAtUnixNano() > 0 && observed.GetObservedAtUnixNano() >= observed.GetStartedAtUnixNano()
}

func SealMySQLPrivateAccessReview(review *agentpb.BackingChangeMySQLPrivateAccessReview) error {
	reference, err := mySQLPrivateAccessReviewReference(review)
	if err != nil {
		return err
	}
	review.Reference = reference
	return nil
}

func mySQLPrivateAccessReviewReference(
	review *agentpb.BackingChangeMySQLPrivateAccessReview,
) (*agentpb.WorkInputReference, error) {
	credentials := review.GetCredentials()
	if review == nil || proto.Size(review) > 16384 || RejectUnknown(review) != nil ||
		MySQLPrivateAccessReference(
			review.GetClosure(),
		).Validate() !=
			nil || len(credentials) > maximumMySQLPrivateAccessConsumers {
		return nil, invalidMySQLPrivateAccess()
	}
	var previous string
	for _, owner := range credentials {
		attach, grants := owner.GetAttachId(), owner.GetGrantAttachIds()
		if attach <= previous || ids.Validate(ids.KindAttach, attach) != nil || owner.GetFactsRevision() <= 0 ||
			!nonzeroMySQLDigest(
				owner.GetCiphertextSha256(),
			) || !mysql84protocol.ValidGeneratedIdentity(owner.GetDatabase()) ||
			owner.GetAccount() != owner.GetDatabase() || len(grants) >= maximumMySQLPrivateAccessConsumers || !slices.IsSorted(grants) {
			return nil, invalidMySQLPrivateAccess()
		}
		for i, grant := range grants {
			if ids.Validate(ids.KindAttach, grant) != nil || grant == attach || i > 0 && grants[i-1] == grant {
				return nil, invalidMySQLPrivateAccess()
			}
		}
		previous = attach
	}
	digest, err := mysqlPrivateAccessDigest(
		"groundplane/mysql-private-access/review/v1",
		&agentpb.BackingChangeMySQLPrivateAccessReview{
			Closure: review.GetClosure(), Credentials: credentials,
		},
	)
	if err != nil {
		return nil, err
	}
	return &agentpb.WorkInputReference{InputId: review.GetClosure().GetInputId(), Sha256: digest[:]}, nil
}

func OpenMySQLPrivateAccessAck(
	ack *agentpb.BackingChangeMySQLPrivateAccessAck,
	expected *agentpb.BackingChangeMySQLPrivateAccessRequest,
) error {
	if ack == nil || RejectUnknown(ack) != nil || !proto.Equal(ack.GetAccepted(), expected) {
		return invalidMySQLPrivateAccess()
	}
	if _, err := MySQLPrivateAccessRoute(expected); err != nil {
		return err
	}
	review, ciphertext, proof := ack.GetReview(), ack.GetCiphertext(), ack.GetProofRevision()
	switch expected.GetAction().(type) {
	case *agentpb.BackingChangeMySQLPrivateAccessRequest_Lookup:
		if review == nil && len(ciphertext) == 0 && (proof == 0 || proof > expected.GetLoaderRevision()) {
			return nil
		}
	case *agentpb.BackingChangeMySQLPrivateAccessRequest_Review:
		reference, err := mySQLPrivateAccessReviewReference(review)
		if err == nil && proto.Equal(reference, review.GetReference()) && len(ciphertext) == 0 && proof == 0 {
			return nil
		}
	case *agentpb.BackingChangeMySQLPrivateAccessRequest_Password:
		if review == nil && proof == 0 && len(ciphertext) > 0 && len(ciphertext) <= MaximumMySQLPrivateAccessCiphertext {
			return nil
		}
	case *agentpb.BackingChangeMySQLPrivateAccessRequest_Prove:
		if review == nil && len(ciphertext) == 0 && proof > expected.GetLoaderRevision() {
			return nil
		}
	}
	return invalidMySQLPrivateAccess()
}

func ClearMySQLPrivateAccessAck(ack *agentpb.BackingChangeMySQLPrivateAccessAck) {
	if ack != nil {
		clear(ack.Ciphertext)
		ack.Ciphertext = nil
	}
}

func mysqlPrivateAccessDigest(domain string, message proto.Message) ([sha256.Size]byte, error) {
	raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(message)
	if err != nil {
		return [sha256.Size]byte{}, invalidMySQLPrivateAccess()
	}
	return sha256.Sum256(append(append([]byte(domain), 0), raw...)), nil
}

func invalidMySQLPrivateAccess() error {
	return errs.New(
		errs.KindStateConflict,
		"MySQL private access requires the exact isolated candidate and reviewed credential cohort",
	)
}
