package executionplan

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

const MySQLServingAccessExchangeKind = "backing_change_mysql_serving_access"

func MySQLServingAccessRoute(request *agentpb.BackingChangeMySQLServingAccessRequest) (string, error) {
	binding, err := mysqlServingAccessRequestDigest(request)
	if err != nil {
		return "", err
	}
	return hex.EncodeToString(binding[:]), nil
}

func MySQLServingAccessPasswordBinding(
	request *agentpb.BackingChangeMySQLServingAccessRequest,
) ([sha256.Size]byte, error) {
	if request.GetPassword() == nil {
		return [sha256.Size]byte{}, invalidBackingChangeDelivery()
	}
	return mysqlServingAccessRequestDigest(request)
}

func mysqlServingAccessRequestDigest(
	request *agentpb.BackingChangeMySQLServingAccessRequest,
) ([sha256.Size]byte, error) {
	var zero [sha256.Size]byte
	if request == nil || proto.Size(request) > 16384 || RejectUnknown(request) != nil {
		return zero, invalidBackingChangeDelivery()
	}
	scope, err := DecodeMySQLServingReport(request.GetScope())
	if err != nil || scope.AccessProofRevision != 0 || request.GetEndpointRevision() <= 0 ||
		request.GetEndpointRevision() >= scope.GrantRevision {
		return zero, invalidBackingChangeDelivery()
	}
	switch action := request.GetAction().(type) {
	case *agentpb.BackingChangeMySQLServingAccessRequest_Lookup:
		if !action.Lookup {
			return zero, invalidBackingChangeDelivery()
		}
	case *agentpb.BackingChangeMySQLServingAccessRequest_Review:
		if !action.Review {
			return zero, invalidBackingChangeDelivery()
		}
	case *agentpb.BackingChangeMySQLServingAccessRequest_Password:
		password := action.Password
		if ids.Validate(ids.KindAttach, password.GetAttachId()) != nil || MySQLPrivateAccessReference(password.GetReview()).Validate() != nil ||
			len(password.GetRecipient()) != 62 || !strings.HasPrefix(password.GetRecipient(), "age1") {
			return zero, invalidBackingChangeDelivery()
		}
	case *agentpb.BackingChangeMySQLServingAccessRequest_Prove:
		if MySQLPrivateAccessReference(action.Prove).Validate() != nil {
			return zero, invalidBackingChangeDelivery()
		}
	default:
		return zero, invalidBackingChangeDelivery()
	}
	return mysqlPrivateAccessDigest("groundplane/mysql-serving-access/request/v1", request)
}

func OpenMySQLServingAccessAck(
	ack *agentpb.BackingChangeMySQLServingAccessAck,
	expected *agentpb.BackingChangeMySQLServingAccessRequest,
) error {
	if ack == nil || RejectUnknown(ack) != nil || !proto.Equal(ack.GetAccepted(), expected) {
		return invalidBackingChangeDelivery()
	}
	if _, err := MySQLServingAccessRoute(expected); err != nil {
		return err
	}
	review, ciphertext, proof := ack.GetReview(), ack.GetCiphertext(), ack.GetProofRevision()
	certificate := ack.GetCertificateSha256()
	grantRevision := expected.GetScope().GetGrant().GetGrantRevision()
	switch expected.GetAction().(type) {
	case *agentpb.BackingChangeMySQLServingAccessRequest_Lookup:
		if review == nil && len(ciphertext) == 0 &&
			(proof == 0 && len(certificate) == 0 || proof > grantRevision && nonzeroMySQLDigest(certificate)) {
			return nil
		}
	case *agentpb.BackingChangeMySQLServingAccessRequest_Review:
		reference, err := mySQLPrivateAccessReviewReference(review)
		if err == nil && proto.Equal(reference, review.GetReference()) && proto.Equal(review.GetClosure(), expected.GetScope().GetConsumers()) &&
			len(ciphertext) == 0 && proof == 0 && validMySQLServingReviewCertificate(review, certificate) {
			return nil
		}
	case *agentpb.BackingChangeMySQLServingAccessRequest_Password:
		if review == nil && proof == 0 && len(certificate) == 0 &&
			len(ciphertext) > 0 && len(ciphertext) <= MaximumMySQLPrivateAccessCiphertext {
			return nil
		}
	case *agentpb.BackingChangeMySQLServingAccessRequest_Prove:
		if review == nil && len(ciphertext) == 0 && proof > grantRevision && nonzeroMySQLDigest(certificate) {
			return nil
		}
	}
	return invalidBackingChangeDelivery()
}

func validMySQLServingReviewCertificate(
	review *agentpb.BackingChangeMySQLPrivateAccessReview,
	certificate []byte,
) bool {
	if len(review.GetCredentials()) == 0 {
		return len(certificate) == 0
	}
	return nonzeroMySQLDigest(certificate)
}

func ClearMySQLServingAccessAck(ack *agentpb.BackingChangeMySQLServingAccessAck) {
	if ack != nil {
		clear(ack.Ciphertext)
		ack.Ciphertext = nil
	}
}
