package executionplan

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"strconv"
	"unicode/utf8"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

const MySQLServingRootEntryName = "MYSQL_ROOT_PASSWORD"

func ValidateMySQLServingRootPin(pin *agentpb.BackingInstanceMySQLServingRoot) error {
	generation := pin.GetEncryptedGeneration()
	if pin == nil || RejectUnknown(pin) != nil || ids.Validate(ids.KindEnvEntry, pin.GetEntryId()) != nil ||
		ids.Validate(ids.KindConfig, pin.GetGenerationId()) != nil || generation.GetModRevision() <= 0 ||
		!nonzeroMySQLDigest(generation.GetSha256()) {
		return invalidMySQLServingRoot()
	}
	return nil
}

func MySQLServingRootRoute(request *agentpb.BackingChangeMySQLServingRootRequest) (workexecution.Input, string, error) {
	if request == nil || RejectUnknown(request) != nil || !nonzeroMySQLDigest(request.GetShutdownIntentSha256()) {
		return workexecution.Input{}, "", invalidMySQLServingRoot()
	}
	pin := request.GetRoot()
	if err := ValidateMySQLServingRootPin(pin); err != nil {
		return workexecution.Input{}, "", err
	}
	runtime, route, err := MySQLBootstrapRoute(request.GetScope())
	if err != nil {
		return workexecution.Input{}, "", err
	}
	generation := pin.GetEncryptedGeneration()
	return runtime, route + "/" + pin.GetEntryId() + "/" + pin.GetGenerationId() + "/" +
		strconv.FormatInt(generation.GetModRevision(), 10) + "/" + hex.EncodeToString(generation.GetSha256()) + "/" +
		hex.EncodeToString(request.GetShutdownIntentSha256()), nil
}

func MySQLShutdownIntentDigest(observation *agentpb.BackingChangeMySQLHandoffObservation) ([sha256.Size]byte, error) {
	encoded, err := MySQLHandoffEvidence(MySQLShutdownIntent, observation)
	if err != nil {
		return [sha256.Size]byte{}, err
	}
	return sha256.Sum256([]byte(encoded)), nil
}

func ValidMySQLServingRootPassword(value []byte) bool {
	return len(value) > 0 && len(value) <= 1024 && utf8.Valid(value) && !bytes.ContainsAny(value, "\r\n\x00")
}

func ClearMySQLServingRootDelivery(delivery *agentpb.BackingChangeMySQLServingRootDelivery) {
	if delivery != nil {
		clear(delivery.Password)
		delivery.Password = nil
	}
}

func invalidMySQLServingRoot() error {
	return errs.New(errs.KindStateConflict, "MySQL serving root differs from the exact reviewed candidate credential")
}
