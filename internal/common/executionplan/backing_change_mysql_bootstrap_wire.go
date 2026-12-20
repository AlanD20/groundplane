package executionplan

import (
	"encoding/base64"
	"encoding/hex"
	"strconv"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

const MySQLBootstrapEntropyBytes = 32

// MySQLBootstrapRoute returns the reviewed runtime and exact grant key. The
// caller independently matches the full attempt to its authenticated owner.
func MySQLBootstrapRoute(request *agentpb.BackingChangeMySQLBootstrapRequest) (workexecution.Input, string, error) {
	scope, wire := request.GetScope(), request.GetRuntimeInput()
	if request == nil || RejectUnknown(request) != nil || scope.GetAttempt() == nil || !scope.GetLookup() ||
		scope.GetEffectSequence() != 1 || scope.GetGrantRevision() <= 0 || len(wire.GetSha256()) != 32 {
		return workexecution.Input{}, "", errs.New(
			errs.KindValidationFailed,
			"MySQL bootstrap request has invalid candidate scope",
		)
	}
	runtime := workexecution.Input{ID: wire.GetInputId(), SHA256: hex.EncodeToString(wire.GetSha256())}
	if err := runtime.Validate(); err != nil {
		return workexecution.Input{}, "", err
	}
	return runtime, strconv.FormatInt(scope.GetGrantRevision(), 10) + "/" + runtime.ID + "/" + runtime.SHA256, nil
}

func ValidMySQLBootstrapPassword(password []byte) bool {
	encoding := base64.RawURLEncoding.Strict()
	if len(password) != encoding.EncodedLen(MySQLBootstrapEntropyBytes) {
		return false
	}
	// Decode ignores line endings, so require a complete fixed-size decode.
	var decoded [MySQLBootstrapEntropyBytes]byte
	defer clear(decoded[:])
	n, err := encoding.Decode(decoded[:], password)
	return err == nil && n == len(decoded)
}

func ClearMySQLBootstrapDelivery(delivery *agentpb.BackingChangeMySQLBootstrapDelivery) {
	if delivery == nil {
		return
	}
	clear(delivery.Password)
	delivery.Password = nil
}
