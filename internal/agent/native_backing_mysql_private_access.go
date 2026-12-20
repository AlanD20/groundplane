package agent

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/agent/backupruntime"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	ageinfra "github.com/AlanD20/groundplane/internal/infra/age"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/internal/infra/docker/mysqlrestorecandidate"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func (exchange *nativeExchange) reconcileMySQLPrivateAccess(ctx context.Context, started workexecution.Attempt,
	scope MySQLCandidateBootstrapScope, closure workexecution.Input, result backupruntime.MySQLInstanceCandidateResult,
	candidate *mysqlrestorecandidate.Executor,
) ([sha256.Size]byte, error) {
	var zero [sha256.Size]byte
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(exchange.ctx, cancel)
	defer stop()
	lookup, err := exchange.mySQLPrivateAccessLookup(ctx, started, scope, result)
	if err != nil {
		return zero, err
	}
	ack, err := exchange.mySQLPrivateAccessExchange(ctx, lookup)
	if err != nil {
		return zero, err
	}
	storage, err := candidate.ReadPrivateAccessStorage(ctx, result.Request, result.Launch, result.Restored)
	if err != nil {
		return zero, err
	}
	readCertificate := func(ctx context.Context) ([sha256.Size]byte, error) {
		return candidate.ReadPrivateServingCertificatePin(ctx, result.Request, result.Launch, result.Restored, storage)
	}
	if ack.GetProofRevision() != 0 {
		// The retained proof closes password delivery. Reobserve the exact
		// live private certificate and compare with durable evidence at fence.
		return readCertificate(ctx)
	}
	request := proto.CloneOf(lookup)
	request.Observed, err = observeMySQLPrivateAccess(result, storage, time.Now().UTC())
	if err != nil {
		return zero, err
	}
	request.Action = &agentpb.BackingChangeMySQLPrivateAccessRequest_Review{Review: true}
	ack, err = exchange.mySQLPrivateAccessExchange(ctx, request)
	if err != nil {
		return zero, err
	}
	wireReview := ack.GetReview()
	review, err := openMySQLPrivateAccessReview(wireReview, closure)
	if err != nil || len(review.Credentials) == 0 {
		return zero, err
	}
	certificate, err := readCertificate(ctx)
	if err != nil {
		return zero, err
	}
	confirm := func(ctx context.Context) error {
		ack, err := exchange.mySQLPrivateAccessExchange(ctx, request)
		if err != nil {
			return err
		}
		if !proto.Equal(ack.GetReview(), wireReview) {
			return invalidMySQLPrivateAccess()
		}
		return ctx.Err()
	}
	input := composehelper.MySQLRestorePrivateAccess{
		Request:  result.Request,
		Launch:   result.Launch,
		Restored: result.Restored,
		Review:   review,
	}
	if _, err := composehelper.ReconcilePrivateMySQLRestoreAccess(ctx, runner.New(nil), candidate, input, confirm,
		func(use func([]byte) error) error {
			return exchange.mySQLCandidateBootstrapSource(started)(ctx, scope, use)
		}, func(generation composehelper.MySQLRestoreCredentialGeneration, use func([]byte) error) error {
			return exchange.openMySQLPrivateAccessCredential(ctx, request, wireReview, generation, use)
		}); err != nil {
		return zero, err
	}
	finalCertificate, err := readCertificate(ctx)
	if err != nil {
		return zero, err
	}
	if finalCertificate != certificate {
		return zero, invalidMySQLPrivateAccess()
	}
	proof := proto.CloneOf(request)
	verifiedStorage, err := candidate.ReadPrivateAccessStorage(ctx, result.Request, result.Launch, result.Restored)
	if err != nil {
		return zero, err
	}
	if verifiedStorage != storage {
		return zero, invalidMySQLPrivateAccess()
	}
	proof.Observed, err = observeMySQLPrivateAccess(result, verifiedStorage, time.Now().UTC())
	if err != nil {
		return zero, err
	}
	proof.Observed.CertificateSha256 = certificate[:]
	proof.Action = &agentpb.BackingChangeMySQLPrivateAccessRequest_Prove{Prove: wireReview.GetReference()}
	_, err = exchange.mySQLPrivateAccessExchange(ctx, proof)
	return certificate, err
}

func (exchange *nativeExchange) mySQLPrivateAccessLookup(ctx context.Context, started workexecution.Attempt,
	grant MySQLCandidateBootstrapScope, result backupruntime.MySQLInstanceCandidateResult,
) (*agentpb.BackingChangeMySQLPrivateAccessRequest, error) {
	scope, err := backingChangeCandidateScope(ctx, started, grant.Effect, grant.GrantRevision)
	if err != nil {
		return nil, err
	}
	launch, err := exchange.backingChangeLaunch(ctx, started, grant.Effect, grant.GrantRevision, nil)
	if err != nil {
		return nil, err
	}
	loader, loaderRevision, err := exchange.backingChangeMySQLLoader(
		ctx,
		started,
		grant.Effect,
		grant.GrantRevision,
		nil,
	)
	if err != nil {
		return nil, err
	}
	if !matchesMySQLPrivateAccessCheckpoints(launch, loader, result) ||
		launch.GetLaunchRevision() <= grant.GrantRevision || loaderRevision <= launch.GetLaunchRevision() {
		return nil, invalidMySQLPrivateAccess()
	}
	return &agentpb.BackingChangeMySQLPrivateAccessRequest{
		Scope: scope, LaunchRevision: launch.GetLaunchRevision(), LoaderRevision: loaderRevision,
		Action: &agentpb.BackingChangeMySQLPrivateAccessRequest_Lookup{Lookup: true},
	}, nil
}

func matchesMySQLPrivateAccessCheckpoints(
	ack *agentpb.BackingChangeLaunchAck,
	loader *executionplan.MySQLLoaderObservation,
	result backupruntime.MySQLInstanceCandidateResult,
) bool {
	launch := ack.GetLaunch()
	if launch == nil || loader == nil {
		return false
	}
	boot, runtime := launch.GetMysql(), result.Restored.Boot.Runtime
	return launch.GetContainerId() == result.Launch.ContainerID && boot.GetNetworkId() == result.Launch.NetworkID &&
		boot.GetDataVolume() == result.Launch.DataVolume && hex.EncodeToString(boot.GetRequestSha256()) == result.Launch.RequestSHA256 &&
		loader.ContainerID == result.Launch.ContainerID && loader.HelperID == result.Restored.LoaderContainerID &&
		loader.ServerUUID == runtime.ServerUUID && loader.ServerVersion == result.Restored.Boot.ServerVersion &&
		loader.StartedAtUnixNano == runtime.StartedAt.UnixNano()
}

func observeMySQLPrivateAccess(
	result backupruntime.MySQLInstanceCandidateResult,
	storage mysqlrestorecandidate.HandoffStorage,
	now time.Time,
) (*agentpb.BackingChangeMySQLPrivateAccessObservation, error) {
	runtime := result.Restored.Boot.Runtime
	catalog, err := hex.DecodeString(result.Restored.CatalogInventorySHA256)
	if err != nil || len(catalog) != sha256.Size ||
		result.Restored.CatalogInventorySHA256 != result.Request.ExpectedCatalogInventorySHA256 ||
		!runtime.StartedAt.Before(now) ||
		runtime.ImageID != result.Request.ImageID ||
		runtime.ContainerID != result.Launch.ContainerID ||
		runtime.IsolationNetwork != result.Launch.NetworkID ||
		runtime.DataVolume != result.Launch.DataVolume ||
		storage.VolumeName != result.Launch.DataVolume ||
		storage.Device == 0 ||
		storage.Inode == 0 {
		return nil, invalidMySQLPrivateAccess()
	}
	return &agentpb.BackingChangeMySQLPrivateAccessObservation{
		ContainerId: runtime.ContainerID, PrivateNetworkId: runtime.IsolationNetwork, DataVolume: runtime.DataVolume,
		LocalImageId: runtime.ImageID, ServerUuid: runtime.ServerUUID, ServerVersion: result.Restored.Boot.ServerVersion,
		LoaderId: result.Restored.LoaderContainerID, CatalogSha256: catalog, StartedAtUnixNano: runtime.StartedAt.UnixNano(),
		ObservedAtUnixNano: now.UnixNano(), DataDevice: storage.Device, DataInode: storage.Inode,
	}, nil
}

func openMySQLPrivateAccessReview(wire *agentpb.BackingChangeMySQLPrivateAccessReview, closure workexecution.Input,
) (composehelper.MySQLRestoreAccessReview, error) {
	var zero composehelper.MySQLRestoreAccessReview
	if wire == nil || executionplan.MySQLPrivateAccessReference(wire.GetClosure()) != closure ||
		closure.Validate() != nil {
		return zero, invalidMySQLPrivateAccess()
	}
	review := composehelper.MySQLRestoreAccessReview{Closure: closure}
	for _, wireCredential := range wire.GetCredentials() {
		review.Credentials = append(review.Credentials, composehelper.MySQLRestoreCredential{
			Generation: composehelper.MySQLRestoreCredentialGeneration{AttachID: wireCredential.GetAttachId(),
				Revision: wireCredential.GetFactsRevision(), CiphertextSHA256: hex.EncodeToString(wireCredential.GetCiphertextSha256())},
			Account: wireCredential.GetAccount(), Database: wireCredential.GetDatabase(), GrantAttachIDs: slices.Clone(wireCredential.GetGrantAttachIds()),
		})
	}
	return review, nil
}

func (exchange *nativeExchange) openMySQLPrivateAccessCredential(
	ctx context.Context,
	base *agentpb.BackingChangeMySQLPrivateAccessRequest,
	review *agentpb.BackingChangeMySQLPrivateAccessReview,
	generation composehelper.MySQLRestoreCredentialGeneration,
	consume func([]byte) error,
) error {
	if !matchesMySQLReviewedCredential(review, generation) || consume == nil {
		return invalidMySQLPrivateAccess()
	}
	recipient, err := ageinfra.GenerateKeypair()
	if err != nil {
		return err
	}
	request := proto.CloneOf(base)
	request.Action = &agentpb.BackingChangeMySQLPrivateAccessRequest_Password{
		Password: &agentpb.BackingChangeMySQLPrivateAccessPassword{
			Review: review.GetReference(), AttachId: generation.AttachID, Recipient: recipient.Recipient,
		},
	}
	binding, err := executionplan.MySQLPrivateAccessPasswordBinding(request)
	if err != nil {
		return err
	}
	ack, err := exchange.mySQLPrivateAccessExchange(ctx, request)
	if err != nil {
		return err
	}
	defer executionplan.ClearMySQLPrivateAccessAck(ack)
	return useMySQLAccessPasswordEnvelope(ctx, ack.GetCiphertext(), recipient, binding, consume)
}

func matchesMySQLReviewedCredential(review *agentpb.BackingChangeMySQLPrivateAccessReview,
	generation composehelper.MySQLRestoreCredentialGeneration,
) bool {
	return slices.ContainsFunc(
		review.GetCredentials(),
		func(credential *agentpb.BackingChangeMySQLPrivateAccessCredential) bool {
			return credential.GetAttachId() == generation.AttachID &&
				credential.GetFactsRevision() == generation.Revision &&
				hex.EncodeToString(credential.GetCiphertextSha256()) == generation.CiphertextSHA256
		},
	)
}

func useMySQLAccessPasswordEnvelope(
	ctx context.Context,
	ciphertext []byte,
	recipient ageinfra.Keypair,
	binding [sha256.Size]byte,
	consume func([]byte) error,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	cleartext, err := ageinfra.Decrypt(recipient.Identity, ciphertext)
	defer clear(cleartext)
	if err != nil || len(cleartext) <= len(binding) ||
		subtle.ConstantTimeCompare(cleartext[:len(binding)], binding[:]) != 1 {
		return invalidMySQLPrivateAccess()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return consume(cleartext[len(binding):])
}

func (exchange *nativeExchange) mySQLPrivateAccessExchange(
	ctx context.Context,
	request *agentpb.BackingChangeMySQLPrivateAccessRequest,
) (*agentpb.BackingChangeMySQLPrivateAccessAck, error) {
	route, err := executionplan.MySQLPrivateAccessRoute(request)
	if err != nil {
		return nil, err
	}
	reply, err := exchange.request(
		ctx,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangeMysqlPrivateAccessRequest{
			BackingChangeMysqlPrivateAccessRequest: request,
		}},
		request.GetScope().GetAttempt(),
		executionplan.MySQLPrivateAccessExchangeKind,
		route,
	)
	if err != nil {
		return nil, err
	}
	ack := reply.GetBackingChangeMysqlPrivateAccessAck()
	if err := executionplan.OpenMySQLPrivateAccessAck(ack, request); err != nil {
		executionplan.ClearMySQLPrivateAccessAck(ack)
		return nil, err
	}
	return ack, nil
}

func invalidMySQLPrivateAccess() error {
	return errs.New(
		errs.KindStateConflict,
		"MySQL private access differs from the current verified candidate or reviewed credential",
	)
}
