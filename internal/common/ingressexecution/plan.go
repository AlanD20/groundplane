// Package ingressexecution defines the closed host publication exchanged for
// one authenticated public ingress assignment.
package ingressexecution

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/netip"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const (
	MaximumConfigurationBytes = 256 << 10
	// WithdrawalDigest identifies the closed listener-stop operation. It is not
	// a Caddy document and can never be passed to the runtime configuration API.
	WithdrawalDigest = "sha256:abdd53d869a9ee5e04068cd3b75d5246708a1f0f21a0268c62c2c4652fe49f0c"
)

type Receipt struct {
	RuntimeID string `json:"runtime_id"`
	Revision  int64  `json:"revision"`
	Digest    string `json:"digest"`
}

type Plan struct {
	HostID        string             `json:"host_id"`
	TaskID        string             `json:"task_id"`
	Revision      int64              `json:"revision"`
	Digest        string             `json:"digest"`
	Addresses     []netip.Addr       `json:"addresses"`
	Configuration []byte             `json:"configuration"`
	Predecessor   *Receipt           `json:"predecessor,omitempty"`
	PrivateEdge   *PrivateEdgeUpdate `json:"private_edge,omitempty"`
	Remote        *RemoteAuthority   `json:"remote,omitempty"`
	Withdraw      bool               `json:"withdraw,omitempty"`
}

func (plan Plan) Validate() error {
	if ids.Validate(ids.KindHost, plan.HostID) != nil || ids.Validate(ids.KindTask, plan.TaskID) != nil ||
		plan.Revision <= 0 || len(plan.Configuration) > MaximumConfigurationBytes ||
		len(plan.Addresses) == 0 ||
		len(plan.Addresses) > 16 ||
		plan.Predecessor != nil && (!plan.Predecessor.Valid() || plan.Predecessor.Revision >= plan.Revision) {
		return errs.New(errs.KindValidationFailed, "public ingress assignment is invalid")
	}
	if plan.Withdraw {
		if len(plan.Configuration) != 0 || plan.Predecessor == nil || plan.PrivateEdge != nil ||
			plan.Digest != WithdrawalDigest {
			return errs.New(errs.KindValidationFailed, "public ingress withdrawal assignment is invalid")
		}
	} else {
		if len(plan.Configuration) == 0 {
			return errs.New(errs.KindValidationFailed, "public ingress assignment is invalid")
		}
		sum := sha256.Sum256(plan.Configuration)
		if plan.Digest != "sha256:"+hex.EncodeToString(sum[:]) {
			return errs.New(
				errs.KindStateConflict,
				"public ingress configuration differs from its captured digest",
			)
		}
	}
	if !plan.Withdraw && plan.Digest == WithdrawalDigest {
		return errs.New(
			errs.KindStateConflict,
			"public ingress configuration uses the reserved withdrawal digest",
		)
	}
	if plan.PrivateEdge != nil {
		if plan.Predecessor == nil {
			return invalidPrivateEdge()
		}
		candidate := Receipt{
			RuntimeID: plan.Predecessor.RuntimeID,
			Revision:  plan.Revision,
			Digest:    plan.Digest,
		}
		if err := plan.PrivateEdge.ValidateFor(candidate, *plan.Predecessor); err != nil {
			return err
		}
	}
	if plan.Remote != nil {
		if err := plan.Remote.ValidateFor(plan); err != nil {
			return err
		}
	}
	for index, address := range plan.Addresses {
		if !address.IsGlobalUnicast() || address.Is4In6() || address.Zone() != "" ||
			index > 0 && plan.Addresses[index-1].Compare(address) >= 0 {
			return errs.New(
				errs.KindValidationFailed,
				"public ingress assignment has an invalid listener address",
			)
		}
	}
	return nil
}

// SHA256 seals the whole host plan, including the predecessor receipt and
// listener addresses, before Agent assignment.
func (plan Plan) SHA256() (string, error) {
	if err := plan.Validate(); err != nil {
		return "", err
	}
	encoded, err := json.Marshal(plan)
	if err != nil {
		return "", errs.Wrap(errs.KindInternal, err)
	}
	defer clear(encoded)
	sum := sha256.Sum256(encoded)
	return hex.EncodeToString(sum[:]), nil
}

type Result string

const (
	Applied                   Result = "applied"
	Restored                  Result = "restored"
	Uncertain                 Result = "uncertain"
	RestoredPrivateEdgePruned Result = "restored_private_edge_pruned"
	RestoredPrivateEdgeStaged Result = "restored_private_edge_staged"
)

type FailureStage string

const (
	FailureListener FailureStage = "listener"
	FailureTLS      FailureStage = "tls"
	FailureOrigin   FailureStage = "origin"
)

// Report carries runtime evidence or records uncertainty. Only independent
// observation of a known runtime is sufficient to settle ownership.
type Report struct {
	Result       Result                  `json:"result"`
	Receipt      *Receipt                `json:"receipt,omitempty"`
	PrivateEdge  *PrivateEdgeObservation `json:"private_edge,omitempty"`
	FailureStage FailureStage            `json:"-"` // Disposable local observation, sent only after result acknowledgement.
}

func (report Report) Validate() error {
	if !report.validFailureStage() {
		return errs.New(errs.KindValidationFailed, "public ingress failure stage is invalid")
	}
	switch report.Result {
	case Applied, Restored:
		if report.Receipt != nil && report.Receipt.Valid() &&
			(report.PrivateEdge == nil || report.PrivateEdge.Valid()) {
			return nil
		}
	case RestoredPrivateEdgePruned, RestoredPrivateEdgeStaged:
		if report.Receipt != nil && report.Receipt.Valid() && report.PrivateEdge != nil &&
			report.PrivateEdge.Generation != 0 && report.PrivateEdge.Valid() {
			return nil
		}
	case Uncertain:
		if report.Receipt == nil && report.PrivateEdge == nil {
			return nil
		}
	}
	return errs.New(errs.KindValidationFailed, "public ingress work report is invalid")
}

func (report Report) validFailureStage() bool {
	switch report.FailureStage {
	case "":
		return true
	case FailureListener, FailureTLS, FailureOrigin:
		return report.Result == Uncertain || report.Result == Restored
	default:
		return false
	}
}

func (report Report) ValidateFor(plan Plan) error {
	if err := report.Validate(); err != nil {
		return err
	}
	if report.Result == Uncertain {
		return nil
	}
	if report.Result != Applied && report.Result != Restored {
		return invalidTransport()
	}
	if report.Result == Applied &&
		(report.Receipt.Revision != plan.Revision || report.Receipt.Digest != plan.Digest ||
			plan.Predecessor != nil && report.Receipt.RuntimeID != plan.Predecessor.RuntimeID) ||
		report.Result == Restored && (plan.Predecessor == nil || *report.Receipt != *plan.Predecessor) {
		return errs.New(
			errs.KindStateConflict,
			"public ingress report differs from its captured receipt",
		)
	}
	if plan.PrivateEdge == nil && report.PrivateEdge == nil {
		return nil
	}
	if plan.PrivateEdge == nil || report.PrivateEdge == nil {
		return invalidPrivateEdge()
	}
	update := plan.PrivateEdge
	prior := PrivateEdgeObservation{
		Generation: update.PreviousGeneration,
		Digest:     update.PreviousDigest,
	}
	if report.Result == Restored && *report.PrivateEdge == prior {
		return nil
	}
	staged, err := update.Manifest.Observation()
	if err != nil {
		return err
	}
	if *report.PrivateEdge != staged {
		return invalidPrivateEdge()
	}
	return nil
}

func (receipt Receipt) Valid() bool {
	if receipt.Revision <= 0 || len(receipt.RuntimeID) != 64 || len(receipt.Digest) != 71 ||
		receipt.Digest[:7] != "sha256:" {
		return false
	}
	return validHex(receipt.RuntimeID) && validHex(receipt.Digest[7:])
}

func validHex(value string) bool {
	for _, char := range value {
		if (char < '0' || char > '9') && (char < 'a' || char > 'f') {
			return false
		}
	}
	return true
}
