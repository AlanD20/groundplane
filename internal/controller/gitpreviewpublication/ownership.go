// Package gitpreviewpublication drives only native scoped preview Route and Host ingress Tasks.
package gitpreviewpublication

import (
	"context"
	"regexp"

	"github.com/AlanD20/groundplane/internal/common/dnsname"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const (
	ownershipPrefix = "/v1/git-previews/native-publications/"
	routePrefix     = "/v1/git-previews/native-routes/"
	ownershipKind   = "git-preview-native-publication"
	routeKind       = "git-preview-native-route"
)

var lifecycleKeyPattern = regexp.MustCompile(`^pr-preview\.owner\.[a-f0-9]{64}$`)
var mutationKeyPattern = regexp.MustCompile(`^pr-preview\.[a-z-]+\.[a-f0-9]{64}$`)
var reviewPattern = regexp.MustCompile(`^[a-f0-9]{64}$`)
var headPattern = regexp.MustCompile(`^[a-f0-9]{40}$`)

type Reader interface {
	GetMany(context.Context, keyvalue.GetManyRequest) (*keyvalue.GetManyResult, error)
}

type Ownership struct {
	LifecycleKey         string `json:"lifecycle_key"`
	Generation           uint64 `json:"generation"`
	EnvironmentID        string `json:"environment_id"`
	HostID               string `json:"host_id"`
	RouteID              string `json:"route_id"`
	Hostname             string `json:"hostname"`
	ServiceID            string `json:"service_id"`
	ReleaseID            string `json:"release_id"`
	HeadSHA              string `json:"head_sha"`
	HeadRevision         uint64 `json:"head_revision"`
	ConnectionGeneration uint64 `json:"connection_generation"`
	PublicationTaskID    string `json:"publication_task_id"`
	IdempotencyKey       string `json:"idempotency_key"`
	ReviewedRevision     int64  `json:"reviewed_revision"`
	ReviewToken          string `json:"review_token"`
	// Applied is the exact expected acknowledgement sealed during native
	// admission. It proves an effect only after matching the terminal attempt.
	Applied ingressexecution.Report `json:"applied"`
}

type RouteOwnership struct {
	LifecycleKey   string `json:"lifecycle_key"`
	Generation     uint64 `json:"generation"`
	EnvironmentID  string `json:"environment_id"`
	HostID         string `json:"host_id"`
	RouteID        string `json:"route_id"`
	Hostname       string `json:"hostname"`
	ServiceID      string `json:"service_id"`
	Port           uint16 `json:"port"`
	CreateTaskID   string `json:"create_task_id"`
	IdempotencyKey string `json:"idempotency_key"`
}

func OwnershipKey(lifecycleKey string) string      { return ownershipPrefix + lifecycleKey }
func RouteOwnershipKey(lifecycleKey string) string { return routePrefix + lifecycleKey }

func ReadOwnership(ctx context.Context, reader Reader, lifecycleKey string, revision int64,
) (keyvalue.Versioned[Ownership], error) {
	result, err := readScoped[Ownership](ctx, reader, OwnershipKey(lifecycleKey), ownershipKind, lifecycleKey, revision)
	if err == nil && result.Revision != 0 &&
		(result.Record.LifecycleKey != lifecycleKey || !validOwnership(result.Record)) {
		return keyvalue.Versioned[Ownership]{}, ownershipConflict()
	}
	return result, err
}

func ReadRouteOwnership(ctx context.Context, reader Reader, lifecycleKey string, revision int64,
) (keyvalue.Versioned[RouteOwnership], error) {
	result, err := readScoped[RouteOwnership](
		ctx,
		reader,
		RouteOwnershipKey(lifecycleKey),
		routeKind,
		lifecycleKey,
		revision,
	)
	if err == nil && result.Revision != 0 &&
		(result.Record.LifecycleKey != lifecycleKey || !validRouteOwnership(result.Record)) {
		return keyvalue.Versioned[RouteOwnership]{}, ownershipConflict()
	}
	return result, err
}

func readScoped[T any](ctx context.Context, reader Reader, key, kind, lifecycleKey string, revision int64,
) (keyvalue.Versioned[T], error) {
	var result keyvalue.Versioned[T]
	if reader == nil || !lifecycleKeyPattern.MatchString(lifecycleKey) || revision < 0 {
		return result, ownershipConflict()
	}
	read, err := reader.GetMany(ctx, keyvalue.GetManyRequest{Keys: []string{key}, Revision: revision})
	if err != nil {
		return result, err
	}
	if read == nil || read.ReadRevision <= 0 || revision > 0 && read.ReadRevision != revision || len(read.Values) != 1 {
		return result, ownershipConflict()
	}
	defer keyvalue.ClearValues(read.Values)
	result.ReadRevision = read.ReadRevision
	value := read.Values[0]
	if value == nil {
		return result, nil
	}
	if value.Key != key || value.ModRevision <= 0 || value.ModRevision > read.ReadRevision {
		return result, ownershipConflict()
	}
	result.Record, err = recordcodec.Decode[T](value.Value, kind)
	result.Revision = value.ModRevision
	return result, err
}

func validOwner(lifecycleKey string, generation uint64, environmentID, hostID, routeID, hostname, serviceID,
	taskID, key string,
) bool {
	return generation > 0 && lifecycleKeyPattern.MatchString(lifecycleKey) && mutationKeyPattern.MatchString(key) &&
		dnsname.Valid(hostname) && ids.Validate(ids.KindEnvironment, environmentID) == nil &&
		ids.Validate(ids.KindHost, hostID) == nil && ids.Validate(ids.KindRoute, routeID) == nil &&
		ids.Validate(ids.KindService, serviceID) == nil && ids.Validate(ids.KindTask, taskID) == nil
}

func validRouteOwnership(record RouteOwnership) bool {
	return record.Port != 0 && validOwner(record.LifecycleKey, record.Generation,
		record.EnvironmentID, record.HostID, record.RouteID, record.Hostname, record.ServiceID,
		record.CreateTaskID, record.IdempotencyKey)
}

func validOwnership(record Ownership) bool {
	return record.ReviewedRevision > 0 && reviewPattern.MatchString(record.ReviewToken) &&
		record.HeadRevision > 0 && record.ConnectionGeneration > 0 && headPattern.MatchString(record.HeadSHA) &&
		ids.Validate(ids.KindDeployment, record.ReleaseID) == nil &&
		record.Applied.Result == ingressexecution.Applied && record.Applied.Validate() == nil &&
		validOwner(record.LifecycleKey, record.Generation, record.EnvironmentID, record.HostID, record.RouteID,
			record.Hostname, record.ServiceID, record.PublicationTaskID, record.IdempotencyKey)
}

func putNewOwner(key, kind string, record any) (workqueue.Change, error) {
	return putOwner(key, kind, record, 0)
}

func putOwner(key, kind string, record any, previousRevision int64) (workqueue.Change, error) {
	value, err := recordcodec.Encode(kind, record)
	if err != nil {
		return workqueue.Change{}, err
	}
	return workqueue.Change{
		Conditions: []keyvalue.Condition{{Key: key, ModRevision: previousRevision}},
		Mutations:  []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: value}},
	}, nil
}

func ownershipConflict() error {
	return errs.New(errs.KindStateConflict, "native preview Route or hostname ownership changed")
}
