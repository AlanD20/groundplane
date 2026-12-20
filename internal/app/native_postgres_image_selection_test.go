package app

import (
	"errors"
	"strings"
	"testing"

	componentsdk "github.com/AlanD20/groundplane-component-sdk/component"
	releasedomain "github.com/AlanD20/groundplane/internal/core/release"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func TestNativeManagedPostgresCreationPublishesOneLogicalService(t *testing.T) {
	f := newNativeVolumeFixture(t)
	service, images, inputs := newNativeBackingCreationService(t, f)
	images.plan.Requested = "postgres:16-alpine"
	images.plan.Repository = "docker.io/library/postgres"
	images.proxy = releasedomain.ProxyImage{
		Repository: "docker.io/envoyproxy/envoy", SelectedTag: "v1.35.0", IndexDigest: strings.Repeat("c", 64),
		Platform: componentsdk.OCIPlatform{OS: "linux", Architecture: "amd64",
			ChildDigest: strings.Repeat("d", 64), ConfigDigest: strings.Repeat("e", 64)},
	}
	request := api.BackingServiceCreate{Slug: "managed-postgres", Name: "Managed PostgreSQL",
		Adapter: "postgres", AdapterVersion: "16", Image: images.plan.Requested, ConnectionMode: "managed",
		NetworkPool: "10.206.0.0/24", Zone: api.BackingServiceZoneCreate{Name: "data", Subnet: "10.206.0.0/28", Internal: true}}
	response, err := service.CreateBackingService(t.Context(), request, "native-managed-postgres-creation")
	if err != nil || response.Status != 202 {
		t.Fatalf("creation: %v, status %d", err, response.Status)
	}
	created := nativeBackingCreationResult(t, f, response)
	page, err := f.queue.ListWork(t.Context(), created.TaskID, "", 10, 0)
	if err != nil || len(page.Items) != 1 {
		t.Fatalf("expected one provision operation: %v", err)
	}
	view, err := f.queue.ReadWork(t.Context(), created.TaskID, page.Items[0].Item.ID, 0)
	if err != nil {
		t.Fatal(err)
	}
	capture, _, err := inputs.Load(t.Context(), view)
	if err != nil {
		t.Fatal(err)
	}
	defer clear(capture.Wire)
	plan, _, err := capture.ManagedPostgresProcedure()
	if err != nil {
		t.Fatal(err)
	}
	if plan.ServiceID != created.BackingService.ServiceID ||
		plan.ConsumerID != created.BackingService.BackingNetworkID ||
		plan.ConsumerID == plan.UpstreamID ||
		plan.Placement.HostID != f.authorization.Identity().HostID ||
		plan.PrimaryImageID != images.plan.ConfigDigest ||
		plan.ProxyImageID != "sha256:"+images.proxy.Platform.ConfigDigest {
		t.Fatal("published service and native provisioning disagree on identity, placement or images")
	}
}

// A selected PostgreSQL tag must control database bytes independently of the
// installed backup tools. A retry after tag movement must not choose new bytes.
func TestNativePostgresCreationHonorsImageSelection(t *testing.T) {
	f := newNativeVolumeFixture(t)
	service, images, _ := newNativeBackingCreationService(t, f)
	images.plan.Requested = "postgres:16-alpine"
	images.plan.Repository = "docker.io/library/postgres"
	request := api.BackingServiceCreate{Slug: "selected-postgres", Name: "Selected PostgreSQL",
		Adapter: "postgres", AdapterVersion: "16", Image: images.plan.Requested,
		NetworkPool: "10.205.0.0/24", Zone: api.BackingServiceZoneCreate{Name: "data", Subnet: "10.205.0.0/28", Internal: true}}
	response, err := service.CreateBackingService(t.Context(), request, "native-postgres-selected-image")
	if err != nil || response.Status != 202 {
		t.Fatalf("creation: %v, status %d", err, response.Status)
	}
	created := nativeBackingCreationResult(t, f, response)
	repository, err := etcd.NewServiceRepository(f.store)
	if err != nil {
		t.Fatal(err)
	}
	stored, err := repository.GetService(t.Context(), created.BackingService.ServiceID)
	if err != nil {
		t.Fatal(err)
	}
	want := request.Image + "@" + images.plan.ManifestDigest
	if stored.Record.Desired.Image != want || stored.Record.Runtime.PostgresToolsImage == "" {
		t.Fatalf(
			"database image %q, want %q; backup tools %q",
			stored.Record.Desired.Image,
			want,
			stored.Record.Runtime.PostgresToolsImage,
		)
	}
	images.plan.ManifestDigest = "sha256:" + strings.Repeat("c", 64)
	request.ConnectionMode = "direct"
	_, err = service.CreateBackingService(t.Context(), request, "native-postgres-selected-image")
	if !errors.Is(err, errs.New(errs.KindIdempotencyInProgress, "")) || images.registryCalls != 1 ||
		images.agentCalls != 1 {
		t.Fatal("retry resolved a moved tag or changed captured image", err)
	}
	request.Slug, request.Image = "wrong-version", "postgres:17-alpine"
	_, err = service.CreateBackingService(t.Context(), request, "native-postgres-invalid-version")
	if !errors.Is(err, errs.New(errs.KindValidationFailed, "")) || images.registryCalls != 1 {
		t.Fatal("incompatible server version reached image resolution", err)
	}
}
