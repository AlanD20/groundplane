package operatorchatauth

import (
	"context"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/controller/operatorchat"
)

func TestTenantGrantBindsStableAuthorityRevision(t *testing.T) {
	ctx := t.Context()
	service, err := New(testOrigin, &memoryStore{items: make(map[string]memoryItem)},
		func(context.Context) ([]operatorchat.Host, error) { return nil, nil })
	if err != nil {
		t.Fatal(err)
	}
	left, right := ids.New(ids.KindTenant), ids.New(ids.KindTenant)
	user := operator{ID: "scoped-operator", AllowResources: true}
	global, err := service.effectiveAuthority(ctx, user)
	if err != nil || !global.GlobalResources() || global.RequireTenant(left) != nil {
		t.Fatalf("default resource access did not remain global: %+v, %v", global, err)
	}
	user.TenantIDs = []string{left, right}
	named, err := service.effectiveAuthority(ctx, user)
	if err != nil || named.GlobalResources() || named.Revision == global.Revision {
		t.Fatalf("named resource access did not change authority revision: %+v, %v", named, err)
	}
	user.TenantIDs = []string{right, left}
	reordered, err := service.effectiveAuthority(ctx, user)
	if err != nil || reordered.Revision != named.Revision {
		t.Fatalf("the same Tenant grant changed authority when reordered: %+v, %v", reordered, err)
	}
	user.TenantIDs = []string{left}
	narrowed, err := service.effectiveAuthority(ctx, user)
	if err != nil || narrowed.Revision == named.Revision || narrowed.RequireTenant(right) == nil {
		t.Fatalf("narrowing did not remove the other Tenant from authority: %+v, %v", narrowed, err)
	}
	for _, invalid := range [][]string{{}, {left, left}, {"name-instead-of-id"}} {
		if _, err := service.IssueInvite(ctx, "Ops", Grant{AllowResources: true, TenantIDs: invalid}); err == nil {
			t.Fatal("invalid named scope was accepted as an invitation")
		}
		user.TenantIDs = invalid
		if _, err := service.effectiveAuthority(ctx, user); err == nil {
			t.Fatal("invalid stored scope was treated as an operator grant")
		}
	}
}
