package operatorchatauth

import (
	"bytes"
	"context"
	"sync"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/controller/operatorchat"
)

func TestPINEnrollmentBindsBrowserGrantAndRevocation(t *testing.T) {
	ctx := t.Context()
	store := &memoryStore{items: make(map[string]memoryItem)}
	service := newPINTestService(t, store, time.Now)
	invite, err := service.IssueInvite(ctx, "Device operator", Grant{
		AllowResources: true, CanWrite: true,
		TenantIDs: []string{inviteTenant},
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, invalid := range []string{"1234567", "1234567890123", "1234567x", "123456７8"} {
		if _, _, err := service.EnrollPIN(ctx, invite.Secret, invalid); err == nil {
			t.Fatalf("enrollment accepted invalid PIN %q", invalid)
		}
	}
	const pin = "00123456"
	type result struct {
		session Session
		browser string
		err     error
	}
	start, results := make(chan struct{}), make(chan result, 2)
	for range 2 {
		go func() {
			<-start
			session, browser, err := service.EnrollPIN(ctx, invite.Secret, pin)
			results <- result{session, browser, err}
		}()
	}
	close(start)
	first, second := <-results, <-results
	if (first.err == nil) == (second.err == nil) {
		t.Fatalf("concurrent enrollment did not consume the invitation once: %v, %v", first.err, second.err)
	}
	if first.err != nil {
		first = second
	}
	if !validToken(first.browser) || first.session.OperatorID != invite.OperatorID {
		t.Fatal("enrollment returned an invalid browser credential or operator")
	}
	store.mu.Lock()
	for _, stored := range store.items {
		if bytes.Contains(stored.raw, []byte(first.browser)) || bytes.Contains(stored.raw, []byte(`"`+pin+`"`)) {
			store.mu.Unlock()
			t.Fatal("durable authentication state retained a plaintext browser credential or PIN")
		}
	}
	store.mu.Unlock()
	authority, err := service.Authorize(ctx, first.session.Credential)
	if err != nil || !authority.CanWrite || len(authority.TenantIDs) != 1 || authority.TenantIDs[0] != inviteTenant {
		t.Fatalf("PIN enrollment changed the invitation's Operator grants: %+v %v", authority, err)
	}
	restarted := newPINTestService(t, store, time.Now)
	if _, err := restarted.LoginPIN(ctx, opaqueToken(), pin); err == nil {
		t.Fatal("a different browser used the same PIN")
	}
	signedIn, err := restarted.LoginPIN(ctx, first.browser, pin)
	if err != nil || signedIn.OperatorID != invite.OperatorID {
		t.Fatalf("trusted browser could not sign in after restart: %v", err)
	}
	if err := restarted.RevokeOperator(ctx, invite.OperatorID); err != nil {
		t.Fatal(err)
	}
	if _, err := restarted.Authorize(ctx, signedIn.Credential); err == nil {
		t.Fatal("revocation retained an authenticated session")
	}
	if _, err := service.Authorize(ctx, first.session.Credential); err == nil {
		t.Fatal("revocation failed to invalidate another Controller's in-memory session")
	}
	if _, err := restarted.LoginPIN(ctx, first.browser, pin); err == nil {
		t.Fatal("revocation retained trusted browser sign-in")
	}
	if _, revision, err := store.Get(ctx, pinBrowserScope+opaqueTokenHash(first.browser)); err != nil || revision != 0 {
		t.Fatalf("revocation retained the persistent browser entry: revision=%d %v", revision, err)
	}
}

func TestPINThrottleDurablyReservesConcurrentAttemptsAndResets(t *testing.T) {
	ctx := t.Context()
	now := time.Now().UTC()
	clock := func() time.Time { return now }
	store := &memoryStore{items: make(map[string]memoryItem)}
	first, second := newPINTestService(t, store, clock), newPINTestService(t, store, clock)
	invite, err := first.IssueInvite(ctx, "Device operator", Grant{AllowResources: true})
	if err != nil {
		t.Fatal(err)
	}
	const goodPIN, wrongPIN = "00123456", "00123457"
	_, browser, err := first.EnrollPIN(ctx, invite.Secret, goodPIN)
	if err != nil {
		t.Fatal(err)
	}
	start := make(chan struct{})
	var calls sync.WaitGroup
	for i := range 8 {
		service := first
		if i%2 == 0 {
			service = second
		}
		calls.Go(func() {
			<-start
			if _, err := service.LoginPIN(ctx, browser, wrongPIN); err == nil {
				t.Error("wrong PIN created a session")
			}
		})
	}
	close(start)
	calls.Wait()
	user := pinTestOperator(t, store, invite.OperatorID)
	if user.PIN.Failures != 1 || !user.PIN.NextAttemptAt.Equal(now.Add(time.Second)) {
		t.Fatalf("concurrent requests reserved more than one attempt: %+v", user.PIN)
	}
	restarted := newPINTestService(t, store, clock)
	if _, err := restarted.LoginPIN(ctx, browser, goodPIN); err == nil {
		t.Fatal("a Controller restart bypassed the device cooldown")
	}
	now = now.Add(time.Second)
	if _, err := restarted.LoginPIN(ctx, browser, wrongPIN); err == nil {
		t.Fatal("second wrong PIN created a session")
	}
	user = pinTestOperator(t, store, invite.OperatorID)
	if user.PIN.Failures != 2 || !user.PIN.NextAttemptAt.Equal(now.Add(2*time.Second)) {
		t.Fatalf("second failure did not extend the cooldown: %+v", user.PIN)
	}
	now = user.PIN.NextAttemptAt
	if _, err := restarted.LoginPIN(ctx, browser, goodPIN); err != nil {
		t.Fatalf("trusted browser could not sign in after cooldown: %v", err)
	}
	user = pinTestOperator(t, store, invite.OperatorID)
	if user.PIN.Failures != 0 || !user.PIN.NextAttemptAt.IsZero() {
		t.Fatal("successful sign-in retained the failure throttle")
	}
	now = user.PIN.ExpiresAt
	if _, err := restarted.LoginPIN(ctx, browser, goodPIN); err == nil {
		t.Fatal("the 90-day browser expiration did not block sign-in")
	}
}

const inviteTenant = "tnt_01ARZ3NDEKTSV4RRFFQ69G5FAV"

func newPINTestService(t *testing.T, store Store, now func() time.Time) *Service {
	t.Helper()
	service, err := New(testOrigin, store, func(context.Context) ([]operatorchat.Host, error) { return nil, nil })
	if err != nil {
		t.Fatal(err)
	}
	service.now = now
	return service
}

func pinTestOperator(t *testing.T, store Store, id string) operator {
	t.Helper()
	user, revision, err := readRecord[operator](t.Context(), store, operatorKey(id))
	if err != nil || revision <= 0 || user.PIN == nil {
		t.Fatalf("could not read enrolled PIN operator: %v", err)
	}
	return user
}
