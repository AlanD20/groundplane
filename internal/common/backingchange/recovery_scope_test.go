package backingchange

import (
	"reflect"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
)

// QA BAK-22/23. Reusing the same Attach on two databases must preserve its
// unrelated access when one database is excluded from a replacement.
func TestReviewRecoveryScopeDistinguishesDatabaseRestoreAndInstanceReplacement(t *testing.T) {
	const app = "att_01ARZ3NDEKTSV4RRFFQ69G5FAV"
	const shared = "att_01ARZ3NDEKTSV4RRFFQ69G5FAW"
	const reports = "att_01ARZ3NDEKTSV4RRFFQ69G5FAX"
	input := RecoveryScopeInput{
		Operation: RestoreDatabase, SelectedDatabase: "app",
		Current: []CurrentRecoveryDatabase{
			{Name: "reports", ConsumerAttachIDs: []string{shared, reports}},
			{Name: "app", ConsumerAttachIDs: []string{shared, app, app}},
		},
		Archive: RecoveryInventory{Kind: DatabaseRecoveryInventory, Databases: []string{"app"}},
	}
	scope, err := ReviewRecoveryScope(input)
	if err != nil {
		t.Fatal(err)
	}
	want := []RecoveryDatabaseImpact{
		{
			Database:                  "app",
			Change:                    RestoreFromPoint,
			InCurrentInventory:        true,
			RetainedConsumerAttachIDs: []string{app, shared},
		},
		{
			Database:                  "reports",
			Change:                    KeepCurrent,
			InCurrentInventory:        true,
			RetainedConsumerAttachIDs: []string{shared, reports},
		},
	}
	if !reflect.DeepEqual(scope.Databases, want) {
		t.Fatalf("database restore changed another database's data or access: %+v", scope.Databases)
	}
	input.Operation = ReplaceWithDatabase
	scope, err = ReviewRecoveryScope(input)
	if err != nil {
		t.Fatal(err)
	}
	want[1].Change, want[1].RetainedConsumerAttachIDs, want[1].ExcludedConsumerAttachIDs = Remove, nil, []string{
		shared,
		reports,
	}
	if !reflect.DeepEqual(scope.Databases, want) {
		t.Fatalf("replacement scope lost retained access or hid exclusions: %+v", scope.Databases)
	}
	input.Current = input.Current[:1]
	scope, err = ReviewRecoveryScope(input)
	if err != nil || len(scope.Databases) != 2 || scope.Databases[0].InCurrentInventory ||
		len(scope.Databases[0].RetainedConsumerAttachIDs) != 0 {
		t.Fatalf("replacement of a missing primary invented consumer access: %+v, %v", scope, err)
	}
}

// QA BAK-22. Whole-instance restore must review the union of current and
// archived databases, and a changed current grant must invalidate approval.
func TestReviewRecoveryScopeBindsExactWholeInstanceBlastRadius(t *testing.T) {
	app, reports, additional := ids.New(ids.KindAttach), ids.New(ids.KindAttach), ids.New(ids.KindAttach)
	input := RecoveryScopeInput{
		Operation: RestoreInstance,
		Current: []CurrentRecoveryDatabase{
			{Name: "reports", ConsumerAttachIDs: []string{reports}},
			{Name: "app", ConsumerAttachIDs: []string{app}},
		},
		Archive: RecoveryInventory{Kind: InstanceRecoveryInventory, Databases: []string{"archive", "app"}},
	}
	scope, err := ReviewRecoveryScope(input)
	if err != nil {
		t.Fatal(err)
	}
	want := []RecoveryDatabaseImpact{
		{Database: "app", Change: RestoreFromPoint, InCurrentInventory: true, RetainedConsumerAttachIDs: []string{app}},
		{Database: "archive", Change: RestoreFromPoint},
		{Database: "reports", Change: Remove, InCurrentInventory: true, ExcludedConsumerAttachIDs: []string{reports}},
	}
	if !reflect.DeepEqual(scope.Databases, want) {
		t.Fatalf("unexpected whole-instance data or grant impact: %+v", scope.Databases)
	}
	id := ids.New(ids.KindPlan)
	reference, err := scope.Reference(id)
	if err != nil || reference.Validate() != nil {
		t.Fatalf("invalid scope reference: %+v, %v", reference, err)
	}
	input.Current[0], input.Current[1] = input.Current[1], input.Current[0]
	input.Archive.Databases[0], input.Archive.Databases[1] = input.Archive.Databases[1], input.Archive.Databases[0]
	reordered, err := ReviewRecoveryScope(input)
	if err != nil {
		t.Fatal(err)
	}
	rereference, err := reordered.Reference(id)
	if err != nil || reference != rereference {
		t.Fatalf("source ordering changed approval: %+v, %v", rereference, err)
	}
	input.Current[0].ConsumerAttachIDs = append(input.Current[0].ConsumerAttachIDs, additional)
	changed, err := ReviewRecoveryScope(input)
	if err != nil {
		t.Fatal(err)
	}
	changedReference, err := changed.Reference(id)
	if err != nil || changedReference == reference {
		t.Fatal("approval digest did not change when the selected database gained another consumer")
	}
	input.Archive.Databases = nil
	emptyPoint, err := ReviewRecoveryScope(input)
	if err != nil || len(emptyPoint.Databases) != 2 || emptyPoint.Databases[0].Change != Remove ||
		emptyPoint.Databases[1].Change != Remove {
		t.Fatalf("verified empty instance point concealed database exclusions: %+v, %v", emptyPoint, err)
	}
}

// QA BAK-23. Runtime changes carry every database forward, while a point for
// another database or of another kind cannot authorize a selective restore.
func TestReviewRecoveryScopeRejectsWrongOrAmbiguousAuthority(t *testing.T) {
	current := []CurrentRecoveryDatabase{{Name: "app"}, {Name: "reports"}}
	upgrade, err := ReviewRecoveryScope(RecoveryScopeInput{Operation: ChangeRuntime, Current: current})
	if err != nil || len(upgrade.Databases) != 2 || upgrade.Databases[0].Change != KeepCurrent ||
		upgrade.Databases[1].Change != KeepCurrent {
		t.Fatalf("runtime change did not keep current data: %+v, %v", upgrade, err)
	}
	for _, test := range []struct {
		name  string
		input RecoveryScopeInput
	}{
		{"wrong database", RecoveryScopeInput{Operation: RestoreDatabase, SelectedDatabase: "app", Current: current, Archive: RecoveryInventory{Kind: DatabaseRecoveryInventory, Databases: []string{"reports"}}}},
		{"wrong point kind", RecoveryScopeInput{Operation: RestoreDatabase, SelectedDatabase: "app", Current: current, Archive: RecoveryInventory{Kind: InstanceRecoveryInventory, Databases: []string{"app"}}}},
		{"extra archive database", RecoveryScopeInput{Operation: ReplaceWithDatabase, SelectedDatabase: "app", Current: current, Archive: RecoveryInventory{Kind: DatabaseRecoveryInventory, Databases: []string{"app", "reports"}}}},
		{"no current restore target", RecoveryScopeInput{Operation: RestoreDatabase, SelectedDatabase: "app", Archive: RecoveryInventory{Kind: DatabaseRecoveryInventory, Databases: []string{"app"}}}},
		{"duplicate current database", RecoveryScopeInput{Operation: ChangeRuntime, Current: []CurrentRecoveryDatabase{{Name: "app"}, {Name: "app"}}}},
		{"duplicate archived database", RecoveryScopeInput{Operation: RestoreInstance, Current: current, Archive: RecoveryInventory{Kind: InstanceRecoveryInventory, Databases: []string{"app", "app"}}}},
		{"unverified empty archive", RecoveryScopeInput{Operation: RestoreInstance, Current: current}},
		{"non-Attach consumer", RecoveryScopeInput{Operation: ChangeRuntime, Current: []CurrentRecoveryDatabase{{Name: "app", ConsumerAttachIDs: []string{ids.New(ids.KindService)}}}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			if review, err := ReviewRecoveryScope(test.input); err == nil || review.Databases != nil {
				t.Fatalf("wrong or ambiguous scope was reviewable: %+v, %v", review, err)
			}
		})
	}
}
