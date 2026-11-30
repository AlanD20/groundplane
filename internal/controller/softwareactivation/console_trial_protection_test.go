package softwareactivation

import (
	"testing"
	"time"

	upgrade "github.com/AlanD20/groundplane/internal/common/controllerupgrade"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/controllersoftware"
	activation "github.com/AlanD20/groundplane/internal/infra/etcd/softwareactivation"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestPairedConsoleProtectionRetiresOnlyExactCompletedAuthority(t *testing.T) {
	for _, test := range []struct {
		name      string
		protected bool
		wantError bool
	}{
		{name: "Controller settled, paired Console pending", protected: true},
		{name: "parent finished"},
		{name: "parent collected"},
		{name: "collection removed the activation owner"},
		{name: "parent absent while activation survives", wantError: true},
		{name: "foreign artifact", wantError: true},
		{name: "foreign native journal", wantError: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			store, journal, artifact, _ := pairedTrialFixture(t, true)
			switch test.name {
			case "parent finished":
				finishPairedTrialFixture(t, store, journal.TaskID, false)
			case "parent collected":
				delete(store.values, workqueue.TaskKey(journal.TaskID))
				delete(store.values, activation.Key(journal.TaskID))
			case "collection removed the activation owner":
				finishPairedTrialFixture(t, store, journal.TaskID, true)
				delete(store.values, activation.Key(journal.TaskID))
			case "parent absent while activation survives":
				delete(store.values, workqueue.TaskKey(journal.TaskID))
			case "foreign artifact":
				artifact.BundleSHA256 = string(upgrade.Hash([]byte("different Console archive")))
			case "foreign native journal":
				journal.PreviousController = upgrade.Hash([]byte("different Controller"))
			}
			queue, err := workqueue.NewRepository(store)
			if err != nil {
				t.Fatal(err)
			}
			records, err := activation.NewRepository(store)
			if err != nil {
				t.Fatal(err)
			}
			controller, err := controllersoftware.New(store)
			if err != nil {
				t.Fatal(err)
			}
			service := &Service{queue: queue, records: records, controllerRecords: controller}
			protected, err := service.PairedConsoleProtected(t.Context(), journal, artifact)
			if (err != nil) != test.wantError || protected != test.protected {
				t.Fatalf("protected = %v, err = %v, want protected = %v, error = %v",
					protected, err, test.protected, test.wantError)
			}
		})
	}
}

func finishPairedTrialFixture(t *testing.T, store *pairedTrialStore, taskID string, collecting bool) {
	t.Helper()
	taskKey, activationKey := workqueue.TaskKey(taskID), activation.Key(taskID)
	taskValue, activationValue := store.values[taskKey], store.values[activationKey]
	task, err := workqueue.DecodeTask(taskValue.Value)
	if err != nil {
		t.Fatal(err)
	}
	record, err := activation.Decode(activationValue.Value)
	if err != nil {
		t.Fatal(err)
	}
	finished := task.UpdatedAt.Add(time.Minute)
	retainUntil := finished.Add(time.Hour)
	task.UpdatedAt, task.FinishedAt, task.RetainUntil = finished, &finished, &retainUntil
	task.Outcome = workexecution.Succeeded
	task.Progress = workexecution.Progress{Succeeded: task.ExpectedItems}
	if collecting {
		task.CollectionStartedAt, task.UpdatedAt = &retainUntil, retainUntil
	}
	record.UpdatedAt = finished
	record.Progress.Phase = activation.PhaseCompleted
	record.Progress.ControllerApplied, record.Progress.AgentApplied, record.Progress.ConsoleApplied = true, true, true
	taskValue.Value, err = workqueue.EncodeTask(task)
	if err != nil {
		t.Fatal(err)
	}
	activationValue.Value, err = activation.Encode(record)
	if err != nil {
		t.Fatal(err)
	}
	store.values[taskKey], store.values[activationKey] = taskValue, activationValue
}
