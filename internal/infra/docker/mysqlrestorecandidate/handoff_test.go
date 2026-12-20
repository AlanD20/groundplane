package mysqlrestorecandidate

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func TestHandoffRequiresDurableIntentAndExactCleanShutdown(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	executor, docker, commands := fixtureExecutor()
	request := fixtureRequest()
	bootstrap, approved := []byte(strings.Repeat("q", 43)), []byte("approved-'root\\password")
	launch, boot, err := executor.Prepare(ctx, request, bootstrap, docker.record)
	if err != nil {
		t.Fatal(err)
	}
	restored := RestoredEvidence{Boot: boot, LoaderContainerID: strings.Repeat("c", 64),
		CatalogInventorySHA256: request.ExpectedCatalogInventorySHA256, UserDatabases: 2}
	docker.log = "verified candidate running\n"
	const cleanLog = "1970-01-01T00:14:59.500000Z 11 [System] [MY-013172] [Server] Received SHUTDOWN from user root. Shutting down mysqld (Version: 8.4.11).\n" +
		"1970-01-01T00:14:59.600000Z 0 [System] [MY-010910] [Server] /usr/sbin/mysqld: Shutdown complete (mysqld 8.4.11)  MySQL Community Server - GPL.\n" +
		"1970-01-01T00:14:59.600010Z 0 [System] [MY-015016] [Server] MySQL Server - end.\n"
	var intent HandoffIntent
	rotated, durable, stopped := false, false, false
	commands.RunFunc = func(_ context.Context, options runner.RunCmdOpts) (runner.Result, error) {
		if strings.Contains(strings.Join(options.Args, " "), string(bootstrap)) ||
			strings.Contains(strings.Join(options.Args, " "), string(approved)) ||
			strings.Contains(strings.Join(options.Env, " "), string(bootstrap)) ||
			strings.Contains(strings.Join(options.Env, " "), string(approved)) {
			t.Fatal("handoff credential escaped stdin")
		}
		password, sql, _ := bytes.Cut(options.Stdin, []byte("\n"))
		switch slicesLast(options.Args) {
		case "root":
			if (rotated && bytes.Equal(password, approved)) || (!rotated && bytes.Equal(password, bootstrap)) {
				row := "8.4.11\t" + fixtureUUID + "\t2\troot@"
				return runner.Result{Stdout: []byte(row + "localhost\n" + row + "127.0.0.1\n")}, nil
			}
			return runner.Result{Stdout: []byte("denied\ndenied\n")}, nil
		case "rotate":
			if !durable || rotated || !bytes.Equal(password, bootstrap) ||
				bytes.Count(sql, []byte("approved-''root\\password")) != 2 {
				t.Fatal("credential was not correctly delivered for both accounts")
			}
			rotated = true
		case "seal":
			if !rotated || !bytes.Equal(password, approved) {
				t.Fatal("candidate was sealed with the wrong root authority")
			}
		case "stat":
			return runner.Result{Stdout: []byte("22 56789 999 999 750\n")}, nil
		case "shutdown":
			if !durable || !rotated || stopped || !bytes.Equal(password, approved) {
				t.Fatal("shutdown exceeded its recorded credential and runtime authority")
			}
			stopped, docker.stopped = true, true
			delete(docker.networkPeers, launch.ContainerID)
			docker.log += cleanLog
			return runner.Result{}, errs.New(errs.KindStateConflict, "engine exec closed")
		default:
			t.Fatal("unrecognized handoff operation")
		}
		return runner.Result{}, nil
	}

	failed := errs.New(errs.KindStateConflict, "checkpoint acknowledgement failed")
	useRoot := func(_ context.Context, scoped HandoffIntent, consume func([]byte) error) error {
		if !durable || scoped != intent {
			t.Fatal("serving root was requested before the durable handoff intent")
		}
		return consume(approved)
	}
	_, err = executor.PrepareHandoff(ctx, request, launch, restored, bootstrap,
		func(_ context.Context, value HandoffIntent) error {
			intent = value
			return failed
		}, useRoot)
	if err != failed || rotated || stopped {
		t.Fatalf("failed checkpoint changed credentials or affected shutdown: %v", err)
	}
	callCount := len(commands.Calls)
	if _, err := executor.ResumeHandoff(ctx, request, intent); err == nil || len(commands.Calls) != callCount {
		t.Fatal("resume reissued a command against an unconfirmed pending shutdown")
	}
	evidence, err := executor.PrepareHandoff(ctx, request, launch, restored, bootstrap,
		func(_ context.Context, value HandoffIntent) error {
			intent, durable = value, true
			return nil
		}, useRoot)
	if err != nil || !stopped || evidence.Intent != intent || evidence.FinishedAt.Unix() != 900 ||
		evidence.Intent.Storage.Inode != 56789 || !evidence.RequiresManagedVolumeTransfer {
		t.Fatalf("exact stopped candidate had no retained storage result: %+v %v", evidence, err)
	}
	recorded, err := json.Marshal(evidence)
	if err != nil || bytes.Contains(recorded, bootstrap) || bytes.Contains(recorded, approved) {
		t.Fatal("handoff receipt contains credential material")
	}
	replayed, err := executor.ResumeHandoff(ctx, request, intent)
	if err != nil || replayed != evidence {
		t.Fatalf("read-only reconciliation did not reproduce stopped handoff evidence: %+v %v", replayed, err)
	}
	docker.log = "altered candidate log\n" + cleanLog
	if _, err := executor.ResumeHandoff(ctx, request, intent); err == nil {
		t.Fatal("changed pre-shutdown evidence was accepted")
	}
	docker.log = "verified candidate running\n" + strings.Replace(cleanLog, "00:14:59", "00:01:00", 1)
	if _, err := executor.ResumeHandoff(ctx, request, intent); err == nil {
		t.Fatal("an engine shutdown from an earlier generation was accepted")
	}
	docker.log = "verified candidate running\n" + strings.Replace(cleanLog, "user root", "user <via user signal>", 1)
	if _, err := executor.ResumeHandoff(ctx, request, intent); err == nil {
		t.Fatal("an unrelated stop was accepted as an authenticated MySQL shutdown")
	}
	docker.log = "verified candidate running\n" + cleanLog
	docker.data.CreatedAt = "replacement-volume"
	if _, err := executor.ResumeHandoff(ctx, request, intent); err == nil {
		t.Fatal("replacement volume was accepted")
	}
}
