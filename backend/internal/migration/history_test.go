package migration

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/openeverest/plugin-migrations/backend/internal/engine"
	"github.com/openeverest/plugin-migrations/backend/internal/engine/pcsm"
	"github.com/openeverest/plugin-migrations/backend/internal/everest"
)

type statusInterceptController struct {
	engine.Controller
	status func(context.Context) (engine.Status, error)
}

func (c statusInterceptController) Status(ctx context.Context) (engine.Status, error) {
	return c.status(ctx)
}

func TestCompletedHistorySurvivesRestartWithoutWorkerOrEngine(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	if _, err := h.service.Create(ctx, "jwt", externalRequest()); err != nil {
		t.Fatal(err)
	}
	h.service.Reconcile(ctx)
	h.controller.status = completedObservation().status
	h.service.Reconcile(ctx)
	saved, err := h.store.Get(ctx, "mig-1")
	if err != nil || saved.Completion == nil {
		t.Fatalf("completion not captured: %+v, %v", saved, err)
	}
	statusCalls, syncCalls := h.controller.statusCalls, h.workloads.syncCalls.Load()
	h.controller.err = errors.New("worker unavailable")
	h.workloads.state = WorkerState{Failed: true, Message: "worker unavailable"}
	disabled, err := engine.NewRegistry(engine.Registration{
		Engine: pcsm.New(), Runner: engine.RunnerConfig{Image: "pcsm", ImagePullPolicy: "IfNotPresent"},
	})
	if err != nil {
		t.Fatal(err)
	}
	restarted := NewService(disabled, h.store, h.workloads, h.everest, h.secrets)
	restarted.now = func() time.Time { t.Fatal("completed history used the live clock"); return time.Time{} }
	view, err := restarted.Get(ctx, "jwt", "mig-1")
	if err != nil || view.Phase != engine.PhaseCompleted || view.Message != saved.Completion.Message ||
		view.Error != "" || !reflect.DeepEqual(view.Progress, saved.Completion.Progress) ||
		view.ObservedAt == nil || !view.ObservedAt.Equal(saved.Completion.CompletedAt) ||
		view.CompletedAt == nil || !view.CompletedAt.Equal(saved.Completion.CompletedAt) ||
		!reflect.DeepEqual(view.AllowedActions, []Action{ActionDelete}) {
		t.Fatalf("restarted view = %+v, %v", view, err)
	}
	restarted.storeObservation("mig-1", observation{status: engine.Status{Phase: engine.PhaseFailed}})
	list, err := restarted.List(ctx, "jwt")
	if err != nil || len(list) != 1 || !reflect.DeepEqual(list[0], view) {
		t.Fatalf("stale cache overrode completion: %+v, %v", list, err)
	}
	restarted.Reconcile(ctx)
	if _, err := restarted.Act(ctx, "jwt", "mig-1", ActionResume); KindOf(err) != KindConflict {
		t.Fatalf("completed action = %v", err)
	}
	if h.controller.statusCalls != statusCalls || h.workloads.syncCalls.Load() != syncCalls {
		t.Fatal("completed history contacted its worker")
	}
	*view.Progress.LastReplicatedAt = view.ObservedAt.Add(time.Hour)
	again, err := restarted.Get(ctx, "jwt", "mig-1")
	if err != nil || !reflect.DeepEqual(again.Progress, saved.Completion.Progress) {
		t.Fatalf("view mutation changed history: %+v, %v", again, err)
	}
	if _, err := h.service.Create(ctx, "jwt", externalRequest()); KindOf(err) != KindConflict {
		t.Fatalf("completed non-PCSM record must still reserve destination: %v", err)
	}
	h.everest.denied["shop/orders"] = everest.ErrForbidden
	if _, err := restarted.Get(ctx, "jwt", "mig-1"); KindOf(err) != KindNotFound {
		t.Fatalf("history bypassed access check: %v", err)
	}
	if list, err := restarted.List(ctx, "jwt"); err != nil || len(list) != 0 {
		t.Fatalf("inaccessible history listed: %+v, %v", list, err)
	}
}

func TestCreateRejectsReuseAcrossEngines(t *testing.T) {
	for _, test := range []struct {
		existing, requested string
	}{
		{existing: pcsm.ID, requested: "fake"},
		{existing: "fake", requested: pcsm.ID},
	} {
		t.Run(test.existing+"-to-"+test.requested, func(t *testing.T) {
			h := newHarnessForEngine(t, test.requested)
			ctx := context.Background()
			request := externalRequest()
			request.Engine = test.requested
			_, err := h.store.Create(ctx, Record{
				ID: "mig-earlier", Name: "earlier-run", Engine: test.existing,
				Target:     Endpoint{Type: EndpointInstance, K8sCluster: "main", Namespace: "shop", Name: "orders"},
				Completion: &Completion{CompletedAt: h.service.now()},
			})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := h.service.Create(ctx, "jwt", request); KindOf(err) != KindConflict {
				t.Fatalf("completed migration from another engine released destination: %v", err)
			}
		})
	}
}

func TestGetCapturesCompletionAndSkipsLaterWorkerCalls(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	if _, err := h.service.Create(ctx, "jwt", externalRequest()); err != nil {
		t.Fatal(err)
	}
	h.controller.status = completedObservation().status
	first, err := h.service.Get(ctx, "jwt", "mig-1")
	if err != nil {
		t.Fatal(err)
	}
	record, _ := h.store.Get(ctx, "mig-1")
	if record.Completion == nil {
		t.Fatal("Get did not persist completion")
	}
	h.controller.err = errors.New("worker disappeared")
	again, err := h.service.Get(ctx, "jwt", "mig-1")
	if err != nil || !reflect.DeepEqual(again, first) || h.controller.statusCalls != 1 || h.workloads.syncCalls.Load() != 1 {
		t.Fatalf("history still depends on worker: %+v, %v", again, err)
	}
}

func TestCompletionTimestampRecordsWhenWorkerReportsCompletion(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	if _, err := h.service.Create(ctx, "jwt", externalRequest()); err != nil {
		t.Fatal(err)
	}
	pollStartedAt := h.service.now()
	statusReceivedAt := pollStartedAt.Add(4 * time.Second)
	now := pollStartedAt
	h.service.now = func() time.Time { return now }
	h.engine.controller = statusInterceptController{Controller: h.controller, status: func(context.Context) (engine.Status, error) {
		now = statusReceivedAt
		return completedObservation().status, nil
	}}

	view, err := h.service.Get(ctx, "jwt", "mig-1")
	if err != nil {
		t.Fatal(err)
	}
	record, err := h.store.Get(ctx, "mig-1")
	if err != nil {
		t.Fatal(err)
	}
	if record.Completion == nil || !record.Completion.CompletedAt.Equal(statusReceivedAt) {
		t.Fatalf("saved completion = %+v, want timestamp %s", record.Completion, statusReceivedAt)
	}
	if view.CompletedAt == nil || !view.CompletedAt.Equal(statusReceivedAt) ||
		view.ObservedAt == nil || !view.ObservedAt.Equal(statusReceivedAt) {
		t.Fatalf("completion view = %+v, want timestamps %s", view, statusReceivedAt)
	}
}

func TestCompletionSaveFailureNeverCachesFinalHistory(t *testing.T) {
	h := newHarnessForEngine(t, pcsm.ID)
	ctx := context.Background()
	request := externalRequest()
	request.Engine = pcsm.ID
	if _, err := h.service.Create(ctx, "jwt", request); err != nil {
		t.Fatal(err)
	}
	h.controller.status = completedObservation().status
	h.service.store = updateInterceptStore{Store: h.store, update: func(context.Context, Record) (Record, error) {
		return Record{}, errors.New("storage unavailable")
	}}
	h.workloads.retire = func(context.Context, Record) error {
		t.Fatal("reconciliation attempted to delete a worker with an unsaved completion")
		return nil
	}
	if _, err := h.service.Get(ctx, "jwt", "mig-1"); KindOf(err) != KindUnavailable {
		t.Fatalf("save failure = %v", err)
	}
	h.service.Reconcile(ctx)
	list, err := h.service.List(ctx, "jwt")
	if err != nil || len(list) != 1 || list[0].Phase == engine.PhaseCompleted {
		t.Fatalf("uncommitted completion presented as history: %+v, %v", list, err)
	}
	record, _ := h.store.Get(ctx, "mig-1")
	if record.Completion != nil {
		t.Fatal("failed write changed persisted record")
	}
	h.service.store = h.store
	view, err := h.service.Get(ctx, "jwt", "mig-1")
	if err != nil || view.Phase != engine.PhaseCompleted {
		t.Fatalf("completion was not retried: %+v, %v", view, err)
	}
}

func TestAcceptedCutoverDoesNotFailOrReplayOnCompletionSaveFailure(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	if _, err := h.service.Create(ctx, "jwt", externalRequest()); err != nil {
		t.Fatal(err)
	}
	calls := 0
	h.engine.controller = statusInterceptController{Controller: h.controller, status: func(context.Context) (engine.Status, error) {
		calls++
		if calls == 1 {
			return engine.Status{Phase: engine.PhaseReplicating, Progress: engine.Progress{ReadyForCutover: true}}, nil
		}
		return completedObservation().status, nil
	}}
	h.service.store = updateInterceptStore{Store: h.store, update: func(ctx context.Context, record Record) (Record, error) {
		if record.Completion != nil {
			return Record{}, errors.New("storage unavailable")
		}
		return h.store.Update(ctx, record)
	}}
	view, err := h.service.Act(ctx, "jwt", "mig-1", ActionCutover)
	if err != nil || view.Phase != engine.PhaseUnknown || !strings.Contains(view.Message, "cutover request was accepted") ||
		!reflect.DeepEqual(h.controller.actions, []string{"cutover"}) {
		t.Fatalf("accepted command misreported: %+v, %v, actions %v", view, err, h.controller.actions)
	}
	record, _ := h.store.Get(ctx, "mig-1")
	if record.CutoverRequestedAt == nil || record.Completion != nil {
		t.Fatalf("accepted cutover timestamp/result = %+v", record)
	}
	h.service.store = h.store
	view, err = h.service.Get(ctx, "jwt", "mig-1")
	if err != nil || view.Phase != engine.PhaseCompleted || len(h.controller.actions) != 1 {
		t.Fatalf("read retry replayed command: %+v, %v", view, err)
	}
}

func TestNoncompletedMigrationsKeepLiveStatus(t *testing.T) {
	for _, phase := range []engine.Phase{engine.PhaseStarting, engine.PhaseFullLoad, engine.PhaseCatchingUp,
		engine.PhaseReplicating, engine.PhasePaused, engine.PhaseFinalizing, engine.PhaseFailed, engine.PhaseUnknown} {
		t.Run(string(phase), func(t *testing.T) {
			h := newHarness(t)
			ctx := context.Background()
			if _, err := h.service.Create(ctx, "jwt", externalRequest()); err != nil {
				t.Fatal(err)
			}
			h.controller.status = engine.Status{Phase: phase, Message: "live status"}
			before, _ := h.store.Get(ctx, "mig-1")
			view, err := h.service.Get(ctx, "jwt", "mig-1")
			after, _ := h.store.Get(ctx, "mig-1")
			if err != nil || view.Phase != phase || view.Message != "live status" ||
				view.CompletedAt != nil ||
				after.Completion != nil || after.ResourceVersion != before.ResourceVersion {
				t.Fatalf("active behavior changed: %+v, %+v, %v", view, after, err)
			}
		})
	}
}

func TestInvalidCompletionStaysVisibleWithoutWorkerAccess(t *testing.T) {
	h := newHarnessForEngine(t, pcsm.ID)
	ctx := context.Background()
	request := externalRequest()
	request.Engine = pcsm.ID
	if _, err := h.service.Create(ctx, "jwt", request); err != nil {
		t.Fatal(err)
	}
	record, _ := h.store.Get(ctx, "mig-1")
	record.Completion = &Completion{}
	if _, err := h.store.Update(ctx, record); err != nil {
		t.Fatal(err)
	}
	h.workloads.retire = func(context.Context, Record) error {
		t.Fatal("invalid completion triggered worker deletion")
		return nil
	}
	view, err := h.service.Get(ctx, "jwt", "mig-1")
	if err != nil || view.Phase != engine.PhaseUnknown || view.Error == "" || view.CompletedAt != nil {
		t.Fatalf("invalid snapshot trusted: %+v, %v", view, err)
	}
	list, err := h.service.List(ctx, "jwt")
	if err != nil || len(list) != 1 || list[0].Phase != engine.PhaseUnknown {
		t.Fatalf("invalid result hidden: %+v, %v", list, err)
	}
	h.service.Reconcile(ctx)
	if h.controller.statusCalls != 0 || h.workloads.syncCalls.Load() != 0 {
		t.Fatal("invalid snapshot triggered live worker operations")
	}
	if _, err := h.service.Create(ctx, "jwt", request); KindOf(err) != KindConflict {
		t.Fatalf("invalid result released destination: %v", err)
	}
}

func TestReconcileRetiresWorkerAndRetriesWithoutLosingCompletion(t *testing.T) {
	h := newHarnessForEngine(t, pcsm.ID)
	ctx := context.Background()
	request := externalRequest()
	request.Engine = pcsm.ID
	if _, err := h.service.Create(ctx, "jwt", request); err != nil {
		t.Fatal(err)
	}
	h.service.Reconcile(ctx)

	attempts := 0
	h.workloads.retire = func(ctx context.Context, record Record) error {
		attempts++
		saved, err := h.store.Get(ctx, record.ID)
		if err != nil || saved.Completion == nil || !reflect.DeepEqual(saved.Completion, record.Completion) {
			t.Fatalf("worker deletion before durable completion: %+v, %v", saved, err)
		}
		if attempts == 1 {
			return errors.New("Kubernetes temporarily unavailable")
		}
		return nil
	}

	h.controller.status = engine.Status{Phase: engine.PhaseFailed}
	h.service.Reconcile(ctx)
	if attempts != 0 {
		t.Fatal("failed migration was retired")
	}

	h.controller.status = completedObservation().status
	h.service.Reconcile(ctx)
	if attempts != 1 {
		t.Fatalf("worker deletion attempts = %d, want 1", attempts)
	}
	before, err := h.service.Get(ctx, "jwt", "mig-1")
	if err != nil || before.Phase != engine.PhaseCompleted || before.CompletedAt == nil {
		t.Fatalf("deployment delete failure hid completed result: %+v, %v", before, err)
	}
	h.service.Reconcile(ctx)
	after, err := h.service.Get(ctx, "jwt", "mig-1")
	if err != nil || attempts != 2 || !reflect.DeepEqual(before, after) {
		t.Fatalf("retirement retry = %d attempts, %+v, %v", attempts, after, err)
	}
}

func TestDeleteCompletedPCSMAfterTargetReuseCleansOnlyOldIdentity(t *testing.T) {
	h := newHarnessForEngine(t, pcsm.ID)
	ctx := context.Background()
	request := externalRequest()
	request.Engine = pcsm.ID
	first, err := h.service.Create(ctx, "jwt", request)
	if err != nil {
		t.Fatal(err)
	}
	h.service.Reconcile(ctx)
	h.controller.status = completedObservation().status
	h.service.Reconcile(ctx)

	second, err := h.service.Create(ctx, "jwt", request)
	if err != nil {
		t.Fatalf("reuse completed target: %v", err)
	}
	h.engine.teardown = &teardownController{fakeController: h.controller, err: errors.New("retired worker unavailable")}
	h.engine.cleanupErr = errors.New("target unavailable")
	if err := h.service.Delete(ctx, "jwt", first.ID, false); KindOf(err) != KindUnavailable {
		t.Fatalf("scoped identity cleanup failure: %v", err)
	}
	if _, err := h.store.Get(ctx, first.ID); err != nil {
		t.Fatalf("record lost before identity cleanup could be retried: %v", err)
	}

	h.engine.cleanupErr = nil
	if err := h.service.Delete(ctx, "jwt", first.ID, false); err != nil {
		t.Fatalf("delete archived migration: %v", err)
	}
	if h.engine.teardown.calls != 0 || h.engine.cleanupCalls != 2 || h.engine.cleanedID != first.ID {
		t.Fatalf("worker teardown calls=%d, identity cleanup calls=%d, cleaned identity=%s", h.engine.teardown.calls, h.engine.cleanupCalls, h.engine.cleanedID)
	}
	if _, err := h.store.Get(ctx, first.ID); KindOf(err) != KindNotFound {
		t.Fatalf("archived record remains: %v", err)
	}
	if _, err := h.store.Get(ctx, second.ID); err != nil {
		t.Fatalf("replacement record lost: %v", err)
	}
}

func TestCompletedNonPCSMWorkerRemainsAvailableForTeardown(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	h.engine.teardown = &teardownController{fakeController: h.controller}
	if _, err := h.service.Create(ctx, "jwt", externalRequest()); err != nil {
		t.Fatal(err)
	}
	h.service.Reconcile(ctx)
	h.controller.status = completedObservation().status
	h.workloads.retire = func(context.Context, Record) error {
		t.Fatal("reconciliation tried to retire a non-PCSM worker")
		return nil
	}
	h.service.Reconcile(ctx)
	view, err := h.service.Get(ctx, "jwt", "mig-1")
	if err != nil || view.Phase != engine.PhaseCompleted || view.CompletedAt == nil {
		t.Fatalf("non-PCSM completion = %+v, %v", view, err)
	}
	if err := h.service.Delete(ctx, "jwt", "mig-1", false); err != nil || h.engine.teardown.calls != 1 {
		t.Fatalf("completed history deletion: %d worker calls, %v", h.engine.teardown.calls, err)
	}
}

func newConcurrentHistoryHarness(t *testing.T) *harness {
	t.Helper()
	h := newHarness(t)
	if _, err := h.service.Create(context.Background(), "jwt", externalRequest()); err != nil {
		t.Fatal(err)
	}
	h.service.now = time.Now
	return h
}

func TestConcurrentCompletedReadsKeepFirstResult(t *testing.T) {
	h := newConcurrentHistoryHarness(t)
	h.controller.status = completedObservation().status
	ctx := context.Background()
	start := make(chan struct{})
	type result struct {
		view View
		err  error
	}
	results := make(chan result, 16)
	var wg sync.WaitGroup
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			view, err := h.service.Get(ctx, "jwt", "mig-1")
			results <- result{view, err}
		}()
	}
	close(start)
	wg.Wait()
	close(results)
	stored, err := h.store.Get(ctx, "mig-1")
	if err != nil || stored.Completion == nil {
		t.Fatalf("no durable result: %+v, %v", stored, err)
	}
	for result := range results {
		if result.err != nil || result.view.Phase != engine.PhaseCompleted ||
			result.view.CompletedAt == nil || !result.view.CompletedAt.Equal(stored.Completion.CompletedAt) ||
			!reflect.DeepEqual(result.view.Progress, stored.Completion.Progress) {
			t.Fatalf("concurrent read disagrees with saved result: %+v, %v", result.view, result.err)
		}
	}
}

func TestLateObservationDoesNotReplaceCompletedHistory(t *testing.T) {
	h := newConcurrentHistoryHarness(t)
	ctx := context.Background()
	entered, release := make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	h.engine.controller = statusInterceptController{Controller: h.controller, status: func(context.Context) (engine.Status, error) {
		if calls.Add(1) == 1 {
			close(entered)
			<-release
			return engine.Status{Phase: engine.PhaseReplicating}, nil
		}
		return completedObservation().status, nil
	}}
	oldDone := make(chan error, 1)
	go func() { _, err := h.service.Get(ctx, "jwt", "mig-1"); oldDone <- err }()
	<-entered
	final, err := h.service.Get(ctx, "jwt", "mig-1")
	if err != nil || final.Phase != engine.PhaseCompleted {
		close(release)
		t.Fatalf("completion capture = %+v, %v", final, err)
	}
	close(release)
	if err := <-oldDone; err != nil {
		t.Fatal(err)
	}
	list, err := h.service.List(ctx, "jwt")
	if err != nil || len(list) != 1 || !reflect.DeepEqual(list[0], final) {
		t.Fatalf("late observation replaced saved history: %+v, %v", list, err)
	}
	again, err := h.service.Get(ctx, "jwt", "mig-1")
	if err != nil || !reflect.DeepEqual(again, final) || calls.Load() != 2 {
		t.Fatalf("fresh history read consulted worker: %+v, %v, calls=%d", again, err, calls.Load())
	}
}

func TestDeleteDuringCompletionDoesNotRecreateMigration(t *testing.T) {
	h := newConcurrentHistoryHarness(t)
	ctx := context.Background()
	entered, release := make(chan struct{}), make(chan struct{})
	h.engine.controller = statusInterceptController{Controller: h.controller, status: func(context.Context) (engine.Status, error) {
		close(entered)
		<-release
		return completedObservation().status, nil
	}}
	readDone := make(chan error, 1)
	go func() { _, err := h.service.Get(ctx, "jwt", "mig-1"); readDone <- err }()
	<-entered
	if err := h.service.Delete(ctx, "jwt", "mig-1", false); err != nil {
		close(release)
		t.Fatal(err)
	}
	close(release)
	if err := <-readDone; KindOf(err) != KindNotFound {
		t.Fatalf("late capture after deletion: %v", err)
	}
	if record, err := h.store.Get(ctx, "mig-1"); KindOf(err) != KindNotFound {
		t.Fatalf("deleted record recreated: %+v, %v", record, err)
	}
	if list, err := h.service.List(ctx, "jwt"); err != nil || len(list) != 0 {
		t.Fatalf("deleted history visible: %+v, %v", list, err)
	}
}
