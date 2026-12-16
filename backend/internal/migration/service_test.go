package migration

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/openeverest/plugin-migrations/backend/internal/engine"
	"github.com/openeverest/plugin-migrations/backend/internal/everest"
)

// --- fakes -----------------------------------------------------------------

type memoryStore struct {
	mu      sync.Mutex
	records map[string]Record
	version int
}

func newMemoryStore() *memoryStore { return &memoryStore{records: map[string]Record{}} }

func cloneRecord(record Record) Record {
	record.Options = slices.Clone(record.Options)
	if record.StartedAt != nil {
		at := *record.StartedAt
		record.StartedAt = &at
	}
	if record.CutoverRequestedAt != nil {
		at := *record.CutoverRequestedAt
		record.CutoverRequestedAt = &at
	}
	if record.BackupStorage != nil {
		storage := *record.BackupStorage
		record.BackupStorage = &storage
	}
	if record.Completion != nil {
		completion := *record.Completion
		completion.Progress = cloneProgress(completion.Progress)
		record.Completion = &completion
	}
	return record
}

func (m *memoryStore) Create(_ context.Context, record Record) (Record, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, exists := m.records[record.ID]; exists {
		return Record{}, newError(KindConflict, "exists")
	}
	m.version++
	record.ResourceVersion = fmt.Sprint(m.version)
	m.records[record.ID] = cloneRecord(record)
	return cloneRecord(record), nil
}

func (m *memoryStore) Get(_ context.Context, id string) (Record, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	record, ok := m.records[id]
	if !ok {
		return Record{}, newError(KindNotFound, "migration not found")
	}
	return cloneRecord(record), nil
}

func (m *memoryStore) List(context.Context) ([]Record, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	records := make([]Record, 0, len(m.records))
	for _, record := range m.records {
		records = append(records, cloneRecord(record))
	}
	return records, nil
}

func (m *memoryStore) Update(_ context.Context, record Record) (Record, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	current, exists := m.records[record.ID]
	if !exists {
		return Record{}, newError(KindNotFound, "migration not found")
	}
	if current.ResourceVersion != record.ResourceVersion {
		return Record{}, newError(KindConflict, "stale")
	}
	m.version++
	record.ResourceVersion = fmt.Sprint(m.version)
	m.records[record.ID] = cloneRecord(record)
	return cloneRecord(record), nil
}

func (m *memoryStore) Delete(_ context.Context, id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.records, id)
	return nil
}

type fakeWorkloads struct {
	applied    map[string]engine.WorkerSpec
	state      WorkerState
	applyErr   error
	targetBusy bool
	syncCalls  atomic.Int32
	retire     func(context.Context, Record) error
}

func (f *fakeWorkloads) Apply(_ context.Context, record Record, worker engine.WorkerSpec) error {
	if f.applyErr != nil {
		return f.applyErr
	}
	f.applied[record.ID] = worker
	return nil
}
func (f *fakeWorkloads) Sync(context.Context, string) (WorkerState, error) {
	f.syncCalls.Add(1)
	return f.state, nil
}
func (f *fakeWorkloads) Retire(ctx context.Context, record Record) error {
	if f.retire == nil {
		return nil
	}
	return f.retire(ctx, record)
}
func (f *fakeWorkloads) BaseURL(id string, port int32) string {
	return fmt.Sprintf("http://%s:%d", id, port)
}
func (f *fakeWorkloads) TargetHasWorkloads(context.Context, everest.InstanceRef) (bool, error) {
	return f.targetBusy, nil
}

type fakeEverest struct {
	mu          sync.Mutex
	connections map[string]everest.ConnectionDetails
	// denied instances fail both access checks and connection reads.
	denied   map[string]error
	storages map[string]everest.BackupStorageSpec
	calls    []string
}

func (f *fakeEverest) GetBackupStorage(_ context.Context, _ string, ref everest.BackupStorageRef) (everest.BackupStorageSpec, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, "storage:"+ref.Namespace+"/"+ref.Name)
	if err := f.denied["storage:"+ref.Namespace+"/"+ref.Name]; err != nil {
		return everest.BackupStorageSpec{}, err
	}
	spec, ok := f.storages[ref.Namespace+"/"+ref.Name]
	if !ok {
		return everest.BackupStorageSpec{}, everest.ErrNotFound
	}
	return spec, nil
}

type fakeSecrets struct {
	secrets map[string]map[string][]byte
	reads   []string
}

func (f *fakeSecrets) ReadSecret(_ context.Context, namespace, name string) (map[string][]byte, error) {
	f.reads = append(f.reads, namespace+"/"+name)
	data, ok := f.secrets[namespace+"/"+name]
	if !ok {
		return nil, errors.New("not found")
	}
	return data, nil
}

func refKey(ref everest.InstanceRef) string { return ref.Namespace + "/" + ref.Name }

func (f *fakeEverest) GetConnection(_ context.Context, token string, ref everest.InstanceRef) (everest.ConnectionDetails, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, "connection:"+refKey(ref))
	if token == "" {
		return everest.ConnectionDetails{}, everest.ErrUnauthorized
	}
	if err := f.denied[refKey(ref)]; err != nil {
		return everest.ConnectionDetails{}, err
	}
	details, ok := f.connections[refKey(ref)]
	if !ok {
		return everest.ConnectionDetails{}, everest.ErrNotFound
	}
	return details, nil
}

func (f *fakeEverest) CheckAccess(_ context.Context, _ string, ref everest.InstanceRef) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, "access:"+refKey(ref))
	if err := f.denied[refKey(ref)]; err != nil {
		return err
	}
	if _, ok := f.connections[refKey(ref)]; !ok {
		return everest.ErrNotFound
	}
	return nil
}

type fakeController struct {
	mu          sync.Mutex
	status      engine.Status
	err         error
	actions     []string
	statusCalls int
}

func (c *fakeController) record(action string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.actions = append(c.actions, action)
	return c.err
}
func (c *fakeController) Start(_ context.Context, options json.RawMessage) error {
	return c.record("start:" + string(options))
}
func (c *fakeController) Status(context.Context) (engine.Status, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.statusCalls++
	return c.status, nil
}
func (c *fakeController) Pause(context.Context) error   { return c.record("pause") }
func (c *fakeController) Resume(context.Context) error  { return c.record("resume") }
func (c *fakeController) Cutover(context.Context) error { return c.record("cutover") }

// teardownController is a controller whose engine leaves state behind.
type teardownController struct {
	*fakeController
	err   error
	calls int
}

func (c *teardownController) Teardown(context.Context) error {
	c.calls++
	return c.err
}

type fakeEngine struct {
	id           string
	controller   engine.Controller
	prepareErr   error
	prepareErrAt int
	prepareCalls int
	// needsStorage makes the engine require a backup storage.
	needsStorage bool
	prepared     engine.PrepareInput
	// teardown, when set, makes the controller an engine.Teardowner.
	teardown *teardownController
	// target credentials exercise the optional engine provisioner lifecycle.
	scopedTarget   bool
	provisionErr   error
	cleanupErr     error
	provisionCalls int
	cleanupCalls   int
	cleanedID      string
	cleanedConn    engine.Connection
}

func (e *fakeEngine) ID() string {
	if e.id != "" {
		return e.id
	}
	return "fake"
}
func (e *fakeEngine) Describe() engine.Descriptor {
	return engine.Descriptor{ID: e.ID(), SourceDatabaseTypes: []string{"mongodb"}, TargetDatabaseTypes: []string{"mongodb"}, TargetProviders: []string{"psmdb"}, CanPause: true,
		RequiresBackupStorage: e.needsStorage}
}
func (e *fakeEngine) Supports(source, target engine.EndpointInfo) bool {
	return source.DatabaseType == "mongodb" && target.DatabaseType == "mongodb"
}
func (e *fakeEngine) Prepare(input engine.PrepareInput) (engine.Prepared, error) {
	e.prepared = input
	e.prepareCalls++
	if (e.prepareErr != nil && e.prepareErrAt == 0) ||
		(e.prepareErr != nil && e.prepareErrAt == e.prepareCalls) {
		return engine.Prepared{}, e.prepareErr
	}
	return engine.Prepared{
		Worker:        engine.WorkerSpec{Port: 2242, SecretData: map[string][]byte{"source": []byte(input.SourceConn.URI)}},
		Snapshot:      json.RawMessage(`{"effective":true}`),
		SourceDisplay: "db1:27017",
	}, nil
}
func (e *fakeEngine) Controller(string) engine.Controller {
	if e.teardown != nil {
		return e.teardown
	}
	return e.controller
}

func (e *fakeEngine) TargetCredentialsEnabled() bool {
	return e.scopedTarget
}

func (e *fakeEngine) ProvisionTargetConnection(
	_ context.Context,
	migrationID string,
	_ engine.TargetInstance,
	connection engine.Connection,
) (engine.Connection, error) {
	e.provisionCalls++
	if e.provisionErr != nil {
		return engine.Connection{}, e.provisionErr
	}
	connection.Username = "migration-" + migrationID
	connection.Password = "migration-password"
	return connection, nil
}

func (e *fakeEngine) CleanupTargetConnection(
	_ context.Context,
	migrationID string,
	_ engine.TargetInstance,
	connection engine.Connection,
) error {
	e.cleanupCalls++
	e.cleanedID = migrationID
	e.cleanedConn = connection
	return e.cleanupErr
}

type harness struct {
	service    *Service
	store      *memoryStore
	workloads  *fakeWorkloads
	everest    *fakeEverest
	controller *fakeController
	engine     *fakeEngine
	secrets    *fakeSecrets
}

func newHarness(t *testing.T) *harness {
	return newHarnessForEngine(t, "fake")
}

func newHarnessForEngine(t *testing.T, engineID string) *harness {
	t.Helper()
	controller := &fakeController{status: engine.Status{Phase: engine.PhaseStarting, Idle: true}}
	fake := &fakeEngine{id: engineID, controller: controller, scopedTarget: true}
	registry, err := engine.NewRegistry(engine.Registration{Engine: fake, Runner: engine.RunnerConfig{Image: "img:1", ImagePullPolicy: "IfNotPresent"}})
	if err != nil {
		t.Fatal(err)
	}
	h := &harness{
		store:      newMemoryStore(),
		workloads:  &fakeWorkloads{applied: map[string]engine.WorkerSpec{}, state: WorkerState{Ready: true}},
		everest:    &fakeEverest{connections: map[string]everest.ConnectionDetails{}, denied: map[string]error{}},
		controller: controller,
		engine:     fake,
		secrets:    &fakeSecrets{secrets: map[string]map[string][]byte{}},
	}
	h.everest.connections["shop/orders"] = everest.ConnectionDetails{Type: "mongodb", Provider: "psmdb", URI: "mongodb://admin:pw@orders/admin"}
	h.everest.connections["shop/legacy"] = everest.ConnectionDetails{Type: "mongodb", Provider: "psmdb", URI: "mongodb://admin:pw@legacy/admin"}
	h.service = NewService(registry, h.store, h.workloads, h.everest, h.secrets)
	ids := 0
	h.service.newID = func() string { ids++; return fmt.Sprintf("mig-%d", ids) }
	clock := time.Date(2026, 11, 3, 10, 0, 0, 0, time.UTC)
	h.service.now = func() time.Time { clock = clock.Add(time.Second); return clock }
	return h
}

func externalRequest() CreateRequest {
	return CreateRequest{
		Name: "orders-into-everest", Engine: "fake",
		Source:  EndpointRequest{Type: EndpointExternal, URI: "mongodb://app:s3cret@db1:27017"},
		Target:  EndpointRequest{Type: EndpointInstance, K8sCluster: "main", Namespace: "shop", Name: "orders"},
		Options: json.RawMessage(`{}`),
	}
}

// --- tests -----------------------------------------------------------------

func TestCreateExternalSource(t *testing.T) {
	h := newHarness(t)
	view, err := h.service.Create(context.Background(), "jwt", externalRequest())
	if err != nil {
		t.Fatal(err)
	}
	if view.ID != "mig-1" || view.Phase != engine.PhaseProvisioning || view.Source.Display != "db1:27017" || view.Target.Provider != "psmdb" {
		t.Fatalf("unexpected view: %+v", view)
	}
	if string(view.Options) != `{"effective":true}` {
		t.Fatalf("view must expose the engine snapshot, got %s", view.Options)
	}
	record, _ := h.store.Get(context.Background(), "mig-1")
	encoded, _ := json.Marshal(record)
	if strings.Contains(string(encoded), "s3cret") || strings.Contains(string(encoded), "pw@") {
		t.Fatalf("record persisted credentials: %s", encoded)
	}
	if string(h.workloads.applied["mig-1"].SecretData["source"]) != "mongodb://app:s3cret@db1:27017" {
		t.Fatal("worker did not receive the source connection")
	}
}

func TestCreateUsesScopedTargetConnection(t *testing.T) {
	h := newHarness(t)
	if _, err := h.service.Create(context.Background(), "jwt", externalRequest()); err != nil {
		t.Fatal(err)
	}
	connection := h.engine.prepared.TargetConn
	if h.engine.provisionCalls != 1 || connection.Username != "migration-mig-1" ||
		connection.Password != "migration-password" {
		t.Fatalf("target identity = %q/%q, provision calls=%d", connection.Username, connection.Password, h.engine.provisionCalls)
	}
}

func TestCreateCleansScopedTargetConnectionAfterFailures(t *testing.T) {
	t.Run("provision", func(t *testing.T) {
		h := newHarness(t)
		h.engine.provisionErr = errors.New("cannot create user")
		if _, err := h.service.Create(context.Background(), "jwt", externalRequest()); KindOf(err) != KindUnavailable {
			t.Fatalf("error = %v", err)
		}
		if h.engine.cleanupCalls != 1 {
			t.Fatalf("cleanup calls = %d", h.engine.cleanupCalls)
		}
		if h.engine.cleanedConn.URI != h.everest.connections["shop/orders"].URI {
			t.Fatalf("cleanup connection = %q", h.engine.cleanedConn.URI)
		}
		if _, err := h.store.Get(context.Background(), "mig-1"); KindOf(err) != KindNotFound {
			t.Fatalf("record should be rolled back: %v", err)
		}
	})
	t.Run("uncertain provision", func(t *testing.T) {
		h := newHarness(t)
		h.engine.provisionErr = errors.New("connection lost")
		h.engine.cleanupErr = errors.New("cleanup unavailable")
		if _, err := h.service.Create(context.Background(), "jwt", externalRequest()); KindOf(err) != KindUnavailable {
			t.Fatalf("error = %v", err)
		}
		record, err := h.store.Get(context.Background(), "mig-1")
		if err != nil || record.ID != "mig-1" {
			t.Fatalf("cleanup record must remain: %v, %+v", err, record)
		}
		views, err := h.service.List(context.Background(), "jwt")
		if err != nil || len(views) != 1 || views[0].Phase != engine.PhaseFailed {
			t.Fatalf("retained migration = %+v, %v", views, err)
		}
	})
	t.Run("first prepare", func(t *testing.T) {
		h := newHarness(t)
		h.engine.prepareErr = errors.New("invalid options")
		if _, err := h.service.Create(context.Background(), "jwt", externalRequest()); err == nil {
			t.Fatal("expected prepare error")
		}
		if h.engine.provisionCalls != 0 || h.engine.cleanupCalls != 0 {
			t.Fatalf("provision/cleanup calls = %d/%d", h.engine.provisionCalls, h.engine.cleanupCalls)
		}
	})
	t.Run("second prepare", func(t *testing.T) {
		h := newHarness(t)
		h.engine.prepareErrAt = 2
		h.engine.prepareErr = errors.New("invalid worker")
		if _, err := h.service.Create(context.Background(), "jwt", externalRequest()); err == nil {
			t.Fatal("expected prepare error")
		}
		if h.engine.cleanupCalls != 1 {
			t.Fatalf("cleanup calls = %d", h.engine.cleanupCalls)
		}
	})
	t.Run("worker", func(t *testing.T) {
		h := newHarness(t)
		h.workloads.applyErr = errors.New("cannot create deployment")
		if _, err := h.service.Create(context.Background(), "jwt", externalRequest()); KindOf(err) != KindUnavailable {
			t.Fatalf("error = %v", err)
		}
		if h.engine.cleanupCalls != 1 {
			t.Fatalf("cleanup calls = %d", h.engine.cleanupCalls)
		}
	})
}

func TestCreateValidation(t *testing.T) {
	tests := map[string]func(*CreateRequest){
		"bad name":            func(r *CreateRequest) { r.Name = "Orders!" },
		"long name":           func(r *CreateRequest) { r.Name = strings.Repeat("a", 41) },
		"external target":     func(r *CreateRequest) { r.Target = EndpointRequest{Type: EndpointExternal, URI: "mongodb://x"} },
		"missing source uri":  func(r *CreateRequest) { r.Source.URI = " " },
		"unknown source type": func(r *CreateRequest) { r.Source.Type = "s3" },
		"same instance": func(r *CreateRequest) {
			r.Source = EndpointRequest{Type: EndpointInstance, K8sCluster: "main", Namespace: "shop", Name: "orders"}
		},
		"instance with uri": func(r *CreateRequest) { r.Target.URI = "mongodb://x" },
		"unknown engine":    func(r *CreateRequest) { r.Engine = "dms" },
	}
	for name, mutate := range tests {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			request := externalRequest()
			mutate(&request)
			_, err := h.service.Create(context.Background(), "jwt", request)
			if KindOf(err) != KindInvalid {
				t.Fatalf("error = %v (kind %q)", err, KindOf(err))
			}
		})
	}
}

func withStorage(h *harness) {
	h.engine.needsStorage = true
	pathStyle := true
	parameters, _ := json.Marshal(everest.S3Parameters{Region: "us-east-1", EndpointURL: "https://minio.minio.svc", ForcePathStyle: &pathStyle})
	spec := everest.BackupStorageSpec{
		BackupStorageClassRef: everest.ObjectRef{Name: "s3"},
		Location:              everest.BackupStorageLocation{ObjectStore: &everest.ObjectStoreLocation{Bucket: "migrations", Prefix: "team-a/prod"}},
		Parameters:            parameters,
		Authentication:        everest.Authentication{Mode: "AccessKey", CredentialsSecretRef: &everest.SecretRef{Name: "minio-credentials"}},
		TLS:                   &everest.TLSConfig{CA: &everest.CABundleSource{SecretKeyRef: &everest.SecretKeyRef{Name: "minio-ca", Key: "ca.crt"}}},
	}
	h.everest.storages = map[string]everest.BackupStorageSpec{"shop/minio": spec}
	h.secrets.secrets["shop/minio-credentials"] = map[string][]byte{
		"AWS_ACCESS_KEY_ID": []byte("key"), "AWS_SECRET_ACCESS_KEY": []byte("s3cret"),
	}
	h.secrets.secrets["shop/minio-ca"] = map[string][]byte{"ca.crt": []byte("PEM")}
}

func mutateStorage(h *harness, mutate func(*everest.BackupStorageSpec)) {
	spec := h.everest.storages["shop/minio"]
	mutate(&spec)
	h.everest.storages["shop/minio"] = spec
}

func TestCreateResolvesBackupStorage(t *testing.T) {
	h := newHarness(t)
	withStorage(h)
	request := externalRequest()
	request.BackupStorage = &BackupStorageRequest{Name: "minio"}
	view, err := h.service.Create(context.Background(), "jwt", request)
	if err != nil {
		t.Fatal(err)
	}
	storage := h.engine.prepared.BackupStorage
	if storage == nil || storage.Bucket != "migrations" || storage.Prefix != "team-a/prod" || storage.Region != "us-east-1" ||
		storage.EndpointURL != "https://minio.minio.svc" || !storage.ForcePathStyle || !storage.VerifyTLS ||
		storage.AccessKeyID != "key" || storage.SecretAccessKey != "s3cret" || storage.CACert != "PEM" || storage.Namespace != "shop" {
		t.Fatalf("unexpected storage: %+v", storage)
	}
	if view.BackupStorage == nil || *view.BackupStorage != (BackupStorageRef{Namespace: "shop", Name: "minio"}) {
		t.Fatalf("view storage = %+v", view.BackupStorage)
	}
	if !slices.Contains(h.everest.calls, "storage:shop/minio") || !slices.Equal(h.secrets.reads, []string{"shop/minio-credentials", "shop/minio-ca"}) {
		t.Fatalf("calls = %v, reads = %v", h.everest.calls, h.secrets.reads)
	}
	record, _ := h.store.Get(context.Background(), view.ID)
	if encoded, _ := json.Marshal(record); strings.Contains(string(encoded), "s3cret") {
		t.Fatalf("record persisted storage credentials: %s", encoded)
	}
}

func TestCreateMapsInsecureSkipVerify(t *testing.T) {
	h := newHarness(t)
	withStorage(h)
	mutateStorage(h, func(spec *everest.BackupStorageSpec) { spec.TLS = &everest.TLSConfig{InsecureSkipVerify: true} })
	request := externalRequest()
	request.BackupStorage = &BackupStorageRequest{Name: "minio"}
	if _, err := h.service.Create(context.Background(), "jwt", request); err != nil {
		t.Fatal(err)
	}
	if storage := h.engine.prepared.BackupStorage; storage.VerifyTLS || storage.CACert != "" {
		t.Fatalf("unexpected storage: %+v", storage)
	}
}

func TestCreateBackupStorageErrors(t *testing.T) {
	tests := map[string]struct {
		mutate func(*harness, *CreateRequest)
		check  func(error) bool
	}{
		"missing": {func(_ *harness, r *CreateRequest) { r.BackupStorage = nil }, func(err error) bool { return KindOf(err) == KindInvalid }},
		"not found": {func(_ *harness, r *CreateRequest) { r.BackupStorage.Name = "other" },
			func(err error) bool { return KindOf(err) == KindInvalid }},
		"forbidden": {func(h *harness, _ *CreateRequest) { h.everest.denied["storage:shop/minio"] = everest.ErrForbidden },
			func(err error) bool { return errors.Is(err, everest.ErrForbidden) }},
		"secret unreadable": {func(h *harness, _ *CreateRequest) { delete(h.secrets.secrets, "shop/minio-credentials") },
			func(err error) bool { return KindOf(err) == KindUnavailable }},
		"no keys": {func(h *harness, _ *CreateRequest) { h.secrets.secrets["shop/minio-credentials"] = map[string][]byte{} },
			func(err error) bool { return KindOf(err) == KindInvalid }},
		"not required": {func(h *harness, _ *CreateRequest) { h.engine.needsStorage = false },
			func(err error) bool { return KindOf(err) == KindInvalid }},
		"not s3": {func(h *harness, _ *CreateRequest) {
			mutateStorage(h, func(spec *everest.BackupStorageSpec) { spec.BackupStorageClassRef.Name = "azure-blob" })
		}, func(err error) bool {
			return KindOf(err) == KindInvalid && strings.Contains(err.Error(), "s3 BackupStorageClass")
		}},
		"workload identity": {func(h *harness, _ *CreateRequest) {
			mutateStorage(h, func(spec *everest.BackupStorageSpec) {
				spec.Authentication = everest.Authentication{Mode: "WorkloadIdentity"}
			})
		}, func(err error) bool { return KindOf(err) == KindInvalid }},
		"no bucket": {func(h *harness, _ *CreateRequest) {
			mutateStorage(h, func(spec *everest.BackupStorageSpec) { spec.Location.ObjectStore = nil })
		}, func(err error) bool { return KindOf(err) == KindInvalid }},
		"CA key missing": {func(h *harness, _ *CreateRequest) { h.secrets.secrets["shop/minio-ca"] = map[string][]byte{} },
			func(err error) bool { return KindOf(err) == KindInvalid }},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			withStorage(h)
			request := externalRequest()
			request.BackupStorage = &BackupStorageRequest{Name: "minio"}
			test.mutate(h, &request)
			if _, err := h.service.Create(context.Background(), "jwt", request); !test.check(err) {
				t.Fatalf("error = %v (kind %q)", err, KindOf(err))
			}
		})
	}
}

func TestCreateRequiresReadConnectionOnInstances(t *testing.T) {
	h := newHarness(t)
	h.everest.denied["shop/legacy"] = everest.ErrForbidden
	request := externalRequest()
	request.Source = EndpointRequest{Type: EndpointInstance, K8sCluster: "main", Namespace: "shop", Name: "legacy"}
	if _, err := h.service.Create(context.Background(), "jwt", request); !errors.Is(err, everest.ErrForbidden) {
		t.Fatalf("error = %v", err)
	}
	if records, _ := h.store.List(context.Background()); len(records) != 0 {
		t.Fatal("record created despite denied source")
	}
}

func TestCreateRejectsUnsupportedTargetProvider(t *testing.T) {
	h := newHarness(t)
	h.everest.connections["shop/orders"] = everest.ConnectionDetails{Type: "mongodb", Provider: "other-mongo", URI: "mongodb://o"}
	if _, err := h.service.Create(context.Background(), "jwt", externalRequest()); KindOf(err) != KindInvalid {
		t.Fatalf("error = %v", err)
	}
}

func TestCreateRejectsTargetUntilPreviousMigrationIsGone(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	first, err := h.service.Create(ctx, "jwt", externalRequest())
	if err != nil {
		t.Fatal(err)
	}
	second := externalRequest()
	second.Name = "second"
	if _, err := h.service.Create(ctx, "jwt", second); KindOf(err) != KindConflict {
		t.Fatalf("running migration: error = %v", err)
	}
	// A completed migration's worker keeps running until the record is deleted.
	h.controller.status = engine.Status{Phase: engine.PhaseCompleted}
	if _, err := h.service.Create(ctx, "jwt", second); KindOf(err) != KindConflict {
		t.Fatalf("completed migration: error = %v", err)
	}
	if err := h.service.Delete(ctx, "jwt", first.ID, false); err != nil {
		t.Fatal(err)
	}
	h.workloads.targetBusy = true
	if _, err := h.service.Create(ctx, "jwt", second); KindOf(err) != KindConflict {
		t.Fatalf("worker still shutting down: error = %v", err)
	}
	h.workloads.targetBusy = false
	if _, err := h.service.Create(ctx, "jwt", second); err != nil {
		t.Fatalf("deleted migration must free the target: %v", err)
	}
}

func TestCreateRollsBackRecordWhenProvisioningFails(t *testing.T) {
	h := newHarness(t)
	h.workloads.applyErr = errors.New("quota exceeded")
	_, err := h.service.Create(context.Background(), "jwt", externalRequest())
	if KindOf(err) != KindUnavailable || strings.Contains(err.Error(), "quota") {
		t.Fatalf("error = %v", err)
	}
	if records, _ := h.store.List(context.Background()); len(records) != 0 {
		t.Fatal("record not rolled back")
	}
}

func TestReconcileStartsIdleWorkerOnce(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	if _, err := h.service.Create(ctx, "jwt", externalRequest()); err != nil {
		t.Fatal(err)
	}
	h.service.Reconcile(ctx)
	record, _ := h.store.Get(ctx, "mig-1")
	if record.StartedAt == nil {
		t.Fatal("startedAt not stamped")
	}
	if len(h.controller.actions) != 1 || h.controller.actions[0] != `start:{"effective":true}` {
		t.Fatalf("actions = %v", h.controller.actions)
	}
	h.service.Reconcile(ctx)
	if len(h.controller.actions) != 1 {
		t.Fatalf("started twice: %v", h.controller.actions)
	}
}

func TestReconcileWaitsForWorker(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	if _, err := h.service.Create(ctx, "jwt", externalRequest()); err != nil {
		t.Fatal(err)
	}
	h.workloads.state = WorkerState{Message: "Preparing the target"}
	h.service.Reconcile(ctx)
	if len(h.controller.actions) != 0 {
		t.Fatal("started before the worker was available")
	}
	views, _ := h.service.List(ctx, "jwt")
	if views[0].Phase != engine.PhaseProvisioning || views[0].Message != "Preparing the target" {
		t.Fatalf("view = %+v", views[0])
	}
}

func TestFailedBootstrapOnlyAllowsDelete(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	if _, err := h.service.Create(ctx, "jwt", externalRequest()); err != nil {
		t.Fatal(err)
	}
	h.workloads.state = WorkerState{Failed: true, Message: "Preparing the target failed"}
	view, err := h.service.Get(ctx, "jwt", "mig-1")
	if err != nil {
		t.Fatal(err)
	}
	if view.Phase != engine.PhaseFailed || view.Error != "Preparing the target failed" || len(view.AllowedActions) != 1 || view.AllowedActions[0] != ActionDelete {
		t.Fatalf("view = %+v", view)
	}
	if _, err := h.service.Act(ctx, "jwt", "mig-1", ActionResume); KindOf(err) != KindConflict {
		t.Fatalf("resume without a worker must conflict, got %v", err)
	}
}

func TestListFiltersInaccessibleMigrations(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	if _, err := h.service.Create(ctx, "jwt", externalRequest()); err != nil {
		t.Fatal(err)
	}
	h.everest.denied["shop/orders"] = everest.ErrForbidden
	views, err := h.service.List(ctx, "jwt")
	if err != nil || len(views) != 0 {
		t.Fatalf("views = %v, err = %v", views, err)
	}
	if _, err := h.service.Get(ctx, "jwt", "mig-1"); KindOf(err) != KindNotFound {
		t.Fatalf("forbidden migration must look missing, got %v", err)
	}
}

func TestListUsesCacheAndSortsNewestFirst(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	first := externalRequest()
	if _, err := h.service.Create(ctx, "jwt", first); err != nil {
		t.Fatal(err)
	}
	h.controller.status = engine.Status{Phase: engine.PhaseCompleted}
	second := externalRequest()
	second.Name = "second"
	second.Target.Name = "legacy"
	if _, err := h.service.Create(ctx, "jwt", second); err != nil {
		t.Fatal(err)
	}
	views, err := h.service.List(ctx, "jwt")
	if err != nil {
		t.Fatal(err)
	}
	if len(views) != 2 || views[0].Name != "second" {
		t.Fatalf("unexpected order: %+v", views)
	}
	accessChecks := 0
	for _, call := range h.everest.calls {
		if strings.HasPrefix(call, "access:") {
			accessChecks++
		}
	}
	if accessChecks != 2 {
		t.Fatalf("access checks = %d, want one per distinct instance", accessChecks)
	}
}

func TestActEnforcesAllowedActions(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	if _, err := h.service.Create(ctx, "jwt", externalRequest()); err != nil {
		t.Fatal(err)
	}
	h.controller.status = engine.Status{Phase: engine.PhaseFullLoad}
	if _, err := h.service.Act(ctx, "jwt", "mig-1", ActionCutover); KindOf(err) != KindConflict {
		t.Fatalf("cutover during full load: %v", err)
	}
	if _, err := h.service.Act(ctx, "jwt", "mig-1", ActionPause); KindOf(err) != KindConflict {
		t.Fatalf("pause during full load: %v", err)
	}

	h.controller.status = engine.Status{Phase: engine.PhaseReplicating, Progress: engine.Progress{ReadyForCutover: true}}
	view, err := h.service.Act(ctx, "jwt", "mig-1", ActionCutover)
	if err != nil {
		t.Fatal(err)
	}
	if h.controller.actions[len(h.controller.actions)-1] != "cutover" {
		t.Fatalf("actions = %v", h.controller.actions)
	}
	record, _ := h.store.Get(ctx, "mig-1")
	if record.CutoverRequestedAt == nil || view.ID != "mig-1" {
		t.Fatal("cutover request not recorded")
	}
}

func TestActAndDeleteRequireReadConnection(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	if _, err := h.service.Create(ctx, "jwt", externalRequest()); err != nil {
		t.Fatal(err)
	}
	h.everest.denied["shop/orders"] = everest.ErrForbidden
	if _, err := h.service.Act(ctx, "jwt", "mig-1", ActionPause); KindOf(err) != KindNotFound {
		t.Fatalf("act error = %v", err)
	}
	if err := h.service.Delete(ctx, "jwt", "mig-1", false); KindOf(err) != KindNotFound {
		t.Fatalf("delete error = %v", err)
	}
	delete(h.everest.denied, "shop/orders")
	if err := h.service.Delete(ctx, "jwt", "mig-1", false); err != nil {
		t.Fatal(err)
	}
	if _, err := h.store.Get(ctx, "mig-1"); KindOf(err) != KindNotFound {
		t.Fatal("record not deleted")
	}
}

func TestDeleteCleansScopedTargetConnection(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	if _, err := h.service.Create(ctx, "jwt", externalRequest()); err != nil {
		t.Fatal(err)
	}
	if err := h.service.Delete(ctx, "jwt", "mig-1", false); err != nil {
		t.Fatal(err)
	}
	if h.engine.cleanupCalls != 1 {
		t.Fatalf("cleanup calls = %d", h.engine.cleanupCalls)
	}

	if _, err := h.service.Create(ctx, "jwt", externalRequest()); err != nil {
		t.Fatal(err)
	}
	h.engine.cleanupErr = errors.New("target unreachable")
	if err := h.service.Delete(ctx, "jwt", "mig-2", false); KindOf(err) != KindUnavailable {
		t.Fatalf("delete error = %v", err)
	}
	if err := h.service.Delete(ctx, "jwt", "mig-2", true); err != nil {
		t.Fatalf("force delete: %v", err)
	}
}

func TestDeleteCleansScopedTargetConnectionWhenEngineDisabled(t *testing.T) {
	h := newHarness(t)
	other := &fakeEngine{id: "other", controller: &fakeController{}}
	registry, err := engine.NewRegistry(engine.Registration{
		Engine: other,
		Runner: engine.RunnerConfig{Image: "other:1", ImagePullPolicy: "IfNotPresent"},
	})
	if err != nil {
		t.Fatal(err)
	}
	service := NewService(registry, h.store, h.workloads, h.everest, h.secrets, h.engine)
	record, err := h.store.Create(context.Background(), Record{
		ID: "mig-disabled", Engine: "fake",
		Target: Endpoint{
			Type: EndpointInstance, K8sCluster: "main", Namespace: "shop",
			Name: "orders", Provider: "psmdb", DatabaseType: "mongodb",
		},
		CreatedAt: time.Now(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := service.Delete(context.Background(), "jwt", record.ID, false); err != nil {
		t.Fatal(err)
	}
	if h.engine.cleanupCalls != 1 {
		t.Fatalf("cleanup calls = %d", h.engine.cleanupCalls)
	}
}

func TestDeleteQuiescesScopedTargetBeforeCleanup(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	h.engine.teardown = &teardownController{fakeController: h.controller}
	if _, err := h.service.Create(ctx, "jwt", externalRequest()); err != nil {
		t.Fatal(err)
	}
	if err := h.service.Delete(ctx, "jwt", "mig-1", false); err != nil {
		t.Fatal(err)
	}
	if h.engine.teardown.calls != 1 || h.engine.cleanupCalls != 1 {
		t.Fatalf("teardown/cleanup calls = %d/%d", h.engine.teardown.calls, h.engine.cleanupCalls)
	}

	if _, err := h.service.Create(ctx, "jwt", externalRequest()); err != nil {
		t.Fatal(err)
	}
	h.engine.teardown.err = errors.New("PCSM still active")
	if err := h.service.Delete(ctx, "jwt", "mig-2", true); err != nil {
		t.Fatal(err)
	}
	if h.engine.cleanupCalls != 1 {
		t.Fatalf("forced delete revoked credentials without quiescing: cleanup calls=%d", h.engine.cleanupCalls)
	}
}

func TestDeleteTearsDownEngineStateUnlessForced(t *testing.T) {
	h := newHarness(t)
	h.engine.scopedTarget = false
	ctx := context.Background()
	if _, err := h.service.Create(ctx, "jwt", externalRequest()); err != nil {
		t.Fatal(err)
	}
	h.engine.teardown = &teardownController{fakeController: h.controller, err: errors.New("source unreachable")}
	if err := h.service.Delete(ctx, "jwt", "mig-1", false); err != nil || h.engine.teardown.calls != 0 {
		t.Fatalf("a migration that never started has nothing to tear down: %v, calls = %d", err, h.engine.teardown.calls)
	}
	if _, err := h.service.Create(ctx, "jwt", externalRequest()); err != nil {
		t.Fatal(err)
	}
	h.service.Reconcile(ctx)

	err := h.service.Delete(ctx, "jwt", "mig-2", false)
	if KindOf(err) != KindUnavailable || !strings.Contains(err.Error(), "source unreachable") {
		t.Fatalf("failed teardown must block the deletion: %v", err)
	}
	if _, err := h.store.Get(ctx, "mig-2"); err != nil {
		t.Fatal("the record must survive a failed teardown so the deletion can be retried")
	}
	if err := h.service.Delete(ctx, "jwt", "mig-2", true); err != nil {
		t.Fatalf("forced deletion: %v", err)
	}
	if h.engine.teardown.calls != 1 {
		t.Fatalf("forced deletion must skip the teardown; calls = %d", h.engine.teardown.calls)
	}

	if _, err := h.service.Create(ctx, "jwt", externalRequest()); err != nil {
		t.Fatal(err)
	}
	h.service.Reconcile(ctx)
	h.engine.teardown.err = nil
	if err := h.service.Delete(ctx, "jwt", "mig-3", false); err != nil || h.engine.teardown.calls != 2 {
		t.Fatalf("delete after a successful teardown: %v, calls = %d", err, h.engine.teardown.calls)
	}
}

func TestAllowedActions(t *testing.T) {
	tests := []struct {
		status engine.Status
		want   string
	}{
		{engine.Status{Phase: engine.PhaseProvisioning}, "delete"},
		{engine.Status{Phase: engine.PhaseFullLoad}, "delete"},
		{engine.Status{Phase: engine.PhaseCatchingUp}, "pause,delete"},
		{engine.Status{Phase: engine.PhaseReplicating, Progress: engine.Progress{ReadyForCutover: true}}, "pause,cutover,delete"},
		{engine.Status{Phase: engine.PhasePaused, Progress: engine.Progress{ReadyForCutover: true}}, "resume,cutover,delete"},
		{engine.Status{Phase: engine.PhaseFailed}, "resume,delete"},
		{engine.Status{Phase: engine.PhaseCompleted}, "delete"},
	}
	for _, test := range tests {
		got := make([]string, 0)
		for _, action := range allowedActions(observation{status: test.status, workerReady: true, canPause: true}) {
			got = append(got, string(action))
		}
		if strings.Join(got, ",") != test.want {
			t.Errorf("%s: got %v, want %s", test.status.Phase, got, test.want)
		}
	}
	replicating := observation{status: engine.Status{Phase: engine.PhaseReplicating}, workerReady: true}
	if slices.Contains(allowedActions(replicating), ActionPause) {
		t.Error("an engine that cannot pause must not offer pause")
	}
}
