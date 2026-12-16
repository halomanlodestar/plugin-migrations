package kube

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"

	"github.com/openeverest/plugin-migrations/backend/internal/engine"
	"github.com/openeverest/plugin-migrations/backend/internal/everest"
	"github.com/openeverest/plugin-migrations/backend/internal/kube/kubetest"
	"github.com/openeverest/plugin-migrations/backend/internal/migration"
)

const testNamespace = "everest-system"

func TestStoreCompletionRoundTripAndLegacyRecord(t *testing.T) {
	ctx := context.Background()
	client := kubetest.NewVersionedClient()
	store := NewStore(client, testNamespace)
	record, err := store.Create(ctx, testRecord())
	if err != nil {
		t.Fatal(err)
	}
	configMap, err := client.CoreV1().ConfigMaps(testNamespace).Get(ctx, record.ID, metav1.GetOptions{})
	if err != nil || strings.Contains(configMap.Data[recordKey], `"completion"`) {
		t.Fatalf("legacy record gained a completion field: %+v, %v", configMap, err)
	}
	legacy, err := store.Get(ctx, record.ID)
	if err != nil || legacy.Completion != nil {
		t.Fatalf("legacy read = %+v, %v", legacy, err)
	}
	last := record.CreatedAt.Add(time.Minute)
	record.Completion = &migration.Completion{
		Message:     "Completed with notes",
		Progress:    engine.Progress{BytesTotal: 100, BytesCopied: 100, EventsApplied: 7, LagSeconds: 3, LastReplicatedAt: &last},
		CompletedAt: last.Add(time.Second),
	}
	if _, err := store.Update(ctx, record); err != nil {
		t.Fatal(err)
	}
	restarted := NewStore(client, testNamespace)
	got, err := restarted.Get(ctx, record.ID)
	if err != nil || !reflect.DeepEqual(got.Completion, record.Completion) {
		t.Fatalf("persisted completion = %+v, %v", got.Completion, err)
	}
	records, err := restarted.List(ctx)
	if err != nil || len(records) != 1 || !reflect.DeepEqual(records[0].Completion, record.Completion) {
		t.Fatalf("list = %+v, %v", records, err)
	}
	*got.Completion.Progress.LastReplicatedAt = last.Add(time.Hour)
	again, err := restarted.Get(ctx, record.ID)
	if err != nil || !reflect.DeepEqual(again.Completion, record.Completion) {
		t.Fatalf("read mutation leaked into storage: %+v, %v", again.Completion, err)
	}

	configMaps := client.CoreV1().ConfigMaps(testNamespace)
	configMap, err = configMaps.Get(ctx, record.ID, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	raw := configMap.Data[recordKey]
	if strings.Contains(raw, `"phase":`) || strings.Contains(raw, `"error":`) {
		t.Fatalf("new completion included a retired field: %s", raw)
	}
	older := strings.Replace(raw, `"completion":{`, `"completion":{"phase":"completed","error":"older status error",`, 1)
	if older == raw {
		t.Fatal("could not construct the older completion fixture")
	}
	configMap.Data[recordKey] = older
	if _, err := configMaps.Update(ctx, configMap, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	got, err = restarted.Get(ctx, record.ID)
	if err != nil || !reflect.DeepEqual(got.Completion, record.Completion) {
		t.Fatalf("older completion = %+v, %v", got.Completion, err)
	}
}

func testRecord() migration.Record {
	return migration.Record{
		ID: "mig-abc", Name: "orders", Engine: "pcsm",
		Source:  migration.Endpoint{Type: migration.EndpointExternal, DatabaseType: "mongodb", Display: "db1:27017"},
		Target:  migration.Endpoint{Type: migration.EndpointInstance, K8sCluster: "main", Namespace: "shop", Name: "orders", Provider: "percona-server-mongodb"},
		Options: json.RawMessage(`{"includeNamespaces":[]}`), WorkerPort: 2242,
		CreatedAt: time.Date(2026, 11, 3, 10, 0, 0, 0, time.UTC),
	}
}

func TestStoreRoundTripAndOptimisticConcurrency(t *testing.T) {
	ctx := context.Background()
	store := NewStore(kubetest.NewVersionedClient(), testNamespace)

	created, err := store.Create(ctx, testRecord())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Create(ctx, testRecord()); migration.KindOf(err) != migration.KindConflict {
		t.Fatalf("duplicate create error = %v", err)
	}
	got, err := store.Get(ctx, "mig-abc")
	if err != nil {
		t.Fatal(err)
	}
	if got.Name != "orders" || got.Target.Provider != "percona-server-mongodb" || string(got.Options) != `{"includeNamespaces":[]}` {
		t.Fatalf("round trip mismatch: %+v", got)
	}

	started := time.Date(2026, 11, 3, 10, 1, 0, 0, time.UTC)
	got.StartedAt = &started
	if _, err := store.Update(ctx, got); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Update(ctx, created); migration.KindOf(err) != migration.KindConflict {
		t.Fatalf("stale update error = %v", err)
	}

	records, err := store.List(ctx)
	if err != nil || len(records) != 1 || records[0].StartedAt == nil {
		t.Fatalf("list = %+v, %v", records, err)
	}
	if err := store.Delete(ctx, "mig-abc"); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Get(ctx, "mig-abc"); migration.KindOf(err) != migration.KindNotFound {
		t.Fatalf("get after delete error = %v", err)
	}
}

func TestStoreListSkipsForeignAndCorruptConfigMaps(t *testing.T) {
	ctx := context.Background()
	client := fake.NewSimpleClientset()
	store := NewStore(client, testNamespace)
	if _, err := store.Create(ctx, testRecord()); err != nil {
		t.Fatal(err)
	}
	corrupt := &corev1.ConfigMap{}
	corrupt.Name, corrupt.Namespace = "mig-bad", testNamespace
	corrupt.Labels = map[string]string{labelManagedBy: managedByValue, labelComponent: "migration-record"}
	corrupt.Data = map[string]string{recordKey: "{"}
	foreign := &corev1.ConfigMap{}
	foreign.Name, foreign.Namespace = "unrelated", testNamespace
	for _, configMap := range []*corev1.ConfigMap{corrupt, foreign} {
		if _, err := client.CoreV1().ConfigMaps(testNamespace).Create(ctx, configMap, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	records, err := store.List(ctx)
	if err != nil || len(records) != 1 || records[0].ID != "mig-abc" {
		t.Fatalf("list = %+v, %v", records, err)
	}
	if _, err := store.Get(ctx, "unrelated"); migration.KindOf(err) != migration.KindNotFound {
		t.Fatalf("foreign ConfigMap must not be readable as a migration: %v", err)
	}
}

func TestWorkloadsApply(t *testing.T) {
	ctx := context.Background()
	client := fake.NewSimpleClientset()
	store := NewStore(client, testNamespace)
	record, err := store.Create(ctx, testRecord())
	if err != nil {
		t.Fatal(err)
	}
	workloads := NewWorkloads(client, testNamespace, WorkerConfig{NodeSelector: map[string]string{"pool": "migrations"}})
	worker := engine.WorkerSpec{
		Image: "percona/percona-clustersync-mongodb:1.0.0", ImagePullPolicy: "IfNotPresent", Port: 2242, HealthPath: "/metrics",
		Env:         map[string]string{"PCSM_PORT": "2242"},
		SecretData:  map[string][]byte{"source-uri": []byte("mongodb://u:p@h"), "target-ca.crt": []byte("PEM")},
		SecretEnv:   map[string]string{"PCSM_SOURCE_URI": "source-uri"},
		SecretFiles: map[string]string{"target-ca.crt": "target-ca.crt"},
	}
	if err := workloads.Apply(ctx, record, worker); err != nil {
		t.Fatal(err)
	}

	secret, err := client.CoreV1().Secrets(testNamespace).Get(ctx, "mig-abc", metav1.GetOptions{})
	if err != nil || string(secret.Data["source-uri"]) != "mongodb://u:p@h" {
		t.Fatalf("secret = %+v, %v", secret, err)
	}
	if len(secret.OwnerReferences) != 1 || secret.OwnerReferences[0].Kind != "ConfigMap" || secret.OwnerReferences[0].Name != "mig-abc" {
		t.Fatalf("secret not owned by the record: %+v", secret.OwnerReferences)
	}
	deployment, err := client.AppsV1().Deployments(testNamespace).Get(ctx, "mig-abc", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	pod := deployment.Spec.Template.Spec
	container := pod.Containers[0]
	if *deployment.Spec.Replicas != 1 || deployment.Spec.Strategy.Type != "Recreate" {
		t.Fatal("worker must run exactly one replica with Recreate strategy")
	}
	if pod.NodeSelector["pool"] != "migrations" || *pod.AutomountServiceAccountToken || !*pod.SecurityContext.RunAsNonRoot {
		t.Fatalf("unexpected pod spec: %+v", pod)
	}
	var sourceEnv *corev1.EnvVar
	for i := range container.Env {
		if container.Env[i].Name == "PCSM_SOURCE_URI" {
			sourceEnv = &container.Env[i]
		}
	}
	if sourceEnv == nil || sourceEnv.Value != "" || sourceEnv.ValueFrom.SecretKeyRef.Key != "source-uri" {
		t.Fatalf("source URI must come from the Secret: %+v", sourceEnv)
	}
	if len(container.VolumeMounts) != 1 || container.VolumeMounts[0].MountPath != engine.SecretMountPath {
		t.Fatalf("CA not mounted: %+v", container.VolumeMounts)
	}
	if items := pod.Volumes[0].Secret.Items; len(items) != 1 || items[0].Key != "target-ca.crt" {
		t.Fatalf("only secret files may be projected: %+v", items)
	}
	if mode := pod.Volumes[0].Secret.DefaultMode; mode == nil || *mode&0o004 == 0 {
		t.Fatalf("workers run as their image's non-root user and must be able to read secret files: mode %v", mode)
	}
	if container.ReadinessProbe.HTTPGet.Path != "/metrics" {
		t.Fatal("probe must use the engine health path")
	}

	service, err := client.CoreV1().Services(testNamespace).Get(ctx, "mig-abc", metav1.GetOptions{})
	if err != nil || service.Spec.Ports[0].Port != 2242 || service.Spec.Selector[labelID] != "mig-abc" {
		t.Fatalf("service = %+v, %v", service, err)
	}
	if state, err := workloads.Sync(ctx, "mig-abc"); err != nil || state.Ready || state.Failed {
		t.Fatalf("a new deployment must not be ready yet: %+v %v", state, err)
	}
	if _, err := client.BatchV1().Jobs(testNamespace).Get(ctx, "mig-abc"+bootstrapSuffix, metav1.GetOptions{}); err == nil {
		t.Fatal("no bootstrap Job may be created without a bootstrap command")
	}
	if got := workloads.BaseURL("mig-abc", 2242); got != "http://mig-abc.everest-system.svc:2242" {
		t.Fatalf("base URL = %q", got)
	}
}

func TestWorkloadsVolume(t *testing.T) {
	ctx := context.Background()
	client := fake.NewSimpleClientset()
	record, err := NewStore(client, testNamespace).Create(ctx, testRecord())
	if err != nil {
		t.Fatal(err)
	}
	workloads := NewWorkloads(client, testNamespace, WorkerConfig{StorageClassName: "fast"})
	worker := engine.WorkerSpec{
		Image: "worker:1", ImagePullPolicy: "IfNotPresent", Port: 2243, HealthPath: "/healthz",
		Volume: &engine.Volume{SizeGiB: 20, MountPath: "/data", FSGroup: 65532},
	}
	if err := workloads.Apply(ctx, record, worker); err != nil {
		t.Fatal(err)
	}
	claim, err := client.CoreV1().PersistentVolumeClaims(testNamespace).Get(ctx, "mig-abc", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if size := claim.Spec.Resources.Requests[corev1.ResourceStorage]; size.String() != "20Gi" {
		t.Fatalf("volume size = %s", size.String())
	}
	if claim.Spec.StorageClassName == nil || *claim.Spec.StorageClassName != "fast" || claim.Spec.AccessModes[0] != corev1.ReadWriteOnce {
		t.Fatalf("unexpected claim spec: %+v", claim.Spec)
	}
	if len(claim.OwnerReferences) != 1 || claim.OwnerReferences[0].Name != "mig-abc" {
		t.Fatalf("volume not owned by the record: %+v", claim.OwnerReferences)
	}
	deployment, err := client.AppsV1().Deployments(testNamespace).Get(ctx, "mig-abc", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	pod := deployment.Spec.Template.Spec
	if len(pod.Volumes) != 1 || pod.Volumes[0].PersistentVolumeClaim == nil || pod.Volumes[0].PersistentVolumeClaim.ClaimName != "mig-abc" {
		t.Fatalf("volume not attached: %+v", pod.Volumes)
	}
	if mounts := pod.Containers[0].VolumeMounts; len(mounts) != 1 || mounts[0].MountPath != "/data" {
		t.Fatalf("volume not mounted: %+v", mounts)
	}
	if pod.SecurityContext.FSGroup == nil || *pod.SecurityContext.FSGroup != 65532 {
		t.Fatalf("fsGroup = %v", pod.SecurityContext.FSGroup)
	}

	// Without a volume nothing is claimed and the default class stays unset.
	other := testRecord()
	other.ID = "mig-def"
	other, err = NewStore(client, testNamespace).Create(ctx, other)
	if err != nil {
		t.Fatal(err)
	}
	worker.Volume = nil
	if err := NewWorkloads(client, testNamespace, WorkerConfig{}).Apply(ctx, other, worker); err != nil {
		t.Fatal(err)
	}
	if _, err := client.CoreV1().PersistentVolumeClaims(testNamespace).Get(ctx, "mig-def", metav1.GetOptions{}); err == nil {
		t.Fatal("no volume may be claimed without engine.Volume")
	}
}

func TestWorkloadsBootstrapGatesWorker(t *testing.T) {
	ctx := context.Background()
	client := fake.NewSimpleClientset()
	record, err := NewStore(client, testNamespace).Create(ctx, testRecord())
	if err != nil {
		t.Fatal(err)
	}
	workloads := NewWorkloads(client, testNamespace, WorkerConfig{})
	worker := engine.WorkerSpec{
		Image: "pcsm:1", ImagePullPolicy: "IfNotPresent", Port: 2242, HealthPath: "/metrics",
		SecretData: map[string][]byte{"target-uri": []byte("mongodb://t")},
		SecretEnv:  map[string]string{"PCSM_TARGET_URI": "target-uri"},
		Bootstrap:  &engine.Command{Command: []string{"/usr/bin/pcsm"}, Args: []string{"reset"}},
	}
	if err := workloads.Apply(ctx, record, worker); err != nil {
		t.Fatal(err)
	}
	jobs := client.BatchV1().Jobs(testNamespace)
	deployments := client.AppsV1().Deployments(testNamespace)
	job, err := jobs.Get(ctx, "mig-abc-bootstrap", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	container := job.Spec.Template.Spec.Containers[0]
	if container.Command[0] != "/usr/bin/pcsm" || container.Args[0] != "reset" || container.Env[0].ValueFrom.SecretKeyRef.Key != "target-uri" {
		t.Fatalf("bootstrap container = %+v", container)
	}
	if job.OwnerReferences[0].Name != "mig-abc" || job.Spec.Template.Spec.RestartPolicy != corev1.RestartPolicyNever {
		t.Fatalf("bootstrap job = %+v", job.ObjectMeta)
	}

	replicas := func() int32 {
		deployment, err := deployments.Get(ctx, "mig-abc", metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		return *deployment.Spec.Replicas
	}
	if replicas() != 0 {
		t.Fatal("worker must wait for the bootstrap")
	}
	if state, _ := workloads.Sync(ctx, "mig-abc"); state.Message != "Preparing the target" || replicas() != 0 {
		t.Fatalf("running bootstrap: %+v replicas %d", state, replicas())
	}

	job.Status.Conditions = []batchv1.JobCondition{{Type: batchv1.JobComplete, Status: corev1.ConditionTrue}}
	if _, err := jobs.UpdateStatus(ctx, job, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := workloads.Sync(ctx, "mig-abc"); err != nil || replicas() != 1 {
		t.Fatalf("worker not scaled after bootstrap: %v replicas %d", err, replicas())
	}

	// A crashed worker scaled to zero by someone else must not re-run the bootstrap.
	if err := jobs.Delete(ctx, "mig-abc-bootstrap", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	if state, err := workloads.Sync(ctx, "mig-abc"); err != nil || state.Failed {
		t.Fatalf("running worker must not depend on the bootstrap Job: %+v %v", state, err)
	}
}

func TestDeleteWorkerDeployment(t *testing.T) {
	ctx := context.Background()
	record := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{
		Name: "mig-abc", Namespace: testNamespace, UID: "record-uid",
		Labels: map[string]string{labelManagedBy: managedByValue},
	}, Data: map[string]string{recordKey: `{"id":"mig-abc"}`}}
	deployment := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{
		Name: record.Name, Namespace: testNamespace, UID: "deployment-uid",
		OwnerReferences: []metav1.OwnerReference{
			{APIVersion: "v1", Kind: "ConfigMap", Name: record.Name, UID: record.UID, Controller: ptr.To(true)},
		},
	}}
	client := fake.NewSimpleClientset(record, deployment)
	stored, err := NewStore(client, testNamespace).Get(ctx, record.Name)
	if err != nil {
		t.Fatal(err)
	}
	workloads := NewWorkloads(client, testNamespace, WorkerConfig{})
	stale := stored
	stale.UID = "old-record-uid"
	if err := workloads.Retire(ctx, stale); err == nil {
		t.Fatal("accepted deletion with a stale record UID")
	}

	client.ClearActions()
	for range 2 {
		if err := workloads.Retire(ctx, stored); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := client.AppsV1().Deployments(testNamespace).Get(ctx, deployment.Name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("worker Deployment still exists: %v", err)
	}
	if _, err := NewStore(client, testNamespace).Get(ctx, record.Name); err != nil {
		t.Fatalf("migration record was removed: %v", err)
	}
	deletes := 0
	for _, action := range client.Actions() {
		if !action.Matches("delete", "deployments") {
			continue
		}
		deletes++
		options := action.(k8stesting.DeleteAction).GetDeleteOptions()
		if ptr.Deref(options.PropagationPolicy, "") != metav1.DeletePropagationForeground ||
			options.Preconditions == nil || ptr.Deref(options.Preconditions.UID, "") != deployment.UID {
			t.Fatalf("delete options = %+v", options)
		}
	}
	if deletes != 1 {
		t.Fatalf("Deployment deletes = %d, want 1", deletes)
	}
}

func TestRetireWorkerConnectionsWaitsForShutdownAndRetries(t *testing.T) {
	ctx := context.Background()
	record := testRecord()
	record.UID = "record-uid"
	owner := metav1.OwnerReference{
		APIVersion: "v1", Kind: "ConfigMap", Name: record.ID, UID: "record-uid", Controller: ptr.To(true),
	}
	meta := metav1.ObjectMeta{Name: record.ID, Namespace: testNamespace, OwnerReferences: []metav1.OwnerReference{owner}}
	secret := &corev1.Secret{ObjectMeta: meta}
	secret.UID = "secret-uid"
	service := &corev1.Service{ObjectMeta: meta}
	service.UID = "service-uid"

	oldLabels := workerLabels(record, "migration-worker")
	replicaSet := &appsv1.ReplicaSet{ObjectMeta: metav1.ObjectMeta{Name: "old-worker", Namespace: testNamespace, Labels: oldLabels}}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "old-worker", Namespace: testNamespace, Labels: oldLabels, DeletionTimestamp: ptr.To(metav1.Now())},
		Status:     corev1.PodStatus{Phase: corev1.PodRunning},
	}
	newRecord := record
	newRecord.ID = "mig-new"
	newWorker := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "new-worker", Namespace: testNamespace, Labels: workerLabels(newRecord, "migration-worker")},
		Status:     corev1.PodStatus{Phase: corev1.PodRunning},
	}
	bootstrap := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: record.ID + bootstrapSuffix, Namespace: testNamespace, Labels: workerLabels(record, "migration-bootstrap")},
		Status:     batchv1.JobStatus{Conditions: []batchv1.JobCondition{{Type: batchv1.JobComplete, Status: corev1.ConditionTrue}}},
	}
	client := fake.NewSimpleClientset(secret, service, replicaSet, pod, newWorker, bootstrap)
	workloads := NewWorkloads(client, testNamespace, WorkerConfig{})

	retire := func() {
		t.Helper()
		if err := workloads.Retire(ctx, record); err != nil {
			t.Fatal(err)
		}
	}
	checkConnections := func() {
		t.Helper()
		if _, err := client.CoreV1().Secrets(testNamespace).Get(ctx, record.ID, metav1.GetOptions{}); err != nil {
			t.Fatalf("Secret during shutdown: %v", err)
		}
		if _, err := client.CoreV1().Services(testNamespace).Get(ctx, record.ID, metav1.GetOptions{}); err != nil {
			t.Fatalf("Service during shutdown: %v", err)
		}
	}
	retire()
	checkConnections()
	if err := client.AppsV1().ReplicaSets(testNamespace).Delete(ctx, replicaSet.Name, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	retire()
	checkConnections()
	if err := client.CoreV1().Pods(testNamespace).Delete(ctx, pod.Name, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}

	temporaryErr := errors.New("temporary Secret deletion failure")
	secretAttempts := 0
	client.PrependReactor("delete", "secrets", func(k8stesting.Action) (bool, runtime.Object, error) {
		secretAttempts++
		if secretAttempts == 1 {
			return true, nil, temporaryErr
		}
		return false, nil, nil
	})
	if err := workloads.Retire(ctx, record); !errors.Is(err, temporaryErr) {
		t.Fatalf("first cleanup = %v, want %v", err, temporaryErr)
	}
	if _, err := client.CoreV1().Secrets(testNamespace).Get(ctx, record.ID, metav1.GetOptions{}); err != nil {
		t.Fatalf("Secret should still exist for retry: %v", err)
	}
	if _, err := client.CoreV1().Services(testNamespace).Get(ctx, record.ID, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("Service should be removed despite the Secret error: %v", err)
	}

	retire()
	retire()
	if _, err := client.CoreV1().Secrets(testNamespace).Get(ctx, record.ID, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("Secret should be removed on retry: %v", err)
	}
	if _, err := client.BatchV1().Jobs(testNamespace).Get(ctx, bootstrap.Name, metav1.GetOptions{}); err != nil {
		t.Fatalf("completed bootstrap Job should remain: %v", err)
	}
	if _, err := client.CoreV1().Pods(testNamespace).Get(ctx, newWorker.Name, metav1.GetOptions{}); err != nil {
		t.Fatalf("new migration worker should remain: %v", err)
	}

	serviceAttempts := 0
	for _, action := range client.Actions() {
		switch {
		case action.Matches("delete", "secrets"):
			options := action.(k8stesting.DeleteAction).GetDeleteOptions()
			if options.Preconditions == nil || ptr.Deref(options.Preconditions.UID, "") != secret.UID {
				t.Fatalf("Secret delete preconditions = %+v", options.Preconditions)
			}
		case action.Matches("delete", "services"):
			serviceAttempts++
			options := action.(k8stesting.DeleteAction).GetDeleteOptions()
			if options.Preconditions == nil || ptr.Deref(options.Preconditions.UID, "") != service.UID {
				t.Fatalf("Service delete preconditions = %+v", options.Preconditions)
			}
		}
	}
	if secretAttempts != 2 || serviceAttempts != 1 {
		t.Fatalf("delete attempts: Secret = %d, Service = %d", secretAttempts, serviceAttempts)
	}
}

func TestRetireWorkerConnectionsChecksOwnership(t *testing.T) {
	ctx := context.Background()
	record := testRecord()
	record.UID = "record-uid"
	meta := metav1.ObjectMeta{Name: record.ID, Namespace: testNamespace, OwnerReferences: []metav1.OwnerReference{
		{APIVersion: "v1", Kind: "ConfigMap", Name: record.ID, UID: "different-uid", Controller: ptr.To(true)},
	}}
	client := fake.NewSimpleClientset(&corev1.Secret{ObjectMeta: meta}, &corev1.Service{ObjectMeta: meta})
	workloads := NewWorkloads(client, testNamespace, WorkerConfig{})

	if err := workloads.Retire(ctx, record); err == nil {
		t.Fatal("accepted retirement of a Secret and Service owned by another record")
	}
	for _, action := range client.Actions() {
		if action.Matches("delete", "secrets") || action.Matches("delete", "services") {
			t.Fatalf("attempted to delete an unrelated %s", action.GetResource().Resource)
		}
	}
}

func TestTargetHasWorkloads(t *testing.T) {
	ctx := context.Background()
	client := fake.NewSimpleClientset()
	record, err := NewStore(client, testNamespace).Create(ctx, testRecord())
	if err != nil {
		t.Fatal(err)
	}
	workloads := NewWorkloads(client, testNamespace, WorkerConfig{})
	worker := engine.WorkerSpec{Image: "pcsm:1", ImagePullPolicy: "IfNotPresent", Port: 2242, HealthPath: "/metrics",
		Bootstrap: &engine.Command{Args: []string{"reset"}}}
	if err := workloads.Apply(ctx, record, worker); err != nil {
		t.Fatal(err)
	}
	deployment, _ := client.AppsV1().Deployments(testNamespace).Get(ctx, "mig-abc", metav1.GetOptions{})
	job, _ := client.BatchV1().Jobs(testNamespace).Get(ctx, "mig-abc-bootstrap", metav1.GetOptions{})

	target := everest.InstanceRef{K8sCluster: "main", Namespace: "shop", Name: "orders"}
	other := everest.InstanceRef{K8sCluster: "main", Namespace: "shop", Name: "invoices"}
	addPod := func(name string, labels map[string]string, phase corev1.PodPhase) {
		pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: testNamespace, Labels: labels}, Status: corev1.PodStatus{Phase: phase}}
		if _, err := client.CoreV1().Pods(testNamespace).Create(ctx, pod, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	busy := func(ref everest.InstanceRef) bool {
		got, err := workloads.TargetHasWorkloads(ctx, ref)
		if err != nil {
			t.Fatal(err)
		}
		return got
	}

	if err := NewStore(client, testNamespace).Delete(ctx, record.ID); err != nil {
		t.Fatal(err)
	}
	job.Status.Conditions = []batchv1.JobCondition{{Type: batchv1.JobComplete, Status: corev1.ConditionTrue}}
	if _, err := client.BatchV1().Jobs(testNamespace).UpdateStatus(ctx, job, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if !busy(target) || busy(other) {
		t.Fatal("a Deployment without Pods must reserve only its own target")
	}
	if err := client.AppsV1().Deployments(testNamespace).Delete(ctx, deployment.Name, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	job.Status.Conditions = nil
	if _, err := client.BatchV1().Jobs(testNamespace).UpdateStatus(ctx, job, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if !busy(target) {
		t.Fatal("an unfinished bootstrap Job without Pods must block the target")
	}
	addPod("bootstrap", job.Spec.Template.Labels, corev1.PodSucceeded)
	for _, condition := range []batchv1.JobConditionType{batchv1.JobComplete, batchv1.JobFailed} {
		job.Status.Conditions = []batchv1.JobCondition{{Type: condition, Status: corev1.ConditionTrue}}
		if _, err := client.BatchV1().Jobs(testNamespace).UpdateStatus(ctx, job, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		if busy(target) {
			t.Fatalf("a %s bootstrap Job and its terminal Pod must release the target", condition)
		}
	}

	replicaSets := client.AppsV1().ReplicaSets(testNamespace)
	rs := &appsv1.ReplicaSet{ObjectMeta: metav1.ObjectMeta{Name: "worker", Namespace: testNamespace, Labels: deployment.Spec.Template.Labels}}
	if _, err := replicaSets.Create(ctx, rs, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if !busy(target) {
		t.Fatal("a remaining ReplicaSet without Pods must block the target")
	}
	if err := replicaSets.Delete(ctx, rs.Name, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	addPod("worker", deployment.Spec.Template.Labels, corev1.PodRunning)
	if !busy(target) {
		t.Fatal("a running worker pod must block its target")
	}
	if busy(other) {
		t.Fatal("a worker must not block other targets")
	}
	pods := client.CoreV1().Pods(testNamespace)
	pod, err := pods.Get(ctx, "worker", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	now := metav1.Now()
	pod.DeletionTimestamp = &now
	if _, err := pods.Update(ctx, pod, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if !busy(target) {
		t.Fatal("a terminating worker Pod must block its target until it exits")
	}
	if err := pods.Delete(ctx, pod.Name, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	listErr := errors.New("cannot list replica sets")
	client.PrependReactor("list", "replicasets", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, listErr
	})
	if _, err := workloads.TargetHasWorkloads(ctx, target); !errors.Is(err, listErr) {
		t.Fatalf("list error = %v, want %v", err, listErr)
	}
}

func TestWorkloadsBootstrapFailure(t *testing.T) {
	ctx := context.Background()
	client := fake.NewSimpleClientset()
	record, _ := NewStore(client, testNamespace).Create(ctx, testRecord())
	workloads := NewWorkloads(client, testNamespace, WorkerConfig{})
	worker := engine.WorkerSpec{Image: "pcsm:1", ImagePullPolicy: "IfNotPresent", Port: 2242, HealthPath: "/metrics",
		Bootstrap: &engine.Command{Args: []string{"reset"}}}
	if err := workloads.Apply(ctx, record, worker); err != nil {
		t.Fatal(err)
	}
	job, _ := client.BatchV1().Jobs(testNamespace).Get(ctx, "mig-abc-bootstrap", metav1.GetOptions{})
	job.Status.Conditions = []batchv1.JobCondition{{Type: batchv1.JobFailed, Status: corev1.ConditionTrue}}
	if _, err := client.BatchV1().Jobs(testNamespace).UpdateStatus(ctx, job, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	state, err := workloads.Sync(ctx, "mig-abc")
	if err != nil || !state.Failed || state.Ready {
		t.Fatalf("state = %+v, %v", state, err)
	}
}
