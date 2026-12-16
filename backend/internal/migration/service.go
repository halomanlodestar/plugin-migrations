package migration

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"

	"github.com/openeverest/plugin-migrations/backend/internal/engine"
	"github.com/openeverest/plugin-migrations/backend/internal/engine/pcsm"
	"github.com/openeverest/plugin-migrations/backend/internal/everest"
)

const (
	maxNameLength   = 40
	maxURILength    = 4096
	maxCACertLength = 64 << 10
	idAlphabet      = "abcdefghijklmnopqrstuvwxyz0123456789"
	idRandomLength  = 8
	// Bounds a single worker call so one stuck worker cannot stall a request.
	workerCallTimeout = 5 * time.Second
	// Bounds retries of target-identity cleanup after worker provisioning or
	// migration actions have already failed.
	targetIdentityCleanupTimeout = 30 * time.Second
)

var namePattern = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`)

type Service struct {
	registry       *engine.Registry
	store          Store
	workloads      Workloads
	everest        Everest
	secrets        Secrets
	cleanupEngines map[string]engine.Engine
	now            func() time.Time
	newID          func() string

	// createMu serializes creation so the one-migration-per-target check holds.
	createMu sync.Mutex
	cacheMu  sync.RWMutex
	cache    map[string]observation
}

func NewService(
	registry *engine.Registry,
	store Store,
	workloads Workloads,
	everestAPI Everest,
	secrets Secrets,
	cleanupEngines ...engine.Engine,
) *Service {
	service := &Service{
		registry: registry, store: store, workloads: workloads, everest: everestAPI, secrets: secrets,
		cleanupEngines: map[string]engine.Engine{}, now: time.Now, newID: randomID, cache: map[string]observation{},
	}
	for _, cleanupEngine := range cleanupEngines {
		service.cleanupEngines[cleanupEngine.ID()] = cleanupEngine
	}
	return service
}

func randomID() string {
	random := make([]byte, idRandomLength)
	_, _ = rand.Read(random)
	id := make([]byte, idRandomLength)
	for i, b := range random {
		id[i] = idAlphabet[int(b)%len(idAlphabet)]
	}
	return "mig-" + string(id)
}

func (s *Service) Engines() []engine.Descriptor {
	return s.registry.Descriptors()
}

// Create validates the request, resolves both endpoints with the caller's
// permissions, persists the record and provisions its worker.
func (s *Service) Create(ctx context.Context, token string, request CreateRequest) (View, error) {
	if err := validateCreateRequest(request); err != nil {
		return View{}, err
	}
	registration, ok := s.registry.Lookup(request.Engine)
	if !ok {
		return View{}, newError(KindInvalid, "engine is not available")
	}

	target, targetConn, err := s.resolveInstance(ctx, token, request.Target)
	if err != nil {
		return View{}, err
	}
	var (
		source     Endpoint
		sourceConn engine.Connection
	)
	if request.Source.Type == EndpointInstance {
		source, sourceConn, err = s.resolveInstance(ctx, token, request.Source)
		if err != nil {
			return View{}, err
		}
	} else {
		sourceTypes := registration.Engine.Describe().SourceDatabaseTypes
		if len(sourceTypes) != 1 {
			return View{}, newError(KindInvalid, "engine cannot infer the external source database type")
		}
		source = Endpoint{Type: EndpointExternal, DatabaseType: sourceTypes[0]}
		sourceConn = engine.Connection{URI: strings.TrimSpace(request.Source.URI), CACert: request.Source.CACert}
	}

	sourceInfo := engine.EndpointInfo{DatabaseType: source.DatabaseType, Provider: source.Provider}
	targetInfo := engine.EndpointInfo{DatabaseType: target.DatabaseType, Provider: target.Provider}
	if _, err := s.registry.Resolve(request.Engine, sourceInfo, targetInfo); err != nil {
		return View{}, err
	}
	if !slices.Contains(registration.Engine.Describe().TargetProviders, target.Provider) {
		return View{}, newError(KindInvalid, "engine does not support the target instance's provider")
	}
	var (
		storageRef *BackupStorageRef
		storage    *engine.BackupStorage
	)
	switch {
	case registration.Engine.Describe().RequiresBackupStorage:
		if request.BackupStorage == nil || strings.TrimSpace(request.BackupStorage.Name) == "" {
			return View{}, newError(KindInvalid, "choose a backup storage")
		}
		storageRef = &BackupStorageRef{Namespace: target.Namespace, Name: strings.TrimSpace(request.BackupStorage.Name)}
		if storage, err = s.resolveBackupStorage(ctx, token, target.K8sCluster, *storageRef); err != nil {
			return View{}, err
		}
	case request.BackupStorage != nil:
		return View{}, newError(KindInvalid, "this engine does not use a backup storage")
	}

	s.createMu.Lock()
	defer s.createMu.Unlock()
	if err := s.ensureTargetIsFree(ctx, target, request.Engine); err != nil {
		return View{}, err
	}

	id := s.newID()
	targetProvisioner, provisionsTarget := registration.Engine.(engine.TargetCredentialProvisioner)
	provisionsTarget = provisionsTarget && targetProvisioner.TargetCredentialsEnabled()
	targetInstance := engine.TargetInstance{
		Provider: target.Provider, Namespace: target.Namespace, Name: target.Name,
	}
	providerTargetConn := targetConn
	prepared, err := registration.Engine.Prepare(engine.PrepareInput{
		MigrationID: id, Source: sourceInfo, Target: targetInfo,
		SourceConn: sourceConn, TargetConn: targetConn, Options: request.Options, Runner: registration.Runner,
		BackupStorage: storage,
	})
	if err != nil {
		return View{}, err
	}
	if source.Type == EndpointExternal {
		source.Display = prepared.SourceDisplay
	}

	record, err := s.store.Create(ctx, Record{
		ID: id, Name: request.Name, Engine: request.Engine, Source: source, Target: target,
		Options: prepared.Snapshot, WorkerPort: prepared.Worker.Port, CreatedAt: s.now().UTC(), BackupStorage: storageRef,
	})
	if err != nil {
		return View{}, err
	}
	cleanupTarget := func() error {
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), targetIdentityCleanupTimeout)
		defer cancel()
		err := targetProvisioner.CleanupTargetConnection(cleanupCtx, id, targetInstance, providerTargetConn)
		if err != nil {
			log.Printf("migration %s: roll back target identity: %v", id, err)
		}
		return err
	}
	if provisionsTarget {
		scopedTargetConn, provisionErr := targetProvisioner.ProvisionTargetConnection(
			ctx, id, targetInstance, providerTargetConn,
		)
		if provisionErr != nil {
			log.Printf("migration %s: provision target identity: %v", id, provisionErr)
			if cleanupErr := cleanupTarget(); cleanupErr == nil {
				if deleteErr := s.store.Delete(context.WithoutCancel(ctx), id); deleteErr != nil {
					log.Printf("migration %s: roll back record: %v", id, deleteErr)
				}
			} else {
				s.storeFailedIdentityObservation(id, "target identity provisioning may have partially succeeded")
			}
			return View{}, newError(KindUnavailable, "failed to provision a migration identity on the target")
		}
		targetConn = scopedTargetConn
		prepared, err = registration.Engine.Prepare(engine.PrepareInput{
			MigrationID: id, Source: sourceInfo, Target: targetInfo,
			SourceConn: sourceConn, TargetConn: targetConn, Options: request.Options, Runner: registration.Runner,
			BackupStorage: storage,
		})
		if err != nil {
			if cleanupErr := cleanupTarget(); cleanupErr == nil {
				_ = s.store.Delete(context.WithoutCancel(ctx), id)
			} else {
				s.storeFailedIdentityObservation(id, "target identity cleanup failed while preparing the worker")
			}
			return View{}, err
		}
	}
	if err := s.workloads.Apply(ctx, record, prepared.Worker); err != nil {
		log.Printf("migration %s: provision worker: %v", id, err)
		keepRecord := false
		if provisionsTarget {
			keepRecord = cleanupTarget() != nil
		}
		if keepRecord {
			s.storeFailedIdentityObservation(id, "target identity cleanup failed after worker provisioning")
		} else {
			if deleteErr := s.store.Delete(context.WithoutCancel(ctx), id); deleteErr != nil {
				log.Printf("migration %s: roll back record: %v", id, deleteErr)
			}
		}
		return View{}, newError(KindUnavailable, "failed to provision the migration worker")
	}
	initial := observation{status: engine.Status{Phase: engine.PhaseProvisioning}, at: s.now().UTC()}
	s.storeObservation(id, initial)
	return newView(record, initial), nil
}

func (s *Service) storeFailedIdentityObservation(id, message string) {
	s.storeObservation(id, observation{
		status: engine.Status{Phase: engine.PhaseFailed, Error: message},
		at:     s.now().UTC(),
	})
}

func validateCreateRequest(request CreateRequest) error {
	if !namePattern.MatchString(request.Name) || len(request.Name) > maxNameLength {
		return newError(KindInvalid, fmt.Sprintf("name must be 1-%d lowercase letters, digits or '-', starting and ending with a letter or digit", maxNameLength))
	}
	if strings.TrimSpace(request.Engine) == "" {
		return newError(KindInvalid, "engine is required")
	}
	if request.Target.Type != EndpointInstance {
		return newError(KindInvalid, "target must be an OpenEverest instance")
	}
	if err := validateInstanceRequest("target", request.Target); err != nil {
		return err
	}
	switch request.Source.Type {
	case EndpointInstance:
		if err := validateInstanceRequest("source", request.Source); err != nil {
			return err
		}
		if request.Source.K8sCluster == request.Target.K8sCluster && request.Source.Namespace == request.Target.Namespace &&
			request.Source.Name == request.Target.Name {
			return newError(KindInvalid, "source and target must be different instances")
		}
	case EndpointExternal:
		if strings.TrimSpace(request.Source.URI) == "" || len(request.Source.URI) > maxURILength {
			return newError(KindInvalid, "source uri is required and must be at most 4096 characters")
		}
		if len(request.Source.CACert) > maxCACertLength {
			return newError(KindInvalid, "source caCert must be at most 64 KiB")
		}
	default:
		return newError(KindInvalid, "source type must be instance or external")
	}
	return nil
}

func validateInstanceRequest(role string, request EndpointRequest) error {
	if strings.TrimSpace(request.K8sCluster) == "" || strings.TrimSpace(request.Namespace) == "" || strings.TrimSpace(request.Name) == "" {
		return newError(KindInvalid, role+" instance requires k8sCluster, namespace and name")
	}
	if request.URI != "" || request.CACert != "" {
		return newError(KindInvalid, role+" instance must not include uri or caCert")
	}
	return nil
}

// resolveInstance reads connection details with the caller's JWT, which also
// proves the caller holds read-connection on the instance.
func (s *Service) resolveInstance(ctx context.Context, token string, request EndpointRequest) (Endpoint, engine.Connection, error) {
	ref := everest.InstanceRef{K8sCluster: request.K8sCluster, Namespace: request.Namespace, Name: request.Name}
	details, err := s.everest.GetConnection(ctx, token, ref)
	if err != nil {
		return Endpoint{}, engine.Connection{}, err
	}
	if details.Type == "" || details.URI == "" {
		return Endpoint{}, engine.Connection{}, newError(KindInvalid, fmt.Sprintf("instance %s/%s has no usable connection details yet", ref.Namespace, ref.Name))
	}
	endpoint := Endpoint{
		Type: EndpointInstance, K8sCluster: ref.K8sCluster, Namespace: ref.Namespace, Name: ref.Name,
		Provider: details.Provider, DatabaseType: details.Type,
	}
	connection := engine.Connection{URI: details.URI, Username: details.Username, Password: details.Password, CACert: details.CACert,
		Properties: details.Properties}
	return endpoint, connection, nil
}

// resolveBackupStorage reads the storage with the caller's JWT, which proves
// the caller may read it, then its credentials Secret with the plugin's
// ServiceAccount: the OpenEverest API does not return credentials. The
// Secret's name comes from the storage, never from the request.
func (s *Service) resolveBackupStorage(ctx context.Context, token, k8sCluster string, ref BackupStorageRef) (*engine.BackupStorage, error) {
	spec, err := s.everest.GetBackupStorage(ctx, token, everest.BackupStorageRef{K8sCluster: k8sCluster, Namespace: ref.Namespace, Name: ref.Name})
	if errors.Is(err, everest.ErrNotFound) {
		return nil, newError(KindInvalid, fmt.Sprintf("backup storage %s/%s not found", ref.Namespace, ref.Name))
	}
	if err != nil {
		return nil, err
	}
	location := spec.ObjectStore()
	switch {
	case spec.Class() != "s3":
		return nil, newError(KindInvalid, fmt.Sprintf("backup storage %s must use the s3 BackupStorageClass, not %q", ref.Name, spec.Class()))
	case spec.Authentication.Mode != "AccessKey" || spec.Authentication.CredentialsSecretRef == nil ||
		spec.Authentication.CredentialsSecretRef.Name == "":
		return nil, newError(KindInvalid, fmt.Sprintf("backup storage %s must use AccessKey authentication with a credentials Secret", ref.Name))
	case location == nil || location.Bucket == "":
		return nil, newError(KindInvalid, fmt.Sprintf("backup storage %s has no bucket", ref.Name))
	}
	parameters, err := spec.S3Parameters()
	if err != nil {
		return nil, newError(KindInvalid, fmt.Sprintf("backup storage %s has %v", ref.Name, err))
	}
	if s.secrets == nil {
		return nil, newError(KindUnavailable, "the plugin cannot read backup storage credentials")
	}
	data, err := s.secrets.ReadSecret(ctx, ref.Namespace, spec.Authentication.CredentialsSecretRef.Name)
	if err != nil {
		log.Printf("read the credentials of backup storage %s/%s: %v", ref.Namespace, ref.Name, err)
		return nil, newError(KindUnavailable, fmt.Sprintf("could not read the credentials of backup storage %s", ref.Name))
	}
	storage := &engine.BackupStorage{
		Namespace: ref.Namespace, Name: ref.Name,
		EndpointURL: parameters.EndpointURL, Bucket: location.Bucket, Prefix: strings.Trim(location.Prefix, "/"), Region: parameters.Region,
		ForcePathStyle:  parameters.ForcePathStyle != nil && *parameters.ForcePathStyle,
		VerifyTLS:       spec.TLS == nil || !spec.TLS.InsecureSkipVerify,
		AccessKeyID:     string(data["AWS_ACCESS_KEY_ID"]),
		SecretAccessKey: string(data["AWS_SECRET_ACCESS_KEY"]),
	}
	if spec.TLS != nil && spec.TLS.CA != nil {
		if storage.CACert, err = s.readStorageCA(ctx, ref, spec.TLS.CA.SecretKeyRef); err != nil {
			return nil, err
		}
	}
	if storage.AccessKeyID == "" || storage.SecretAccessKey == "" {
		return nil, newError(KindInvalid, fmt.Sprintf("the credentials Secret of backup storage %s lacks AWS_ACCESS_KEY_ID or AWS_SECRET_ACCESS_KEY", ref.Name))
	}
	return storage, nil
}

// readStorageCA reads the PEM bundle a BackupStorage's tls.ca names.
func (s *Service) readStorageCA(ctx context.Context, ref BackupStorageRef, secretKey *everest.SecretKeyRef) (string, error) {
	if secretKey == nil || secretKey.Name == "" || secretKey.Key == "" {
		return "", newError(KindInvalid, fmt.Sprintf("backup storage %s has a tls.ca without a secretKeyRef", ref.Name))
	}
	data, err := s.secrets.ReadSecret(ctx, ref.Namespace, secretKey.Name)
	if err != nil {
		log.Printf("read the CA bundle of backup storage %s/%s: %v", ref.Namespace, ref.Name, err)
		return "", newError(KindUnavailable, fmt.Sprintf("could not read the CA bundle of backup storage %s", ref.Name))
	}
	if strings.TrimSpace(string(data[secretKey.Key])) == "" {
		return "", newError(KindInvalid, fmt.Sprintf("the CA Secret of backup storage %s lacks the key %s", ref.Name, secretKey.Key))
	}
	return string(data[secretKey.Key]), nil
}

// A new PCSM run can keep completed PCSM records once the old workloads are
// gone. The new bootstrap resets the shared lease and checkpoints in the target.
func (s *Service) ensureTargetIsFree(ctx context.Context, target Endpoint, engineID string) error {
	records, err := s.store.List(ctx)
	if err != nil {
		return err
	}
	ref := target.instanceRef()
	for _, record := range records {
		if record.Target.instanceRef() != ref {
			continue
		}
		if engineID == pcsm.ID && record.Engine == pcsm.ID &&
			record.Completion != nil && record.Completion.validate() == nil {
			continue
		}
		return newError(KindConflict, fmt.Sprintf("target instance already has a migration (%s); delete it before starting a new one", record.Name))
	}
	busy, err := s.workloads.TargetHasWorkloads(ctx, ref)
	if err != nil {
		return err
	}
	if busy {
		return newError(KindConflict, "a previous migration to this target is still shutting down; try again in a few seconds")
	}
	return nil
}

// List returns the migrations the caller can see, newest first, using cached
// observations so listing never fans out to every worker.
func (s *Service) List(ctx context.Context, token string) ([]View, error) {
	records, err := s.store.List(ctx)
	if err != nil {
		return nil, err
	}
	access := map[everest.InstanceRef]error{}
	canRead := func(ref everest.InstanceRef) error {
		if err, checked := access[ref]; checked {
			return err
		}
		err := s.everest.CheckAccess(ctx, token, ref)
		access[ref] = err
		return err
	}

	views := make([]View, 0, len(records))
	for _, record := range records {
		if err := s.authorizeView(record, canRead); err != nil {
			if errors.Is(err, everest.ErrForbidden) || errors.Is(err, everest.ErrNotFound) {
				continue
			}
			return nil, err
		}
		views = append(views, newView(record, s.cachedObservation(record)))
	}
	slices.SortFunc(views, func(a, b View) int { return b.CreatedAt.Compare(a.CreatedAt) })
	return views, nil
}

func (s *Service) authorizeView(record Record, canRead func(everest.InstanceRef) error) error {
	if err := canRead(record.Target.instanceRef()); err != nil {
		return err
	}
	if record.Source.Type == EndpointInstance {
		return canRead(record.Source.instanceRef())
	}
	return nil
}

// authorizeMutation requires read-connection on every managed endpoint.
func (s *Service) authorizeMutation(ctx context.Context, token string, record Record) error {
	if _, err := s.everest.GetConnection(ctx, token, record.Target.instanceRef()); err != nil {
		return err
	}
	if record.Source.Type == EndpointInstance {
		if _, err := s.everest.GetConnection(ctx, token, record.Source.instanceRef()); err != nil {
			return err
		}
	}
	return nil
}

// Get returns live status, or the durable result of a completed migration.
func (s *Service) Get(ctx context.Context, token, id string) (View, error) {
	record, err := s.store.Get(ctx, id)
	if err != nil {
		return View{}, err
	}
	if err := s.authorizeView(record, func(ref everest.InstanceRef) error { return s.everest.CheckAccess(ctx, token, ref) }); err != nil {
		return View{}, hideForbidden(err)
	}
	record, observed, err := s.refresh(ctx, record)
	if err != nil {
		return View{}, err
	}
	s.storeObservation(id, observed)
	return newView(record, observed), nil
}

// hideForbidden reports inaccessible migrations as missing so IDs do not leak.
func hideForbidden(err error) error {
	if errors.Is(err, everest.ErrForbidden) || errors.Is(err, everest.ErrNotFound) {
		return newError(KindNotFound, "migration not found")
	}
	return err
}

// Act performs pause, resume or cutover after checking the live phase allows it.
func (s *Service) Act(ctx context.Context, token, id string, action Action) (View, error) {
	if action == ActionDelete || !slices.Contains([]Action{ActionPause, ActionResume, ActionCutover}, action) {
		return View{}, newError(KindInvalid, "unsupported action")
	}
	record, err := s.store.Get(ctx, id)
	if err != nil {
		return View{}, err
	}
	if err := s.authorizeMutation(ctx, token, record); err != nil {
		return View{}, hideForbidden(err)
	}
	if record.Completion != nil {
		return View{}, newError(KindConflict, "cannot act on a migration with a saved final result")
	}
	registration, ok := s.registry.Lookup(record.Engine)
	if !ok {
		return View{}, newError(KindUnavailable, "the migration's engine is no longer enabled")
	}

	record, current, err := s.refresh(ctx, record)
	if err != nil {
		return View{}, err
	}
	if !slices.Contains(allowedActions(current), action) {
		return View{}, newError(KindConflict, fmt.Sprintf("cannot %s a migration in phase %s", action, current.status.Phase))
	}
	controller := registration.Engine.Controller(s.workloads.BaseURL(record.ID, record.WorkerPort))
	callCtx, cancel := context.WithTimeout(ctx, workerCallTimeout)
	defer cancel()
	switch action {
	case ActionPause:
		err = controller.Pause(callCtx)
	case ActionResume:
		err = controller.Resume(callCtx)
	case ActionCutover:
		err = controller.Cutover(callCtx)
	}
	if err != nil {
		return View{}, err
	}
	if action == ActionCutover {
		now := s.now().UTC()
		if updated, err := s.updateRecord(ctx, id, func(current *Record) bool {
			current.CutoverRequestedAt = &now
			return true
		}); err == nil {
			record = updated
		} else {
			log.Printf("migration %s: record cutover request: %v", id, err)
		}
	}
	refreshed, observed, err := s.refresh(ctx, record)
	if err != nil {
		// The worker already accepted the command; a later observation must not
		// turn its persistence failure into a failed action or replay the RPC.
		observed = observation{status: engine.Status{
			Phase: engine.PhaseUnknown, Error: err.Error(),
			Message: fmt.Sprintf("The %s request was accepted. Refresh the migration to read its final result.", action),
		}, at: s.now().UTC()}
	} else {
		record = refreshed
	}
	s.storeObservation(id, observed)
	return newView(record, observed), nil
}

// Delete removes the record and, through ownership, its worker. Target data
// stays. Engines that leave state on the source or target (Teardowner) clean
// it up first; force skips that step, e.g. when the source no longer exists.
func (s *Service) Delete(ctx context.Context, token, id string, force bool) error {
	record, err := s.store.Get(ctx, id)
	if err != nil {
		return err
	}
	if err := s.authorizeMutation(ctx, token, record); err != nil {
		return hideForbidden(err)
	}
	teardownSucceeded := true
	if !force {
		if err := s.teardown(ctx, record); err != nil {
			return err
		}
	} else if s.hasScopedTarget(record.Engine) {
		if err := s.teardown(ctx, record); err != nil {
			log.Printf("migration %s: force delete could not quiesce scoped target: %v", id, err)
			teardownSucceeded = false
		}
	}
	if teardownSucceeded {
		if err := s.cleanupTargetConnection(ctx, token, record); err != nil {
			if !force {
				return err
			}
			log.Printf("migration %s: force delete without target identity cleanup: %v", id, err)
		}
	}
	if err := s.store.Delete(ctx, id); err != nil {
		return err
	}
	s.cacheMu.Lock()
	delete(s.cache, id)
	s.cacheMu.Unlock()
	return nil
}

func (s *Service) cleanupTargetConnection(ctx context.Context, token string, record Record) error {
	cleanupEngine, ok := s.cleanupEngine(record.Engine)
	if !ok {
		return nil
	}
	provisioner, ok := cleanupEngine.(engine.TargetCredentialProvisioner)
	if !ok || !provisioner.TargetCredentialsEnabled() {
		return nil
	}
	_, targetConnection, err := s.resolveInstance(ctx, token, EndpointRequest{
		Type:       EndpointInstance,
		K8sCluster: record.Target.K8sCluster,
		Namespace:  record.Target.Namespace,
		Name:       record.Target.Name,
	})
	if err != nil {
		return err
	}
	target := engine.TargetInstance{
		Provider:  record.Target.Provider,
		Namespace: record.Target.Namespace,
		Name:      record.Target.Name,
	}
	if err := provisioner.CleanupTargetConnection(ctx, record.ID, target, targetConnection); err != nil {
		log.Printf("migration %s: clean up target identity: %v", record.ID, err)
		return newError(KindUnavailable, "could not remove the migration identity from the target")
	}
	return nil
}

func (s *Service) cleanupEngine(id string) (engine.Engine, bool) {
	if registration, ok := s.registry.Lookup(id); ok {
		return registration.Engine, true
	}
	cleanupEngine, ok := s.cleanupEngines[id]
	return cleanupEngine, ok
}

func (s *Service) hasScopedTarget(id string) bool {
	cleanupEngine, ok := s.cleanupEngine(id)
	if !ok {
		return false
	}
	_, ok = cleanupEngine.(engine.TargetCredentialProvisioner)
	return ok && cleanupEngine.(engine.TargetCredentialProvisioner).TargetCredentialsEnabled()
}

// teardown skips completed PCSM workers, which can already be retired, and
// workers that neither started nor provisioned target-scoped credentials.
func (s *Service) teardown(ctx context.Context, record Record) error {
	if record.Engine == pcsm.ID && record.Completion != nil && record.Completion.validate() == nil {
		return nil
	}

	cleanupEngine, ok := s.cleanupEngine(record.Engine)
	if !ok {
		return nil
	}
	provisioner, hasScopedTarget := cleanupEngine.(engine.TargetCredentialProvisioner)
	hasScopedTarget = hasScopedTarget && provisioner.TargetCredentialsEnabled()
	if record.StartedAt == nil {
		if !hasScopedTarget {
			return nil
		}
		worker, err := s.workloads.Sync(ctx, record.ID)
		switch {
		case apierrors.IsNotFound(err):
			return nil
		case err != nil:
			return err
		case !worker.Ready:
			return nil
		}
	}
	teardowner, ok := cleanupEngine.Controller(s.workloads.BaseURL(record.ID, record.WorkerPort)).(engine.Teardowner)
	if !ok {
		return nil
	}
	if err := teardowner.Teardown(ctx); err != nil {
		log.Printf("migration %s: teardown: %v", record.ID, err)
		return newError(KindUnavailable, fmt.Sprintf(
			"could not clean up the migration's replication resources (%s); fix the cause and retry, or force the deletion and clean up manually",
			err.Error()))
	}
	return nil
}

// observe reads the worker's live status, mapping unavailability onto phases.
func (s *Service) observe(ctx context.Context, record Record) observation {
	now := s.now().UTC()
	registration, ok := s.registry.Lookup(record.Engine)
	if !ok {
		return observation{status: engine.Status{Phase: engine.PhaseUnknown, Error: "the migration's engine is no longer enabled"}, at: now}
	}
	callCtx, cancel := context.WithTimeout(ctx, workerCallTimeout)
	defer cancel()

	notReadyPhase := engine.PhaseUnknown
	if record.StartedAt == nil {
		notReadyPhase = engine.PhaseProvisioning
	}
	worker, err := s.workloads.Sync(callCtx, record.ID)
	switch {
	case err != nil:
		log.Printf("migration %s: sync worker: %v", record.ID, err)
		return observation{status: engine.Status{Phase: notReadyPhase, Error: "The migration worker state could not be read"}, at: now}
	case worker.Failed:
		return observation{status: engine.Status{Phase: engine.PhaseFailed, Error: worker.Message}, at: now}
	case !worker.Ready:
		return observation{status: engine.Status{Phase: notReadyPhase, Message: worker.Message}, at: now}
	}
	status, err := registration.Engine.Controller(s.workloads.BaseURL(record.ID, record.WorkerPort)).Status(callCtx)
	if err != nil {
		return observation{status: engine.Status{Phase: notReadyPhase, Error: err.Error()}, at: now}
	}
	if status.Phase == engine.PhaseCompleted {
		now = s.now().UTC()
	}
	return observation{status: status, at: now, workerReady: true, canPause: registration.Engine.Describe().CanPause}
}

func (s *Service) storeObservation(id string, observed observation) {
	s.cacheMu.Lock()
	defer s.cacheMu.Unlock()
	s.cache[id] = observed
}

func (s *Service) cachedObservation(record Record) observation {
	if record.Completion != nil {
		return record.Completion.observation()
	}
	s.cacheMu.RLock()
	observed, ok := s.cache[record.ID]
	s.cacheMu.RUnlock()
	if ok {
		return observed
	}
	if record.StartedAt == nil {
		return observation{status: engine.Status{Phase: engine.PhaseProvisioning}}
	}
	return observation{status: engine.Status{Phase: engine.PhaseUnknown}}
}
