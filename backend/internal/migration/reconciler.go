package migration

import (
	"context"
	"log"
	"time"

	"github.com/openeverest/plugin-migrations/backend/internal/engine"
	"github.com/openeverest/plugin-migrations/backend/internal/engine/pcsm"
)

// Reconcile refreshes active migrations, starts idle workers, and retires
// PCSM workers after their completed result is saved.
func (s *Service) Reconcile(ctx context.Context) {
	records, err := s.store.List(ctx)
	if err != nil {
		log.Printf("reconcile: list migrations: %v", err)
		return
	}
	live := make(map[string]struct{}, len(records))
	for _, record := range records {
		if ctx.Err() != nil {
			return
		}
		live[record.ID] = struct{}{}
		s.reconcileRecord(ctx, record.ID)
	}

	s.cacheMu.Lock()
	for id := range s.cache {
		if _, exists := live[id]; !exists {
			delete(s.cache, id)
		}
	}
	s.cacheMu.Unlock()
}

func (s *Service) reconcileRecord(ctx context.Context, id string) {
	record, err := s.store.Get(ctx, id)

	if err != nil {
		if KindOf(err) != KindNotFound {
			log.Printf("migration %s: read record: %v", id, err)
		}

		return
	}

	record, observed, err := s.refresh(ctx, record)

	if err == nil && record.StartedAt == nil && observed.status.Idle {
		if started, ok := s.start(ctx, record); ok {
			record, observed, err = s.refresh(ctx, started)
		}
	}

	if err != nil {
		observed = observation{status: engine.Status{Phase: engine.PhaseUnknown, Error: "The migration result could not be refreshed"}, at: s.now().UTC()}
	} else if record.Engine == pcsm.ID && observed.status.Phase == engine.PhaseCompleted {
		if err := s.workloads.Retire(ctx, record); err != nil {
			log.Printf("migration %s: retire worker: %v", id, err)
		}
	}

	s.storeObservation(id, observed)
}

func (s *Service) start(ctx context.Context, record Record) (Record, bool) {
	registration, ok := s.registry.Lookup(record.Engine)
	if !ok {
		return record, false
	}
	callCtx, cancel := context.WithTimeout(ctx, workerCallTimeout)
	defer cancel()
	controller := registration.Engine.Controller(s.workloads.BaseURL(record.ID, record.WorkerPort))
	if err := controller.Start(callCtx, record.Options); err != nil {
		log.Printf("migration %s: start: %v", record.ID, err)
		return record, false
	}
	now := s.now().UTC()
	updated, err := s.updateRecord(ctx, record.ID, func(current *Record) bool {
		if current.StartedAt != nil {
			return false
		}
		current.StartedAt = &now
		return true
	})
	if err != nil {
		// The engine treats a repeated start as success, so the next pass retries safely.
		log.Printf("migration %s: record start: %v", record.ID, err)
		return record, false
	}
	log.Printf("migration %s: started", record.ID)
	return updated, true
}

// RunReconciler reconciles immediately and then every interval until ctx ends.
func (s *Service) RunReconciler(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		s.Reconcile(ctx)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
