package run

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/aifimmunology/go-interlocutor"
	"github.com/aifimmunology/go-workflow-service/internal/log"
	"github.com/aifimmunology/go-workflow-service/model"

	"github.com/google/uuid"
)

// A workflow may only be run by the monitor holding its lease: a claim
// (ClaimedBy) that expires (LeaseUntil). Claiming is one conditional store
// update, so when several monitors race exactly one wins. The owner renews
// the lease every LeaseHeartbeat while it runs; if it crashes or stalls the
// lease lapses and another monitor takes over (running tasks are re-monitored,
// not restarted). Writes to the workflow by the owner are conditional on still
// being the owner ("fencing"), so a monitor that lost its lease cannot
// overwrite its successor.
//
// A workflow's lease_until is never NULL (see model.Workflow.ValidateCreate):
// unclaimed means "expired", so claiming is a plain "leaseUntil < now" test.
// (Both durations are Engine settings: LeaseTTL and LeaseHeartbeat.)

// ErrLeaseLost means a fenced write found someone else holding the workflow.
var ErrLeaseLost = errors.New("workflow lease lost")

func utcNow() time.Time { return time.Now().UTC() }

// claim tries to take the lease on a workflow. It reports whether we now own it.
func (eng *Engine) claim(id uuid.UUID, owner string, ttl time.Duration) (bool, error) {
	until := utcNow().Add(ttl)
	_, err := eng.stores.Workflows.Update(context.Background(), id,
		interlocutor.Patch{"claimedBy": owner, "leaseUntil": until},
		interlocutor.Filter{"leaseUntil": map[string]any{"$lt": utcNow()}})
	switch {
	case err == nil:
		return true, nil
	case interlocutor.KindOf(err) == interlocutor.KindPreconditionFailed:
		return false, nil // somebody else holds it
	default:
		return false, err
	}
}

// renew extends a lease we hold; ErrLeaseLost if we no longer hold it.
func (eng *Engine) renew(id uuid.UUID, owner string, ttl time.Duration) error {
	_, err := eng.stores.Workflows.Update(context.Background(), id,
		interlocutor.Patch{"leaseUntil": utcNow().Add(ttl)},
		interlocutor.Filter{"claimedBy": owner})
	return fenced(err)
}

// release gives up a lease we hold. Best effort: it expires on its own anyway.
func (eng *Engine) release(id uuid.UUID, owner string) {
	_, err := eng.stores.Workflows.Update(context.Background(), id,
		interlocutor.Patch{"claimedBy": "", "leaseUntil": model.Epoch},
		interlocutor.Filter{"claimedBy": owner})
	if err = fenced(err); err != nil && !errors.Is(err, ErrLeaseLost) {
		log.Main.Warning("could not release workflow lease",
			log.D{"workflow": id, "error": err.Error()})
	}
}

func fenced(err error) error {
	if err != nil && interlocutor.KindOf(err) == interlocutor.KindPreconditionFailed {
		return ErrLeaseLost
	}
	return err
}

// holdLease renews w's lease in the background until the returned stop
// function is called (which also releases it). If a renewal fails, w is
// marked lost and no further tasks will be started for it. The monitor keeps
// track of what it holds so that shutdown can release it all at once.
func (m *Monitor) holdLease(w *wkflImpl) (stop func()) {
	id := w.Wkfl.Id
	done := make(chan struct{})
	var once sync.Once
	stopRenew := func() { once.Do(func() { close(done) }) }
	m.heldMu.Lock()
	m.held[id] = &heldLease{w: w, stopRenew: stopRenew}
	m.heldMu.Unlock()
	go func() {
		t := time.NewTicker(m.Heartbeat)
		defer t.Stop()
		for {
			select {
			case <-done:
				return
			case <-t.C:
				if err := m.eng.renew(id, m.ID, m.LeaseTTL); err != nil {
					log.Main.Error("could not renew workflow lease; abandoning workflow",
						log.D{"workflow": id, "monitor": m.ID, "error": err.Error()})
					w.lost.Store(true)
					return
				}
			}
		}
	}()
	return func() {
		stopRenew()
		m.heldMu.Lock()
		delete(m.held, id)
		m.heldMu.Unlock()
		m.eng.release(id, m.ID)
	}
}
