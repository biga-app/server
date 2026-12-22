package service

import (
	"context"
	"slices"
	"time"

	"github.com/biga-app/server/internal/store"
)

// CleanupResult reports what a retention sweep did.
type CleanupResult struct {
	// Ended counts active sessions marked ended because their CLI went
	// silent past the abandon window.
	Ended int64 `json:"ended"`
	// Deleted counts ended sessions removed after the retention period.
	Deleted int64 `json:"deleted"`
	// Orphans counts uploaded blobs removed because no snapshot or
	// checkpoint ever referred to them.
	Orphans int64 `json:"orphans"`
	// Skipped is true when another instance was already sweeping.
	Skipped bool `json:"skipped,omitempty"`
}

const (
	// deleteBatch is how many sessions are removed at a time.
	deleteBatch = 200
	// orphanBatch is how many orphaned blobs are removed at a time.
	orphanBatch = 1000
	// maxBatches bounds one sweep; what is left waits for the next.
	maxBatches = 50
	// defaultOrphanAfter is how long unreferenced uploads are kept, long
	// enough for a slow first upload to finish.
	defaultOrphanAfter = 24 * time.Hour
)

// Cleanup runs the retention sweep once. Only one instance sweeps at a
// time.
func (s *Service) Cleanup(ctx context.Context) (CleanupResult, error) {
	var res CleanupResult
	now := s.now()
	ran, err := s.store.WithCleanupLock(ctx, func() error {
		var err error
		if res.Ended, err = s.store.Q().MarkAbandoned(ctx, now.Add(-s.opts.AbandonAfter)); err != nil {
			return err
		}
		if res.Deleted, err = s.deleteExpired(ctx, now); err != nil {
			return err
		}
		res.Orphans, err = s.deleteOrphans(ctx, now)
		return err
	})
	res.Skipped = !ran && err == nil
	return res, err
}

// deleteExpired removes sessions past retention, a batch at a time. A session
// whose objects cannot be deleted is skipped for the rest of the sweep, so it
// does not hold up the ones behind it.
func (s *Service) deleteExpired(ctx context.Context, now time.Time) (int64, error) {
	cutoff, skip := now.Add(-s.opts.Retention), slices.Clone(s.opts.Protected)
	var deleted int64
	for range maxBatches {
		ids, err := s.store.Q().ExpiredSessionIDs(ctx, cutoff, skip, deleteBatch)
		if err != nil || len(ids) == 0 {
			return deleted, err
		}
		removable, stuck := s.deleteSessionObjects(ctx, ids)
		skip = append(skip, stuck...)
		n, err := s.store.Q().DeleteSessions(ctx, removable)
		deleted += n
		if err != nil || len(ids) < deleteBatch {
			return deleted, err
		}
	}
	return deleted, nil
}

// deleteSessionObjects removes the sessions' objects ahead of their rows, since
// deleting the rows first would strand the objects. It reports which sessions
// can go and which have to stay.
func (s *Service) deleteSessionObjects(ctx context.Context, ids []string) (removable, stuck []string) {
	for _, id := range ids {
		if err := s.store.DeleteObjects(ctx, id); err != nil {
			s.log.Error("delete session objects", "session", id, "error", err)
			stuck = append(stuck, id)
			continue
		}
		removable = append(removable, id)
	}
	return removable, stuck
}

// deleteOrphans removes blobs that were uploaded but never referenced, a batch
// at a time.
func (s *Service) deleteOrphans(ctx context.Context, now time.Time) (int64, error) {
	after := s.opts.OrphanAfter
	if after <= 0 {
		after = defaultOrphanAfter
	}
	var deleted int64
	for range maxBatches {
		n, err := s.deleteOrphanBatch(ctx, now.Add(-after))
		deleted += n
		if err != nil || n < orphanBatch {
			return deleted, err
		}
	}
	return deleted, nil
}

// deleteOrphanBatch removes rows first and only the ones still unreferenced at
// that moment, so content a late request has just claimed is never taken from
// under it. The rows and the storage they give back change together.
func (s *Service) deleteOrphanBatch(ctx context.Context, cutoff time.Time) (int64, error) {
	var gone []store.BlobRef
	err := s.store.Tx(ctx, func(q *store.Queries) error {
		refs, err := q.UnattachedBlobs(ctx, cutoff, "", orphanBatch)
		if err != nil {
			return err
		}
		if err := q.LockSessions(ctx, sessionsOf(refs)); err != nil {
			return err
		}
		gone, err = q.DeleteBlobs(ctx, refs)
		return err
	})
	if err != nil {
		return 0, err
	}
	if err := s.store.DeleteBlobObjects(ctx, gone); err != nil {
		s.log.Error("delete orphaned objects", "count", len(gone), "error", err)
	}
	return int64(len(gone)), nil
}

func sessionsOf(refs []store.BlobRef) []string {
	ids := make([]string, len(refs))
	for i, r := range refs {
		ids[i] = r.SessionID
	}
	slices.Sort(ids)
	return slices.Compact(ids)
}

// RunCleanup sweeps every interval until ctx is done.
func (s *Service) RunCleanup(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		return
	}
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		res, err := s.Cleanup(ctx)
		switch {
		case ctx.Err() != nil:
			return
		case err != nil:
			s.log.Error("retention sweep failed", "error", err)
		case res.Ended > 0 || res.Deleted > 0 || res.Orphans > 0:
			s.log.Info("retention sweep", "ended", res.Ended, "deleted", res.Deleted, "orphans", res.Orphans)
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}
