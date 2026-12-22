package httpapi

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/biga-app/server/internal/objstore"
	"github.com/biga-app/server/internal/service"
	bigav1 "github.com/biga-app/server/internal/wirepb/biga/v1"
)

type stuckStore struct {
	*objstore.Memory
	prefix string
}

func (s *stuckStore) DeletePrefix(ctx context.Context, prefix string) error {
	if strings.HasPrefix(prefix, s.prefix) {
		return errors.New("object store refused the delete")
	}
	return s.Memory.DeletePrefix(ctx, prefix)
}

func TestSweepClearsABacklogLargerThanOneBatch(t *testing.T) {
	t.Parallel()
	objects := &stuckStore{Memory: objstore.NewMemory(), prefix: "sessions/stuck-"}
	h := newHarness(t, nil, withObjects(objects), withDatabase(scratchDatabase(t)), withService(func(o *service.Options) {
		o.Retention, o.OrphanAfter, o.AbandonAfter = time.Hour, time.Hour, time.Hour
	}))
	var seeded int
	if err := h.query(`
		WITH stuck AS (
			INSERT INTO sessions (id, title, status, ended_at)
			SELECT 'stuck-' || n, 't', 'ended', now() - interval '9 days' FROM generate_series(1, 200) n RETURNING 1
		), expired AS (
			INSERT INTO sessions (id, title, status, ended_at)
			SELECT 'old-' || n, 't', 'ended', now() - interval '2 days' FROM generate_series(1, 450) n RETURNING 1
		), live AS (
			INSERT INTO sessions (id, title, storage_bytes) VALUES ('live', 't', 5000) RETURNING id
		), orphans AS (
			INSERT INTO blobs (session_id, hash, content, size, stored_bytes, created_at)
			SELECT live.id, 'hash-' || n, 'x', 1, 1, now() - interval '2 days' FROM live, generate_series(1, 2100) n RETURNING 1
		)
		SELECT (SELECT count(*) FROM expired) + (SELECT count(*) FROM orphans) + (SELECT count(*) FROM stuck)`).Scan(&seeded); err != nil {
		t.Fatal(err)
	}

	res, err := h.svc.Cleanup(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if res.Deleted != 450 || res.Orphans != 2100 {
		t.Errorf("one sweep removed %d sessions and %d uploads, want 450 and 2100", res.Deleted, res.Orphans)
	}
	var left int
	if err := h.query(`SELECT count(*) FROM sessions WHERE id LIKE 'stuck-%'`).Scan(&left); err != nil || left != 200 {
		t.Errorf("sessions whose objects could not be deleted: %d left, %v, want all 200", left, err)
	}
}

func TestSweepAndUploadsDoNotDeadlock(t *testing.T) {
	t.Parallel()
	h := newHarness(t, nil, withDatabase(scratchDatabase(t)), withService(func(o *service.Options) {
		o.Retention, o.OrphanAfter, o.AbandonAfter = time.Hour, time.Nanosecond, time.Hour
	}))
	id := newSessionID(t)
	token := h.create(id)
	done := make(chan error, 1)
	go func() {
		for range 60 {
			if _, err := h.svc.Cleanup(t.Context()); err != nil {
				done <- err
				return
			}
		}
		done <- nil
	}()
	for i := range 60 {
		content := strings.Repeat("line\n", i+1)
		h.expect(req{method: "POST", path: "/api/sessions/" + id + "/blobs", token: token, body: &bigav1.UploadBlobsRequest{Blobs: []*bigav1.Blob{blob(content)}}}, 202, "")
		h.expect(req{method: "POST", path: "/api/sessions/" + id + "/checkpoint", token: token, body: checkpoint(id, entry("a.txt", "modified", content))}, 202, "")
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	var fc bigav1.FileContent
	h.expect(req{method: "GET", path: "/api/sessions/" + id + "/file?path=a.txt"}, 200, "").data(t, &fc)
	if len(fc.GetContent()) != 300 {
		t.Errorf("the last edit was lost: %d bytes", len(fc.GetContent()))
	}
}
