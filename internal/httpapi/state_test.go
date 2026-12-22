package httpapi

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/biga-app/server/internal/objstore"
	bigav1 "github.com/biga-app/server/internal/wirepb/biga/v1"
)

type countingStore struct {
	*objstore.Memory
	gets atomic.Int64
}

func (c *countingStore) Get(ctx context.Context, key string) ([]byte, error) {
	c.gets.Add(1)
	return c.Memory.Get(ctx, key)
}

func directory(name, path string, ignored bool, children ...*bigav1.FileNode) *bigav1.FileNode {
	return &bigav1.FileNode{Name: name, Path: path, Kind: &bigav1.FileNode_Directory{
		Directory: &bigav1.DirectoryInfo{Ignored: ignored, Children: children},
	}}
}

func nodesByPath(root *bigav1.FileNode) map[string]*bigav1.FileNode {
	out := make(map[string]*bigav1.FileNode)
	var walk func(*bigav1.FileNode)
	walk = func(n *bigav1.FileNode) {
		out[n.GetPath()] = n
		for _, child := range n.GetDirectory().GetChildren() {
			walk(child)
		}
	}
	walk(root)
	return out
}

func TestStateKeepsIgnoredFolderStubs(t *testing.T) {
	t.Parallel()
	h := newHarness(t, nil)
	id := newSessionID(t)
	token := h.create(id)
	base := "/api/sessions/" + id
	h.expect(req{method: "POST", path: base + "/snapshot", token: token, body: snapshot(id,
		file("a.txt", "a\n"),
		directory("dist", "dist", true),
		directory("web", "web", false, directory("build", "web/build", true)),
	)}, 202, "")

	var state bigav1.SessionState
	h.expect(req{method: "GET", path: base + "/state"}, 200, "").data(t, &state)
	nodes := nodesByPath(state.GetSnapshot().GetTree())
	for _, path := range []string{"dist", "web/build"} {
		if !nodes[path].GetDirectory().GetIgnored() {
			t.Errorf("%s is not an ignored folder in the state: %v", path, nodes[path])
		}
	}

	h.expect(req{method: "POST", path: base + "/checkpoint", token: token, body: checkpoint(id, entry("dist/kept.txt", "added", "kept\n"))}, 202, "")
	state.Reset()
	h.expect(req{method: "GET", path: base + "/state"}, 200, "").data(t, &state)
	nodes = nodesByPath(state.GetSnapshot().GetTree())
	if nodes["dist/kept.txt"].GetFile() == nil || nodes["dist"].GetDirectory().GetIgnored() {
		t.Errorf("a shared file under a former stub is hidden: %v", nodes["dist"])
	}
}

func TestOpeningASessionAgainDoesNotReadItsContentAgain(t *testing.T) {
	t.Parallel()
	objects := &countingStore{Memory: objstore.NewMemory()}
	h := newHarness(t, nil, withObjects(objects))
	id := newSessionID(t)
	token := h.create(id)
	base := "/api/sessions/" + id
	h.expect(req{method: "POST", path: base + "/snapshot", token: token, body: snapshot(id, file("a.txt", "one\n"), file("b.txt", "two\n"))}, 202, "")

	for range 5 {
		var state bigav1.SessionState
		h.expect(req{method: "GET", path: base + "/state"}, 200, "").data(t, &state)
		if len(state.GetContents()) != 2 {
			t.Fatalf("contents = %v", state.GetContents())
		}
	}
	if got := objects.gets.Load(); got != 2 {
		t.Errorf("five viewers read %d objects, want 2", got)
	}
}
