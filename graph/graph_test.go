package graph_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/a-h/kv/graph"
	"github.com/a-h/kv/sqlitekv"
	"zombiezen.com/go/sqlite/sqlitex"
)

type User struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

type Post struct {
	ID      string `json:"id"`
	Title   string `json:"title"`
	Content string `json:"content"`
}

type Comment struct {
	ID      string `json:"id"`
	Content string `json:"content"`
}

type FollowData struct {
	Since string `json:"since"`
}

func newTestStore(t *testing.T) *sqlitekv.Store {
	t.Helper()
	pool, err := sqlitex.NewPool("file::memory:?mode=memory&cache=shared", sqlitex.PoolOptions{})
	if err != nil {
		t.Fatalf("failed to create pool: %v", err)
	}
	t.Cleanup(func() { pool.Close() })
	store := sqlitekv.NewStore(pool)
	if err := store.Init(context.Background()); err != nil {
		t.Fatalf("failed to init store: %v", err)
	}
	return store
}

func TestRegistry(t *testing.T) {
	store := newTestStore(t)
	g := graph.New(store)

	t.Run("default prefix is type name plus slash", func(t *testing.T) {
		key := g.Key[User]("alice")
		if key != "User/alice" {
			t.Errorf("got %q, expected %q", key, "User/alice")
		}
	})

	t.Run("registered prefix overrides default", func(t *testing.T) {
		graph.Register[Post](g, "post/")
		key := g.Key[Post]("123")
		if key != "post/123" {
			t.Errorf("got %q, expected %q", key, "post/123")
		}
	})

	t.Run("ID strips registered prefix", func(t *testing.T) {
		graph.Register[Post](g, "post/")
		id := g.ID[Post]("post/123")
		if id != "123" {
			t.Errorf("got %q, expected %q", id, "123")
		}
	})

	t.Run("ID strips default prefix", func(t *testing.T) {
		id := g.ID[User]("User/alice")
		if id != "alice" {
			t.Errorf("got %q, expected %q", id, "alice")
		}
	})
}

func TestNewEdge(t *testing.T) {
	store := newTestStore(t)
	g := graph.New(store)
	graph.Register[User](g, "user/")
	graph.Register[Post](g, "post/")

	t.Run("Key builds a store key from a short ID using the registered prefix", func(t *testing.T) {
		if got := g.Key[User]("alice"); got != "user/alice" {
			t.Errorf("got %q, expected %q", got, "user/alice")
		}
		if got := g.Key[Post]("post1"); got != "post/post1" {
			t.Errorf("got %q, expected %q", got, "post/post1")
		}
	})

	t.Run("ID strips the prefix from a store key", func(t *testing.T) {
		if got := g.ID[User]("user/alice"); got != "alice" {
			t.Errorf("got %q, expected %q", got, "alice")
		}
		if got := g.ID[Post]("post/post1"); got != "post1" {
			t.Errorf("got %q, expected %q", got, "post1")
		}
	})

	t.Run("NewEdge sets From, To and Type", func(t *testing.T) {
		edge := graph.NewEdge(g.Key[User]("alice"), "authored", g.Key[Post]("post1"))
		if edge.From != "user/alice" {
			t.Errorf("From: got %q, expected %q", edge.From, "user/alice")
		}
		if edge.To != "post/post1" {
			t.Errorf("To: got %q, expected %q", edge.To, "post/post1")
		}
		if edge.Type != "authored" {
			t.Errorf("Type: got %q, expected %q", edge.Type, "authored")
		}
	})

	t.Run("WithData marshals typed data onto edge", func(t *testing.T) {
		edge := graph.NewEdge(g.Key[User]("alice"), "follows", g.Key[User]("bob"))
		edge, err := edge.WithData(FollowData{Since: "2024-01-01"})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		data, err := edge.DataAs[FollowData]()
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if data.Since != "2024-01-01" {
			t.Errorf("Since: got %q, expected %q", data.Since, "2024-01-01")
		}
	})

	t.Run("DataAs returns zero value for edge with no data", func(t *testing.T) {
		edge := graph.NewEdge(g.Key[User]("alice"), "authored", g.Key[Post]("post1"))
		data, err := edge.DataAs[FollowData]()
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if data.Since != "" {
			t.Errorf("expected empty Since, got %q", data.Since)
		}
	})
}

func TestGraph(t *testing.T) {
	ctx := context.Background()
	store := newTestStore(t)
	g := graph.New(store)
	graph.Register[User](g, "user/")
	graph.Register[Post](g, "post/")
	graph.Register[Comment](g, "comment/")

	user1 := User{ID: "user1", Name: "Alice"}
	user2 := User{ID: "user2", Name: "Bob"}
	post1 := Post{ID: "post1", Title: "Hello World", Content: "First post"}
	comment1 := Comment{ID: "comment1", Content: "Great post!"}

	if err := store.Put(ctx, g.Key[User]("user1"), -1, user1); err != nil {
		t.Fatalf("failed to put user1: %v", err)
	}
	if err := store.Put(ctx, g.Key[User]("user2"), -1, user2); err != nil {
		t.Fatalf("failed to put user2: %v", err)
	}
	if err := store.Put(ctx, g.Key[Post]("post1"), -1, post1); err != nil {
		t.Fatalf("failed to put post1: %v", err)
	}
	if err := store.Put(ctx, g.Key[Comment]("comment1"), -1, comment1); err != nil {
		t.Fatalf("failed to put comment1: %v", err)
	}

	t.Run("Get retrieves a node value by key", func(t *testing.T) {
		got, ok, err := g.Get[User](ctx, g.Key[User]("user1"))
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !ok {
			t.Fatal("expected value to exist")
		}
		if got.Name != "Alice" {
			t.Errorf("got name %q, expected %q", got.Name, "Alice")
		}
	})

	t.Run("Get returns not-ok for missing key", func(t *testing.T) {
		_, ok, err := g.Get[User](ctx, "user/nonexistent")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if ok {
			t.Error("expected ok=false for missing key")
		}
	})

	t.Run("edges can be created and retrieved", func(t *testing.T) {
		followEdge, err := graph.NewEdge(g.Key[User]("user1"), "follows", g.Key[User]("user2")).
			WithData(FollowData{Since: "2024-01-01"})
		if err != nil {
			t.Fatalf("failed to build edge: %v", err)
		}
		if err := g.AddEdge(ctx, followEdge); err != nil {
			t.Fatalf("failed to add follow edge: %v", err)
		}

		if err := g.AddEdge(ctx, graph.NewEdge(g.Key[User]("user1"), "authored", g.Key[Post]("post1"))); err != nil {
			t.Fatalf("failed to add author edge: %v", err)
		}

		if err := g.AddEdge(ctx, graph.NewEdge(g.Key[User]("user2"), "authored", g.Key[Comment]("comment1"))); err != nil {
			t.Fatalf("failed to add commented edge: %v", err)
		}

		if err := g.AddEdge(ctx, graph.NewEdge(g.Key[Comment]("comment1"), "on", g.Key[Post]("post1"))); err != nil {
			t.Fatalf("failed to add comment-on-post edge: %v", err)
		}

		retrieved, ok, err := g.GetEdge(ctx, g.Key[User]("user1"), "follows", g.Key[User]("user2"))
		if err != nil {
			t.Fatalf("failed to get edge: %v", err)
		}
		if !ok {
			t.Fatal("expected edge to exist")
		}
		data, err := retrieved.DataAs[FollowData]()
		if err != nil {
			t.Fatalf("failed to get edge data: %v", err)
		}
		if data.Since != "2024-01-01" {
			t.Errorf("got since %q, expected %q", data.Since, "2024-01-01")
		}
	})

	t.Run("outgoing edges of a specific type are returned", func(t *testing.T) {
		var followEdges []graph.Edge
		for edge, err := range g.GetOutgoing(ctx, g.Key[User]("user1"), "follows") {
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			followEdges = append(followEdges, edge)
		}
		if len(followEdges) != 1 {
			t.Fatalf("expected 1 follow edge, got %d", len(followEdges))
		}
		if followEdges[0].To != g.Key[User]("user2") {
			t.Errorf("got To %q, expected %q", followEdges[0].To, g.Key[User]("user2"))
		}
	})

	t.Run("incoming edges of a specific type are returned", func(t *testing.T) {
		var followersEdges []graph.Edge
		for edge, err := range g.GetIncoming(ctx, g.Key[User]("user2"), "follows") {
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			followersEdges = append(followersEdges, edge)
		}
		if len(followersEdges) != 1 {
			t.Fatalf("expected 1 follower edge, got %d", len(followersEdges))
		}
		if followersEdges[0].From != g.Key[User]("user1") {
			t.Errorf("got From %q, expected %q", followersEdges[0].From, g.Key[User]("user1"))
		}
	})

	t.Run("all outgoing edges from a node are returned", func(t *testing.T) {
		var allOutgoing []graph.Edge
		for edge, err := range g.GetAllOutgoing(ctx, g.Key[User]("user1")) {
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			allOutgoing = append(allOutgoing, edge)
		}
		if len(allOutgoing) != 2 {
			t.Fatalf("expected 2 outgoing edges, got %d", len(allOutgoing))
		}
	})

	t.Run("all incoming edges to a node are returned", func(t *testing.T) {
		var allIncoming []graph.Edge
		for edge, err := range g.GetAllIncoming(ctx, g.Key[Post]("post1")) {
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			allIncoming = append(allIncoming, edge)
		}
		if len(allIncoming) != 2 {
			t.Fatalf("expected 2 incoming edges, got %d", len(allIncoming))
		}
	})

	t.Run("removed edge is no longer returned", func(t *testing.T) {
		if err := g.RemoveEdge(ctx, g.Key[User]("user1"), "follows", g.Key[User]("user2")); err != nil {
			t.Fatalf("failed to remove edge: %v", err)
		}
		_, ok, err := g.GetEdge(ctx, g.Key[User]("user1"), "follows", g.Key[User]("user2"))
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if ok {
			t.Error("expected edge to be removed")
		}
	})
}

func TestStreamingEdges(t *testing.T) {
	ctx := context.Background()
	store := newTestStore(t)
	g := graph.New(store)
	graph.Register[User](g, "user/")
	graph.Register[Post](g, "post/")

	edges := []graph.Edge{
		graph.NewEdge(g.Key[User]("alice"), "follows", g.Key[User]("bob")),
		graph.NewEdge(g.Key[User]("alice"), "authored", g.Key[Post]("post1")),
		graph.NewEdge(g.Key[User]("bob"), "follows", g.Key[User]("alice")),
		graph.NewEdge(g.Key[User]("bob"), "authored", g.Key[Post]("post2")),
	}
	for _, edge := range edges {
		if err := g.AddEdge(ctx, edge); err != nil {
			t.Fatalf("failed to add edge: %v", err)
		}
	}

	t.Run("returns only edges of specified type when filtering outgoing edges", func(t *testing.T) {
		var collected []graph.Edge
		for edge, err := range g.GetOutgoing(ctx, g.Key[User]("alice"), "follows") {
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			collected = append(collected, edge)
		}
		if len(collected) != 1 {
			t.Fatalf("expected 1 follow edge, got %d", len(collected))
		}
		if collected[0].To != g.Key[User]("bob") {
			t.Errorf("got To %q, expected %q", collected[0].To, g.Key[User]("bob"))
		}
	})

	t.Run("returns only edges of specified type when filtering incoming edges", func(t *testing.T) {
		var collected []graph.Edge
		for edge, err := range g.GetIncoming(ctx, g.Key[User]("alice"), "follows") {
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			collected = append(collected, edge)
		}
		if len(collected) != 1 {
			t.Fatalf("expected 1 incoming follow edge, got %d", len(collected))
		}
		if collected[0].From != g.Key[User]("bob") {
			t.Errorf("got From %q, expected %q", collected[0].From, g.Key[User]("bob"))
		}
	})

	t.Run("returns all outgoing edges regardless of type", func(t *testing.T) {
		var collected []graph.Edge
		for edge, err := range g.GetAllOutgoing(ctx, g.Key[User]("alice")) {
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			collected = append(collected, edge)
		}
		if len(collected) != 2 {
			t.Fatalf("expected 2 outgoing edges from alice, got %d", len(collected))
		}
		var followCount, authoredCount int
		for _, edge := range collected {
			switch edge.Type {
			case "follows":
				followCount++
			case "authored":
				authoredCount++
			}
		}
		if followCount != 1 || authoredCount != 1 {
			t.Fatalf("expected 1 follow and 1 authored edge, got %d follows, %d authored", followCount, authoredCount)
		}
	})

	t.Run("streams all edges in the graph", func(t *testing.T) {
		var collected []graph.Edge
		for edge, err := range g.All(ctx) {
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			collected = append(collected, edge)
		}
		if len(collected) != 4 {
			t.Fatalf("expected 4 total edges, got %d", len(collected))
		}
	})

	t.Run("context cancellation produces an error", func(t *testing.T) {
		cancelCtx, cancel := context.WithCancel(ctx)
		cancel()

		var errs []error
		for _, err := range g.GetOutgoing(cancelCtx, g.Key[User]("alice"), "follows") {
			if err != nil {
				errs = append(errs, err)
				break
			}
		}
		if len(errs) == 0 {
			t.Fatal("expected context cancellation error")
		}
		errStr := errs[0].Error()
		if errs[0] != context.Canceled && !strings.Contains(errStr, "context canceled") && !strings.Contains(errStr, "interrupted") {
			t.Fatalf("expected context cancellation error, got %v", errs[0])
		}
	})
}

func TestEdgeDataFiltering(t *testing.T) {
	ctx := context.Background()
	store := newTestStore(t)
	g := graph.New(store)
	graph.Register[User](g, "user/")
	graph.Register[Post](g, "post/")

	type LikeData struct {
		Score int `json:"score"`
	}

	edges := []struct {
		post  string
		score int
	}{
		{"post1", 10},
		{"post2", 3},
		{"post3", 8},
		{"post4", 0},
	}
	for _, e := range edges {
		edge := graph.NewEdge(g.Key[User]("alice"), "likes", g.Key[Post](e.post))
		if e.score > 0 {
			var err error
			edge, err = edge.WithData(LikeData{Score: e.score})
			if err != nil {
				t.Fatalf("failed to set edge data: %v", err)
			}
		}
		if err := g.AddEdge(ctx, edge); err != nil {
			t.Fatalf("failed to add edge: %v", err)
		}
	}

	t.Run("BFS filter passes only high-score edges", func(t *testing.T) {
		scoreFilter := func(edge graph.Edge) bool {
			if len(edge.Data) == 0 {
				return false
			}
			var data map[string]any
			if err := json.Unmarshal(edge.Data, &data); err != nil {
				return false
			}
			score, ok := data["score"].(float64)
			return ok && score > 5
		}

		paths, err := g.BreadthFirstSearch(ctx, g.Key[User]("alice"), graph.TraversalOptions{
			EdgeTypes: []string{"likes"},
			Filter:    scoreFilter,
			MaxDepth:  1,
		})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		highScorePosts := make(map[string]bool)
		for _, path := range paths {
			if path.Depth == 1 {
				highScorePosts[path.Nodes[1]] = true
			}
		}
		if len(highScorePosts) != 2 {
			t.Fatalf("expected 2 high-score posts, got %d", len(highScorePosts))
		}
		if !highScorePosts[g.Key[Post]("post1")] || !highScorePosts[g.Key[Post]("post3")] {
			t.Fatalf("expected post1 and post3, got %v", highScorePosts)
		}
	})
}
