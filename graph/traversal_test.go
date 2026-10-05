package graph_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/a-h/kv/graph"
)

func TestGraphTraversalAlgorithms(t *testing.T) {
	ctx := context.Background()
	store := newTestStore(t)
	g := graph.New(store)
	graph.Register[User](g, "user/")
	graph.Register[Post](g, "post/")

	for _, u := range []User{
		{ID: "alice", Name: "Alice"},
		{ID: "bob", Name: "Bob"},
		{ID: "charlie", Name: "Charlie"},
		{ID: "diana", Name: "Diana"},
	} {
		if err := store.Put(ctx, g.Key[User](u.ID), -1, u); err != nil {
			t.Fatalf("failed to put user %s: %v", u.ID, err)
		}
	}

	for _, p := range []Post{
		{ID: "post1", Title: "post1 title"},
		{ID: "post2", Title: "post2 title"},
	} {
		if err := store.Put(ctx, g.Key[Post](p.ID), -1, p); err != nil {
			t.Fatalf("failed to put post %s: %v", p.ID, err)
		}
	}

	for _, rel := range []struct{ from, to string }{
		{"alice", "bob"},
		{"bob", "charlie"},
		{"alice", "diana"},
		{"diana", "charlie"},
	} {
		if err := g.AddEdge(ctx, graph.NewEdge(g.Key[User](rel.from), "follows", g.Key[User](rel.to))); err != nil {
			t.Fatalf("failed to add follow edge %s -> %s: %v", rel.from, rel.to, err)
		}
	}

	for _, rel := range []struct {
		user, post string
		score      int
	}{
		{"alice", "post1", 5},
		{"alice", "post2", 3},
		{"bob", "post1", 4},
	} {
		data, _ := json.Marshal(map[string]any{"score": rel.score})
		edge := graph.NewEdge(g.Key[User](rel.user), "likes", g.Key[Post](rel.post))
		edge.Data = data
		if err := g.AddEdge(ctx, edge); err != nil {
			t.Fatalf("failed to add like edge %s -> %s: %v", rel.user, rel.post, err)
		}
	}

	t.Run("BreadthFirstSearch finds nodes within depth", func(t *testing.T) {
		paths, err := g.BreadthFirstSearch(ctx, g.Key[User]("alice"), graph.TraversalOptions{
			MaxDepth:  2,
			EdgeTypes: []string{"follows"},
		})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if len(paths) < 4 {
			t.Fatalf("expected at least 4 paths, got %d", len(paths))
		}
		if len(paths[0].Nodes) != 1 || paths[0].Nodes[0] != g.Key[User]("alice") {
			t.Fatalf("first path should be alice, got %+v", paths[0])
		}
		var foundCharlie bool
		for _, path := range paths {
			if len(path.Nodes) > 0 && path.Nodes[len(path.Nodes)-1] == g.Key[User]("charlie") {
				foundCharlie = true
				if path.Depth > 2 {
					t.Fatalf("charlie should be reachable within 2 hops, got depth %d", path.Depth)
				}
			}
		}
		if !foundCharlie {
			t.Fatal("charlie should be reachable from alice")
		}
	})

	t.Run("FindShortestPath returns the shortest path between two nodes", func(t *testing.T) {
		path, err := g.FindShortestPath(ctx, g.Key[User]("alice"), g.Key[User]("charlie"), graph.TraversalOptions{
			EdgeTypes: []string{"follows"},
		})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if path == nil {
			t.Fatal("expected to find a path from alice to charlie")
		}
		if path.Depth != 2 {
			t.Fatalf("expected shortest path depth of 2, got %d", path.Depth)
		}
		if len(path.Nodes) != 3 {
			t.Fatalf("expected 3 nodes in path, got %d", len(path.Nodes))
		}
		if path.Nodes[0] != g.Key[User]("alice") {
			t.Fatalf("path should start with alice, got %s", path.Nodes[0])
		}
		if path.Nodes[2] != g.Key[User]("charlie") {
			t.Fatalf("path should end with charlie, got %s", path.Nodes[2])
		}
	})

	t.Run("FindShortestPath returns nil when no path exists", func(t *testing.T) {
		path, err := g.FindShortestPath(ctx, g.Key[User]("charlie"), g.Key[User]("alice"), graph.TraversalOptions{
			EdgeTypes: []string{"follows"},
		})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if path != nil {
			t.Fatal("expected no path from charlie to alice")
		}
	})

	t.Run("FindMutualConnections returns nodes connected to both", func(t *testing.T) {
		mutual, err := g.FindMutualConnections(ctx, g.Key[User]("bob"), g.Key[User]("diana"), "follows")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if len(mutual) != 1 {
			t.Fatalf("expected 1 mutual connection, got %d", len(mutual))
		}
		if mutual[0] != g.Key[User]("charlie") {
			t.Fatalf("expected mutual connection to be charlie, got %s", mutual[0])
		}
	})

	t.Run("GetDegree returns correct in and out degree", func(t *testing.T) {
		inDegree, outDegree, err := g.GetDegree(ctx, g.Key[User]("charlie"), "follows")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if inDegree != 2 {
			t.Fatalf("expected in-degree of 2 for charlie, got %d", inDegree)
		}
		if outDegree != 0 {
			t.Fatalf("expected out-degree of 0 for charlie, got %d", outDegree)
		}
	})

	t.Run("GetNeighbors returns all connected nodes", func(t *testing.T) {
		neighbors, err := g.GetNeighbors(ctx, g.Key[User]("alice"), graph.TraversalOptions{
			EdgeTypes: []string{"follows", "likes"},
		})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if len(neighbors) != 4 {
			t.Fatalf("expected 4 neighbors, got %d", len(neighbors))
		}
		neighborSet := make(map[string]bool)
		for _, n := range neighbors {
			neighborSet[n] = true
		}
		for _, expected := range []string{
			g.Key[User]("bob"),
			g.Key[User]("diana"),
			g.Key[Post]("post1"),
			g.Key[Post]("post2"),
		} {
			if !neighborSet[expected] {
				t.Fatalf("expected neighbor %s not found", expected)
			}
		}
	})

	t.Run("BFS filter passes only matching edges", func(t *testing.T) {
		scoreFilter := func(edge graph.Edge) bool {
			if len(edge.Data) == 0 {
				return false
			}
			var data map[string]any
			if err := json.Unmarshal(edge.Data, &data); err != nil {
				return false
			}
			score, ok := data["score"].(float64)
			return ok && score == 5.0
		}
		paths, err := g.BreadthFirstSearch(ctx, g.Key[User]("alice"), graph.TraversalOptions{
			MaxDepth:  1,
			EdgeTypes: []string{"likes"},
			Filter:    scoreFilter,
		})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		var foundPost1, foundPost2 bool
		for _, path := range paths {
			for _, node := range path.Nodes {
				if node == g.Key[Post]("post1") {
					foundPost1 = true
				}
				if node == g.Key[Post]("post2") {
					foundPost2 = true
				}
			}
		}
		if !foundPost1 {
			t.Fatal("expected to find post1 with score filter")
		}
		if foundPost2 {
			t.Fatal("should not find post2 with score filter")
		}
	})
}

func TestGraphQueries(t *testing.T) {
	ctx := context.Background()
	store := newTestStore(t)
	g := graph.New(store)
	graph.Register[User](g, "user/")
	graph.Register[Post](g, "product/")

	type Product struct{ ID string }
	type Category struct{ ID string }

	for _, id := range []string{"user1", "user2", "user3"} {
		if err := store.Put(ctx, "user/"+id, -1, map[string]any{"id": id}); err != nil {
			t.Fatalf("failed to put user: %v", err)
		}
	}
	for _, id := range []string{"laptop", "mouse", "keyboard", "monitor"} {
		if err := store.Put(ctx, "product/"+id, -1, map[string]any{"id": id}); err != nil {
			t.Fatalf("failed to put product: %v", err)
		}
	}
	for _, id := range []string{"computers", "accessories"} {
		if err := store.Put(ctx, "category/"+id, -1, map[string]any{"id": id}); err != nil {
			t.Fatalf("failed to put category: %v", err)
		}
	}

	for _, purchase := range []struct {
		user, product string
		amount        float64
	}{
		{"user1", "laptop", 1200.0},
		{"user1", "mouse", 25.0},
		{"user2", "laptop", 1200.0},
		{"user2", "keyboard", 80.0},
		{"user3", "monitor", 300.0},
	} {
		data, _ := json.Marshal(map[string]any{"amount": purchase.amount})
		edge := graph.Edge{From: "user/" + purchase.user, To: "product/" + purchase.product, Type: "bought", Data: data}
		if err := g.AddEdge(ctx, edge); err != nil {
			t.Fatalf("failed to add purchase edge: %v", err)
		}
	}

	for product, category := range map[string]string{
		"laptop": "computers", "mouse": "accessories",
		"keyboard": "accessories", "monitor": "computers",
	} {
		edge := graph.Edge{From: "product/" + product, To: "category/" + category, Type: "in_category"}
		if err := g.AddEdge(ctx, edge); err != nil {
			t.Fatalf("failed to add category edge: %v", err)
		}
	}

	t.Run("products in the same category can be found", func(t *testing.T) {
		var laptopCategories []graph.Edge
		for edge, err := range g.GetOutgoing(ctx, "product/laptop", "in_category") {
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			laptopCategories = append(laptopCategories, edge)
		}
		if len(laptopCategories) != 1 {
			t.Fatalf("expected laptop to be in 1 category, got %d", len(laptopCategories))
		}

		category := laptopCategories[0].To

		var categoryProducts []graph.Edge
		for edge, err := range g.GetIncoming(ctx, category, "in_category") {
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			categoryProducts = append(categoryProducts, edge)
		}
		if len(categoryProducts) != 2 {
			t.Fatalf("expected 2 products in computers category, got %d", len(categoryProducts))
		}
		productKeys := make(map[string]bool)
		for _, edge := range categoryProducts {
			productKeys[edge.From] = true
		}
		if !productKeys["product/laptop"] || !productKeys["product/monitor"] {
			t.Fatalf("expected laptop and monitor in computers category, got %v", productKeys)
		}
	})

	t.Run("similar users can be found via shared purchases", func(t *testing.T) {
		var user1Purchases []graph.Edge
		for edge, err := range g.GetOutgoing(ctx, "user/user1", "bought") {
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			user1Purchases = append(user1Purchases, edge)
		}

		similarUsers := make(map[string]int)
		for _, purchase := range user1Purchases {
			for edge, err := range g.GetIncoming(ctx, purchase.To, "bought") {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				if edge.From != "user/user1" {
					similarUsers[edge.From]++
				}
			}
		}
		if similarUsers["user/user2"] != 1 {
			t.Fatalf("expected user2 to have 1 common product with user1, got %d", similarUsers["user/user2"])
		}
	})
}
