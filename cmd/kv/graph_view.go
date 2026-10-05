package main

import (
	"context"
	"fmt"
	"iter"
	"maps"
	"slices"

	"github.com/a-h/kv/graph"
)

type GraphViewCommand struct {
	Key      string `arg:"" help:"Entity key to visualize, or '*' for all"`
	Format   string `help:"Output format: dot, mermaid" default:"dot"`
	MaxDepth int    `help:"Maximum depth for traversal (0 for unlimited)" default:"2"`
	EdgeType string `help:"Edge type filter" default:"*"`
}

func (c *GraphViewCommand) Run(ctx context.Context, g GlobalFlags) error {
	store, err := g.Store()
	if err != nil {
		return fmt.Errorf("failed to create store: %w", err)
	}

	gr := graph.New(store)

	switch c.Format {
	case "dot":
		return c.outputDot(ctx, gr)
	case "mermaid":
		return c.outputMermaid(ctx, gr)
	default:
		return fmt.Errorf("unsupported format: %s (supported: dot, mermaid)", c.Format)
	}
}

func (c *GraphViewCommand) outputDot(ctx context.Context, gr *graph.Graph) error {
	fmt.Println("digraph G {")
	fmt.Println("  rankdir=LR;")
	fmt.Println("  node [shape=box, style=rounded];")
	fmt.Println()

	edgeIterator, err := c.getEdgeIterator(ctx, gr)
	if err != nil {
		return err
	}

	// DOT format requires all node declarations before any edge lines,
	// so we collect unique nodes in a first pass, then output edges in a second.
	nodes := make(map[string]bool)
	const maxEdges = 10000
	var edgeCount int

	for edge, err := range edgeIterator() {
		if err != nil {
			return fmt.Errorf("failed to iterate edges: %w", err)
		}
		if edgeCount >= maxEdges {
			return fmt.Errorf("too many edges (%d+) for visualization - please filter by entity key", maxEdges)
		}
		if c.Key == "*" && c.EdgeType != "*" && edge.Type != c.EdgeType {
			continue
		}
		nodes[edge.From] = true
		nodes[edge.To] = true
		edgeCount++
	}

	for _, node := range slices.Sorted(maps.Keys(nodes)) {
		fmt.Printf("  \"%s\";\n", node)
	}
	fmt.Println()

	for edge, err := range edgeIterator() {
		if err != nil {
			return fmt.Errorf("failed to iterate edges: %w", err)
		}
		if c.Key == "*" && c.EdgeType != "*" && edge.Type != c.EdgeType {
			continue
		}
		label := edge.Type
		if len(edge.Data) > 0 {
			label += fmt.Sprintf("\\n%s", string(edge.Data))
		}
		fmt.Printf("  \"%s\" -> \"%s\" [label=\"%s\"];\n", edge.From, edge.To, label)
	}

	fmt.Println("}")
	return nil
}

func (c *GraphViewCommand) outputMermaid(ctx context.Context, gr *graph.Graph) error {
	fmt.Println("graph LR")

	edgeIterator, err := c.getEdgeIterator(ctx, gr)
	if err != nil {
		return err
	}

	const maxEdges = 10000
	var edgeCount int

	for edge, err := range edgeIterator() {
		if err != nil {
			return fmt.Errorf("failed to iterate edges: %w", err)
		}
		if edgeCount >= maxEdges {
			return fmt.Errorf("too many edges (%d+) for visualization - please filter by entity key", maxEdges)
		}
		if c.Key == "*" && c.EdgeType != "*" && edge.Type != c.EdgeType {
			continue
		}
		label := edge.Type
		if len(edge.Data) > 0 {
			dataStr := string(edge.Data)
			if len(dataStr) > 50 {
				dataStr = dataStr[:47] + "..."
			}
			label += fmt.Sprintf(" %s", dataStr)
		}
		fmt.Printf("  %s -->|%s| %s\n", edge.From, label, edge.To)
		edgeCount++
	}

	return nil
}

func (c *GraphViewCommand) getEdgeIterator(ctx context.Context, gr *graph.Graph) (func() iter.Seq2[graph.Edge, error], error) {
	if c.Key == "*" {
		return func() iter.Seq2[graph.Edge, error] {
			return gr.All(ctx)
		}, nil
	}

	return func() iter.Seq2[graph.Edge, error] {
		return func(yield func(graph.Edge, error) bool) {
			for edge, err := range gr.GetOutgoing(ctx, c.Key, c.EdgeType) {
				if err != nil {
					yield(graph.Edge{}, err)
					return
				}
				if !yield(edge, nil) {
					return
				}
			}
			for edge, err := range gr.GetIncoming(ctx, c.Key, c.EdgeType) {
				if err != nil {
					yield(graph.Edge{}, err)
					return
				}
				if !yield(edge, nil) {
					return
				}
			}
		}
	}, nil
}
