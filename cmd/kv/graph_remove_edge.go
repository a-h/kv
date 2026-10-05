package main

import (
	"context"
	"fmt"

	"github.com/a-h/kv/graph"
)

type GraphRemoveEdgeCommand struct {
	From     string `arg:"" help:"Source entity key"`
	EdgeType string `arg:"" help:"Edge type"`
	To       string `arg:"" help:"Target entity key"`
}

func (c *GraphRemoveEdgeCommand) Run(ctx context.Context, g GlobalFlags) error {
	store, err := g.Store()
	if err != nil {
		return fmt.Errorf("failed to create store: %w", err)
	}

	gr := graph.New(store)

	if err := gr.RemoveEdge(ctx, c.From, c.EdgeType, c.To); err != nil {
		return fmt.Errorf("failed to remove edge: %w", err)
	}

	fmt.Printf("Removed edge: %s -[%s]-> %s\n", c.From, c.EdgeType, c.To)
	return nil
}
