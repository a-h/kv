package main

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/a-h/kv/graph"
)

type GraphGetIncomingCommand struct {
	Key      string `arg:"" help:"Entity key"`
	EdgeType string `arg:"" help:"Edge type" default:"*"`
}

func (c *GraphGetIncomingCommand) Run(ctx context.Context, g GlobalFlags) error {
	store, err := g.Store()
	if err != nil {
		return fmt.Errorf("failed to create store: %w", err)
	}

	gr := graph.New(store)

	edgeIterator := gr.GetAllIncoming(ctx, c.Key)
	if c.EdgeType != "*" {
		edgeIterator = gr.GetIncoming(ctx, c.Key, c.EdgeType)
	}

	var edgeCount int
	for edge, err := range edgeIterator {
		if err != nil {
			return fmt.Errorf("failed to get incoming edges: %w", err)
		}
		output, err := json.MarshalIndent(edge, "", "  ")
		if err != nil {
			return fmt.Errorf("failed to marshal edge: %w", err)
		}
		fmt.Println(string(output))
		edgeCount++
	}

	if edgeCount == 0 {
		return fmt.Errorf("no incoming edges found")
	}

	return nil
}
