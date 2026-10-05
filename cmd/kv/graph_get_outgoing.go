package main

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/a-h/kv/graph"
)

type GraphGetOutgoingCommand struct {
	Key      string `arg:"" help:"Entity key"`
	EdgeType string `arg:"" help:"Edge type" default:"*"`
}

func (c *GraphGetOutgoingCommand) Run(ctx context.Context, g GlobalFlags) error {
	store, err := g.Store()
	if err != nil {
		return fmt.Errorf("failed to create store: %w", err)
	}

	gr := graph.New(store)

	edgeIterator := gr.GetAllOutgoing(ctx, c.Key)
	if c.EdgeType != "*" {
		edgeIterator = gr.GetOutgoing(ctx, c.Key, c.EdgeType)
	}

	var edgeCount int
	for edge, err := range edgeIterator {
		if err != nil {
			return fmt.Errorf("failed to get outgoing edges: %w", err)
		}
		output, err := json.MarshalIndent(edge, "", "  ")
		if err != nil {
			return fmt.Errorf("failed to marshal edge: %w", err)
		}
		fmt.Println(string(output))
		edgeCount++
	}

	if edgeCount == 0 {
		return fmt.Errorf("no outgoing edges found")
	}

	return nil
}
