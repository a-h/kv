package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"

	"github.com/a-h/kv/graph"
)

type GraphAddEdgeCommand struct {
	From     string `arg:"" help:"Source entity key"`
	EdgeType string `arg:"" help:"Edge type"`
	To       string `arg:"" help:"Target entity key"`
}

func (c *GraphAddEdgeCommand) Run(ctx context.Context, g GlobalFlags) error {
	if c.From == "" || c.EdgeType == "" || c.To == "" {
		return fmt.Errorf("all edge components are required")
	}

	store, err := g.Store()
	if err != nil {
		return fmt.Errorf("failed to create store: %w", err)
	}

	gr := graph.New(store)
	edge := graph.NewEdge(c.From, c.EdgeType, c.To)

	stat, err := os.Stdin.Stat()
	if err == nil && (stat.Mode()&os.ModeCharDevice) == 0 {
		dataBytes, err := io.ReadAll(os.Stdin)
		if err != nil {
			return fmt.Errorf("failed to read edge data from stdin: %w", err)
		}
		if len(dataBytes) > 0 {
			var temp any
			if err := json.Unmarshal(dataBytes, &temp); err != nil {
				return fmt.Errorf("invalid JSON data from stdin: %w", err)
			}
			edge.Data = json.RawMessage(dataBytes)
		}
	}

	if err := gr.AddEdge(ctx, edge); err != nil {
		return fmt.Errorf("failed to add edge: %w", err)
	}

	fmt.Printf("Added edge: %s -[%s]-> %s\n", c.From, c.EdgeType, c.To)
	return nil
}
