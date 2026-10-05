package graph

import (
	"context"
	"fmt"
	"maps"
	"slices"
)

// EdgeFilter is a function that determines if an edge should be included in traversal.
// It receives the edge and returns true if the edge should be included.
type EdgeFilter func(edge Edge) (include bool)

// TraversalOptions configure graph traversal behavior.
type TraversalOptions struct {
	MaxDepth   int        // Maximum depth to traverse (0 = unlimited)
	EdgeTypes  []string   // Filter by specific edge types
	VisitLimit int        // Maximum nodes to visit (0 = unlimited)
	Filter     EdgeFilter // Custom filter function for advanced filtering
}

// Path represents a path through the graph.
type Path struct {
	Nodes []string `json:"nodes"`
	Edges []Edge   `json:"edges"`
	Depth int      `json:"depth"`
}

// BreadthFirstSearch performs BFS traversal from a starting node.
func (g *Graph) BreadthFirstSearch(ctx context.Context, startKey string, opts TraversalOptions) (paths []Path, err error) {
	if startKey == "" {
		return nil, fmt.Errorf("start key cannot be empty")
	}
	if opts.MaxDepth < 0 {
		return nil, fmt.Errorf("max depth cannot be negative")
	}
	if opts.VisitLimit < 0 {
		return nil, fmt.Errorf("visit limit cannot be negative")
	}

	visited := make(map[string]bool)
	queue := []Path{{
		Nodes: []string{startKey},
		Edges: []Edge{},
		Depth: 0,
	}}

	visited[startKey] = true
	nodesVisited := 1

	for len(queue) > 0 && (opts.VisitLimit == 0 || len(paths) < opts.VisitLimit) {
		if nodesVisited > g.MaxTraversalNodes {
			return nil, fmt.Errorf("traversal exceeded maximum nodes (%d) - consider using MaxDepth or VisitLimit", g.MaxTraversalNodes)
		}
		currentPath := queue[0]
		queue = queue[1:]

		paths = append(paths, currentPath)

		if opts.MaxDepth > 0 && currentPath.Depth >= opts.MaxDepth {
			continue
		}

		currentNode := currentPath.Nodes[len(currentPath.Nodes)-1]

		if len(opts.EdgeTypes) == 0 {
			for edge, err := range g.GetAllOutgoing(ctx, currentNode) {
				if err != nil {
					return nil, err
				}
				if opts.Filter == nil || opts.Filter(edge) {
					neighborKey := edge.To
					if !visited[neighborKey] {
						visited[neighborKey] = true
						nodesVisited++

						newPath := Path{
							Nodes: append(append([]string{}, currentPath.Nodes...), edge.To),
							Edges: append(append([]Edge{}, currentPath.Edges...), edge),
							Depth: currentPath.Depth + 1,
						}
						queue = append(queue, newPath)
					}
				}
			}
		} else {
			for _, edgeType := range opts.EdgeTypes {
				for edge, err := range g.GetOutgoing(ctx, currentNode, edgeType) {
					if err != nil {
						return nil, err
					}
					if opts.Filter == nil || opts.Filter(edge) {
						neighborKey := edge.To
						if !visited[neighborKey] {
							visited[neighborKey] = true
							nodesVisited++

							newPath := Path{
								Nodes: append(append([]string{}, currentPath.Nodes...), edge.To),
								Edges: append(append([]Edge{}, currentPath.Edges...), edge),
								Depth: currentPath.Depth + 1,
							}
							queue = append(queue, newPath)
						}
					}
				}
			}
		}
	}

	return paths, nil
}

// FindShortestPath finds the shortest path between two nodes using BFS.
func (g *Graph) FindShortestPath(ctx context.Context, fromKey, toKey string, opts TraversalOptions) (path *Path, err error) {
	if fromKey == "" || toKey == "" {
		return nil, fmt.Errorf("from and to keys cannot be empty")
	}
	if opts.MaxDepth < 0 {
		return nil, fmt.Errorf("max depth cannot be negative")
	}

	visited := make(map[string]bool)
	queue := []Path{{
		Nodes: []string{fromKey},
		Edges: []Edge{},
		Depth: 0,
	}}

	visited[fromKey] = true
	nodesVisited := 1

	for len(queue) > 0 {
		if nodesVisited > g.MaxTraversalNodes {
			return nil, fmt.Errorf("traversal exceeded maximum nodes (%d) - consider using MaxDepth", g.MaxTraversalNodes)
		}

		currentPath := queue[0]
		queue = queue[1:]

		currentNode := currentPath.Nodes[len(currentPath.Nodes)-1]

		if currentNode == toKey {
			return &currentPath, nil
		}

		if opts.MaxDepth > 0 && currentPath.Depth >= opts.MaxDepth {
			continue
		}

		if len(opts.EdgeTypes) == 0 {
			for edge, err := range g.GetAllOutgoing(ctx, currentNode) {
				if err != nil {
					return nil, err
				}
				if opts.Filter == nil || opts.Filter(edge) {
					neighborKey := edge.To
					if !visited[neighborKey] {
						visited[neighborKey] = true
						nodesVisited++

						newPath := Path{
							Nodes: append(append([]string{}, currentPath.Nodes...), edge.To),
							Edges: append(append([]Edge{}, currentPath.Edges...), edge),
							Depth: currentPath.Depth + 1,
						}
						queue = append(queue, newPath)
					}
				}
			}
		} else {
			for _, edgeType := range opts.EdgeTypes {
				for edge, err := range g.GetOutgoing(ctx, currentNode, edgeType) {
					if err != nil {
						return nil, err
					}
					if opts.Filter == nil || opts.Filter(edge) {
						neighborKey := edge.To
						if !visited[neighborKey] {
							visited[neighborKey] = true
							nodesVisited++

							newPath := Path{
								Nodes: append(append([]string{}, currentPath.Nodes...), edge.To),
								Edges: append(append([]Edge{}, currentPath.Edges...), edge),
								Depth: currentPath.Depth + 1,
							}
							queue = append(queue, newPath)
						}
					}
				}
			}
		}
	}

	return nil, nil
}

// FindMutualConnections finds entities that are connected to both given entities.
func (g *Graph) FindMutualConnections(ctx context.Context, key1, key2, connectionType string) (mutual []string, err error) {
	var edges1 []Edge
	for edge, err := range g.GetOutgoing(ctx, key1, connectionType) {
		if err != nil {
			return nil, err
		}
		edges1 = append(edges1, edge)
	}

	var edges2 []Edge
	for edge, err := range g.GetOutgoing(ctx, key2, connectionType) {
		if err != nil {
			return nil, err
		}
		edges2 = append(edges2, edge)
	}

	connected1 := make(map[string]bool)
	for _, edge := range edges1 {
		connected1[edge.To] = true
	}

	for _, edge := range edges2 {
		if connected1[edge.To] {
			mutual = append(mutual, edge.To)
		}
	}

	return mutual, nil
}

// GetDegree returns the in-degree and out-degree of a node for a specific edge type.
func (g *Graph) GetDegree(ctx context.Context, key, edgeType string) (inDegree, outDegree int, err error) {
	for _, err := range g.GetOutgoing(ctx, key, edgeType) {
		if err != nil {
			return 0, 0, err
		}
		outDegree++
	}

	for _, err := range g.GetIncoming(ctx, key, edgeType) {
		if err != nil {
			return 0, 0, err
		}
		inDegree++
	}

	return inDegree, outDegree, nil
}

// GetNeighbors returns all neighbors (both incoming and outgoing) of a node.
func (g *Graph) GetNeighbors(ctx context.Context, key string, opts TraversalOptions) (neighbors []string, err error) {
	neighborSet := make(map[string]bool)

	if len(opts.EdgeTypes) == 0 {
		for edge, err := range g.GetAllOutgoing(ctx, key) {
			if err != nil {
				return nil, err
			}
			if opts.Filter == nil || opts.Filter(edge) {
				neighborSet[edge.To] = true
			}
		}
		for edge, err := range g.GetAllIncoming(ctx, key) {
			if err != nil {
				return nil, err
			}
			if opts.Filter == nil || opts.Filter(edge) {
				neighborSet[edge.From] = true
			}
		}
	} else {
		for _, edgeType := range opts.EdgeTypes {
			for edge, err := range g.GetOutgoing(ctx, key, edgeType) {
				if err != nil {
					return nil, err
				}
				if opts.Filter == nil || opts.Filter(edge) {
					neighborSet[edge.To] = true
				}
			}
			for edge, err := range g.GetIncoming(ctx, key, edgeType) {
				if err != nil {
					return nil, err
				}
				if opts.Filter == nil || opts.Filter(edge) {
					neighborSet[edge.From] = true
				}
			}
		}
	}

	return slices.Collect(maps.Keys(neighborSet)), nil
}
