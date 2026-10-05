package graph

import (
	"context"
	"encoding/json"
	"fmt"
	"iter"
	"net/url"
	"strings"

	"github.com/a-h/kv"
)

// Edge represents a relationship between two nodes.
type Edge struct {
	From string          `json:"from"`
	To   string          `json:"to"`
	Type string          `json:"type"`
	Data json.RawMessage `json:"data,omitempty"`
}

// Key returns a unique string key for this edge.
func (e Edge) Key() string {
	return buildEdgeKey(e.From, e.Type, e.To)
}

// DataAs unmarshals the edge's data into the given type.
func (e Edge) DataAs[T any]() (value T, err error) {
	if len(e.Data) == 0 {
		return value, nil
	}
	err = json.Unmarshal(e.Data, &value)
	return
}

// WithData returns a copy of the edge with data marshaled from the given value.
func (e Edge) WithData[D any](data D) (Edge, error) {
	b, err := json.Marshal(data)
	if err != nil {
		return e, fmt.Errorf("marshaling edge data: %w", err)
	}
	if string(b) == "null" {
		return e, nil
	}
	e.Data = json.RawMessage(b)
	return e, nil
}

// NewEdge constructs an Edge from full store keys.
func NewEdge(from, edgeType, to string) Edge {
	return Edge{From: from, To: to, Type: edgeType}
}

// EdgeRef is a lightweight reference to an edge, stored as individual keys.
type EdgeRef struct {
	Key      string `json:"key"`
	EdgeType string `json:"edgeType"`
}

// Graph provides graph operations on top of a KV store.
// This struct is safe for concurrent use as it only wraps the underlying store and paginator.
type Graph struct {
	store        kv.Store
	paginator    *kv.Paginator
	typeToPrefix map[string]string
	// MaxTraversalNodes is the maximum nodes to visit during traversal (prevents runaway operations).
	MaxTraversalNodes int
}

// New creates a new graph instance with default settings.
// Uses a default paginator with batch size 1000 and max traversal nodes 100000.
func New(store kv.Store) *Graph {
	return NewWithPaginator(kv.NewPaginator(store))
}

// NewWithPaginator creates a new graph instance with a custom paginator.
// This allows fine-grained control over batch sizes and pagination behavior.
// The MaxTraversalNodes can be set on the returned graph if needed.
func NewWithPaginator(paginator *kv.Paginator) *Graph {
	return &Graph{
		store:             paginator.Store,
		paginator:         paginator,
		typeToPrefix:      make(map[string]string),
		MaxTraversalNodes: 100000,
	}
}

// Register associates a Go type with a key prefix in the graph's registry.
// If not registered, the prefix defaults to the type name followed by "/".
func Register[T any](g *Graph, prefix string) {
	var zero T
	g.typeToPrefix[kv.TypeOf(zero)] = prefix
}

// prefixOf returns the registered prefix for T, or the type name + "/" if not registered.
func (g *Graph) prefixOf[T any]() string {
	var zero T
	name := kv.TypeOf(zero)
	if prefix, ok := g.typeToPrefix[name]; ok {
		return prefix
	}
	return name + "/"
}

// Key builds a store key for the given type and short ID.
// Uses the registered prefix, or the type name + "/" by default.
func (g *Graph) Key[T any](id string) string {
	return g.prefixOf[T]() + id
}

// ID strips the registered prefix from a store key to recover the short ID.
func (g *Graph) ID[T any](key string) string {
	return strings.TrimPrefix(key, g.prefixOf[T]())
}

// Get retrieves a node value from the store by key.
func (g *Graph) Get[T any](ctx context.Context, key string) (value T, ok bool, err error) {
	_, ok, err = g.store.Get(ctx, key, &value)
	return
}

// AddEdge creates a directed edge from one node to another.
func (g *Graph) AddEdge(ctx context.Context, edge Edge) error {
	if edge.From == "" || edge.To == "" || edge.Type == "" {
		return fmt.Errorf("edge fields cannot be empty")
	}

	edgeKey := edge.Key()
	outgoingRefKey := buildOutgoingEdgeRefKey(edge.From, edge.Type, edge.To)
	incomingRefKey := buildIncomingEdgeRefKey(edge.To, edge.Type, edge.From)

	edgeRef := EdgeRef{
		Key:      edge.To,
		EdgeType: edge.Type,
	}
	incomingEdgeRef := EdgeRef{
		Key:      edge.From,
		EdgeType: edge.Type,
	}

	mutations := []kv.Mutation{
		kv.Put(edgeKey, 0, edge),
		kv.Put(outgoingRefKey, 0, edgeRef),
		kv.Put(incomingRefKey, 0, incomingEdgeRef),
	}

	_, err := g.store.MutateAll(ctx, mutations...)
	return err
}

// RemoveEdge removes a directed edge.
func (g *Graph) RemoveEdge(ctx context.Context, from, edgeType, to string) error {
	edge := Edge{From: from, To: to, Type: edgeType}
	edgeKey := edge.Key()
	outgoingRefKey := buildOutgoingEdgeRefKey(from, edgeType, to)
	incomingRefKey := buildIncomingEdgeRefKey(to, edgeType, from)

	mutations := []kv.Mutation{
		kv.Delete(edgeKey),
		kv.Delete(outgoingRefKey),
		kv.Delete(incomingRefKey),
	}

	_, err := g.store.MutateAll(ctx, mutations...)
	return err
}

// GetEdge retrieves a specific edge.
func (g *Graph) GetEdge(ctx context.Context, from, edgeType, to string) (edge Edge, ok bool, err error) {
	key := buildEdgeKey(from, edgeType, to)
	_, ok, err = g.store.Get(ctx, key, &edge)
	if err != nil {
		return edge, false, err
	}
	return edge, ok, nil
}

// GetOutgoing returns an iterator that streams outgoing edges of a specific type from a node.
func (g *Graph) GetOutgoing(ctx context.Context, key, edgeType string) iter.Seq2[Edge, error] {
	return func(yield func(Edge, error) bool) {
		prefix := buildOutgoingEdgeRefPrefix(key, edgeType)

		var edgeKeys []string

		for record, err := range g.paginator.GetPrefix(ctx, prefix) {
			if err != nil {
				yield(Edge{}, err)
				return
			}

			if err := ctx.Err(); err != nil {
				yield(Edge{}, err)
				return
			}

			var edgeRef EdgeRef
			if err := json.Unmarshal(record.Value, &edgeRef); err != nil {
				continue
			}

			actualEdgeType := edgeType
			if edgeType == "*" {
				actualEdgeType = extractEdgeTypeFromKey(record.Key)
			}

			edgeKeys = append(edgeKeys, buildEdgeKey(key, actualEdgeType, edgeRef.Key))

			if len(edgeKeys) >= g.paginator.Limit {
				if !g.processBatchedEdges(ctx, edgeKeys, yield) {
					return
				}
				edgeKeys = edgeKeys[:0]
			}
		}

		if len(edgeKeys) > 0 {
			g.processBatchedEdges(ctx, edgeKeys, yield)
		}
	}
}

// GetIncoming returns an iterator that streams incoming edges of a specific type to a node.
func (g *Graph) GetIncoming(ctx context.Context, key, edgeType string) iter.Seq2[Edge, error] {
	return func(yield func(Edge, error) bool) {
		prefix := buildIncomingEdgeRefPrefix(key, edgeType)

		var edgeKeys []string

		for record, err := range g.paginator.GetPrefix(ctx, prefix) {
			if err != nil {
				yield(Edge{}, err)
				return
			}

			if err := ctx.Err(); err != nil {
				yield(Edge{}, err)
				return
			}

			var edgeRef EdgeRef
			if err := json.Unmarshal(record.Value, &edgeRef); err != nil {
				continue
			}

			actualEdgeType := edgeType
			if edgeType == "*" {
				actualEdgeType = extractEdgeTypeFromKey(record.Key)
			}

			edgeKeys = append(edgeKeys, buildEdgeKey(edgeRef.Key, actualEdgeType, key))

			if len(edgeKeys) >= g.paginator.Limit {
				if !g.processBatchedEdges(ctx, edgeKeys, yield) {
					return
				}
				edgeKeys = edgeKeys[:0]
			}
		}

		if len(edgeKeys) > 0 {
			g.processBatchedEdges(ctx, edgeKeys, yield)
		}
	}
}

// GetAllOutgoing returns an iterator that streams all outgoing edges from a node (all types).
func (g *Graph) GetAllOutgoing(ctx context.Context, key string) iter.Seq2[Edge, error] {
	return g.GetOutgoing(ctx, key, "*")
}

// GetAllIncoming returns an iterator that streams all incoming edges to a node (all types).
func (g *Graph) GetAllIncoming(ctx context.Context, key string) iter.Seq2[Edge, error] {
	return g.GetIncoming(ctx, key, "*")
}

// All returns an iterator that streams all edges in the graph.
func (g *Graph) All(ctx context.Context) iter.Seq2[Edge, error] {
	return func(yield func(Edge, error) bool) {
		for record, err := range g.paginator.GetPrefix(ctx, "graph/edge/") {
			if err != nil {
				yield(Edge{}, err)
				return
			}

			if err := ctx.Err(); err != nil {
				yield(Edge{}, err)
				return
			}

			var edge Edge
			if err := json.Unmarshal(record.Value, &edge); err != nil {
				continue
			}
			if !yield(edge, nil) {
				return
			}
		}
	}
}

// processBatchedEdges retrieves edges in batch and yields them.
func (g *Graph) processBatchedEdges(ctx context.Context, edgeKeys []string, yield func(Edge, error) bool) bool {
	if len(edgeKeys) == 0 {
		return true
	}

	records, err := g.store.GetBatch(ctx, edgeKeys...)
	if err != nil {
		yield(Edge{}, err)
		return false
	}

	for _, record := range records {
		if err := ctx.Err(); err != nil {
			yield(Edge{}, err)
			return false
		}

		var edge Edge
		if err := json.Unmarshal(record.Value, &edge); err != nil {
			continue
		}

		if !yield(edge, nil) {
			return false
		}
	}

	return true
}

func buildEdgeKey(from, edgeType, to string) string {
	return fmt.Sprintf("graph/edge/%s/%s/%s",
		url.PathEscape(from),
		url.PathEscape(edgeType),
		url.PathEscape(to))
}

func buildOutgoingEdgeRefKey(from, edgeType, to string) string {
	return fmt.Sprintf("graph/node/%s/outgoing/%s/%s",
		url.PathEscape(from),
		url.PathEscape(edgeType),
		url.PathEscape(to))
}

func buildIncomingEdgeRefKey(to, edgeType, from string) string {
	return fmt.Sprintf("graph/node/%s/incoming/%s/%s",
		url.PathEscape(to),
		url.PathEscape(edgeType),
		url.PathEscape(from))
}

func buildOutgoingEdgeRefPrefix(key, edgeType string) string {
	if edgeType == "*" {
		return fmt.Sprintf("graph/node/%s/outgoing/",
			url.PathEscape(key))
	}
	return fmt.Sprintf("graph/node/%s/outgoing/%s/",
		url.PathEscape(key),
		url.PathEscape(edgeType))
}

func buildIncomingEdgeRefPrefix(key, edgeType string) string {
	if edgeType == "*" {
		return fmt.Sprintf("graph/node/%s/incoming/",
			url.PathEscape(key))
	}
	return fmt.Sprintf("graph/node/%s/incoming/%s/",
		url.PathEscape(key),
		url.PathEscape(edgeType))
}

func extractEdgeTypeFromKey(key string) string {
	// Key structure: graph/node/{encodedKey}/outgoing/{encodedEdgeType}/{encodedTo}
	// or:            graph/node/{encodedKey}/incoming/{encodedEdgeType}/{encodedFrom}
	parts := strings.Split(key, "/")
	if len(parts) < 6 {
		return ""
	}
	if parts[0] != "graph" || parts[1] != "node" {
		return ""
	}
	direction := parts[3]
	if direction != "outgoing" && direction != "incoming" {
		return ""
	}
	edgeType, err := url.PathUnescape(parts[4])
	if err != nil {
		return ""
	}
	return edgeType
}
