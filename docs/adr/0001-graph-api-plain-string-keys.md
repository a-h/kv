# ADR 0001: Graph API Uses Plain String Keys

Date: 2026-10-05

## Status

Accepted

## Context

The original graph API represented nodes as `NodeRef{ID, Type string}` structs. This required callers to opt individual types into graph participation, carry type metadata through every traversal, and use a separate lookup step to decode typed values from a reference. The `Type` field was a string hint that still required a type switch in the caller.

Go 1.27 introduced generic methods — type parameters on methods of non-generic types — which opened a new design surface.

## Decision

The graph API uses plain string store keys (e.g. `user/alice`, `post/1`) as node identifiers throughout. The `NodeRef` struct is removed. Any key already in the KV store can participate in graph edges without opt-in.

A type registry maps Go types to key prefixes:

```go
graph.Register[User](g, "user/")

key := g.Key[User]("alice")   // "user/alice"
id  := g.ID[User](key)        // "alice"
```

If a type is not registered, the default prefix is the type name followed by `/`. The registry is optional — callers that work exclusively with raw keys do not need it.

Generic methods handle typed retrieval and edge data:

```go
user, ok, err := g.Get[User](ctx, key)
data, err      := edge.DataAs[FollowData]()
edge, err      := edge.WithData(FollowData{Since: "2024-01-01"})
```

`NewEdge(from, edgeType, to string)` constructs an edge from plain keys, reading naturally as a sentence: `NewEdge("user/alice", "authored", "post/1")`.

## Alternatives considered

**Keep `NodeRef{ID, Type}`**: preserves explicit type tracking at the cost of requiring all graph-participating types to be declared, and forces type switches in every heterogeneous traversal. The type hint added no runtime guarantee.

**Typed store wrapper**: a `TypedStore[T]` generic wrapper could enforce key prefixes at the store level. Deferred as a separate, independent change — it composes with this design rather than replacing it.

**Generic `GetOutgoing[T]`/`GetIncoming[T]`**: fetching typed node values during edge iteration requires knowing the type at compile time, which is not possible in heterogeneous BFS. Callers compose `GetOutgoing` with `Get[T]` in the loop body instead.

## Consequences

- Any KV store entry can have edges without structural changes to the stored type.
- Traversal results are `[]string` (keys); callers call `g.Get[T](ctx, key)` when they know the type.
- The internal key schema is unchanged, so existing stored graphs remain readable.
- `go 1.27` is required; gopls prior to 1.27 reports false-positive errors on generic methods.
