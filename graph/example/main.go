package main

import (
	"context"
	"fmt"
	"log"

	"github.com/a-h/kv/graph"
	"github.com/a-h/kv/sqlitekv"
	"zombiezen.com/go/sqlite/sqlitex"
)

type Position struct {
	X int `json:"x"`
	Y int `json:"y"`
}

type Player struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

type Team struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

type Guild struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

type FriendData struct {
	Since string `json:"since"`
}

type RivalData struct {
	Intensity int `json:"intensity"`
}

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	ctx := context.Background()

	pool, err := sqlitex.NewPool("file:example.db?mode=rwc", sqlitex.PoolOptions{})
	if err != nil {
		return fmt.Errorf("failed to create pool: %w", err)
	}
	defer pool.Close()

	store := sqlitekv.NewStore(pool)
	if err := store.Init(ctx); err != nil {
		return fmt.Errorf("failed to init store: %w", err)
	}

	g := graph.New(store)
	graph.Register[Player](g, "player/")
	graph.Register[Team](g, "team/")
	graph.Register[Guild](g, "guild/")

	players := []Player{
		{ID: "player1", Name: "Alice"},
		{ID: "player2", Name: "Bob"},
		{ID: "player3", Name: "Charlie"},
	}
	team := Team{ID: "team1", Name: "Red Team"}
	guild := Guild{ID: "guild1", Name: "Dragon Slayers"}

	for _, player := range players {
		if err := store.Put(ctx, g.Key[Player](player.ID), -1, player); err != nil {
			return fmt.Errorf("failed to store player %s: %w", player.ID, err)
		}
	}
	if err := store.Put(ctx, g.Key[Team](team.ID), -1, team); err != nil {
		return fmt.Errorf("failed to store team: %w", err)
	}
	if err := store.Put(ctx, g.Key[Guild](guild.ID), -1, guild); err != nil {
		return fmt.Errorf("failed to store guild: %w", err)
	}

	positions := map[string]Position{
		"player1": {X: 10, Y: 20},
		"player2": {X: 15, Y: 25},
		"player3": {X: 5, Y: 30},
	}
	for playerID, pos := range positions {
		if err := store.Put(ctx, g.Key[Player](playerID)+"/position", -1, pos); err != nil {
			return fmt.Errorf("failed to store position for %s: %w", playerID, err)
		}
	}

	edges := []graph.Edge{
		graph.NewEdge(g.Key[Player]("player1"), "member_of", g.Key[Team]("team1")),
		graph.NewEdge(g.Key[Player]("player2"), "member_of", g.Key[Team]("team1")),
		graph.NewEdge(g.Key[Player]("player1"), "member_of", g.Key[Guild]("guild1")),
		graph.NewEdge(g.Key[Player]("player3"), "member_of", g.Key[Guild]("guild1")),
		graph.NewEdge(g.Key[Player]("player1"), "rival_of", g.Key[Player]("player3")),
	}

	friendEdge, err := graph.NewEdge(g.Key[Player]("player1"), "friends_with", g.Key[Player]("player2")).
		WithData(FriendData{Since: "2024-01-01"})
	if err != nil {
		return fmt.Errorf("failed to build friend edge: %w", err)
	}
	edges = append(edges, friendEdge)

	for _, edge := range edges {
		if err := g.AddEdge(ctx, edge); err != nil {
			return fmt.Errorf("failed to add edge: %w", err)
		}
	}

	fmt.Println("=== Graph Example ===")

	fmt.Println("\n1. Red Team members:")
	for edge, err := range g.GetIncoming(ctx, g.Key[Team]("team1"), "member_of") {
		if err != nil {
			return fmt.Errorf("failed to get team members: %w", err)
		}
		player, ok, err := g.Get[Player](ctx, edge.From)
		if err != nil {
			return fmt.Errorf("failed to get player: %w", err)
		}
		if !ok {
			continue
		}
		pos, posOK, err := g.Get[Position](ctx, edge.From+"/position")
		if err != nil {
			return fmt.Errorf("failed to get position: %w", err)
		}
		if posOK {
			fmt.Printf("  %s at (%d, %d)\n", player.Name, pos.X, pos.Y)
		} else {
			fmt.Printf("  %s\n", player.Name)
		}
	}

	fmt.Println("\n2. Player1's friends and when they met:")
	for edge, err := range g.GetOutgoing(ctx, g.Key[Player]("player1"), "friends_with") {
		if err != nil {
			return fmt.Errorf("failed to get friends: %w", err)
		}
		friend, ok, err := g.Get[Player](ctx, edge.To)
		if err != nil {
			return fmt.Errorf("failed to get friend: %w", err)
		}
		if !ok {
			continue
		}
		data, err := edge.DataAs[FriendData]()
		if err != nil {
			return fmt.Errorf("failed to get friend data: %w", err)
		}
		fmt.Printf("  Friends with %s since %s\n", friend.Name, data.Since)
	}

	fmt.Println("\n3. Guild alliances:")
	var guildMembers []graph.Edge
	for edge, err := range g.GetIncoming(ctx, g.Key[Guild]("guild1"), "member_of") {
		if err != nil {
			return fmt.Errorf("failed to get guild members: %w", err)
		}
		guildMembers = append(guildMembers, edge)
	}

	for i, member1 := range guildMembers {
		for j, member2 := range guildMembers {
			if i >= j {
				continue
			}
			_, isRival, err := g.GetEdge(ctx, member1.From, "rival_of", member2.From)
			if err != nil {
				continue
			}
			if isRival {
				fmt.Printf("  %s and %s: rivalry exists\n", member1.From, member2.From)
				continue
			}
			fmt.Printf("  %s and %s: alliance possible\n", member1.From, member2.From)
		}
	}

	fmt.Println("\n=== Example Complete ===")
	return nil
}
