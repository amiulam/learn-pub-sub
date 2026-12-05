package main

import (
	"fmt"
	"log"

	"github.com/bootdotdev/learn-pub-sub-starter/internal/gamelogic"
	"github.com/bootdotdev/learn-pub-sub-starter/internal/pubsub"
	"github.com/bootdotdev/learn-pub-sub-starter/internal/routing"
	amqp "github.com/rabbitmq/amqp091-go"
)

func main() {
	const amqpConnectionString = "amqp://guest:guest@localhost:5672/"
	fmt.Println("Starting Peril client...")
	username, err := gamelogic.ClientWelcome()
	if err != nil {
		log.Fatalf("please input a username: %v", err)
	}

	conn, err := amqp.Dial(amqpConnectionString)
	if err != nil {
		log.Fatalf("failed to connect to RabbitMQ: %v", err)
	}
	defer conn.Close()
	fmt.Println("Peril game server connected to RabbitMQ!")

	gs := gamelogic.NewGameState(username)
	queueName := routing.PauseKey + "." + gs.GetUsername()
	if err := pubsub.SubscribeJSON(
		conn,
		routing.ExchangePerilDirect,
		queueName,
		routing.PauseKey,
		pubsub.Transient,
		handlerPause(gs),
	); err != nil {
		log.Fatalf("could not subscribe to pause messages: %v", err)
	}

	moveQueueName := routing.ArmyMovesPrefix + "." + gs.GetUsername()
	routingKey := routing.ArmyMovesPrefix + "." + "*"

	if err = pubsub.SubscribeJSON(conn, routing.ExchangePerilTopic, moveQueueName, routingKey, pubsub.Transient, handlerMove(gs)); err != nil {
		log.Fatalf("could not create channel and queue: %v", err)
	}

	publishCh, err := conn.Channel()
	if err != nil {
		log.Fatalf("could not open move publishing channel: %v", err)
	}
	defer publishCh.Close()

	moveRoutingKey := routing.ArmyMovesPrefix + "." + gs.GetUsername()

	for {
		words := gamelogic.GetInput()
		if len(words) == 0 {
			continue
		}
		switch words[0] {
		case "move":
			move, err := gs.CommandMove(words)
			if err != nil {
				fmt.Println(err)
				continue
			}

			if err := pubsub.PublishJSON(
				publishCh,
				routing.ExchangePerilTopic,
				moveRoutingKey,
				move,
			); err != nil {
				fmt.Printf("Moved locally, but failed to publish the move: %v\n", err)
			}

			fmt.Println("Move published successfully")
		case "spawn":
			err = gs.CommandSpawn(words)
			if err != nil {
				fmt.Println(err)
				continue
			}
		case "status":
			gs.CommandStatus()
		case "help":
			gamelogic.PrintClientHelp()
		case "spam":
			fmt.Println("Spamming not allowed yet!")
		case "quit":
			gamelogic.PrintQuit()
			return
		default:
			fmt.Println("unknown command")
		}
	}
}

func handlerPause(gs *gamelogic.GameState) func(routing.PlayingState) {
	return func(ps routing.PlayingState) {
		defer fmt.Print("> ")
		gs.HandlePause(ps)
	}
}

func handlerMove(gs *gamelogic.GameState) func(gamelogic.ArmyMove) {
	return func(move gamelogic.ArmyMove) {
		defer fmt.Print("> ")
		gs.HandleMove(move)
	}
}
