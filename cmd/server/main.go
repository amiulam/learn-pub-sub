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
	fmt.Println("Starting Peril server...")

	gamelogic.PrintServerHelp()

	conn, err := amqp.Dial(amqpConnectionString)
	if err != nil {
		log.Fatalf("failed to connect to RabbitMQ: %v", err)
	}
	defer conn.Close()
	fmt.Println("Peril game server connected to RabbitMQ!")

	newChan, err := conn.Channel()
	if err != nil {
		log.Fatalf("could not create channel: %v", err)
	}

	if err := pubsub.SubscribeGob(
		conn,
		routing.ExchangePerilTopic,
		routing.GameLogSlug,      // queue: game_logs
		routing.GameLogSlug+".*", // binding key: game_logs.*
		pubsub.Durable,
		handlerGameLog, // callback bertipe func(routing.GameLog) pubsub.AckType
	); err != nil {
		log.Fatalf("could not subscribe to game logs: %v", err)
	}

	// pubsub.SubscribeGob()

	for {
		inputs := gamelogic.GetInput()
		if len(inputs) == 0 {
			continue
		}
		switch inputs[0] {
		case "pause":
			fmt.Println("sending a pause message..")
			err = pubsub.PublishJSON(newChan, routing.ExchangePerilDirect, routing.PauseKey, routing.PlayingState{
				IsPaused: true,
			})
			if err != nil {
				log.Fatalf("failed to publish json: %v", err)
			}
		case "resume":
			fmt.Println("sending a resume message..")
			err = pubsub.PublishJSON(newChan, routing.ExchangePerilDirect, routing.PauseKey, routing.PlayingState{
				IsPaused: false,
			})
			if err != nil {
				log.Fatalf("failed to publish json: %v", err)
			}
		case "quit":
			fmt.Println("exiting..")
		default:
			fmt.Println("command not found")
		}
		if inputs[0] == "quit" {
			break
		}
	}

	fmt.Println("connection closed")
}

func handlerGameLog(gameLog routing.GameLog) pubsub.AckType {
	defer fmt.Print("> ")

	if err := gamelogic.WriteLog(gameLog); err != nil {
		log.Printf("failed to write game log: %v", err)
		return pubsub.NackRequeue
	}

	return pubsub.Ack
}
