package main

import (
	"fmt"
	"log"
	"strconv"
	"time"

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

	ch, err := conn.Channel()
	if err != nil {
		log.Fatalf("Failed to open a channel: %v", err)
	}
	defer ch.Close()

	if err = pubsub.SubscribeJSON(conn, routing.ExchangePerilTopic, moveQueueName, routingKey, pubsub.Transient, handlerMove(gs, ch)); err != nil {
		log.Fatalf("could not create channel and queue: %v", err)
	}

	publishCh, err := conn.Channel()
	if err != nil {
		log.Fatalf("could not open move publishing channel: %v", err)
	}
	defer publishCh.Close()

	moveRoutingKey := routing.ArmyMovesPrefix + "." + gs.GetUsername()

	if err := pubsub.SubscribeJSON(
		conn,
		routing.ExchangePerilTopic,
		routing.WarRecognitionsPrefix,
		routing.WarRecognitionsPrefix+".*",
		pubsub.Durable,
		handlerWar(gs, publishCh),
	); err != nil {
		log.Fatalf("could not subscribe to war messages: %v", err)
	}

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
			if len(words) != 2 {
				fmt.Println("usage: spam <n>")
				continue
			}

			num, err := strconv.Atoi(words[1])
			if err != nil || num <= 0 {
				fmt.Println("n must be a positive integer")
				continue
			}

			for range num {
				gameLog := routing.GameLog{
					CurrentTime: time.Now(),
					Message:     gamelogic.GetMaliciousLog(),
					Username:    gs.GetUsername(),
				}
				if err := PublishGameLog(ch, gameLog); err != nil {
					log.Printf("failed to publish game log: %v", err)
				}
			}
		case "quit":
			gamelogic.PrintQuit()
			return
		default:
			fmt.Println("unknown command")
		}
	}
}

func handlerPause(gs *gamelogic.GameState) func(routing.PlayingState) pubsub.AckType {
	return func(ps routing.PlayingState) pubsub.AckType {
		defer fmt.Print("> ")
		gs.HandlePause(ps)
		return pubsub.Ack
	}
}

func handlerMove(gs *gamelogic.GameState, ch *amqp.Channel) func(gamelogic.ArmyMove) pubsub.AckType {
	return func(move gamelogic.ArmyMove) pubsub.AckType {
		defer fmt.Print("> ")

		switch gs.HandleMove(move) {
		case gamelogic.MoveOutComeSafe:
			return pubsub.Ack
		case gamelogic.MoveOutcomeMakeWar:
			routingKey := routing.WarRecognitionsPrefix + "." + gs.GetUsername()
			err := pubsub.PublishJSON(ch, routing.ExchangePerilTopic, routingKey, gamelogic.RecognitionOfWar{
				Attacker: move.Player,
				Defender: gs.GetPlayerSnap(),
			})
			if err != nil {
				log.Fatalf("failed to publish json: %v", err)
				return pubsub.NackRequeue
			}
			return pubsub.Ack
		default:
			return pubsub.NackDiscard
		}
	}
}

func handlerWar(gs *gamelogic.GameState, ch *amqp.Channel) func(gamelogic.RecognitionOfWar) pubsub.AckType {
	return func(war gamelogic.RecognitionOfWar) pubsub.AckType {
		defer fmt.Print("> ")

		outcome, winner, loser := gs.HandleWar(war)
		var message string
		switch outcome {
		case gamelogic.WarOutcomeNotInvolved:
			return pubsub.NackRequeue
		case gamelogic.WarOutcomeNoUnits:
			return pubsub.NackDiscard
		case gamelogic.WarOutcomeOpponentWon, gamelogic.WarOutcomeYouWon:
			message = fmt.Sprintf("%s won a war against %s", winner, loser)
		case gamelogic.WarOutcomeDraw:
			message = fmt.Sprintf("A war between %s and %s resulted in a draw", winner, loser)
		default:
			log.Printf("unexpected war outcome: %v", outcome)
			return pubsub.NackDiscard
		}

		gameLog := routing.GameLog{
			CurrentTime: time.Now(),
			Message:     message,
			Username:    war.Defender.Username,
		}
		if err := PublishGameLog(ch, gameLog); err != nil {
			log.Printf("failed to publish game log: %v", err)
			return pubsub.NackRequeue
		}
		return pubsub.Ack

	}
}

func PublishGameLog(ch *amqp.Channel, gl routing.GameLog) error {
	key := routing.GameLogSlug + "." + gl.Username
	return pubsub.PublishGob(ch, routing.ExchangePerilTopic, key, gl)
}
