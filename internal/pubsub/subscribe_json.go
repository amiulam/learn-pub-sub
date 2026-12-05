package pubsub

import (
	"encoding/json"
	"fmt"
	"log"

	amqp "github.com/rabbitmq/amqp091-go"
)

func SubscribeJSON[T any](
	conn *amqp.Connection,
	exchange,
	queueName,
	key string,
	queueType SimpleQueueType,
	handler func(T),
) error {
	ch, queue, err := DeclareAndBind(conn, exchange, queueName, key, queueType)
	if err != nil {
		return err
	}

	deliveries, err := ch.Consume(queue.Name, "", false, false, false, false, nil)
	if err != nil {
		_ = ch.Close()
		return fmt.Errorf("consume from queue %q: %w", queue.Name, err)
	}

	go func() {
		defer ch.Close()
		for delivery := range deliveries {
			var message T
			if err := json.Unmarshal(delivery.Body, &message); err != nil {
				log.Printf("decode message from queue %q: %v", queue.Name, err)
				if err := delivery.Nack(false, false); err != nil {
					log.Printf("reject message from queue %q: %v", queue.Name, err)
				}
				continue
			}

			handler(message)
			if err := delivery.Ack(false); err != nil {
				log.Printf("acknowledge message from queue %q: %v", queue.Name, err)
			}
		}
	}()

	return nil
}
