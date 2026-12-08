package pubsub

import (
	"fmt"
	"log"

	amqp "github.com/rabbitmq/amqp091-go"
)

type AckType string

const (
	Ack         AckType = "ack"
	NackRequeue AckType = "nack_requeue"
	NackDiscard AckType = "nack_discard"
)

func subscribe[T any](
	conn *amqp.Connection,
	exchange,
	queueName,
	key string,
	queueType SimpleQueueType,
	handler func(T) AckType,
	unmarshal func([]byte) (T, error),
) error {
	ch, queue, err := DeclareAndBind(conn, exchange, queueName, key, queueType)
	if err != nil {
		return err
	}
	
	err = ch.Qos(10, 0, false)
	if err != nil {
		return fmt.Errorf("cannot prefetch the queue %q: %w", queue.Name, err)
	}
	
	deliveries, err := ch.Consume(queue.Name, "", false, false, false, false, nil)
	if err != nil {
		_ = ch.Close()
		return fmt.Errorf("consume from queue %q: %w", queue.Name, err)
	}

	go func() {
		defer ch.Close()
		for delivery := range deliveries {
			message, err := unmarshal(delivery.Body)
			if err != nil {
				log.Printf("decode message from queue %q: %v", queue.Name, err)
				if err := delivery.Nack(false, false); err != nil {
					log.Printf("reject message from queue %q: %v", queue.Name, err)
				}
				continue
			}

			ackType := handler(message)
			var ackErr error

			switch ackType {
			case Ack:
				ackErr = delivery.Ack(false)
			case NackRequeue:
				ackErr = delivery.Nack(false, true)
			case NackDiscard:
				ackErr = delivery.Nack(false, false)
			default:
				log.Printf("unknown ack type %q for queue %q; rejecting message", ackType, queue.Name)
				ackErr = delivery.Nack(false, false)
			}

			if ackErr != nil {
				log.Printf("settle message from queue %q: %v", queue.Name, ackErr)
			}
		}
	}()

	return nil
}
