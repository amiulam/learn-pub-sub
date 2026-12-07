package pubsub

import (
	"fmt"

	amqp "github.com/rabbitmq/amqp091-go"
)

type SimpleQueueType string

const (
	Durable   SimpleQueueType = "durable"
	Transient SimpleQueueType = "transient"
)

func DeclareAndBind(conn *amqp.Connection, exchange, queueName, key string, queueType SimpleQueueType) (*amqp.Channel, amqp.Queue, error) {
	newChan, err := conn.Channel()
	if err != nil {
		return nil, amqp.Queue{}, fmt.Errorf("open AMQP channel: %w", err)
	}
	durable := queueType == Durable
	autoDelete := queueType == Transient
	exclusive := queueType == Transient

	queue, err := newChan.QueueDeclare(queueName, durable, autoDelete, exclusive, false, amqp.Table{
		"x-dead-letter-exchange": "peril_dlx",
	})
	if err != nil {
		_ = newChan.Close()
		return nil, amqp.Queue{}, fmt.Errorf("declare queue %q: %w", queueName, err)
	}

	if err := newChan.QueueBind(queueName, key, exchange, false, nil); err != nil {
		_ = newChan.Close()
		return nil, amqp.Queue{}, fmt.Errorf("bind queue %q to exchange %q with key %q: %w", queueName, exchange, key, err)
	}

	return newChan, queue, nil
}
