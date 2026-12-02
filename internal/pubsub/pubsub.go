package pubsub

import (
	"bytes"
	"context"
	"encoding/gob"
	"encoding/json"
	"log/slog"

	amqp "github.com/rabbitmq/amqp091-go"
)

func PublishJSON[T any](ch *amqp.Channel, exchange, key string, val T) error {
	data, err := json.Marshal(val)
	if err != nil {
		return err
	}

	err = ch.PublishWithContext(context.Background(), exchange, key, false, false, amqp.Publishing{
		ContentType: "application/json",
		Body:        data,
	})

	if err != nil {
		slog.Error("failed to publish message", "err", err, "exchange", exchange, "key", key, "val", val)
	} else {
		slog.Debug("published message", "exchange", exchange, "key", key, "val", val)
	}

	return err
}

func PublishGob[T any](ch *amqp.Channel, exchange, key string, val T) error {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(val); err != nil {
		return err
	}

	err := ch.PublishWithContext(
		context.Background(),
		exchange,
		key,
		false,
		false,
		amqp.Publishing{
			ContentType: "application/gob",
			Body:        buf.Bytes(),
		},
	)

	if err != nil {
		slog.Error("failed to publish gob message", "err", err, "exchange", exchange, "key", key, "val", val)
	} else {
		slog.Debug("published gob message", "exchange", exchange, "key", key, "val", val)
	}

	return err
}

type QueueType int

const (
	QueueTypeDurable QueueType = iota
	QueueTypeTransient
)

type QueueConfig struct {
	Durable    bool
	AutoDelete bool
	Exclusive  bool
	NoWait     bool
	Args       map[string]any
}

func (t QueueType) Config() QueueConfig {
	config := QueueConfig{
		Args: map[string]any{
			"x-dead-letter-exchange": "peril_dlx",
		},
	}
	if t == QueueTypeTransient {
		config.AutoDelete = true
		config.Exclusive = true
	} else {
		config.Durable = true
	}

	return config
}

func DeclareAndBind(ch *amqp.Channel, name, exchange, key string, t QueueType) (amqp.Queue, error) {
	c := t.Config()
	q, err := ch.QueueDeclare(name, c.Durable, c.AutoDelete, c.Exclusive, c.NoWait, c.Args)
	if err != nil {
		return amqp.Queue{}, err
	}

	err = ch.QueueBind(name, key, exchange, c.NoWait, nil)
	if err != nil {
		return amqp.Queue{}, err
	}

	return q, nil
}

type AckType int

const (
	Ack AckType = iota
	NackRequeue
	NackDiscard
)

// I don't like the fact it also declares a queue and binds it to an exchange
// why the hell are we acception *amqp.Connection instead of *amqp.Channel ..
// because, each call creates its own goroutine and we want to have one connection per process and
// one channel per goroutine. I.e. we don't want it to be the responsibility of the caller to create
// a new channel every time and pass it which is error-prone
func SubscribeJSON[T any](
	conn *amqp.Connection,
	name string,
	exchange string,
	key string,
	t QueueType,
	handler func(T) AckType,
) error {
	ch, err := conn.Channel()
	if err != nil {
		return err
	}

	if _, err := DeclareAndBind(ch, name, exchange, key, t); err != nil {
		_ = ch.Close()
		return err
	}

	if err := ch.Qos(10, 0, false); err != nil {
		return err
	}

	deliveries, err := ch.Consume(
		name,
		"",    // auto-generated
		false, //
		false, //
		false, //
		false, //
		nil,   //
	)
	if err != nil {
		_ = ch.Close()
		return err
	}

	go func() {
		for delivery := range deliveries {
			var payload T
			if err := json.Unmarshal(delivery.Body, &payload); err != nil {
				slog.Error("failed to decode message",
					"queue", name,
					"err", err,
				)

				if err := delivery.Nack(false, false); err != nil {
					slog.Error("failed to nack message", "queue", name, "err", err)
				}
				continue
			}

			ackType := handler(payload)
			switch ackType {
			case Ack:
				if err := delivery.Ack(false); err != nil {
					slog.Error("failed to ack message", "queue", name, "err", err)
					break
				}

				slog.Debug("ack message", "queue", name)
			case NackRequeue:
				if err := delivery.Nack(false, true); err != nil {
					slog.Error("failed to nack message", "queue", name, "requeue", true, "err", err)
					break
				}

				slog.Debug("nack message", "queue", name, "requeue", true)
			case NackDiscard:
				if err := delivery.Nack(false, false); err != nil {
					slog.Error("failed to nack message", "queue", name, "requeue", false)
					break
				}

				slog.Debug("nack message", "queue", name, "requeue", false)
			default:
				slog.Error("urecognized ack type", "ack_type", ackType)
			}

		}

		slog.Info("consumer stopped", "queue", name)
	}()

	return nil
}

func SubscribeGob[T any](
	conn *amqp.Connection,
	name string,
	exchange string,
	key string,
	t QueueType,
	handler func(T) AckType,
) error {
	ch, err := conn.Channel()
	if err != nil {
		return err
	}

	if _, err := DeclareAndBind(ch, name, exchange, key, t); err != nil {
		_ = ch.Close()
		return err
	}

	if err := ch.Qos(10, 0, false); err != nil {
		return err
	}

	deliveries, err := ch.Consume(
		name,
		"",    // auto-generated
		false, //
		false, //
		false, //
		false, //
		nil,   //
	)
	if err != nil {
		_ = ch.Close()
		return err
	}

	go func() {
		for delivery := range deliveries {
			var payload T
			decoder := gob.NewDecoder(bytes.NewReader(delivery.Body))
			if err := decoder.Decode(&payload); err != nil {
				slog.Error("failed to decode message",
					"queue", name,
					"err", err,
				)

				if err := delivery.Nack(false, false); err != nil {
					slog.Error("failed to nack message", "queue", name, "err", err)
				}
				continue
			}

			ackType := handler(payload)
			switch ackType {
			case Ack:
				if err := delivery.Ack(false); err != nil {
					slog.Error("failed to ack message", "queue", name, "err", err)
					break
				}

				slog.Debug("ack message", "queue", name)
			case NackRequeue:
				if err := delivery.Nack(false, true); err != nil {
					slog.Error("failed to nack message", "queue", name, "requeue", true, "err", err)
					break
				}

				slog.Debug("nack message", "queue", name, "requeue", true)
			case NackDiscard:
				if err := delivery.Nack(false, false); err != nil {
					slog.Error("failed to nack message", "queue", name, "requeue", false)
					break
				}

				slog.Debug("nack message", "queue", name, "requeue", false)
			default:
				slog.Error("urecognized ack type", "ack_type", ackType)
			}

		}

		slog.Info("consumer stopped", "queue", name)
	}()

	return nil
}
