package kafkaproducer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/segmentio/kafka-go"
)

var (
	ErrMissingBrokers = errors.New("missing kafka brokers")
	ErrMissingTopic   = errors.New("missing kafka topic")
	ErrMissingQuery   = errors.New("missing query")
)

type Config struct {
	Brokers      []string
	Topic        string
	BatchSize    int
	BatchTimeout time.Duration
}

type SearchEvent struct {
	EventID       string    `json:"event_id"`
	Query         string    `json:"query"`
	UserID        string    `json:"user_id,omitempty"`
	SessionID     string    `json:"session_id,omitempty"`
	IPHash        string    `json:"ip_hash,omitempty"`
	UserAgentHash string    `json:"user_agent_hash,omitempty"`
	Timestamp     time.Time `json:"timestamp"`
}

type Writer interface {
	WriteMessages(ctx context.Context, messages ...kafka.Message) error
	Close() error
}

type Producer struct {
	writer Writer
}

func New(cfg Config) (*Producer, error) {
	if len(cfg.Brokers) == 0 {
		return nil, ErrMissingBrokers
	}
	if cfg.Topic == "" {
		return nil, ErrMissingTopic
	}

	writer := &kafka.Writer{
		Addr:     kafka.TCP(cfg.Brokers...),
		Topic:    cfg.Topic,
		Balancer: &kafka.LeastBytes{},
	}
	if cfg.BatchSize > 0 {
		writer.BatchSize = cfg.BatchSize
	}
	if cfg.BatchTimeout > 0 {
		writer.BatchTimeout = cfg.BatchTimeout
	}

	return newWithWriter(writer), nil
}

func (p *Producer) Send(ctx context.Context, event SearchEvent) error {
	messages, err := buildMessages([]SearchEvent{event})
	if err != nil {
		return err
	}

	if err := p.writer.WriteMessages(ctx, messages...); err != nil {
		return fmt.Errorf("write kafka message: %w", err)
	}

	return nil
}

func (p *Producer) SendBatch(ctx context.Context, events []SearchEvent) error {
	if len(events) == 0 {
		return nil
	}

	messages, err := buildMessages(events)
	if err != nil {
		return err
	}

	if err := p.writer.WriteMessages(ctx, messages...); err != nil {
		return fmt.Errorf("write kafka messages: %w", err)
	}

	return nil
}

func buildMessages(events []SearchEvent) ([]kafka.Message, error) {
	messages := make([]kafka.Message, 0, len(events))
	for _, event := range events {
		message, err := buildMessage(event)
		if err != nil {
			return nil, err
		}
		messages = append(messages, message)
	}

	return messages, nil
}

func buildMessage(event SearchEvent) (kafka.Message, error) {
	if event.Query == "" {
		return kafka.Message{}, ErrMissingQuery
	}
	if event.Timestamp.IsZero() {
		event.Timestamp = time.Now().UTC()
	}

	data, err := json.Marshal(event)
	if err != nil {
		return kafka.Message{}, fmt.Errorf("marshal search event: %w", err)
	}

	return kafka.Message{
		Value: data,
		Time:  event.Timestamp,
	}, nil
}

func (p *Producer) Close() error {
	return p.writer.Close()
}

func newWithWriter(writer Writer) *Producer {
	return &Producer{writer: writer}
}
