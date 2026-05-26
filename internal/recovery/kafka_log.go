package recovery

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/segmentio/kafka-go"
)

type KafkaLogConfig struct {
	Brokers []string
	Topic   string
}

type KafkaLog struct {
	brokers []string
	topic   string
	dialer  *kafka.Dialer
}

func NewKafkaLog(cfg KafkaLogConfig) (*KafkaLog, error) {
	if len(cfg.Brokers) == 0 {
		return nil, errors.New("missing kafka brokers")
	}
	if cfg.Topic == "" {
		return nil, errors.New("missing kafka topic")
	}

	return &KafkaLog{
		brokers: cfg.Brokers,
		topic:   cfg.Topic,
		dialer:  kafka.DefaultDialer,
	}, nil
}

func (l *KafkaLog) Partitions(ctx context.Context) ([]int, error) {
	partitions, err := l.dialer.LookupPartitions(ctx, "tcp", l.brokers[0], l.topic)
	if err != nil {
		return nil, fmt.Errorf("lookup kafka partitions: %w", err)
	}

	ids := make([]int, 0, len(partitions))
	for _, partition := range partitions {
		if partition.Error != nil {
			return nil, fmt.Errorf("lookup kafka partition %d: %w", partition.ID, partition.Error)
		}
		ids = append(ids, partition.ID)
	}

	return ids, nil
}

func (l *KafkaLog) OpenPartition(ctx context.Context, partition int) (PartitionReader, error) {
	conn, err := l.dialer.DialLeader(ctx, "tcp", l.brokers[0], l.topic, partition)
	if err != nil {
		return nil, fmt.Errorf("dial kafka partition leader: %w", err)
	}

	return &kafkaPartitionReader{conn: conn, partition: partition}, nil
}

type kafkaPartitionReader struct {
	conn      *kafka.Conn
	partition int
}

func (r *kafkaPartitionReader) OffsetByTimestamp(_ context.Context, timestamp time.Time) (int64, error) {
	return r.conn.ReadOffset(timestamp)
}

func (r *kafkaPartitionReader) LastOffset(context.Context) (int64, error) {
	return r.conn.ReadLastOffset()
}

func (r *kafkaPartitionReader) Seek(_ context.Context, offset int64) error {
	_, err := r.conn.Seek(offset, kafka.SeekAbsolute)
	return err
}

func (r *kafkaPartitionReader) ReadMessage(_ context.Context, maxBytes int) (Message, error) {
	message, err := r.conn.ReadMessage(maxBytes)
	if err != nil {
		return Message{}, err
	}

	return Message{
		Partition: message.Partition,
		Offset:    message.Offset,
		Value:     message.Value,
		Time:      message.Time,
	}, nil
}

func (r *kafkaPartitionReader) Close() error {
	return r.conn.Close()
}
