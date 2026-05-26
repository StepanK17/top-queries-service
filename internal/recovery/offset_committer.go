package recovery

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strconv"
	"time"

	"github.com/segmentio/kafka-go"
)

const (
	defaultCommitMetadata = "top-queries-service-recovery"
	defaultCommitTimeout  = 10 * time.Second
	defaultCommitRetries  = 5
	defaultRetryDelay     = 200 * time.Millisecond
)

type KafkaOffsetCommitterConfig struct {
	Brokers  []string
	Topic    string
	GroupID  string
	Metadata string
	Timeout  time.Duration
}

type KafkaOffsetCommitter struct {
	client   offsetCommitClient
	addr     net.Addr
	topic    string
	groupID  string
	metadata string
	retries  int
}

type offsetCommitClient interface {
	FindCoordinator(context.Context, *kafka.FindCoordinatorRequest) (*kafka.FindCoordinatorResponse, error)
	OffsetCommit(context.Context, *kafka.OffsetCommitRequest) (*kafka.OffsetCommitResponse, error)
}

func NewKafkaOffsetCommitter(cfg KafkaOffsetCommitterConfig) (*KafkaOffsetCommitter, error) {
	if len(cfg.Brokers) == 0 {
		return nil, errors.New("missing kafka brokers")
	}
	if cfg.Topic == "" {
		return nil, errors.New("missing kafka topic")
	}
	if cfg.GroupID == "" {
		return nil, errors.New("missing kafka consumer group")
	}
	if cfg.Metadata == "" {
		cfg.Metadata = defaultCommitMetadata
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = defaultCommitTimeout
	}

	client := &kafka.Client{
		Addr:    kafka.TCP(cfg.Brokers...),
		Timeout: cfg.Timeout,
	}

	return &KafkaOffsetCommitter{
		client:   client,
		topic:    cfg.Topic,
		groupID:  cfg.GroupID,
		metadata: cfg.Metadata,
		retries:  defaultCommitRetries,
	}, nil
}

func newKafkaOffsetCommitterWithClient(client offsetCommitClient, addr net.Addr, topic, groupID, metadata string) *KafkaOffsetCommitter {
	return &KafkaOffsetCommitter{
		client:   client,
		addr:     addr,
		topic:    topic,
		groupID:  groupID,
		metadata: metadata,
		retries:  defaultCommitRetries,
	}
}

func (c *KafkaOffsetCommitter) Commit(ctx context.Context, offsets []PartitionOffset) error {
	if len(offsets) == 0 {
		return nil
	}

	commits := make([]kafka.OffsetCommit, 0, len(offsets))
	for _, offset := range offsets {
		commits = append(commits, kafka.OffsetCommit{
			Partition: offset.Partition,
			Offset:    offset.Offset,
			Metadata:  c.metadata,
		})
	}

	var response *kafka.OffsetCommitResponse
	var err error
	attempts := c.retries
	if attempts <= 0 {
		attempts = 1
	}

	for attempt := 1; attempt <= attempts; attempt++ {
		coordinatorAddr, coordinatorErr := c.coordinatorAddr(ctx)
		if coordinatorErr != nil {
			err = coordinatorErr
		} else {
			response, err = c.client.OffsetCommit(ctx, &kafka.OffsetCommitRequest{
				Addr:         coordinatorAddr,
				GroupID:      c.groupID,
				GenerationID: -1,
				Topics: map[string][]kafka.OffsetCommit{
					c.topic: commits,
				},
			})
			if err == nil {
				err = c.responseError(response, len(offsets))
			}
		}
		if err == nil {
			return nil
		}
		if !isCoordinatorError(err) || attempt == attempts {
			return fmt.Errorf("commit recovery offsets: %w", err)
		}
		if err := sleepContext(ctx, defaultRetryDelay); err != nil {
			return fmt.Errorf("commit recovery offsets: %w", err)
		}
	}

	return fmt.Errorf("commit recovery offsets: %w", err)
}

func (c *KafkaOffsetCommitter) coordinatorAddr(ctx context.Context) (net.Addr, error) {
	response, err := c.client.FindCoordinator(ctx, &kafka.FindCoordinatorRequest{
		Addr:    c.addr,
		Key:     c.groupID,
		KeyType: kafka.CoordinatorKeyTypeConsumer,
	})
	if err != nil {
		return nil, fmt.Errorf("find group coordinator: %w", err)
	}
	if response.Error != nil {
		return nil, fmt.Errorf("find group coordinator: %w", response.Error)
	}
	if response.Coordinator == nil || response.Coordinator.Host == "" || response.Coordinator.Port <= 0 {
		return nil, errors.New("find group coordinator: empty coordinator")
	}

	return kafka.TCP(net.JoinHostPort(response.Coordinator.Host, strconv.Itoa(response.Coordinator.Port))), nil
}

func (c *KafkaOffsetCommitter) responseError(response *kafka.OffsetCommitResponse, wantOffsets int) error {
	if response == nil {
		return errors.New("empty offset commit response")
	}

	partitions := response.Topics[c.topic]
	if len(partitions) != wantOffsets {
		return fmt.Errorf("response has %d partitions, want %d", len(partitions), wantOffsets)
	}
	for _, partition := range partitions {
		if partition.Error != nil {
			return fmt.Errorf("commit recovery offset for partition %d: %w", partition.Partition, partition.Error)
		}
	}

	return nil
}

func isCoordinatorError(err error) bool {
	return errors.Is(err, kafka.NotCoordinatorForGroup) ||
		errors.Is(err, kafka.GroupCoordinatorNotAvailable)
}

func sleepContext(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
