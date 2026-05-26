package recovery

import (
	"context"
	"errors"
	"testing"

	"github.com/segmentio/kafka-go"
)

func TestKafkaOffsetCommitterCommitBuildsRequest(t *testing.T) {
	client := &fakeOffsetCommitClient{
		response: &kafka.OffsetCommitResponse{
			Topics: map[string][]kafka.OffsetCommitPartition{
				"search.events": {
					{Partition: 0},
					{Partition: 1},
				},
			},
		},
	}
	committer := newKafkaOffsetCommitterWithClient(client, nil, "search.events", "top-queries-service", "recovery")

	err := committer.Commit(context.Background(), []PartitionOffset{
		{Partition: 0, Offset: 10},
		{Partition: 1, Offset: 20},
	})
	if err != nil {
		t.Fatalf("Commit() error = %v", err)
	}

	if client.request == nil {
		t.Fatal("OffsetCommit request was not sent")
	}
	if client.request.GroupID != "top-queries-service" {
		t.Fatalf("GroupID = %q, want top-queries-service", client.request.GroupID)
	}
	if client.request.GenerationID != -1 {
		t.Fatalf("GenerationID = %d, want -1", client.request.GenerationID)
	}

	commits := client.request.Topics["search.events"]
	if len(commits) != 2 {
		t.Fatalf("len(commits) = %d, want 2", len(commits))
	}
	if commits[0].Partition != 0 || commits[0].Offset != 10 || commits[0].Metadata != "recovery" {
		t.Fatalf("commits[0] = %+v, want partition 0 offset 10 metadata recovery", commits[0])
	}
	if commits[1].Partition != 1 || commits[1].Offset != 20 || commits[1].Metadata != "recovery" {
		t.Fatalf("commits[1] = %+v, want partition 1 offset 20 metadata recovery", commits[1])
	}
}

func TestKafkaOffsetCommitterCommitSkipsEmptyOffsets(t *testing.T) {
	client := &fakeOffsetCommitClient{}
	committer := newKafkaOffsetCommitterWithClient(client, nil, "search.events", "top-queries-service", "recovery")

	if err := committer.Commit(context.Background(), nil); err != nil {
		t.Fatalf("Commit() error = %v", err)
	}
	if client.request != nil {
		t.Fatal("OffsetCommit request should not be sent for empty offsets")
	}
}

func TestKafkaOffsetCommitterCommitReturnsClientError(t *testing.T) {
	wantErr := errors.New("coordinator unavailable")
	client := &fakeOffsetCommitClient{err: wantErr}
	committer := newKafkaOffsetCommitterWithClient(client, nil, "search.events", "top-queries-service", "recovery")

	err := committer.Commit(context.Background(), []PartitionOffset{{Partition: 0, Offset: 10}})
	if !errors.Is(err, wantErr) {
		t.Fatalf("Commit() error = %v, want wrapped %v", err, wantErr)
	}
}

func TestKafkaOffsetCommitterCommitReturnsPartitionError(t *testing.T) {
	wantErr := errors.New("commit failed")
	client := &fakeOffsetCommitClient{
		response: &kafka.OffsetCommitResponse{
			Topics: map[string][]kafka.OffsetCommitPartition{
				"search.events": {
					{Partition: 0, Error: wantErr},
				},
			},
		},
	}
	committer := newKafkaOffsetCommitterWithClient(client, nil, "search.events", "top-queries-service", "recovery")

	err := committer.Commit(context.Background(), []PartitionOffset{{Partition: 0, Offset: 10}})
	if !errors.Is(err, wantErr) {
		t.Fatalf("Commit() error = %v, want wrapped %v", err, wantErr)
	}
}

func TestKafkaOffsetCommitterCommitReturnsIncompleteResponseError(t *testing.T) {
	client := &fakeOffsetCommitClient{
		response: &kafka.OffsetCommitResponse{
			Topics: map[string][]kafka.OffsetCommitPartition{
				"search.events": {
					{Partition: 0},
				},
			},
		},
	}
	committer := newKafkaOffsetCommitterWithClient(client, nil, "search.events", "top-queries-service", "recovery")

	err := committer.Commit(context.Background(), []PartitionOffset{
		{Partition: 0, Offset: 10},
		{Partition: 1, Offset: 20},
	})
	if err == nil {
		t.Fatal("Commit() error = nil, want incomplete response error")
	}
}

func TestNewKafkaOffsetCommitterValidation(t *testing.T) {
	if _, err := NewKafkaOffsetCommitter(KafkaOffsetCommitterConfig{}); err == nil {
		t.Fatal("NewKafkaOffsetCommitter() error = nil, want validation error")
	}
	if _, err := NewKafkaOffsetCommitter(KafkaOffsetCommitterConfig{Brokers: []string{"localhost:9092"}}); err == nil {
		t.Fatal("NewKafkaOffsetCommitter() error = nil, want missing topic error")
	}
	if _, err := NewKafkaOffsetCommitter(KafkaOffsetCommitterConfig{Brokers: []string{"localhost:9092"}, Topic: "search.events"}); err == nil {
		t.Fatal("NewKafkaOffsetCommitter() error = nil, want missing group error")
	}
}

type fakeOffsetCommitClient struct {
	coordinatorRequest  *kafka.FindCoordinatorRequest
	coordinatorResponse *kafka.FindCoordinatorResponse
	coordinatorErr      error
	request             *kafka.OffsetCommitRequest
	response            *kafka.OffsetCommitResponse
	err                 error
}

func (c *fakeOffsetCommitClient) FindCoordinator(_ context.Context, req *kafka.FindCoordinatorRequest) (*kafka.FindCoordinatorResponse, error) {
	c.coordinatorRequest = req
	if c.coordinatorErr != nil {
		return nil, c.coordinatorErr
	}
	if c.coordinatorResponse != nil {
		return c.coordinatorResponse, nil
	}

	return &kafka.FindCoordinatorResponse{
		Coordinator: &kafka.FindCoordinatorResponseCoordinator{
			Host: "localhost",
			Port: 9092,
		},
	}, nil
}

func (c *fakeOffsetCommitClient) OffsetCommit(_ context.Context, req *kafka.OffsetCommitRequest) (*kafka.OffsetCommitResponse, error) {
	c.request = req
	if c.err != nil {
		return nil, c.err
	}
	return c.response, nil
}
