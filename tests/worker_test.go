package tests

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/overtonx/kafkalight"
	"github.com/stretchr/testify/require"
)

// TestPartitionWorkers_SlowHandlerDoesNotBlockOtherPartitions is a regression
// test for the "stale consumer" issue: a handler that never returns on one
// partition used to block the single read loop and therefore stop it from
// calling Poll() for every other partition, which is what eventually gets a
// consumer evicted from its group for exceeding max.poll.interval.ms. With
// per-partition workers, partition 1 must keep being processed while
// partition 0's handler is stuck.
func TestPartitionWorkers_SlowHandlerDoesNotBlockOtherPartitions(t *testing.T) {
	cluster, err := kafka.NewMockCluster(1)
	require.NoError(t, err)
	defer cluster.Close()

	const topic = "test-worker-isolation"
	const groupID = "test-group-worker-isolation"
	require.NoError(t, cluster.CreateTopic(topic, 2, 1))

	produceToPartitions(t, cluster, topic, []partitionMessage{
		{partition: 0, value: "stuck"},
		{partition: 1, value: "free-1"},
		{partition: 1, value: "free-2"},
	})

	cfg := &kafka.ConfigMap{
		"bootstrap.servers": cluster.BootstrapServers(),
		"group.id":          groupID,
		"auto.offset.reset": "earliest",
	}

	router, err := kafkalight.NewRouter(
		kafkalight.WithConsumerConfig(cfg),
		kafkalight.WithReadTimeout(200*time.Millisecond),
	)
	require.NoError(t, err)

	blockForever := make(chan struct{})
	processedFree := make(chan string, 2)

	router.RegisterRoute(topic, func(_ context.Context, msg *kafkalight.Message) error {
		if msg.TopicPartition.Partition == 0 {
			<-blockForever // never processed message on the "stuck" partition
			return nil
		}
		processedFree <- string(msg.Value)
		return nil
	})

	go router.StartListening(context.Background()) //nolint:errcheck

	require.Equal(t, "free-1", waitMessage(t, processedFree), "partition 1 first message")
	require.Equal(t, "free-2", waitMessage(t, processedFree), "partition 1 second message")

	closeCtx, closeCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer closeCancel()
	require.NoError(t, router.Close(closeCtx))
}

// TestHandlerTimeout_ContextAwareHandlerIsInterrupted verifies that
// WithHandlerTimeout gives context-aware handlers a real deadline, instead
// of the non-expiring context.WithCancel used previously.
func TestHandlerTimeout_ContextAwareHandlerIsInterrupted(t *testing.T) {
	cluster, err := kafka.NewMockCluster(1)
	require.NoError(t, err)
	defer cluster.Close()

	const topic = "test-handler-timeout"
	const groupID = "test-group-handler-timeout"
	require.NoError(t, cluster.CreateTopic(topic, 1, 1))
	produceMessages(t, cluster, topic, "msg")

	cfg := &kafka.ConfigMap{
		"bootstrap.servers": cluster.BootstrapServers(),
		"group.id":          groupID,
		"auto.offset.reset": "earliest",
	}

	router, err := kafkalight.NewRouter(
		kafkalight.WithConsumerConfig(cfg),
		kafkalight.WithReadTimeout(200*time.Millisecond),
		kafkalight.WithHandlerTimeout(200*time.Millisecond),
	)
	require.NoError(t, err)

	handlerDone := make(chan error, 1)
	router.RegisterRoute(topic, func(ctx context.Context, _ *kafkalight.Message) error {
		<-ctx.Done()
		handlerDone <- ctx.Err()
		return ctx.Err()
	})

	go router.StartListening(context.Background()) //nolint:errcheck

	select {
	case err := <-handlerDone:
		require.True(t, errors.Is(err, context.DeadlineExceeded))
	case <-time.After(5 * time.Second):
		t.Fatal("handler was not interrupted by WithHandlerTimeout")
	}

	closeCtx, closeCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer closeCancel()
	require.NoError(t, router.Close(closeCtx))
}

type partitionMessage struct {
	partition int32
	value     string
}

func produceToPartitions(t *testing.T, cluster *kafka.MockCluster, topic string, messages []partitionMessage) {
	t.Helper()

	p, err := kafka.NewProducer(&kafka.ConfigMap{
		"bootstrap.servers": cluster.BootstrapServers(),
	})
	require.NoError(t, err)
	defer p.Close()

	for _, m := range messages {
		require.NoError(t, p.Produce(&kafka.Message{
			TopicPartition: kafka.TopicPartition{Topic: &topic, Partition: m.partition},
			Value:          []byte(m.value),
		}, nil))
	}

	p.Flush(5000)
}
