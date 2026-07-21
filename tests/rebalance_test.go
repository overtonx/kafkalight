package tests

import (
	"context"
	"testing"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/overtonx/kafkalight"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

// TestRebalance_LogsPartitionAssignment is a regression test for the fact
// that ReadMessage() used to silently discard rebalance events, leaving no
// trace of them anywhere. With the router subscribing using a RebalanceCb,
// joining the group must now be visible in the logs.
func TestRebalance_LogsPartitionAssignment(t *testing.T) {
	cluster, err := kafka.NewMockCluster(1)
	require.NoError(t, err)
	defer cluster.Close()

	const topic = "test-rebalance-visibility"
	const groupID = "test-group-rebalance-visibility"
	require.NoError(t, cluster.CreateTopic(topic, 1, 1))

	core, logs := observer.New(zap.InfoLevel)
	logger := zap.New(core)

	cfg := &kafka.ConfigMap{
		"bootstrap.servers": cluster.BootstrapServers(),
		"group.id":          groupID,
		"auto.offset.reset": "earliest",
	}

	router, err := kafkalight.NewRouter(
		kafkalight.WithConsumerConfig(cfg),
		kafkalight.WithReadTimeout(200*time.Millisecond),
		kafkalight.WithLogger(logger),
	)
	require.NoError(t, err)

	router.RegisterRoute(topic, func(_ context.Context, _ *kafkalight.Message) error {
		return nil
	})

	go router.StartListening(context.Background()) //nolint:errcheck

	require.Eventually(t, func() bool {
		for _, entry := range logs.All() {
			if entry.Message == "partitions assigned" {
				return true
			}
		}
		return false
	}, 10*time.Second, 50*time.Millisecond, "expected a 'partitions assigned' log entry after joining the group")

	closeCtx, closeCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer closeCancel()
	require.NoError(t, router.Close(closeCtx))
}
