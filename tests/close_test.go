package tests

import (
	"context"
	"testing"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/overtonx/kafkalight"
	"github.com/stretchr/testify/require"
)

// TestClose_WhileReadInFlight_DoesNotHang guards against a regression where
// Close() called consumer.Close() while the listener goroutine could still
// be blocked inside consumer.ReadMessage(). confluent-kafka-go's Close()
// polls the same underlying event queue internally until the close
// completes; polling it concurrently from a second goroutine can steal the
// close-completion event and make Close() spin forever. Close() must wait
// for the listener goroutine to fully stop before touching the consumer.
func TestClose_WhileReadInFlight_DoesNotHang(t *testing.T) {
	cluster, err := kafka.NewMockCluster(1)
	require.NoError(t, err)
	defer cluster.Close()

	const topic = "test-close-race"
	require.NoError(t, cluster.CreateTopic(topic, 1, 1))

	cfg := &kafka.ConfigMap{
		"bootstrap.servers": cluster.BootstrapServers(),
		"group.id":          "test-group-close-race",
		"auto.offset.reset": "earliest",
	}

	router, err := kafkalight.NewRouter(
		kafkalight.WithConsumerConfig(cfg),
		kafkalight.WithReadTimeout(2*time.Second),
	)
	require.NoError(t, err)

	router.RegisterRoute(topic, func(_ context.Context, msg *kafkalight.Message) error {
		return nil
	})

	go router.StartListening(context.Background()) //nolint:errcheck

	// No messages are produced, so the listener goroutine is parked inside
	// the blocking ReadMessage() call by the time Close() is invoked below.
	time.Sleep(300 * time.Millisecond)

	closeCtx, closeCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer closeCancel()

	done := make(chan error, 1)
	go func() {
		done <- router.Close(closeCtx)
	}()

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(8 * time.Second):
		t.Fatal("Close() hung while a ReadMessage call was in-flight")
	}
}
