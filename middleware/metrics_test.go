package middleware

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/overtonx/kafkalight"
)

func TestMetrics_Success(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	otel.SetMeterProvider(provider)

	handler := kafkalight.MessageHandler(func(ctx context.Context, msg *kafkalight.Message) error {
		return nil
	})

	mw := Metrics()
	finalHandler := mw(handler)

	msg := &kafkalight.Message{
		TopicPartition: kafkalight.TopicPartition{Topic: "orders", Partition: 2},
	}
	err := finalHandler(context.Background(), msg)
	require.NoError(t, err)

	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &rm))

	counter := findMetric(t, rm, "messaging.consumer.messages").Data.(metricdata.Sum[int64])
	require.Len(t, counter.DataPoints, 1)
	assert.Equal(t, int64(1), counter.DataPoints[0].Value)

	inFlight := findMetric(t, rm, "messaging.consumer.messages.in_flight").Data.(metricdata.Sum[int64])
	require.Len(t, inFlight.DataPoints, 1)
	assert.Equal(t, int64(0), inFlight.DataPoints[0].Value) // incremented then decremented

	duration := findMetric(t, rm, "messaging.consumer.message.duration").Data.(metricdata.Histogram[float64])
	require.Len(t, duration.DataPoints, 1)
	assert.Equal(t, uint64(1), duration.DataPoints[0].Count)
}

func TestMetrics_Error(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	otel.SetMeterProvider(provider)

	wantErr := errors.New("boom")
	handler := kafkalight.MessageHandler(func(ctx context.Context, msg *kafkalight.Message) error {
		return wantErr
	})

	mw := Metrics()
	finalHandler := mw(handler)

	msg := &kafkalight.Message{
		TopicPartition: kafkalight.TopicPartition{Topic: "orders", Partition: 0},
	}
	err := finalHandler(context.Background(), msg)
	assert.ErrorIs(t, err, wantErr)

	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &rm))

	counter := findMetric(t, rm, "messaging.consumer.messages").Data.(metricdata.Sum[int64])
	require.Len(t, counter.DataPoints, 1)
	status, ok := counter.DataPoints[0].Attributes.Value(attribute.Key("status"))
	require.True(t, ok)
	assert.Equal(t, "error", status.AsString())
}

func findMetric(t *testing.T, rm metricdata.ResourceMetrics, name string) metricdata.Metrics {
	t.Helper()
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name == name {
				return m
			}
		}
	}
	t.Fatalf("metric %q not found", name)
	return metricdata.Metrics{}
}
