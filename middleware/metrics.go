package middleware

import (
	"context"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/overtonx/kafkalight"
)

// Metrics is a middleware that reports RED metrics (Rate, Errors, Duration)
// for consumed messages, labeled by topic, partition and status:
//   - messaging.consumer.messages - request rate & error rate
//   - messaging.consumer.messages.in_flight - messages currently being handled
//   - messaging.consumer.message.duration - handling duration
func Metrics() kafkalight.Middleware {
	meter := otel.Meter(
		instrumentationName,
		metric.WithInstrumentationVersion(instrumentationVersion),
	)

	messagesTotal, err := meter.Int64Counter(
		"messaging.consumer.messages",
		metric.WithDescription("Total number of consumed Kafka messages, by topic, partition and status."),
		metric.WithUnit("{message}"),
	)
	if err != nil {
		panic(err)
	}

	inFlight, err := meter.Int64UpDownCounter(
		"messaging.consumer.messages.in_flight",
		metric.WithDescription("Number of messages currently being handled, by topic."),
		metric.WithUnit("{message}"),
	)
	if err != nil {
		panic(err)
	}

	duration, err := meter.Float64Histogram(
		"messaging.consumer.message.duration",
		metric.WithDescription("Duration of message handling, by topic, partition and status."),
		metric.WithUnit("s"),
	)
	if err != nil {
		panic(err)
	}

	return func(next kafkalight.MessageHandler) kafkalight.MessageHandler {
		return func(ctx context.Context, msg *kafkalight.Message) error {
			topicAttr := attribute.String("messaging.destination.name", msg.TopicPartition.Topic)
			inFlightAttrs := metric.WithAttributes(topicAttr)

			inFlight.Add(ctx, 1, inFlightAttrs)
			defer inFlight.Add(ctx, -1, inFlightAttrs)

			start := time.Now()
			err := next(ctx, msg)
			elapsed := time.Since(start).Seconds()

			status := "success"
			if err != nil {
				status = "error"
			}

			attrs := metric.WithAttributes(
				topicAttr,
				attribute.Int("messaging.kafka.destination.partition", int(msg.TopicPartition.Partition)),
				attribute.String("status", status),
			)

			messagesTotal.Add(ctx, 1, attrs)
			duration.Record(ctx, elapsed, attrs)

			return err
		}
	}
}
