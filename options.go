package kafkalight

import (
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"go.uber.org/zap"
)

type Option func(*KafkaRouter)

func WithConsumerConfig(cfg *kafka.ConfigMap) Option {
	return func(r *KafkaRouter) {
		r.consumerConfig = cfg
	}
}

func WithErrorHandler(handler func(error)) Option {
	return func(r *KafkaRouter) {
		r.errorHandler = handler
	}
}

func WithReadTimeout(timeout time.Duration) Option {
	return func(r *KafkaRouter) {
		r.readTimeout = timeout
	}
}

// WithHandlerTimeout sets a deadline on the context passed to every message
// handler. Zero (the default) disables the timeout, matching prior
// behaviour. Note that this only interrupts handlers that themselves honor
// ctx (context-aware HTTP/SQL/Redis clients, etc.) - it cannot abort a
// blocking call that ignores its context, or CPU-bound work.
func WithHandlerTimeout(timeout time.Duration) Option {
	return func(r *KafkaRouter) {
		r.handlerTimeout = timeout
	}
}

// WithPartitionQueueSize sets how many messages may be queued per partition
// ahead of its worker goroutine before the router pauses that partition
// (via the consumer's Pause API) to apply backpressure. Defaults to
// defaultPartitionQueueSize.
func WithPartitionQueueSize(size int) Option {
	return func(r *KafkaRouter) {
		if size > 0 {
			r.partitionQueueSize = size
		}
	}
}

// WithStatsHandler registers a callback invoked with the raw JSON payload
// of librdkafka's periodic statistics events. It only fires if
// "statistics.interval.ms" is set to a non-zero value in the consumer
// config passed to WithConsumerConfig.
func WithStatsHandler(handler func(statsJSON string)) Option {
	return func(r *KafkaRouter) {
		r.statsHandler = handler
	}
}

func WithLogger(logger *zap.Logger) Option {
	return func(r *KafkaRouter) {
		r.logger = logger.With(zap.String("module", "kafka-light"))
	}
}
