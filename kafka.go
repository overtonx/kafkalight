package kafkalight

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"go.uber.org/zap"
)

const (
	defaultReadTimeout = time.Second * 10
)

type MessageHandler func(ctx context.Context, msg *Message) error
type Middleware func(MessageHandler) MessageHandler
type KafkaRouter struct {
	mu               sync.RWMutex
	wg               sync.WaitGroup
	started          bool
	doneCh           chan struct{}
	listenerDone     chan struct{}
	routes           map[string]MessageHandler
	middlewares      []Middleware
	topics           []string
	errorHandler     ErrorHandler
	readTimeout      time.Duration
	logger           *zap.Logger
	consumer         *kafka.Consumer
	consumerConfig   *kafka.ConfigMap
	enableAutoCommit bool
}

func NewRouter(opts ...Option) (*KafkaRouter, error) {
	defaultConfig := &kafka.ConfigMap{
		"bootstrap.servers": "localhost:9092",
		"group.id":          "default-group",
		"auto.offset.reset": "earliest",
	}

	router := &KafkaRouter{
		started:        false,
		doneCh:         make(chan struct{}),
		listenerDone:   make(chan struct{}),
		routes:         make(map[string]MessageHandler),
		readTimeout:    defaultReadTimeout,
		logger:         zap.NewNop(),
		consumerConfig: defaultConfig,
	}

	for _, opt := range opts {
		opt(router)
	}

	router.enableAutoCommit = isAutoCommitEnabled(router.consumerConfig)

	c, err := kafka.NewConsumer(router.consumerConfig)
	if err != nil {
		return nil, fmt.Errorf("failed to create consumer: %w", err)
	}
	router.consumer = c
	router.errorHandler = errorHandler(router.logger)

	return router, nil
}

func (r *KafkaRouter) Use(middleware ...Middleware) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.middlewares = append(r.middlewares, middleware...)
}

// RegisterRoute registers a message handler for a specific topic.
// Middlewares are applied to the handler in reverse order to create an onion-like wrapping.
// Note: routes should be registered before calling StartListening.
func (r *KafkaRouter) RegisterRoute(topic string, handler MessageHandler) {
	r.mu.Lock()
	defer r.mu.Unlock()

	for i := len(r.middlewares) - 1; i >= 0; i-- {
		handler = r.middlewares[i](handler)
	}

	if _, exists := r.routes[topic]; !exists {
		r.topics = append(r.topics, topic)
	}
	r.routes[topic] = handler
}

func (r *KafkaRouter) StartListening(ctx context.Context) error {
	r.mu.Lock()
	if r.started {
		r.mu.Unlock()
		return fmt.Errorf("router already started")
	}

	if err := r.consumer.SubscribeTopics(r.topics, nil); err != nil {
		r.mu.Unlock()
		return fmt.Errorf("failed to subscribe to topics: %w", err)
	}

	r.started = true
	r.mu.Unlock()
	defer close(r.listenerDone)

	r.logger.Info("router started")
	for {
		select {
		case <-ctx.Done():
			r.logger.Info("context done, stopping listener")
			return ctx.Err()
		case <-r.doneCh:
			r.logger.Info("done channel closed, stopping listener")
			return nil
		default:
		}

		msg, err := r.consumer.ReadMessage(r.readTimeout)
		if err != nil {
			r.errorHandler(err)
			continue
		}

		if msg.TopicPartition.Topic == nil {
			r.errorHandler(fmt.Errorf("topic not found in message"))
			continue
		}

		kafkaMsg, err := convertKafkaMessageToStruct(msg)
		if err != nil {
			r.errorHandler(fmt.Errorf("error converting Kafka message: %v", err))
			continue
		}

		r.mu.RLock()
		handler, exists := r.routes[*msg.TopicPartition.Topic]
		r.mu.RUnlock()

		if !exists {
			r.errorHandler(fmt.Errorf("no handler found for topic: %s", *msg.TopicPartition.Topic))
			continue
		}

		r.wg.Add(1)
		func() {
			defer r.wg.Done()
			handlerCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			if err := handler(handlerCtx, kafkaMsg); err != nil {
				r.errorHandler(fmt.Errorf("error handling message: %v", err))
				return
			}
			if !r.enableAutoCommit {
				if _, err := r.consumer.CommitMessage(msg); err != nil {
					r.errorHandler(fmt.Errorf("error committing message offset: %v", err))
				}
			}
		}()
	}
}

// isAutoCommitEnabled returns true if enable.auto.commit is not explicitly set to false.
func isAutoCommitEnabled(cfg *kafka.ConfigMap) bool {
	if cfg == nil {
		return true
	}
	val, err := cfg.Get("enable.auto.commit", true)
	if err != nil {
		return true
	}
	if b, ok := val.(bool); ok {
		return b
	}
	return true
}

func (r *KafkaRouter) Close(ctx context.Context) error {
	r.mu.Lock()
	if !r.started {
		r.mu.Unlock()
		return fmt.Errorf("router not started")
	}
	r.started = false
	close(r.doneCh)
	r.mu.Unlock()

	// The listener goroutine must fully stop polling the consumer before we
	// call consumer.Close(): confluent-kafka-go's Close() polls the same
	// underlying event queue internally until the close completes, and
	// polling it concurrently from two goroutines can steal the close
	// completion event and make Close() spin forever. So we wait for the
	// read loop to exit first, and only then touch the consumer.
	r.logger.Info("shutting down, waiting for listener to stop")

	select {
	case <-r.listenerDone:
		r.logger.Info("listener stopped")
	case <-ctx.Done():
		r.logger.Warn("context cancelled, timed out waiting for listener to stop; consumer close may race with an in-flight read")
	}

	r.logger.Info("waiting for message handlers to finish")

	waitCh := make(chan struct{})
	go func() {
		r.wg.Wait()
		close(waitCh)
	}()

	select {
	case <-waitCh:
		r.logger.Info("all message handlers finished")
	case <-ctx.Done():
		r.logger.Warn("context cancelled, timed out waiting for message handlers to finish")
	}

	r.logger.Info("closing kafka consumer")
	return r.consumer.Close()
}
