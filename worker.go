package kafkalight

import (
	"context"
	"errors"
	"fmt"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

// partitionKey identifies a partition independently of any particular
// message's offset, so it can be used as a map key.
type partitionKey struct {
	topic     string
	partition int32
}

// pendingMessage is a message queued for a partition worker, carrying the
// already-resolved handler so the worker doesn't need to touch r.routes.
type pendingMessage struct {
	raw     *kafka.Message
	msg     *Message
	handler MessageHandler
}

// partitionWorker processes messages for a single partition, one at a time
// and in order, on its own goroutine. This lets partitions be processed
// concurrently with each other while preserving Kafka's per-partition
// ordering guarantee for handler execution and offset commits.
type partitionWorker struct {
	ch   chan pendingMessage
	stop chan struct{}
}

// dispatch delivers a message to the worker responsible for its partition.
// It never blocks the caller (the poll loop): if the worker's queue is full
// because it is stuck on a previous message, the partition is paused so
// librdkafka stops fetching more messages for it, and delivery is retried
// from a short-lived goroutine instead of blocking here. This is what keeps
// a single slow/stuck handler from starving Poll() for every other
// partition, which is what causes the consumer to be evicted from the group
// for exceeding max.poll.interval.ms.
func (r *KafkaRouter) dispatch(ctx context.Context, key partitionKey, tp kafka.TopicPartition, pm pendingMessage) {
	w := r.getOrCreateWorker(ctx, key)

	select {
	case w.ch <- pm:
		return
	default:
	}

	r.pausePartition(tp)
	go func() {
		select {
		case w.ch <- pm:
		case <-w.stop:
		case <-r.doneCh:
		}
	}()
}

// getOrCreateWorker returns the worker responsible for key, creating and
// starting it lazily on first use.
func (r *KafkaRouter) getOrCreateWorker(ctx context.Context, key partitionKey) *partitionWorker {
	r.workersMu.Lock()
	defer r.workersMu.Unlock()

	if w, ok := r.workers[key]; ok {
		return w
	}

	w := &partitionWorker{
		ch:   make(chan pendingMessage, r.partitionQueueSize),
		stop: make(chan struct{}),
	}
	r.workers[key] = w

	r.wg.Add(1)
	go r.runPartitionWorker(ctx, key, w)

	return w
}

func (r *KafkaRouter) runPartitionWorker(ctx context.Context, key partitionKey, w *partitionWorker) {
	defer r.wg.Done()

	for {
		select {
		case <-w.stop:
			return
		case <-r.doneCh:
			return
		case pm := <-w.ch:
			r.processMessage(ctx, pm)
			r.maybeResume(key)
		}
	}
}

func (r *KafkaRouter) processMessage(ctx context.Context, pm pendingMessage) {
	var handlerCtx context.Context
	var cancel context.CancelFunc
	if r.handlerTimeout > 0 {
		handlerCtx, cancel = context.WithTimeout(ctx, r.handlerTimeout)
	} else {
		handlerCtx, cancel = context.WithCancel(ctx)
	}
	defer cancel()

	if err := pm.handler(handlerCtx, pm.msg); err != nil {
		if r.handlerTimeout > 0 && errors.Is(handlerCtx.Err(), context.DeadlineExceeded) {
			r.errorHandler(fmt.Errorf("handler timed out after %s: %w", r.handlerTimeout, err))
		} else {
			r.errorHandler(fmt.Errorf("error handling message: %w", err))
		}
		return
	}

	if !r.enableAutoCommit {
		if _, err := r.consumer.CommitMessage(pm.raw); err != nil {
			r.errorHandler(fmt.Errorf("error committing message offset: %w", err))
		}
	}
}

// pausePartition pauses consumption for tp, unless it is already paused.
// Pause is safe to call concurrently with the poll loop's Poll() calls -
// it operates on the consumer handle directly rather than the shared event
// queue that Poll() reads from.
func (r *KafkaRouter) pausePartition(tp kafka.TopicPartition) {
	key := partitionKey{topic: *tp.Topic, partition: tp.Partition}

	r.pausedMu.Lock()
	alreadyPaused := r.paused[key]
	if !alreadyPaused {
		r.paused[key] = true
	}
	r.pausedMu.Unlock()

	if alreadyPaused {
		return
	}

	if err := r.consumer.Pause([]kafka.TopicPartition{tp}); err != nil {
		r.errorHandler(fmt.Errorf("error pausing partition %s[%d]: %w", *tp.Topic, tp.Partition, err))
	}
}

// maybeResume resumes consumption for key if it was previously paused by
// pausePartition. Called by the worker after it finishes a message, once
// its queue has room again.
func (r *KafkaRouter) maybeResume(key partitionKey) {
	r.pausedMu.Lock()
	if !r.paused[key] {
		r.pausedMu.Unlock()
		return
	}
	delete(r.paused, key)
	r.pausedMu.Unlock()

	topic := key.topic
	tp := kafka.TopicPartition{Topic: &topic, Partition: key.partition}
	if err := r.consumer.Resume([]kafka.TopicPartition{tp}); err != nil {
		r.errorHandler(fmt.Errorf("error resuming partition %s[%d]: %w", key.topic, key.partition, err))
	}
}

// stopWorkers stops and removes the workers for the given partitions. It is
// called when those partitions are revoked from this consumer during a
// rebalance, so we stop processing and committing offsets for partitions we
// no longer own.
func (r *KafkaRouter) stopWorkers(partitions []kafka.TopicPartition) {
	r.workersMu.Lock()
	defer r.workersMu.Unlock()

	for _, tp := range partitions {
		if tp.Topic == nil {
			continue
		}
		key := partitionKey{topic: *tp.Topic, partition: tp.Partition}
		if w, ok := r.workers[key]; ok {
			close(w.stop)
			delete(r.workers, key)
		}

		r.pausedMu.Lock()
		delete(r.paused, key)
		r.pausedMu.Unlock()
	}
}
