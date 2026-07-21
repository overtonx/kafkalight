package kafkalight

import (
	"errors"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"go.uber.org/zap"
)

type ErrorHandler func(error)

func errorHandler(logger *zap.Logger) ErrorHandler {
	return func(err error) {
		var kafkaErr kafka.Error
		if errors.As(err, &kafkaErr) {
			switch kafkaErr.Code() {
			case kafka.ErrTimedOut:
				return
			case kafka.ErrMaxPollExceeded:
				logger.Error("consumer left the group: max.poll.interval.ms exceeded "+
					"(a handler likely blocked the poll loop for too long)", zap.Error(err))
				return
			}
		}

		logger.Error("handler error", zap.Error(err))
	}
}
