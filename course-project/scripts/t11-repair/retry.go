// This package is overlaid on the demo's checkout/kafka package for T11 only.
package kafka

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"time"

	"github.com/IBM/sarama"
	"github.com/google/uuid"
	pb "github.com/open-telemetry/opentelemetry-demo/src/checkout/genproto/oteldemo"
	"google.golang.org/protobuf/proto"
)

const queue = "/var/spool/t11"

type failedOrder struct {
	ID      string
	Value   []byte
	Headers []sarama.RecordHeader
}

// SaveFailed is called by both readers of Errors, including the background
// reader after a client has left. Keep the original payload and trace headers.
func SaveFailed(msg *sarama.ProducerMessage, logger *slog.Logger) {
	if err := store(msg, logger); err != nil {
		logger.Error("T11 persistence failed: " + err.Error())
	}
}

func store(msg *sarama.ProducerMessage, logger *slog.Logger) error {
	value, err := msg.Value.Encode()
	if err != nil {
		return err
	}
	var order pb.OrderResult
	if err := proto.Unmarshal(value, &order); err != nil {
		return err
	}
	id, err := uuid.Parse(order.OrderId)
	if err != nil {
		return err
	}
	file, err := os.CreateTemp(queue, ".writing-")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	err = json.NewEncoder(file).Encode(failedOrder{id.String(), value, msg.Headers})
	if err == nil {
		err = file.Sync()
	}
	closeErr := file.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	if err := os.Rename(file.Name(), filepath.Join(queue, id.String()+".pending")); err != nil {
		return err
	}
	dir, err := os.Open(queue)
	if err != nil {
		return err
	}
	defer dir.Close()
	if err := dir.Sync(); err != nil {
		return err
	}
	logger.Info("T11 persisted " + id.String())
	return nil
}

// One worker per isolated spool. Pending files survive a checkout restart.
// An ambiguous acknowledgement can cause a duplicate, so delivery is at least once.
func RetryFailed(brokers []string, logger *slog.Logger) {
	for range time.Tick(2 * time.Second) {
		files, err := filepath.Glob(filepath.Join(queue, "*.pending"))
		if err != nil {
			logger.Error("T11 queue error: " + err.Error())
			continue
		}
		for _, name := range files {
			if err := replay(name, brokers, logger); err != nil {
				logger.Warn("T11 retained " + filepath.Base(name))
			}
		}
	}
}

func replay(name string, brokers []string, logger *slog.Logger) error {
	data, err := os.ReadFile(name)
	if err != nil {
		return err
	}
	var order failedOrder
	if err := json.Unmarshal(data, &order); err != nil {
		return err
	}
	cfg := sarama.NewConfig()
	cfg.Version = ProtocolVersion
	cfg.Producer.RequiredAcks = sarama.WaitForAll
	cfg.Producer.Return.Successes = true
	cfg.Net.DialTimeout = 2 * time.Second
	cfg.Net.ReadTimeout = 3 * time.Second
	cfg.Net.WriteTimeout = 3 * time.Second
	cfg.Metadata.Retry.Max = 0
	cfg.Producer.Retry.Max = 0
	producer, err := sarama.NewSyncProducer(brokers, cfg)
	if err != nil {
		return err
	}
	defer producer.Close()
	partition, offset, err := producer.SendMessage(&sarama.ProducerMessage{
		Topic: Topic, Value: sarama.ByteEncoder(order.Value), Headers: order.Headers,
	})
	if err != nil {
		return err
	}
	logger.Info(fmt.Sprintf("T11 acked %s %d %d", order.ID, partition, offset))
	return os.Remove(name)
}
