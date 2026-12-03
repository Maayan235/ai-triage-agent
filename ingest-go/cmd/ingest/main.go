// Command ingest consumes security events from Kafka.
//
// Step 4: it only logs each record and commits offsets by hand. Validation (step 5)
// and storing plus dispatch (step 6) plug into handle without changing the loop.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// commitTimeout bounds the last commit after shutdown has started.
const commitTimeout = 10 * time.Second

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := run(ctx, os.Getenv)
	stop() // os.Exit skips deferred calls, so stop explicitly.
	if err != nil {
		slog.Error("ingest failed", "err", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, getenv func(string) string) error {
	cfg, err := loadConfig(getenv)
	if err != nil {
		return err
	}

	client, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.Brokers...),
		// Group membership: partitions are shared between instances, offsets are stored per group.
		kgo.ConsumerGroup(cfg.Group),
		kgo.ConsumeTopics(cfg.Topic),
		// We decide when a record is done; auto-commit could commit unprocessed records.
		kgo.DisableAutoCommit(),
		// No rebalance between a poll and our commit; we call AllowRebalance after each batch.
		kgo.BlockRebalanceOnPoll(),
		// A brand-new group starts at the oldest message.
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		return fmt.Errorf("create kafka client: %w", err)
	}
	// Close leaves the group cleanly, so other members get its partitions right away.
	defer client.Close()

	slog.Info("ingest started", "brokers", cfg.Brokers, "topic", cfg.Topic, "group", cfg.Group)

	for {
		fetches := client.PollFetches(ctx)
		// Check ctx first: on shutdown the fetches carry context.Canceled, which isn't an error.
		if ctx.Err() != nil || fetches.IsClientClosed() {
			// This poll blocked rebalances too (BlockRebalanceOnPoll). Without
			// AllowRebalance, Close hangs forever while trying to leave the group.
			client.AllowRebalance()
			break
		}
		fetches.EachError(func(topic string, partition int32, err error) {
			slog.Error("fetch error", "topic", topic, "partition", partition, "err", err)
		})

		done, handleErr := processBatch(ctx, fetches)
		commitErr := commit(ctx, client, done)
		client.AllowRebalance()

		if handleErr != nil {
			// franz-go's position has already moved past the failed record, so polling on
			// would skip it. Exiting makes the next start resume from the last commit,
			// which is exactly the failed record.
			return handleErr
		}
		if commitErr != nil {
			return commitErr
		}
	}

	slog.Info("ingest stopped")
	return nil
}

// processBatch handles records in order and stops at the first failure or on shutdown.
// done is therefore a complete prefix: committing it can never skip an unhandled record.
func processBatch(ctx context.Context, fetches kgo.Fetches) (done []*kgo.Record, err error) {
	for iter := fetches.RecordIter(); !iter.Done(); {
		if ctx.Err() != nil {
			return done, nil // shutting down: commit what's finished, the rest is read again later
		}
		rec := iter.Next()
		if err := handle(ctx, rec); err != nil {
			return done, fmt.Errorf("handle %s/%d@%d: %w", rec.Topic, rec.Partition, rec.Offset, err)
		}
		done = append(done, rec)
	}
	return done, nil
}

// commit commits exactly the finished records: per partition, the highest offset + 1.
// It uses its own context, because after Ctrl-C ctx is already canceled and the last
// commit would fail at once.
func commit(ctx context.Context, client *kgo.Client, done []*kgo.Record) error {
	if len(done) == 0 {
		return nil
	}
	commitCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), commitTimeout)
	defer cancel()
	if err := client.CommitRecords(commitCtx, done...); err != nil {
		return fmt.Errorf("commit offsets: %w", err)
	}
	return nil
}

// handle processes one record. In step 4 it only logs it.
func handle(ctx context.Context, rec *kgo.Record) error {
	slog.InfoContext(ctx, "record",
		"topic", rec.Topic,
		"partition", rec.Partition,
		"offset", rec.Offset,
		"key", string(rec.Key),
		"value_bytes", len(rec.Value),
		"schema_version", header(rec, "schema_version"),
		"timestamp", rec.Timestamp.UTC(),
	)
	return nil
}

// header returns the value of the first header named key, or "" if there is none.
func header(rec *kgo.Record, key string) string {
	for _, h := range rec.Headers {
		if h.Key == key {
			return string(h.Value)
		}
	}
	return ""
}
