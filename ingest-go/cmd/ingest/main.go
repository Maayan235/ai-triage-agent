// Command ingest consumes security events from Kafka.
//
// At startup it connects to Postgres and runs the migrations, then joins the consumer
// group. Each record is checked (schema version, decode, validate). Bad records go to
// the dead-letter topic with the reason attached. A valid event is stored in Postgres
// and gets a triage job on its own topic. Offsets are committed by hand after each
// batch (one record).
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Maayan235/ai-triage-agent/ingest-go/internal/store"
	"github.com/Maayan235/ai-triage-agent/ingest-go/migrations"
)

const (
	// commitTimeout bounds the last commit after shutdown has started.
	commitTimeout = 10 * time.Second

	// maxPollRecords is how many records one poll returns. With BlockRebalanceOnPoll,
	// rebalances wait from the poll until AllowRebalance after the commit, so a whole
	// batch must finish within rebalanceTimeout. One record per poll makes a batch's
	// worst case one record's worst case. The cost is one offset commit per record,
	// fine at this project's volume.
	maxPollRecords = 1

	// rebalanceTimeout is how long the group waits for this member during a rebalance.
	// It is set explicitly so the time budget can be checked against it instead of a
	// library default. 120 s, not franz-go's default 60 s, for margin: the worst batch
	// is 46 s, and with 60 s the limit TestTimeBudgetFitsRebalanceTimeout checks (3/4,
	// so 45 s) would already be exceeded.
	rebalanceTimeout = 120 * time.Second
)

// pingTimeout bounds the first connection to Postgres, so a wrong URL or a database
// that is down fails startup within seconds instead of hanging. It is a variable only
// so a test can shorten it; nothing else changes it.
var pingTimeout = 10 * time.Second

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := run(ctx, os.Getenv)
	stop() // os.Exit skips deferred calls, so stop explicitly.
	if err != nil {
		slog.Error("ingest failed", "err", err)
		os.Exit(1)
	}
}

// run is the setup: config, then the database, then Kafka, then the loop.
func run(ctx context.Context, getenv func(string) string) error {
	cfg, err := loadConfig(getenv)
	if err != nil {
		return err
	}

	// The database comes before Kafka. If Postgres is down, ingest fails here, before it
	// joins the consumer group. Joining and then exiting would make every other member
	// of the group rebalance twice (once for the join, once for the leave) for nothing.
	pool, err := connectDB(ctx, string(cfg.DatabaseURL))
	if err != nil {
		// Ctrl-C while connecting or migrating is a normal stop, not a failure, so
		// ingest exits with code 0. This checks the parent ctx: a Ping that timed out
		// on its own (pingTimeout) leaves ctx alone and is still an error.
		if ctx.Err() != nil {
			slog.Info("ingest stopped during startup", "err", err)
			return nil
		}
		return err
	}
	// Deferred calls run in reverse order, so this one, deferred first, runs last: the
	// Kafka client closes before the pool, and the database is there until the very end.
	defer pool.Close()

	client, err := newKafkaClient(cfg)
	if err != nil {
		return err
	}
	// Close leaves the group cleanly, so other members get its partitions right away.
	defer client.Close()

	// The same client consumes and produces (DLQ and triage jobs): acks=all, idempotent,
	// with in-flight cancellation allowed (see newKafkaClient).
	in := newIngester(client, store.New(pool), cfg, slog.Default())

	slog.Info("ingest started", "config", cfg) // Config.LogValue hides the database URL
	return in.loop(ctx, client)
}

// newKafkaClient creates the consumer-group client. Creating it doesn't fail on an
// unreachable broker: the client connects in the background.
func newKafkaClient(cfg Config) (*kgo.Client, error) {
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
		kgo.RebalanceTimeout(rebalanceTimeout),
		// With the idempotent producer (the default), franz-go refuses to cancel a
		// record once its request is in flight: it can't tell "never received" from
		// "written, reply lost", so it keeps waiting for the outcome. A broker that
		// accepts the request and never answers would then block sendSync, and the
		// whole batch, with no limit (TestSendSyncBoundedWhenBrokerHangs). This option
		// lets produceTimeout cancel it anyway.
		// The cost: a canceled record may already be stored, and our next attempt
		// (redelivery) can then write it twice. Our design allows that already:
		// consumers of triage-jobs dedupe on event_id, and DLQ readers on the source
		// topic, partition and offset. Kafka's dedupe still covers the client's own
		// internal retries.
		kgo.AllowIdempotentProduceCancellation(),
	)
	if err != nil {
		return nil, fmt.Errorf("create kafka client: %w", err)
	}
	return client, nil
}

// loop polls, handles each batch and commits it, until ctx is canceled or a record
// can't be handled. It doesn't close client: whoever created it does.
func (in *ingester) loop(ctx context.Context, client *kgo.Client) error {
	for {
		// One record per poll, not PollFetches (everything buffered, up to 50 MiB): see
		// maxPollRecords.
		fetches := client.PollRecords(ctx, maxPollRecords)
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

		done, handleErr := in.processBatch(ctx, fetches)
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
func (in *ingester) processBatch(ctx context.Context, fetches kgo.Fetches) (done []*kgo.Record, err error) {
	for iter := fetches.RecordIter(); !iter.Done(); {
		if ctx.Err() != nil {
			return done, nil // shutting down: commit what's finished, the rest is read again later
		}
		rec := iter.Next()
		if err := in.handle(ctx, rec); err != nil {
			if ctx.Err() != nil {
				// Ctrl-C arrived during handle (for example during the DLQ produce). That's a
				// normal shutdown, not a failure: the record isn't committed and is read again
				// on the next start.
				return done, nil
			}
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

// connectDB opens a pool, checks that the database answers, and runs the migrations.
// On any error the pool is closed before returning, since the caller never gets it.
func connectDB(ctx context.Context, url string) (*pgxpool.Pool, error) {
	// New only parses the URL; it doesn't connect yet.
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		// pgx masks the password in a parse error only on a best-effort basis, and a
		// malformed URL is exactly when that can fail. A fixed message is the only way
		// to be sure the password never reaches the log.
		return nil, errors.New("DATABASE_URL is not a valid connection string")
	}

	// Ping makes the first real connection, so a wrong host, port or password fails here.
	pingCtx, cancel := context.WithTimeout(ctx, pingTimeout)
	defer cancel()
	if err := pool.Ping(pingCtx); err != nil {
		pool.Close()
		// pgx's connect error names the user and database, never the password.
		return nil, fmt.Errorf("connect to database: %w", err)
	}

	// The agreed startup migration; see the note on store.Migrate about several replicas.
	if err := store.Migrate(ctx, pool, migrations.FS); err != nil {
		pool.Close()
		return nil, fmt.Errorf("migrate database: %w", err)
	}
	return pool, nil
}
