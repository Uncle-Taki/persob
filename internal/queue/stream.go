package queue

import (
	"context"
	"fmt"
	"log/slog"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

type Client struct {
	Rdb *redis.Client
}

func Connect(ctx context.Context, addr, password string, db int) (*Client, error) {
	rdb := redis.NewClient(&redis.Options{
		Addr:         addr,
		Password:     password,
		DB:           db,
		DialTimeout:  5 * time.Second,
		ReadTimeout:  3 * time.Second,
		WriteTimeout: 3 * time.Second,
		PoolSize:     20,
	})

	pingCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()

	if err := rdb.Ping(pingCtx).Err(); err != nil {
		return nil, fmt.Errorf("ping redis: %w", err)
	}

	slog.Info("connected to redis successfully", "addr", addr)
	return &Client{Rdb: rdb}, nil
}

func (c *Client) Close() error {
	return c.Rdb.Close()
}

// EnsureConsumerGroup ensures the consumer group exists on the stream
func (c *Client) EnsureConsumerGroup(ctx context.Context, stream, group string) error {
	err := c.Rdb.XGroupCreateMkStream(ctx, stream, group, "0").Err()
	if err != nil {
		// Ignore if BUSYGROUP (group already exists)
		if err.Error() == "BUSYGROUP Consumer Group name already exists" {
			return nil
		}
		return fmt.Errorf("create consumer group: %w", err)
	}
	slog.Info("created redis consumer group", "stream", stream, "group", group)
	return nil
}

// VerifyConsumerGroup is the read-only runtime check for the prepared worker
// consumer group. Normal application processes call this instead of creating
// the group; the explicit queue-prepare command or worker infrastructure owns
// creation.
func (c *Client) VerifyConsumerGroup(ctx context.Context, stream, group string) error {
	groups, err := c.Rdb.XInfoGroups(ctx, stream).Result()
	if err != nil {
		message := err.Error()
		if strings.Contains(message, "NOGROUP") || strings.Contains(strings.ToLower(message), "no such key") {
			return fmt.Errorf("redis consumer group %q on stream %q is not prepared; run queue-prepare", group, stream)
		}
		return fmt.Errorf("inspect redis consumer groups: %w", err)
	}
	for _, existing := range groups {
		if existing.Name == group {
			return nil
		}
	}
	return fmt.Errorf("redis consumer group %q is missing on stream %q; run queue-prepare", group, stream)
}

// EntryState distinguishes work that Redis still holds from work it lost.
// Delivered means the group's last-delivered-id has reached the entry, so a
// non-pending delivered entry was acknowledged without the SQL revision being
// committed; a non-delivered entry is simply still queued.
type EntryState struct {
	Exists    bool
	Pending   bool
	Delivered bool
}

func (c *Client) StreamEntryState(ctx context.Context, stream, group, id string) (EntryState, error) {
	if id == "" {
		return EntryState{}, nil
	}
	entries, err := c.Rdb.XRangeN(ctx, stream, id, id, 1).Result()
	if err != nil {
		return EntryState{}, fmt.Errorf("inspect stream entry: %w", err)
	}
	state := EntryState{Exists: len(entries) > 0}
	if !state.Exists {
		return state, nil
	}
	rows, err := c.Rdb.XPendingExt(ctx, &redis.XPendingExtArgs{
		Stream: stream, Group: group, Start: id, End: id, Count: 1,
	}).Result()
	if err != nil {
		return state, fmt.Errorf("inspect pending entry: %w", err)
	}
	state.Pending = len(rows) > 0
	groups, err := c.Rdb.XInfoGroups(ctx, stream).Result()
	if err != nil {
		return state, fmt.Errorf("inspect consumer group: %w", err)
	}
	for _, g := range groups {
		if g.Name == group && streamIDAtOrBefore(id, g.LastDeliveredID) {
			state.Delivered = true
			break
		}
	}
	return state, nil
}

func streamIDAtOrBefore(id, last string) bool {
	idMS, idSeq, ok := splitStreamID(id)
	lastMS, lastSeq, lastOK := splitStreamID(last)
	if !ok || !lastOK {
		return false
	}
	if idMS != lastMS {
		return idMS < lastMS
	}
	return idSeq <= lastSeq
}

func splitStreamID(id string) (int64, int64, bool) {
	for i := 0; i < len(id); i++ {
		if id[i] == '-' {
			ms, err := strconv.ParseInt(id[:i], 10, 64)
			if err != nil {
				return 0, 0, false
			}
			seq, err := strconv.ParseInt(id[i+1:], 10, 64)
			if err != nil {
				return 0, 0, false
			}
			return ms, seq, true
		}
	}
	return 0, 0, false
}

// AddDeadLetter appends one minimal tombstone. Callers must not put raw text,
// sender details or the original payload in values.
func (c *Client) AddDeadLetter(ctx context.Context, stream string, values map[string]interface{}) error {
	_, err := c.Rdb.XAdd(ctx, &redis.XAddArgs{Stream: stream, Values: values}).Result()
	if err != nil {
		return fmt.Errorf("append dead-letter: %w", err)
	}
	return nil
}

// AddDeadLetterOnce atomically publishes a minimal tombstone for one raw
// revision. The idempotency key and stream entry are written in one Redis Lua
// script, so retries after a later SQL/Mongo failure do not duplicate alerts.
func (c *Client) AddDeadLetterOnce(ctx context.Context, stream, token string, values map[string]interface{}) error {
	fields := make([]string, 0, len(values))
	for field := range values {
		fields = append(fields, field)
	}
	sort.Strings(fields)
	args := make([]interface{}, 0, len(fields)*2)
	for _, field := range fields {
		args = append(args, field, values[field])
	}
	key := stream + ":dedupe:" + token
	script := redis.NewScript(`
		local existing = redis.call('GET', KEYS[1])
		if existing then
			local alive = redis.call('XRANGE', KEYS[2], existing, existing, 'COUNT', 1)
			if #alive > 0 then return existing end
		end
		local id = redis.call('XADD', KEYS[2], '*', unpack(ARGV))
		redis.call('SET', KEYS[1], id)
		return id
	`)
	if _, err := script.Run(ctx, c.Rdb, []string{key, stream}, args...).Result(); err != nil {
		return fmt.Errorf("append idempotent dead-letter: %w", err)
	}
	return nil
}

// DeadLetters returns up to limit minimal dead-letter tombstones.
func (c *Client) DeadLetters(ctx context.Context, stream string, limit int64) ([]redis.XMessage, error) {
	if limit <= 0 || limit > 1000 {
		limit = 100
	}
	entries, err := c.Rdb.XRangeN(ctx, stream, "-", "+", limit).Result()
	if err != nil {
		return nil, fmt.Errorf("read dead-letter stream: %w", err)
	}
	return entries, nil
}

// DeleteStreamEntry removes one acknowledged dead-letter tombstone after an
// audited replay.
func (c *Client) DeleteStreamEntry(ctx context.Context, stream, id string) error {
	script := redis.NewScript(`
		local entries = redis.call('XRANGE', KEYS[1], ARGV[1], ARGV[1], 'COUNT', 1)
		if #entries > 0 then
			local fields = entries[1][2]
			for i = 1, #fields, 2 do
				if fields[i] == 'tombstone_key' then
					redis.call('DEL', KEYS[1] .. ':dedupe:' .. fields[i + 1])
				end
			end
		end
		return redis.call('XDEL', KEYS[1], ARGV[1])
	`)
	return script.Run(ctx, c.Rdb, []string{stream}, id).Err()
}
