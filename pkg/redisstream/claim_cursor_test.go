package redisstream

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ThreeDotsLabs/watermill"
	"github.com/ThreeDotsLabs/watermill/message"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type claimTestStream struct {
	client    redis.UniversalClient
	publisher *Publisher
	topic     string
	group     string
	pending   []string
}

func newClaimTestStream(t *testing.T, count int) *claimTestStream {
	t.Helper()
	ctx := context.Background()
	client := redisClientOrFail(t)
	topic := "claim_" + watermill.NewShortUUID()
	group := "group_" + watermill.NewShortUUID()
	t.Cleanup(func() {
		client.Del(context.Background(), topic)
		_ = client.Close()
	})

	require.NoError(t, client.XGroupCreateMkStream(ctx, topic, group, "0").Err())
	publisher, err := NewPublisher(PublisherConfig{Client: client}, &watermill.NopLogger{})
	require.NoError(t, err)

	s := &claimTestStream{client: client, publisher: publisher, topic: topic, group: group}
	for i := 0; i < count; i++ {
		require.NoError(t, publisher.Publish(topic, message.NewMessage(fmt.Sprintf("pending-%d", i), nil)))
	}
	if count > 0 {
		streams, err := client.XReadGroup(ctx, &redis.XReadGroupArgs{
			Group: group, Consumer: "slow", Streams: []string{topic, ">"}, Count: int64(count),
		}).Result()
		require.NoError(t, err)
		require.Len(t, streams, 1)
		for _, m := range streams[0].Messages {
			s.pending = append(s.pending, m.ID)
		}
		require.Len(t, s.pending, count)
	}
	time.Sleep(60 * time.Millisecond)
	return s
}

func (s *claimTestStream) subscriber(t *testing.T, shouldClaim func(redis.XPendingExt) bool) *Subscriber {
	t.Helper()
	subscriber, err := NewSubscriber(SubscriberConfig{
		Client:                        s.client,
		Consumer:                      "new",
		ConsumerGroup:                 s.group,
		BlockTime:                     10 * time.Millisecond,
		ClaimInterval:                 50 * time.Millisecond,
		ClaimBatchSize:                3,
		MaxIdleTime:                   50 * time.Millisecond,
		DisableIndefiniteInitialBlock: true,
		ShouldClaimPendingMessage:     shouldClaim,
	}, &watermill.NopLogger{})
	require.NoError(t, err)
	return subscriber
}

func receiveClaimTestMessage(t *testing.T, messages <-chan *message.Message) *message.Message {
	t.Helper()
	select {
	case msg, ok := <-messages:
		require.True(t, ok, "subscription closed unexpectedly")
		return msg
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for a message")
		return nil
	}
}

func TestClaimPagesPastRefusedMessages(t *testing.T) {
	for _, tc := range []struct {
		name    string
		pending int
		refused int
	}{
		{name: "partial batch", pending: 2, refused: 2},
		{name: "exact batch", pending: 3, refused: 3},
		{name: "multiple batches", pending: 6, refused: 6},
		{name: "claimable message after refused batches", pending: 7, refused: 6},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newClaimTestStream(t, tc.pending)
			refused := make(map[string]bool)
			for _, id := range s.pending[:tc.refused] {
				refused[id] = true
			}
			subscriber := s.subscriber(t, func(p redis.XPendingExt) bool {
				return !refused[p.ID]
			})
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			messages, err := subscriber.Subscribe(ctx, s.topic)
			require.NoError(t, err)
			require.NoError(t, s.publisher.Publish(s.topic, message.NewMessage("new", nil)))

			for i := tc.refused; i < tc.pending; i++ {
				msg := receiveClaimTestMessage(t, messages)
				assert.Equal(t, fmt.Sprintf("pending-%d", i), msg.UUID)
				msg.Ack()
			}
			msg := receiveClaimTestMessage(t, messages)
			assert.Equal(t, "new", msg.UUID)
			msg.Ack()

			cancel()
			pending, err := s.client.XPendingExt(context.Background(), &redis.XPendingExtArgs{
				Stream: s.topic, Group: s.group, Start: "-", End: "+", Count: 100,
			}).Result()
			require.NoError(t, err)
			for _, p := range pending {
				if refused[p.ID] {
					assert.Equal(t, "slow", p.Consumer)
				}
			}
		})
	}
}

func TestClaimRestartsScanAfterReachingEnd(t *testing.T) {
	s := newClaimTestStream(t, 6)
	var allow atomic.Bool
	subscriber := s.subscriber(t, func(redis.XPendingExt) bool {
		return allow.Load()
	})

	ctx, cancel := context.WithCancel(context.Background())
	readChannel := make(chan *redis.XStream)
	var wg sync.WaitGroup
	wg.Add(1)
	done := make(chan struct{})
	go func() {
		subscriber.claim(ctx, s.topic, readChannel, true, &wg, watermill.LogFields{})
		close(done)
	}()
	defer func() {
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("claim did not stop after cancellation")
		}
	}()

	// Allow the refused messages to be claimed on a later scan from the beginning.
	time.Sleep(150 * time.Millisecond)
	allow.Store(true)

	for _, id := range s.pending {
		select {
		case stream := <-readChannel:
			require.Len(t, stream.Messages, 1)
			assert.Equal(t, id, stream.Messages[0].ID)
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for a previously refused message")
		}
	}
}
