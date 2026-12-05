package ui

import (
	"context"
	"net/http/httptest"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jdziat/simple-durable-jobs/v4/pkg/core"
	"github.com/jdziat/simple-durable-jobs/v4/pkg/queue"
	jobsv1 "github.com/jdziat/simple-durable-jobs/v4/ui/gen/jobs/v1"
	"github.com/jdziat/simple-durable-jobs/v4/ui/gen/jobs/v1/jobsv1connect"
)

// setWatchHeartbeat shortens the keepalive for a test. The handler reads the
// variable once per stream, and the restore runs after the server closes (LIFO
// cleanup), so no stream goroutine is alive to race the write.
func setWatchHeartbeat(t *testing.T, d time.Duration) {
	t.Helper()
	old := watchHeartbeatInterval
	watchHeartbeatInterval = d
	t.Cleanup(func() { watchHeartbeatInterval = old })
}

func watchClient(t *testing.T) (*jobsv1connect.JobsServiceClient, *queue.Queue) {
	t.Helper()
	store := &mockStorage{}
	q := queue.New(store)
	server := httptest.NewServer(Handler(store, WithQueue(q), WithInsecureAllowUnauthenticated()))
	t.Cleanup(server.Close)
	c := jobsv1connect.NewJobsServiceClient(server.Client(), server.URL)
	return &c, q
}

// openStream opens WatchEvents with a deadline. Without a prompt first message the
// client's call itself blocks (headers are only sent with the first message), so
// a regression must fail the test instead of hanging it: cancel unblocks the
// call and the handler, which lets the deferred server.Close return.
func openStream(t *testing.T, client *jobsv1connect.JobsServiceClient, req *jobsv1.WatchEventsRequest, d time.Duration) (*connect.ServerStreamForClient[jobsv1.Event], context.CancelFunc) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	type result struct {
		stream *connect.ServerStreamForClient[jobsv1.Event]
		err    error
	}
	got := make(chan result, 1)
	go func() {
		stream, err := (*client).WatchEvents(ctx, connect.NewRequest(req))
		got <- result{stream, err}
	}()
	select {
	case r := <-got:
		require.NoError(t, r.err)
		return r.stream, cancel
	case <-time.After(d):
		cancel()
		t.Fatalf("WatchEvents did not return within %s: response headers were not flushed on open", d)
		return nil, cancel
	}
}

// receive reads the next message or fails after d.
func receive(t *testing.T, stream *connect.ServerStreamForClient[jobsv1.Event], d time.Duration) *jobsv1.Event {
	t.Helper()
	got := make(chan *jobsv1.Event, 1)
	go func() {
		if stream.Receive() {
			got <- stream.Msg()
		} else {
			got <- nil
		}
	}()
	select {
	case ev := <-got:
		require.NotNil(t, ev, "stream ended: %v", stream.Err())
		return ev
	case <-time.After(d):
		t.Fatalf("no message within %s", d)
		return nil
	}
}

func TestWatchEvents_InitialHeartbeatArrivesImmediately(t *testing.T) {
	// A long interval proves the first heartbeat is the post-admission one, not a tick.
	setWatchHeartbeat(t, time.Hour)
	client, _ := watchClient(t)
	stream, cancel := openStream(t, client, &jobsv1.WatchEventsRequest{}, 2*time.Second)
	defer cancel()
	ev := receive(t, stream, 2*time.Second)
	assert.Equal(t, "heartbeat", ev.Type)
	assert.Nil(t, ev.Job)
	assert.Empty(t, ev.Queue)
	assert.NotNil(t, ev.Timestamp)
}

func TestWatchEvents_PeriodicHeartbeats(t *testing.T) {
	setWatchHeartbeat(t, 30*time.Millisecond)
	client, _ := watchClient(t)
	stream, cancel := openStream(t, client, &jobsv1.WatchEventsRequest{}, 2*time.Second)
	defer cancel()
	for i := 0; i < 4; i++ { // the initial one plus three ticks
		assert.Equal(t, "heartbeat", receive(t, stream, 2*time.Second).Type, "message %d", i)
	}
}

func TestWatchEvents_HeartbeatBypassesQueueFilter(t *testing.T) {
	setWatchHeartbeat(t, 30*time.Millisecond)
	client, q := watchClient(t)
	stream, cancel := openStream(t, client, &jobsv1.WatchEventsRequest{Queues: []string{"only-this-queue"}}, 2*time.Second)
	defer cancel()
	assert.Equal(t, "heartbeat", receive(t, stream, 2*time.Second).Type)

	// An event for another queue is filtered out; heartbeats still flow past it.
	q.Emit(&core.QueuePaused{Queue: "some-other-queue", Timestamp: time.Now()})
	q.Emit(&core.QueuePaused{Queue: "only-this-queue", Timestamp: time.Now()})
	sawEvent := false
	for i := 0; i < 20 && !sawEvent; i++ {
		ev := receive(t, stream, 2*time.Second)
		if ev.Type == "heartbeat" {
			continue
		}
		assert.Equal(t, "queue.paused", ev.Type)
		assert.Equal(t, "only-this-queue", ev.Queue, "the filter must still drop the other queue's event")
		sawEvent = true
	}
	assert.True(t, sawEvent, "the matching event must be delivered between heartbeats")
	// ...and heartbeats keep coming after it.
	assert.Equal(t, "heartbeat", receive(t, stream, 2*time.Second).Type)
}

func TestWatchEvents_StreamCapUnchangedAndNoHeartbeatWhenRejected(t *testing.T) {
	setWatchHeartbeat(t, 30*time.Millisecond)
	store := &mockStorage{}
	q := queue.New(store)
	svc := newJobsService(store, q, nil)
	svc.activeStreams.Store(int32(maxWatchStreams))
	// A nil stream: a rejected stream must fail before it ever sends (a heartbeat
	// would dereference it), proving the cap check still runs first.
	err := svc.WatchEvents(context.Background(), connect.NewRequest(&jobsv1.WatchEventsRequest{}), nil)
	require.Error(t, err)
	assert.Equal(t, connect.CodeResourceExhausted, connect.CodeOf(err))
	assert.Equal(t, int32(maxWatchStreams), svc.activeStreams.Load())
}

func TestWatchEvents_HeartbeatIsNotARealEvent(t *testing.T) {
	// coreEventToProto never produces a heartbeat, so one can only come from the
	// keepalive path and cannot be confused with (or suppressed as) a queue event.
	assert.Nil(t, coreEventToProto(&core.CustomEvent{JobID: "j", Kind: "heartbeat", Timestamp: time.Now()}))
	assert.Equal(t, heartbeatEventType, newHeartbeatEvent().Type)
}
