package client

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/dapr/durabletask-go/api"
	"github.com/dapr/durabletask-go/api/protos"
	"github.com/dapr/durabletask-go/backend"
	"github.com/dapr/durabletask-go/task"
)

// reportSidecar is a sidecar that sends one work item on every work-item
// stream, as a sidecar does when it runs the work of a closed stream again,
// and answers the nth report of a result with results[n-1], then with OK. A
// result of errHang leaves that report unanswered until the worker gives up.
type reportSidecar struct {
	protos.UnimplementedTaskHubSidecarServiceServer

	workItem *protos.WorkItem
	results  []error

	streams atomic.Int32
	reports atomic.Int32

	// When each stream was opened, before its work item was sent.
	lock       sync.Mutex
	openedAt   []time.Time
	reportedAt []time.Time
	// The failure of each report, nil for one that carries a result.
	failures []*protos.TaskFailureDetails
	// hold delays the work item on the stream of that number: the stream
	// is open and works, with nothing to report, for that long.
	hold map[int32]time.Duration

	// end makes the sidecar end one stream, as one that goes away does.
	end chan struct{}
	// started gets a value when the "blocks" or "waits" work starts, and
	// canceled when the context of the "blocks" activity ends. The "waits"
	// work goes on when release is closed.
	started  chan struct{}
	canceled chan struct{}
	release  chan struct{}

	// Each carries the number of the stream or report it is about.
	opened   chan int32
	closed   chan int32
	reported chan int32
}

var errHang = errors.New("hang")

func (s *reportSidecar) Hello(context.Context, *emptypb.Empty) (*emptypb.Empty, error) {
	return &emptypb.Empty{}, nil
}

func (s *reportSidecar) GetWorkItems(_ *protos.GetWorkItemsRequest, stream protos.TaskHubSidecarService_GetWorkItemsServer) error {
	n := s.streams.Add(1)
	s.lock.Lock()
	s.openedAt = append(s.openedAt, time.Now())
	hold := s.hold[n]
	s.lock.Unlock()
	select {
	case <-time.After(hold):
	case <-stream.Context().Done():
		return stream.Context().Err()
	}
	if err := stream.Send(s.workItem); err != nil {
		return err
	}
	s.opened <- n
	select {
	case <-stream.Context().Done():
	case <-s.end:
	}
	s.closed <- n
	return nil
}

func (s *reportSidecar) report(ctx context.Context, failure *protos.TaskFailureDetails) error {
	s.lock.Lock()
	s.reportedAt = append(s.reportedAt, time.Now())
	s.failures = append(s.failures, failure)
	s.lock.Unlock()
	n := s.reports.Add(1)
	s.reported <- n
	if int(n) > len(s.results) {
		return nil
	}
	if errors.Is(s.results[n-1], errHang) {
		<-ctx.Done()
		return ctx.Err()
	}
	return s.results[n-1]
}

func (s *reportSidecar) CompleteActivityTask(ctx context.Context, res *protos.ActivityResponse) (*protos.CompleteTaskResponse, error) {
	return &protos.CompleteTaskResponse{}, s.report(ctx, res.GetFailureDetails())
}

func (s *reportSidecar) CompleteWorkflowTask(ctx context.Context, res *protos.WorkflowResponse) (*protos.CompleteTaskResponse, error) {
	var failure *protos.TaskFailureDetails
	for _, action := range res.GetActions() {
		if complete := action.GetCompleteWorkflow(); complete != nil {
			failure = complete.GetFailureDetails()
		}
	}
	return &protos.CompleteTaskResponse{}, s.report(ctx, failure)
}

func activityWorkItem(name string) *protos.WorkItem {
	return &protos.WorkItem{
		CompletionToken: "token",
		Request: &protos.WorkItem_ActivityRequest{
			ActivityRequest: &protos.ActivityRequest{
				Name:             name,
				TaskId:           1,
				WorkflowInstance: &protos.WorkflowInstance{InstanceId: "abc"},
			},
		},
	}
}

func workflowWorkItem(name string) *protos.WorkItem {
	return &protos.WorkItem{
		CompletionToken: "token",
		Request: &protos.WorkItem_WorkflowRequest{
			WorkflowRequest: &protos.WorkflowRequest{
				InstanceId: "abc",
				NewEvents: []*protos.HistoryEvent{
					{
						EventId:   -1,
						Timestamp: timestamppb.Now(),
						EventType: &protos.HistoryEvent_WorkflowStarted{
							WorkflowStarted: &protos.WorkflowStartedEvent{},
						},
					},
					{
						EventId:   -1,
						Timestamp: timestamppb.Now(),
						EventType: &protos.HistoryEvent_ExecutionStarted{
							ExecutionStarted: &protos.ExecutionStartedEvent{
								Name: name,
								WorkflowInstance: &protos.WorkflowInstance{
									InstanceId:  "abc",
									ExecutionId: wrapperspb.String("exec"),
								},
							},
						},
					},
				},
			},
		},
	}
}

const sidecarMaxMessageSize = 1024

// testReportBudget gives a failing report attemptsInTestBudget attempts,
// at 0s, about 0.5s and about 1.5s, whatever the jitter of the waits, with
// a third of a second or more to spare at each choice to retry.
const (
	testReportBudget     = 2750 * time.Millisecond
	attemptsInTestBudget = 3
)

// startReportWorker runs a worker against a sidecar that sends it workItem
// and answers its reports with results.
func startReportWorker(t *testing.T, workItem *protos.WorkItem, results ...error) *reportSidecar {
	t.Helper()
	return startReportWorkerWith(t, func(*TaskHubGrpcClient) {}, workItem, results...)
}

// startReportWorkerWith is startReportWorker with a worker that configure
// changed before it was started.
func startReportWorkerWith(t *testing.T, configure func(*TaskHubGrpcClient), workItem *protos.WorkItem, results ...error) *reportSidecar {
	t.Helper()

	sidecar := &reportSidecar{
		workItem: workItem,
		results:  results,
		opened:   make(chan int32, 16),
		closed:   make(chan int32, 16),
		reported: make(chan int32, 16),
		end:      make(chan struct{}),
		started:  make(chan struct{}, 16),
		canceled: make(chan struct{}, 16),
		release:  make(chan struct{}),
		hold:     make(map[int32]time.Duration),
	}

	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer(grpc.MaxRecvMsgSize(sidecarMaxMessageSize))
	protos.RegisterTaskHubSidecarServiceServer(srv, sidecar)
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)

	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return lis.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })

	r := task.NewTaskRegistry()
	require.NoError(t, r.AddActivityN("act", func(task.ActivityContext) (any, error) { return nil, nil }))
	require.NoError(t, r.AddWorkflowN("wf", func(*task.WorkflowContext) (any, error) { return nil, nil }))
	require.NoError(t, r.AddActivityN("blocks", func(ctx task.ActivityContext) (any, error) {
		sidecar.started <- struct{}{}
		<-ctx.Context().Done()
		sidecar.canceled <- struct{}{}
		return nil, ctx.Context().Err()
	}))
	// They run until the test lets them go, whatever their context says.
	require.NoError(t, r.AddActivityN("waits", func(task.ActivityContext) (any, error) {
		sidecar.started <- struct{}{}
		<-sidecar.release
		return nil, nil
	}))
	require.NoError(t, r.AddWorkflowN("waits", func(*task.WorkflowContext) (any, error) {
		sidecar.started <- struct{}{}
		<-sidecar.release
		return nil, nil
	}))
	// Their results are larger than the sidecar takes.
	require.NoError(t, r.AddActivityN("oversized", func(task.ActivityContext) (any, error) {
		return strings.Repeat("x", 4*sidecarMaxMessageSize), nil
	}))
	require.NoError(t, r.AddWorkflowN("oversized", func(*task.WorkflowContext) (any, error) {
		return strings.Repeat("x", 4*sidecarMaxMessageSize), nil
	}))
	// Their results hold text that is not UTF-8, which cannot be encoded.
	require.NoError(t, r.AddActivityN("unsendable", func(task.ActivityContext) (any, error) {
		return nil, errors.New("not text: \xff")
	}))
	require.NoError(t, r.AddWorkflowN("unsendable", func(ctx *task.WorkflowContext) (any, error) {
		ctx.SetCustomStatus("not text: \xff")
		ctx.IsPatched("not text: \xff")
		return nil, nil
	}))

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	c := NewTaskHubGrpcClient(conn, backend.DefaultLogger())
	c.reportBudget = testReportBudget
	configure(c)
	require.NoError(t, c.StartWorkItemListener(ctx, r))

	return sidecar
}

func expectSignal(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(10 * time.Second):
		require.FailNow(t, "timed out waiting for "+what)
	}
}

func expectNext(t *testing.T, ch <-chan int32, want int32, what string) {
	t.Helper()
	select {
	case got := <-ch:
		require.Equal(t, want, got, what)
	case <-time.After(10 * time.Second):
		require.FailNow(t, "timed out waiting for "+what)
	}
}

func expectNone[T any](t *testing.T, ch <-chan T, wait time.Duration, what string) {
	t.Helper()
	time.Sleep(wait)
	select {
	case got := <-ch:
		require.FailNowf(t, "unexpected "+what, "got %v", got)
	default:
	}
}

func TestReportResult(t *testing.T) {
	t.Parallel()

	workItems := map[string]func(name string) *protos.WorkItem{
		"activity": func(name string) *protos.WorkItem {
			if name == "" {
				name = "act"
			}
			return activityWorkItem(name)
		},
		"workflow": func(name string) *protos.WorkItem {
			if name == "" {
				name = "wf"
			}
			return workflowWorkItem(name)
		},
	}

	for name, workItem := range workItems {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			t.Run("a failed report is retried, and the stream stays open when the retry succeeds", func(t *testing.T) {
				t.Parallel()
				sidecar := startReportWorker(t, workItem(""),
					status.Error(codes.Unavailable, "sidecar is gone"),
				)

				expectNext(t, sidecar.opened, 1, "the stream")
				expectNext(t, sidecar.reported, 1, "the report")
				expectNext(t, sidecar.reported, 2, "the retried report")

				expectNone(t, sidecar.reported, reportRetryBase+250*time.Millisecond, "report after one that succeeded")
				expectNone(t, sidecar.closed, 0, "close of the stream")
				assert.Equal(t, int32(1), sidecar.streams.Load())
			})

			t.Run("a report that fails every attempt closes the stream, which is opened again", func(t *testing.T) {
				t.Parallel()
				sidecar := startReportWorker(t, workItem(""),
					status.Error(codes.Canceled, "sidecar is going"),
					status.Error(codes.Internal, "sidecar is going"),
					errors.New("not a gRPC status"),
				)

				expectNext(t, sidecar.opened, 1, "the stream")
				expectNext(t, sidecar.reported, 1, "the report")
				expectNext(t, sidecar.reported, 2, "the first retry")
				expectNext(t, sidecar.reported, 3, "the second retry")
				sidecar.lock.Lock()
				assert.GreaterOrEqual(t, sidecar.reportedAt[1].Sub(sidecar.reportedAt[0]), reportRetryBase*3/4, "the first retry waits about 0.5s")
				assert.GreaterOrEqual(t, sidecar.reportedAt[2].Sub(sidecar.reportedAt[1]), 2*reportRetryBase*3/4, "the second retry waits about 1s")
				sidecar.lock.Unlock()

				expectNext(t, sidecar.closed, 1, "the close of the stream")
				expectNext(t, sidecar.opened, 2, "the new stream")

				// The sidecar runs the work again on the new stream, and this
				// time takes the result.
				expectNext(t, sidecar.reported, 4, "the report of the work run again")
				expectNone(t, sidecar.closed, 250*time.Millisecond, "close of the new stream")
				assert.Equal(t, int32(2), sidecar.streams.Load())
			})

			t.Run("a report that hangs times out, is retried, and closes the stream when every attempt hangs", func(t *testing.T) {
				t.Parallel()
				sidecar := startReportWorkerWith(t,
					func(c *TaskHubGrpcClient) { c.reportTimeout = 50 * time.Millisecond },
					workItem(""),
					errHang, errHang, errHang,
				)

				expectNext(t, sidecar.opened, 1, "the stream")
				expectNext(t, sidecar.reported, 1, "the report")
				expectNext(t, sidecar.reported, 2, "the first retry")
				expectNext(t, sidecar.reported, 3, "the second retry")

				expectNext(t, sidecar.closed, 1, "the close of the stream")
				expectNext(t, sidecar.opened, 2, "the new stream")
				expectNext(t, sidecar.reported, 4, "the report of the work run again")
				expectNone(t, sidecar.closed, 250*time.Millisecond, "close of the new stream")
				assert.Equal(t, int32(2), sidecar.streams.Load())
			})

			t.Run("a report that fails on every stream is reconnected for later each time", func(t *testing.T) {
				t.Parallel()
				const base = 200 * time.Millisecond
				sidecar := startReportWorkerWith(t,
					func(c *TaskHubGrpcClient) {
						c.reportResetBackoff = base
						// Each stream stays open longer than this, for the
						// retries of its failing report, but works for less.
						c.reportResetCalm = time.Second
					},
					workItem(""),
					slices.Repeat([]error{status.Error(codes.Internal, "cannot take this result")}, 3*attemptsInTestBudget)...,
				)

				for n := int32(1); n <= 3; n++ {
					expectNext(t, sidecar.opened, n, "the stream")
					expectNext(t, sidecar.closed, n, "the close of the stream")
				}
				expectNext(t, sidecar.opened, 4, "the stream after the last close")

				sidecar.lock.Lock()
				defer sidecar.lock.Unlock()
				for n := range 3 {
					// A stream is open for the 1.5s of its report's retries,
					// less a quarter for the jitter. The wait that follows is
					// at least half of base, doubled for every close before
					// this one.
					atLeast := 3*reportRetryBase*3/4 + base/2<<n
					apart := sidecar.openedAt[n+1].Sub(sidecar.openedAt[n])
					assert.GreaterOrEqual(t, apart, atLeast, "from stream %d to the next", n+1)
				}
			})

			t.Run("a result that is too large is reported as a failure, and the stream stays open", func(t *testing.T) {
				t.Parallel()
				sidecar := startReportWorker(t, workItem("oversized"))

				expectNext(t, sidecar.opened, 1, "the stream")
				// The sidecar's handler never sees the report it refused.
				expectNext(t, sidecar.reported, 1, "the report of the failure")

				sidecar.lock.Lock()
				failure := sidecar.failures[0]
				sidecar.lock.Unlock()
				require.NotNil(t, failure)
				assert.Equal(t, resultTooLargeErrorType, failure.GetErrorType())
				assert.Regexp(t, `larger than max \(\d+ vs\. 1024\)`, failure.GetErrorMessage())

				expectNone(t, sidecar.reported, reportRetryBase+250*time.Millisecond, "second report")
				expectNone(t, sidecar.closed, 0, "close of the stream")
				assert.Equal(t, int32(1), sidecar.streams.Load())
			})

			t.Run("a report refused by a rate limit is retried", func(t *testing.T) {
				t.Parallel()
				sidecar := startReportWorker(t, workItem(""),
					status.Error(codes.ResourceExhausted, "too many requests"),
				)

				expectNext(t, sidecar.opened, 1, "the stream")
				expectNext(t, sidecar.reported, 1, "the report")
				expectNext(t, sidecar.reported, 2, "the retried report")

				sidecar.lock.Lock()
				assert.Nil(t, sidecar.failures[1], "the result is reported as it was")
				sidecar.lock.Unlock()
				expectNone(t, sidecar.closed, 250*time.Millisecond, "close of the stream")
				assert.Equal(t, int32(1), sidecar.streams.Load())
			})

			t.Run("a result that cannot be encoded is reported as a failure, and the stream stays open", func(t *testing.T) {
				t.Parallel()
				sidecar := startReportWorker(t, workItem("unsendable"))

				expectNext(t, sidecar.opened, 1, "the stream")
				expectNext(t, sidecar.reported, 1, "the report of the failure")

				sidecar.lock.Lock()
				failure := sidecar.failures[0]
				sidecar.lock.Unlock()
				require.NotNil(t, failure)
				assert.Equal(t, unsendableResultErrorType, failure.GetErrorType())
				assert.Contains(t, failure.GetErrorMessage(), "UTF-8")

				expectNone(t, sidecar.reported, reportRetryBase+250*time.Millisecond, "second report")
				expectNone(t, sidecar.closed, 0, "close of the stream")
				assert.Equal(t, int32(1), sidecar.streams.Load())
			})

			t.Run("work that is still running when its stream closes is not reported", func(t *testing.T) {
				t.Parallel()
				sidecar := startReportWorker(t, workItem("waits"))

				expectNext(t, sidecar.opened, 1, "the stream")
				expectSignal(t, sidecar.started, "the work")
				sidecar.end <- struct{}{}
				expectNext(t, sidecar.closed, 1, "the close of the stream")

				// The sidecar runs the work again on the new stream. Both
				// runs end now: only the second is reported.
				expectNext(t, sidecar.opened, 2, "the new stream")
				expectSignal(t, sidecar.started, "the work run again")
				close(sidecar.release)

				expectNext(t, sidecar.reported, 1, "the report of the work run again")
				expectNone(t, sidecar.reported, 500*time.Millisecond, "report of the work of the closed stream")
			})

			t.Run("a report refused for a reason that can pass is retried", func(t *testing.T) {
				t.Parallel()
				sidecar := startReportWorker(t, workItem(""),
					status.Error(codes.Unauthenticated, "token expired"),
					status.Error(codes.PermissionDenied, "refused by a proxy"),
				)

				expectNext(t, sidecar.opened, 1, "the stream")
				expectNext(t, sidecar.reported, 1, "the report")
				expectNext(t, sidecar.reported, 2, "the first retry")
				expectNext(t, sidecar.reported, 3, "the second retry")

				sidecar.lock.Lock()
				assert.Nil(t, sidecar.failures[2], "the result is reported as it was")
				sidecar.lock.Unlock()
				expectNone(t, sidecar.closed, 250*time.Millisecond, "close of the stream")
				assert.Equal(t, int32(1), sidecar.streams.Load())
			})

			t.Run("a result the sidecar rejects as invalid is reported as a failure, and the stream stays open", func(t *testing.T) {
				t.Parallel()
				sidecar := startReportWorker(t, workItem(""),
					status.Error(codes.InvalidArgument, "bad result"),
				)

				expectNext(t, sidecar.opened, 1, "the stream")
				expectNext(t, sidecar.reported, 1, "the report")
				expectNext(t, sidecar.reported, 2, "the report of the failure")

				sidecar.lock.Lock()
				assert.Nil(t, sidecar.failures[0])
				failure := sidecar.failures[1]
				sidecar.lock.Unlock()
				require.NotNil(t, failure)
				assert.Equal(t, reportRejectedErrorType, failure.GetErrorType())
				assert.Contains(t, failure.GetErrorMessage(), "InvalidArgument: bad result")

				expectNone(t, sidecar.reported, reportRetryBase+250*time.Millisecond, "third report")
				expectNone(t, sidecar.closed, 0, "close of the stream")
				assert.Equal(t, int32(1), sidecar.streams.Load())
			})

			t.Run("a failure reported in place of a result is retried, and closes the stream, like any report", func(t *testing.T) {
				t.Parallel()
				sidecar := startReportWorker(t, workItem(""),
					slices.Repeat([]error{status.Error(codes.OutOfRange, "bad result")}, 1+attemptsInTestBudget)...,
				)

				expectNext(t, sidecar.opened, 1, "the stream")
				for n := int32(1); n <= 1+attemptsInTestBudget; n++ {
					expectNext(t, sidecar.reported, n, "the report")
				}
				expectNext(t, sidecar.closed, 1, "the close of the stream")
				expectNext(t, sidecar.opened, 2, "the new stream")

				sidecar.lock.Lock()
				defer sidecar.lock.Unlock()
				assert.Nil(t, sidecar.failures[0])
				for n := 1; n <= attemptsInTestBudget; n++ {
					assert.Equal(t, reportRejectedErrorType, sidecar.failures[n].GetErrorType())
				}
			})

			t.Run("a report for work that is gone is dropped: not retried, and the stream stays open", func(t *testing.T) {
				t.Parallel()
				sidecar := startReportWorker(t, workItem(""),
					status.Error(codes.NotFound, "no such instance"),
				)

				expectNext(t, sidecar.opened, 1, "the stream")
				expectNext(t, sidecar.reported, 1, "the report")

				expectNone(t, sidecar.reported, reportRetryBase+250*time.Millisecond, "retry of a dropped report")
				expectNone(t, sidecar.closed, 0, "close of the stream")
				assert.Equal(t, int32(1), sidecar.streams.Load())
			})
		})
	}
}

// A sidecar that sends no completion token matches the report of a
// workflow's turn by its instance alone, and that of an activity by instance
// and task ID, so a report sent again could be taken for the instance's next
// turn, or for a later activity with the same task ID.
func TestReportWithoutCompletionToken(t *testing.T) {
	t.Parallel()

	withoutToken := func(workItem *protos.WorkItem) *protos.WorkItem {
		workItem.CompletionToken = ""
		return workItem
	}

	t.Run("a failed report of a workflow's turn is not sent again: the stream is closed at once", func(t *testing.T) {
		t.Parallel()
		sidecar := startReportWorker(t, withoutToken(workflowWorkItem("wf")),
			status.Error(codes.Unavailable, "sidecar is gone"),
		)

		expectNext(t, sidecar.opened, 1, "the stream")
		expectNext(t, sidecar.reported, 1, "the report")
		expectNext(t, sidecar.closed, 1, "the close of the stream")

		// The sidecar runs the turn again on the new stream.
		expectNext(t, sidecar.opened, 2, "the new stream")
		expectNext(t, sidecar.reported, 2, "the report of the turn run again")
		expectNone(t, sidecar.closed, 250*time.Millisecond, "close of the new stream")
	})

	t.Run("a turn's result the sidecar refuses is replaced by one report of a failure", func(t *testing.T) {
		t.Parallel()
		sidecar := startReportWorker(t, withoutToken(workflowWorkItem("wf")),
			status.Error(codes.InvalidArgument, "bad result"),
		)

		expectNext(t, sidecar.opened, 1, "the stream")
		expectNext(t, sidecar.reported, 1, "the report")
		expectNext(t, sidecar.reported, 2, "the report of the failure")

		sidecar.lock.Lock()
		assert.Nil(t, sidecar.failures[0])
		require.NotNil(t, sidecar.failures[1])
		assert.Equal(t, reportRejectedErrorType, sidecar.failures[1].GetErrorType())
		sidecar.lock.Unlock()

		expectNone(t, sidecar.reported, reportRetryBase+250*time.Millisecond, "third report")
		expectNone(t, sidecar.closed, 0, "close of the stream")
		assert.Equal(t, int32(1), sidecar.streams.Load())
	})

	t.Run("a refused report of that failure is not sent again: the stream is closed at once", func(t *testing.T) {
		t.Parallel()
		sidecar := startReportWorker(t, withoutToken(workflowWorkItem("wf")),
			status.Error(codes.InvalidArgument, "bad result"),
			status.Error(codes.InvalidArgument, "bad result"),
		)

		expectNext(t, sidecar.opened, 1, "the stream")
		expectNext(t, sidecar.reported, 1, "the report")
		expectNext(t, sidecar.reported, 2, "the report of the failure")
		expectNext(t, sidecar.closed, 1, "the close of the stream")
		expectNext(t, sidecar.opened, 2, "the new stream")
		expectNext(t, sidecar.reported, 3, "the report of the turn run again")

		sidecar.lock.Lock()
		assert.Equal(t, reportRejectedErrorType, sidecar.failures[1].GetErrorType())
		assert.Nil(t, sidecar.failures[2])
		sidecar.lock.Unlock()
	})

	t.Run("a failed report of an activity is not sent again: the stream is closed at once", func(t *testing.T) {
		t.Parallel()
		sidecar := startReportWorker(t, withoutToken(activityWorkItem("act")),
			status.Error(codes.Unavailable, "sidecar is gone"),
		)

		expectNext(t, sidecar.opened, 1, "the stream")
		expectNext(t, sidecar.reported, 1, "the report")
		expectNext(t, sidecar.closed, 1, "the close of the stream")

		// The sidecar runs the activity again on the new stream.
		expectNext(t, sidecar.opened, 2, "the new stream")
		expectNext(t, sidecar.reported, 2, "the report of the activity run again")
		expectNone(t, sidecar.closed, 250*time.Millisecond, "close of the new stream")
	})

	t.Run("an activity's result the sidecar refuses is replaced by one report of a failure", func(t *testing.T) {
		t.Parallel()
		sidecar := startReportWorker(t, withoutToken(activityWorkItem("act")),
			status.Error(codes.InvalidArgument, "bad result"),
		)

		expectNext(t, sidecar.opened, 1, "the stream")
		expectNext(t, sidecar.reported, 1, "the report")
		expectNext(t, sidecar.reported, 2, "the report of the failure")

		sidecar.lock.Lock()
		assert.Nil(t, sidecar.failures[0])
		require.NotNil(t, sidecar.failures[1])
		assert.Equal(t, reportRejectedErrorType, sidecar.failures[1].GetErrorType())
		sidecar.lock.Unlock()

		expectNone(t, sidecar.reported, reportRetryBase+250*time.Millisecond, "third report")
		expectNone(t, sidecar.closed, 0, "close of the stream")
		assert.Equal(t, int32(1), sidecar.streams.Load())
	})

	t.Run("an activity's result that is too large is replaced by one report of a failure", func(t *testing.T) {
		t.Parallel()
		sidecar := startReportWorker(t, withoutToken(activityWorkItem("oversized")))

		expectNext(t, sidecar.opened, 1, "the stream")
		// The sidecar's handler never sees the report it refused.
		expectNext(t, sidecar.reported, 1, "the report of the failure")

		sidecar.lock.Lock()
		require.NotNil(t, sidecar.failures[0])
		assert.Equal(t, resultTooLargeErrorType, sidecar.failures[0].GetErrorType())
		sidecar.lock.Unlock()

		expectNone(t, sidecar.reported, reportRetryBase+250*time.Millisecond, "second report")
		expectNone(t, sidecar.closed, 0, "close of the stream")
		assert.Equal(t, int32(1), sidecar.streams.Load())
	})

	t.Run("with a completion token, a failed report of an activity is sent again", func(t *testing.T) {
		t.Parallel()
		sidecar := startReportWorker(t, activityWorkItem("act"),
			status.Error(codes.Unavailable, "sidecar is gone"),
		)

		expectNext(t, sidecar.opened, 1, "the stream")
		expectNext(t, sidecar.reported, 1, "the report")
		expectNext(t, sidecar.reported, 2, "the retried report")
		expectNone(t, sidecar.closed, 250*time.Millisecond, "close of the stream")
		assert.Equal(t, int32(1), sidecar.streams.Load())
	})
}

// A sidecar that answers the report of a workflow's turn with Aborted
// dispatches that turn again itself.
func TestReportAborted(t *testing.T) {
	t.Parallel()

	t.Run("a workflow's turn is not reported again, and the stream stays open", func(t *testing.T) {
		t.Parallel()
		sidecar := startReportWorker(t, workflowWorkItem("wf"),
			status.Error(codes.Aborted, "the turn is run again"),
		)

		expectNext(t, sidecar.opened, 1, "the stream")
		expectNext(t, sidecar.reported, 1, "the report")
		expectNone(t, sidecar.reported, reportRetryBase+250*time.Millisecond, "retry of an aborted report")
		expectNone(t, sidecar.closed, 0, "close of the stream")
		assert.Equal(t, int32(1), sidecar.streams.Load())
	})

	t.Run("an activity is reported again", func(t *testing.T) {
		t.Parallel()
		sidecar := startReportWorker(t, activityWorkItem("act"),
			status.Error(codes.Aborted, "try again"),
		)

		expectNext(t, sidecar.opened, 1, "the stream")
		expectNext(t, sidecar.reported, 1, "the report")
		expectNext(t, sidecar.reported, 2, "the retried report")
		expectNone(t, sidecar.closed, 250*time.Millisecond, "close of the stream")
		assert.Equal(t, int32(1), sidecar.streams.Load())
	})
}

// The sidecar runs the work of a closed stream again, so the worker stops
// what it still runs of it, and does not report how it ended.
func TestStreamCloseCancelsActivity(t *testing.T) {
	t.Parallel()

	sidecar := startReportWorker(t, activityWorkItem("blocks"))

	expectNext(t, sidecar.opened, 1, "the stream")
	expectSignal(t, sidecar.started, "the activity")
	sidecar.end <- struct{}{}
	expectSignal(t, sidecar.canceled, "the cancellation of the activity")

	expectNext(t, sidecar.opened, 2, "the new stream")
	expectSignal(t, sidecar.started, "the activity run again")
	expectNone(t, sidecar.reported, 500*time.Millisecond, "report of the canceled activity")
	expectNone(t, sidecar.canceled, 0, "cancellation of the activity run again")
}

// The sidecar runs the work of a closed stream again, so a work item that
// was still in the stream's buffer when it closed is not started.
func TestWorkItemOfClosedStreamIsNotStarted(t *testing.T) {
	t.Parallel()

	var started atomic.Int32
	r := task.NewTaskRegistry()
	require.NoError(t, r.AddActivityN("act", func(task.ActivityContext) (any, error) {
		started.Add(1)
		return nil, nil
	}))
	require.NoError(t, r.AddWorkflowN("wf", func(*task.WorkflowContext) (any, error) {
		started.Add(1)
		return nil, nil
	}))

	client := new(rejectingClient)
	c := &TaskHubGrpcClient{client: client, logger: backend.DefaultLogger()}
	executor := task.NewTaskExecutor(r)
	closedStream := newWorkItemStream(t.Context())
	closedStream.cancel()

	c.processActivityWorkItem(t.Context(), executor, activityWorkItem("act").GetActivityRequest(), "token", closedStream)
	c.processWorkflowWorkItem(t.Context(), executor, newWorkflowHistoryCache(c.historyCacheConfig),
		workflowWorkItem("wf").GetWorkflowRequest(), "token", closedStream)

	assert.Zero(t, started.Load())
	assert.Empty(t, client.responses)
	assert.Empty(t, client.activities)

	// The same work items on an open stream are started and reported.
	openStream := newWorkItemStream(t.Context())
	c.processActivityWorkItem(t.Context(), executor, activityWorkItem("act").GetActivityRequest(), "token", openStream)
	assert.Equal(t, int32(1), started.Load())
	assert.Len(t, client.activities, 1)
	c.processWorkflowWorkItem(t.Context(), executor, newWorkflowHistoryCache(c.historyCacheConfig),
		workflowWorkItem("wf").GetWorkflowRequest(), "token", openStream)
	assert.Equal(t, int32(2), started.Load())
	assert.NotEmpty(t, client.responses)
}

// failingReports answers the first n reports with err, the rest with OK,
// and records when each one started and how long its deadline gave it.
type failingReports struct {
	n   int
	err error
	// hang: a report it fails waits for its deadline.
	hang     bool
	started  []time.Time
	deadline []time.Duration
}

func (f *failingReports) send(ctx context.Context) error {
	f.started = append(f.started, time.Now())
	dl, _ := ctx.Deadline()
	f.deadline = append(f.deadline, time.Until(dl))
	if len(f.started) > f.n {
		return nil
	}
	if f.hang {
		<-ctx.Done()
		return status.FromContextError(ctx.Err()).Err()
	}
	return f.err
}

func TestReportRetryBudget(t *testing.T) {
	t.Parallel()

	newClient := func(budget time.Duration) *TaskHubGrpcClient {
		return &TaskHubGrpcClient{logger: backend.DefaultLogger(), reportBudget: budget}
	}
	report := func(ctx context.Context, c *TaskHubGrpcClient, opts reportOptions, f *failingReports) (*workItemStream, time.Duration) {
		stream := newWorkItemStream(t.Context())
		start := time.Now()
		c.reportResult(ctx, "task", stream, opts, &protos.ActivityResponse{}, f.send, func(string, error) {})
		return stream, time.Since(start)
	}
	unavailable := status.Error(codes.Unavailable, "sidecar is restarting")

	t.Run("the defaults", func(t *testing.T) {
		t.Parallel()
		assert.Equal(t, time.Minute, defaultReportBudget)
		assert.Equal(t, 30*time.Second, defaultReportTimeout)

		// Before the jitter.
		var delays []time.Duration
		for d := reportRetryBase; len(delays) < 8; d = nextReportRetryDelay(d) {
			delays = append(delays, d)
		}
		assert.Equal(t, []time.Duration{
			500 * time.Millisecond, time.Second, 2 * time.Second, 4 * time.Second,
			5 * time.Second, 5 * time.Second, 5 * time.Second, 5 * time.Second,
		}, delays)
	})

	t.Run("a report that fails until the budget ends closes the stream", func(t *testing.T) {
		t.Parallel()
		f := &failingReports{n: 100, err: unavailable}
		stream, took := report(t.Context(), newClient(testReportBudget), reportOptions{}, f)

		require.Len(t, f.started, attemptsInTestBudget)
		assert.GreaterOrEqual(t, f.started[1].Sub(f.started[0]), reportRetryBase*3/4)
		assert.GreaterOrEqual(t, f.started[2].Sub(f.started[1]), 2*reportRetryBase*3/4)
		assert.Less(t, took, testReportBudget)
		assert.True(t, stream.closed())
		assert.NotNil(t, stream.failedReport.Load())
	})

	t.Run("an attempt's deadline is cut to the time left in the budget", func(t *testing.T) {
		t.Parallel()
		const budget = 1500 * time.Millisecond
		f := &failingReports{n: 100, hang: true}
		c := newClient(budget)
		stream, took := report(t.Context(), c, reportOptions{}, f)

		// The first attempt hangs for the whole budget: 1.5s, not 30s.
		require.Len(t, f.started, 1)
		assert.InDelta(t, budget.Seconds(), f.deadline[0].Seconds(), 0.1)
		assert.Less(t, took, budget+time.Second)
		assert.True(t, stream.closed())
	})

	t.Run("the last attempt's deadline is cut to the time left in the budget", func(t *testing.T) {
		t.Parallel()
		const budget = 1500 * time.Millisecond
		f := &failingReports{n: 1, err: unavailable}
		c := newClient(budget)
		// The second attempt hangs.
		send := f.send
		calls := 0
		hangingSecond := func(ctx context.Context) error {
			calls++
			if calls == 2 {
				f.started = append(f.started, time.Now())
				dl, _ := ctx.Deadline()
				f.deadline = append(f.deadline, time.Until(dl))
				<-ctx.Done()
				return status.FromContextError(ctx.Err()).Err()
			}
			return send(ctx)
		}
		stream := newWorkItemStream(t.Context())
		start := time.Now()
		c.reportResult(t.Context(), "task", stream, reportOptions{}, &protos.ActivityResponse{}, hangingSecond, func(string, error) {})
		took := time.Since(start)

		// Attempt 1 at 0s, attempt 2 at about 0.5s with what is left.
		require.Len(t, f.started, 2)
		assert.InDelta(t, (budget - f.started[1].Sub(f.started[0])).Seconds(), f.deadline[1].Seconds(), 0.05)
		assert.Less(t, took, budget+500*time.Millisecond)
		assert.True(t, stream.closed())
	})

	t.Run("no retry is made with less than reportMinAttempt left of the budget", func(t *testing.T) {
		t.Parallel()
		assert.True(t, retryFits(1500*time.Millisecond, time.Second))
		assert.False(t, retryFits(1499*time.Millisecond, time.Second))
		assert.False(t, retryFits(time.Second, 2*time.Second))

		// A third attempt would start with 0 to 0.7s left, by the jitter.
		const budget = 1800 * time.Millisecond
		for range 3 {
			f := &failingReports{n: 100, err: unavailable}
			stream, _ := report(t.Context(), newClient(budget), reportOptions{}, f)
			for i, left := range f.deadline {
				assert.GreaterOrEqual(t, left, reportMinAttempt-50*time.Millisecond, "attempt %d", i+1)
			}
			assert.True(t, stream.closed())
		}
	})

	t.Run("the waits between retries are spread by a quarter either way", func(t *testing.T) {
		t.Parallel()
		for _, d := range []time.Duration{reportRetryBase, 2 * time.Second, reportRetryMaxDelay} {
			low, high := d, d
			for range 2000 {
				w := jitteredReportRetryDelay(d)
				require.GreaterOrEqual(t, w, d*3/4)
				require.LessOrEqual(t, w, d*5/4)
				low, high = min(low, w), max(high, w)
			}
			// Spread across the range, not bunched at d.
			assert.Less(t, low, d*4/5)
			assert.Greater(t, high, d*6/5)
		}
	})

	t.Run("a failure report that replaces a result gets a budget of its own", func(t *testing.T) {
		t.Parallel()
		// The result is refused only after 2s of the 2.75s budget. Had the
		// failure report the 0.75s left, it would get one attempt; with its
		// own budget it gets attemptsInTestBudget.
		var sent []time.Time
		replaced := 0
		send := func(context.Context) error {
			sent = append(sent, time.Now())
			if len(sent) == 1 {
				time.Sleep(2 * time.Second)
				return status.Error(codes.InvalidArgument, "bad result")
			}
			return unavailable
		}
		stream := newWorkItemStream(t.Context())
		newClient(testReportBudget).reportResult(t.Context(), "task", stream, reportOptions{}, &protos.ActivityResponse{},
			send, func(string, error) { replaced++ })

		assert.Equal(t, 1, replaced)
		require.Len(t, sent, 1+attemptsInTestBudget)
		assert.Greater(t, sent[len(sent)-1].Sub(sent[1]), time.Second, "retries past the first report's budget")
		assert.True(t, stream.closed())
		failure := stream.failedReport.Load()
		require.NotNil(t, failure)
		assert.WithinDuration(t, sent[0], failure.since, 10*time.Millisecond, "the stream's close dates from the first report")
	})

	t.Run("a report stops retrying once its stream is closed", func(t *testing.T) {
		t.Parallel()
		f := &failingReports{n: 100, err: unavailable}
		stream := newWorkItemStream(t.Context())
		time.AfterFunc(100*time.Millisecond, stream.cancel)
		start := time.Now()
		newClient(defaultReportBudget).reportResult(t.Context(), "task", stream, reportOptions{}, &protos.ActivityResponse{}, f.send, func(string, error) {})

		assert.Len(t, f.started, 1)
		assert.Less(t, time.Since(start), reportRetryBase)
		assert.Nil(t, stream.failedReport.Load(), "the stream closed for another reason")
	})

	t.Run("the stream records when the report that closed it was first sent", func(t *testing.T) {
		t.Parallel()
		f := &failingReports{n: 100, err: unavailable}
		stream, _ := report(t.Context(), newClient(testReportBudget), reportOptions{}, f)

		failure := stream.failedReport.Load()
		require.NotNil(t, failure)
		assert.WithinDuration(t, f.started[0], failure.since, 10*time.Millisecond)
		assert.Less(t, failure.since.Sub(stream.opened), 100*time.Millisecond)
	})

	t.Run("shutdown stops the retries", func(t *testing.T) {
		t.Parallel()
		ctx, cancel := context.WithCancel(t.Context())
		f := &failingReports{n: 100, err: unavailable}
		time.AfterFunc(100*time.Millisecond, cancel)
		stream, took := report(ctx, newClient(defaultReportBudget), reportOptions{}, f)

		assert.Len(t, f.started, 1)
		assert.Less(t, took, reportRetryBase)
		assert.Nil(t, stream.failedReport.Load(), "shutdown is not a failed report")
	})

	t.Run("a report that succeeds within the budget closes nothing", func(t *testing.T) {
		t.Parallel()
		// More failures than the three attempts the worker once made.
		f := &failingReports{n: 3, err: unavailable}
		stream, took := report(t.Context(), newClient(defaultReportBudget), reportOptions{}, f)

		require.Len(t, f.started, 4)
		assert.GreaterOrEqual(t, f.started[3].Sub(f.started[2]), 4*reportRetryBase*3/4)
		assert.GreaterOrEqual(t, took, 7*reportRetryBase*3/4)
		assert.False(t, stream.closed())
	})

	t.Run("without a completion token a report gets one attempt with the full deadline", func(t *testing.T) {
		t.Parallel()
		f := &failingReports{n: 100, err: unavailable}
		c := newClient(time.Second)
		stream, _ := report(t.Context(), c, reportOptions{once: true}, f)

		require.Len(t, f.started, 1)
		assert.InDelta(t, defaultReportTimeout.Seconds(), f.deadline[0].Seconds(), 0.5)
		assert.True(t, stream.closed())
	})
}

// Once the stream a work item arrived on is closed, the sidecar runs the work
// again, so nothing more is sent for it: neither a retry nor a failure in the
// result's place.
func TestReportOnClosedStream(t *testing.T) {
	t.Parallel()

	c := &TaskHubGrpcClient{logger: backend.DefaultLogger(), reportBudget: testReportBudget}

	refusals := map[string]error{
		"rejected":  status.Error(codes.InvalidArgument, "bad result"),
		"too large": status.Error(codes.ResourceExhausted, "grpc: received message larger than max (2000 vs. 1024)"),
	}
	for name, refusal := range refusals {
		for _, once := range []bool{true, false} {
			t.Run(fmt.Sprintf("a result %s as the stream closes is not replaced by a failure (once=%t)", name, once), func(t *testing.T) {
				t.Parallel()
				stream := newWorkItemStream(t.Context())
				sends, replaced := 0, 0
				c.reportResult(t.Context(), "task", stream, reportOptions{once: once}, &protos.ActivityResponse{},
					func(context.Context) error {
						sends++
						if sends == 1 {
							stream.cancel()
							return refusal
						}
						return nil
					}, func(string, error) { replaced++ })

				assert.Equal(t, 1, sends)
				assert.Zero(t, replaced)
				assert.Nil(t, stream.failedReport.Load(), "the stream closed for another reason")
			})
		}
	}

	t.Run("nothing is sent on a stream already closed", func(t *testing.T) {
		t.Parallel()
		stream := newWorkItemStream(t.Context())
		stream.cancel()
		sends := 0
		c.reportResult(t.Context(), "task", stream, reportOptions{}, &protos.ActivityResponse{},
			func(context.Context) error { sends++; return nil }, func(string, error) {})

		assert.Zero(t, sends)
		assert.Nil(t, stream.failedReport.Load())
	})
}

// One attempt to report a result ends when its deadline passes, and counts
// as a failed one.
func TestReportAttemptDeadline(t *testing.T) {
	t.Parallel()

	assert.Equal(t, 30*time.Second, defaultReportTimeout)

	const deadline = 100 * time.Millisecond
	c := &TaskHubGrpcClient{logger: backend.DefaultLogger(), reportTimeout: deadline}
	stream := newWorkItemStream(t.Context())
	var hung []time.Duration
	c.reportResult(t.Context(), "task", stream, reportOptions{once: true}, &protos.ActivityResponse{},
		func(ctx context.Context) error {
			start := time.Now()
			<-ctx.Done()
			hung = append(hung, time.Since(start))
			return status.FromContextError(ctx.Err()).Err()
		},
		func(string, error) {},
	)

	require.Len(t, hung, 1)
	assert.GreaterOrEqual(t, hung[0], deadline)
	assert.Less(t, hung[0], 5*time.Second)
	assert.True(t, stream.closed(), "an attempt that timed out is a failed report")
	require.NoError(t, t.Context().Err())
}

// rejectingClient rejects the first report of a workflow's turn as invalid
// and takes those that follow.
type rejectingClient struct {
	protos.TaskHubSidecarServiceClient
	responses  []*protos.WorkflowResponse
	activities []*protos.ActivityResponse
}

// CompleteActivityTask takes every activity's result.
func (c *rejectingClient) CompleteActivityTask(_ context.Context, res *protos.ActivityResponse, _ ...grpc.CallOption) (*protos.CompleteTaskResponse, error) {
	c.activities = append(c.activities, proto.Clone(res).(*protos.ActivityResponse))
	return &protos.CompleteTaskResponse{}, nil
}

func (c *rejectingClient) CompleteWorkflowTask(_ context.Context, res *protos.WorkflowResponse, _ ...grpc.CallOption) (*protos.CompleteTaskResponse, error) {
	c.responses = append(c.responses, proto.Clone(res).(*protos.WorkflowResponse))
	if len(c.responses) == 1 {
		return nil, status.Error(codes.InvalidArgument, "bad result")
	}
	return &protos.CompleteTaskResponse{}, nil
}

// A workflow that is failed because its turn could not be reported has
// ended: its history must not stay in the cache.
func TestReportResultFailureForgetsHistory(t *testing.T) {
	t.Parallel()

	r := task.NewTaskRegistry()
	require.NoError(t, r.AddWorkflowN("wf", func(ctx *task.WorkflowContext) (any, error) {
		return nil, ctx.WaitForSingleEvent("never", -1).Await(nil)
	}))

	client := new(rejectingClient)
	c := &TaskHubGrpcClient{client: client, logger: backend.DefaultLogger()}
	cache := newWorkflowHistoryCache(c.historyCacheConfig)
	req := workflowWorkItem("wf").GetWorkflowRequest()
	req.PastEvents, req.NewEvents = req.GetNewEvents()[:1], req.GetNewEvents()[1:]

	cache.noteDispatch("abc", "token")
	c.processWorkflowWorkItem(t.Context(), task.NewTaskExecutor(r), cache, req, "token", newWorkItemStream(t.Context()))

	require.Len(t, client.responses, 2)
	require.Len(t, client.responses[0].GetActions(), 1)
	assert.Nil(t, client.responses[0].GetActions()[0].GetCompleteWorkflow(), "the turn itself does not end the workflow")
	assert.Equal(t, reportRejectedErrorType, client.responses[1].GetActions()[0].GetCompleteWorkflow().GetFailureDetails().GetErrorType())

	_, cached := cache.get("abc")
	assert.False(t, cached)
	_, dispatched := cache.latestTokens.Load(api.InstanceID("abc"))
	assert.False(t, dispatched)
}

// A client that was not made by NewTaskHubGrpcClient has no report timeout
// set. Its reports must not time out at once.
func TestReportResultDefaultTimeout(t *testing.T) {
	t.Parallel()

	c := &TaskHubGrpcClient{logger: backend.DefaultLogger()}
	calls := 0
	c.reportResult(t.Context(), "task", newWorkItemStream(t.Context()), reportOptions{}, &protos.ActivityResponse{},
		func(ctx context.Context) error {
			calls++
			deadline, ok := ctx.Deadline()
			require.True(t, ok)
			assert.Greater(t, time.Until(deadline), defaultReportTimeout-5*time.Second)
			return ctx.Err()
		},
		func(string, error) {},
	)
	assert.Equal(t, 1, calls)
}

func TestIsMessageTooLargeError(t *testing.T) {
	t.Parallel()

	tooLarge := []string{
		"trying to send message larger than max (5000000 vs. 4194304)",
		"grpc: received message larger than max (5000000 vs. 4194304)",
		"grpc: received message after decompression larger than max 4194304",
	}
	for _, msg := range tooLarge {
		assert.True(t, isMessageTooLargeError(status.Error(codes.ResourceExhausted, msg)), msg)
	}

	assert.False(t, isMessageTooLargeError(status.Error(codes.ResourceExhausted, "too many requests")))
	assert.False(t, isMessageTooLargeError(status.Error(codes.Internal, "larger than max")))
	assert.False(t, isMessageTooLargeError(errors.New("larger than max")))
}

func TestReportResetBackoff(t *testing.T) {
	t.Parallel()

	const base = time.Second
	between := func(t *testing.T, got, low, high time.Duration) {
		t.Helper()
		assert.GreaterOrEqual(t, got, low)
		assert.LessOrEqual(t, got, high)
	}

	t.Run("the wait doubles with every close in a row, up to the cap", func(t *testing.T) {
		t.Parallel()
		b := reportResetBackoff{base: base, calm: defaultReportResetCalm}
		between(t, b.next(0), 500*time.Millisecond, time.Second)
		between(t, b.next(0), time.Second, 2*time.Second)
		between(t, b.next(0), 2*time.Second, 4*time.Second)
		between(t, b.next(0), 4*time.Second, 8*time.Second)
		between(t, b.next(0), 8*time.Second, 16*time.Second)
		for range 100 {
			between(t, b.next(0), reportResetMaxBackoff/2, reportResetMaxBackoff)
		}
	})

	t.Run("the wait starts over after a stream that stayed open", func(t *testing.T) {
		t.Parallel()
		b := reportResetBackoff{base: base, calm: defaultReportResetCalm}
		for range 4 {
			b.next(defaultReportResetCalm - time.Second)
		}
		between(t, b.next(defaultReportResetCalm), 500*time.Millisecond, time.Second)
		between(t, b.next(0), time.Second, 2*time.Second)
	})

	t.Run("the wait starts over after a stream that ended for another reason", func(t *testing.T) {
		t.Parallel()
		b := reportResetBackoff{base: base, calm: defaultReportResetCalm}
		for range 4 {
			b.next(0)
		}
		b.clear()
		between(t, b.next(0), 500*time.Millisecond, time.Second)
	})
}

// The wait before the stream that follows one closed for a failed report
// starts over, through the listener, after a stream that worked for the calm
// period before its report failed, and after a stream that ended for another
// reason.
func TestReportResetBackoffStartsOver(t *testing.T) {
	t.Parallel()

	const base = 200 * time.Millisecond
	failing := slices.Repeat([]error{status.Error(codes.Internal, "cannot take this result")}, attemptsInTestBudget)
	// waitAfter is how long the worker waited after the last attempt on
	// stream n (from 1) before it opened the next stream. Without the start
	// over, the third close in a row waits at least 2*base.
	waitAfter := func(sidecar *reportSidecar, n int, lastReport int) time.Duration {
		sidecar.lock.Lock()
		defer sidecar.lock.Unlock()
		return sidecar.openedAt[n].Sub(sidecar.reportedAt[lastReport-1])
	}

	t.Run("after a stream that worked for the calm period", func(t *testing.T) {
		t.Parallel()
		const calm = 500 * time.Millisecond
		sidecar := startReportWorkerWith(t,
			func(c *TaskHubGrpcClient) {
				c.reportResetBackoff = base
				c.reportResetCalm = calm
			},
			activityWorkItem("act"),
			slices.Concat(failing, failing, failing)...,
		)
		sidecar.lock.Lock()
		sidecar.hold[3] = calm + 100*time.Millisecond
		sidecar.lock.Unlock()

		for n := int32(1); n <= 3; n++ {
			expectNext(t, sidecar.opened, n, "the stream")
			expectNext(t, sidecar.closed, n, "the close of the stream")
		}
		expectNext(t, sidecar.opened, 4, "the stream after the third close")

		assert.Less(t, waitAfter(sidecar, 3, 3*attemptsInTestBudget), 2*base)
	})

	t.Run("after a stream that ended for another reason", func(t *testing.T) {
		t.Parallel()
		// Streams 1 and 2 close for the failed report, stream 3 takes it and
		// is then ended by the sidecar, stream 4 closes for the failed report.
		sidecar := startReportWorkerWith(t,
			func(c *TaskHubGrpcClient) { c.reportResetBackoff = base },
			activityWorkItem("act"),
			slices.Concat(failing, failing, []error{nil}, failing)...,
		)

		for n := int32(1); n <= 2; n++ {
			expectNext(t, sidecar.opened, n, "the stream")
			expectNext(t, sidecar.closed, n, "the close of the stream")
		}
		expectNext(t, sidecar.opened, 3, "the third stream")
		for n := int32(1); n <= 2*attemptsInTestBudget+1; n++ {
			expectNext(t, sidecar.reported, n, "the report")
		}
		sidecar.end <- struct{}{}
		expectNext(t, sidecar.closed, 3, "the end of the third stream")
		expectNext(t, sidecar.opened, 4, "the fourth stream")
		expectNext(t, sidecar.closed, 4, "the close of the fourth stream")
		expectNext(t, sidecar.opened, 5, "the stream after it")

		assert.Less(t, waitAfter(sidecar, 4, 3*attemptsInTestBudget+1), 2*base)
	})
}

// Which errors of a report drop the result, which fail the task in its
// place, and which are retried.
func TestReportErrorClasses(t *testing.T) {
	t.Parallel()

	const (
		drop  = "drop"
		fail  = "fail"
		retry = "retry"
	)
	classes := map[codes.Code]string{
		codes.NotFound:      drop,
		codes.AlreadyExists: drop,

		codes.InvalidArgument: fail,
		codes.OutOfRange:      fail,

		codes.Unavailable:        retry,
		codes.Aborted:            retry,
		codes.DeadlineExceeded:   retry,
		codes.Internal:           retry,
		codes.Unknown:            retry,
		codes.Canceled:           retry,
		codes.Unauthenticated:    retry,
		codes.PermissionDenied:   retry,
		codes.FailedPrecondition: retry,
		codes.Unimplemented:      retry,
		codes.DataLoss:           retry,
		// A rate limit. See TestIsMessageTooLargeError for a size limit.
		codes.ResourceExhausted: retry,
	}
	classOf := func(err error) string {
		errorType, reason := resultAtFault(&protos.ActivityResponse{}, err)
		switch {
		case reason != nil:
			assert.Equal(t, reportRejectedErrorType, errorType)
			return fail
		case isGoneReportError(err):
			return drop
		default:
			return retry
		}
	}
	for code, want := range classes {
		assert.Equal(t, want, classOf(status.Error(code, "failed")), code.String())
	}
	assert.Equal(t, retry, classOf(errors.New("not a gRPC status")))

	errorType, reason := resultAtFault(&protos.ActivityResponse{},
		status.Error(codes.ResourceExhausted, "grpc: received message larger than max (5 vs. 4)"))
	assert.Equal(t, resultTooLargeErrorType, errorType)
	require.ErrorContains(t, reason, "(5 vs. 4)")

	errorType, reason = resultAtFault(&protos.ActivityResponse{InstanceId: "not text: \xff"},
		status.Error(codes.Internal, "failed"))
	assert.Equal(t, unsendableResultErrorType, errorType)
	require.ErrorContains(t, reason, "UTF-8")
}
