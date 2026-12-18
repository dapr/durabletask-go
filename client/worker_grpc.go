package client

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"strings"
	"sync/atomic"
	"time"

	"github.com/cenkalti/backoff/v4"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/dapr/durabletask-go/api"
	"github.com/dapr/durabletask-go/api/helpers"
	"github.com/dapr/durabletask-go/api/protos"
	"github.com/dapr/durabletask-go/backend"
	"github.com/dapr/durabletask-go/task"
)

type workItemsStream interface {
	Recv() (*protos.WorkItem, error)
}

const keepaliveInterval = 30 * time.Second
const keepaliveTimeout = 5 * time.Second

// A report that failed is sent again after reportRetryBase, then after twice
// as long each time, up to reportRetryMaxDelay, until defaultReportBudget
// has passed since its first attempt started. That rides out a sidecar
// that restarts, a load balancer that fails over, or a placement round,
// each of which takes seconds: giving up closes the stream, which runs
// every work item in flight on it again. Each wait is spread by up to a
// quarter either way, so that the reports that failed at the same moment
// (a sidecar that restarts) are not all sent again at the same moment.
//
// defaultReportTimeout bounds one attempt, so a report that hangs counts as
// a failed one. It is well above the time a sidecar may hold a report while
// it waits to hand the result over.
//
// No retry is made that would have less than reportMinAttempt left of the
// budget: it could only fail.
const (
	reportRetryBase      = 500 * time.Millisecond
	reportRetryMaxDelay  = 5 * time.Second
	reportMinAttempt     = 500 * time.Millisecond
	defaultReportBudget  = time.Minute
	defaultReportTimeout = 30 * time.Second
)

func nextReportRetryDelay(d time.Duration) time.Duration {
	return min(2*d, reportRetryMaxDelay)
}

func jitteredReportRetryDelay(d time.Duration) time.Duration {
	return d*3/4 + rand.N(d/2+1)
}

// retryFits says whether a retry after wait leaves at least
// reportMinAttempt of the left budget for its attempt.
func retryFits(left, wait time.Duration) bool {
	return left-wait >= reportMinAttempt
}

// After a stream is closed for a failed report, the worker waits before it
// opens the next one: about defaultReportResetBackoff the first time, twice
// as long for every such close that follows, up to reportResetMaxBackoff. A
// sidecar that fails the report of one result every time would otherwise
// have the work run again, and every other work item of the stream canceled,
// in a tight loop. The wait starts over once a stream has worked for
// defaultReportResetCalm before the report that closed it was first sent,
// or when a stream ends for another reason.
const (
	defaultReportResetBackoff = time.Second
	reportResetMaxBackoff     = 30 * time.Second
	defaultReportResetCalm    = time.Minute
)

// workItemStream is one GetWorkItems stream, as the work items that arrived
// on it see it.
type workItemStream struct {
	// ctx ends when the stream is closed, by either side. The work that
	// arrived on the stream runs on it: the sidecar runs the pending work of
	// a closed stream again, so what is still running here is canceled.
	ctx context.Context
	// cancel closes the stream. The listener then opens a new one.
	cancel context.CancelFunc
	opened time.Time
	// failedReport is the first report whose failure closed the stream, if
	// one did.
	failedReport atomic.Pointer[failedReport]
}

type failedReport struct {
	err error
	// since is when the report was first sent.
	since time.Time
}

func newWorkItemStream(ctx context.Context) *workItemStream {
	ctx, cancel := context.WithCancel(ctx)
	return &workItemStream{ctx: ctx, cancel: cancel, opened: time.Now()}
}

// closed says whether the stream was closed. The sidecar runs the pending
// work of a closed stream again, so work that has not ended by then is not
// reported: what it returns may be the mark of its cancellation (an error,
// or a partial result), and a sidecar that has not yet seen the stream
// close, or that matches a report by its instance alone, would record it.
func (s *workItemStream) closed() bool {
	return s.ctx.Err() != nil
}

// closeForFailedReport closes the stream because a result, first sent at
// since, could not be reported, so that the sidecar runs the stream's
// pending work again.
func (s *workItemStream) closeForFailedReport(err error, since time.Time) {
	s.failedReport.CompareAndSwap(nil, &failedReport{err: err, since: since})
	s.cancel()
}

// reportResetBackoff works out how long to wait before opening a stream
// after one was closed for a failed report.
type reportResetBackoff struct {
	base time.Duration
	calm time.Duration
	// resets counts the streams in a row closed for a failed report.
	resets int
}

// next is called when a stream was closed for a failed report, worked is
// how long it was open before that report was first sent. Not how long it
// was open in all: a failing report keeps a stream open for its whole
// retry budget. It returns the wait before the next stream is opened:
// between half of and all of base doubled once for every such close before
// this one, capped at reportResetMaxBackoff.
func (b *reportResetBackoff) next(worked time.Duration) time.Duration {
	if worked >= b.calm {
		b.resets = 0
	}
	b.resets++
	d := b.base
	for i := 1; i < b.resets && d < reportResetMaxBackoff; i++ {
		d *= 2
	}
	d = min(d, reportResetMaxBackoff)
	return d/2 + rand.N(d/2+1)
}

func (b *reportResetBackoff) clear() {
	b.resets = 0
}

func (c *TaskHubGrpcClient) startKeepaliveLoop(ctx context.Context) context.CancelFunc {
	ctx, cancel := context.WithCancel(ctx)
	go func() {
		ticker := time.NewTicker(keepaliveInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				callCtx, callCancel := context.WithTimeout(ctx, keepaliveTimeout)
				_, err := c.client.Hello(callCtx, &emptypb.Empty{})
				callCancel()
				if err != nil && ctx.Err() == nil {
					c.logger.Debugf("keepalive failed: %v", err)
				}
			}
		}
	}()
	return cancel
}

func (c *TaskHubGrpcClient) StartWorkItemListener(ctx context.Context, r *task.TaskRegistry) error {
	executor := task.NewTaskExecutorWithLogger(r, c.logger)

	var stream workItemsStream
	// current is the open GetWorkItems stream. A work item that cannot
	// reconstruct its history, or cannot report its result, closes the stream
	// it arrived on to force a reconnect: the sidecar then cancels the
	// stream's pending work and runs it again.
	var current *workItemStream

	// historyCache retains each instance's committed history between turns so the
	// sidecar can send only the delta (see WORKER_CAPABILITY_STATEFUL_HISTORY).
	// Its lifetime is the stream: on reconnect the sidecar drops the old stream's
	// warm state, so we start cold to stay in sync (a stale entry would be safely
	// overwritten by the next full send anyway). A janitor reclaims idle entries
	// for the lifetime of this listener.
	historyCache := newWorkflowHistoryCache(c.historyCacheConfig)
	if c.statefulHistoryEnabled() {
		go historyCache.runJanitor(ctx)
	}

	initStream := func() error {
		_, err := c.client.Hello(ctx, &emptypb.Empty{})
		if err != nil {
			return fmt.Errorf("failed to connect to task hub service: %w", err)
		}

		req := protos.GetWorkItemsRequest{
			Capabilities: []protos.WorkerCapability{
				protos.WorkerCapability_WORKER_CAPABILITY_HEALTH_PING,
				// Every work item runs on its own goroutine, so a
				// CompleteActivityTask that waits never holds up a workflow.
				protos.WorkerCapability_WORKER_CAPABILITY_ACTIVITY_COMPLETION_WAITS_FOR_SAVE,
			},
		}
		if c.statefulHistoryEnabled() {
			req.Capabilities = append(req.Capabilities,
				protos.WorkerCapability_WORKER_CAPABILITY_STATEFUL_HISTORY,
			)
		}

		// Give this stream its own cancelable context (a child of the listener's
		// ctx) so an individual work item can tear it down without stopping the
		// listener. Release any prior stream's context first.
		if current != nil {
			current.cancel()
		}
		next := newWorkItemStream(ctx)

		// The sidecar bounds the work items it sends (daprd: its max body
		// size, which applications raise for large payloads). gRPC's 4MB
		// default receive limit would reject anything larger and drop the
		// stream on every redelivery, stalling every workflow on this worker.
		stream, err = c.client.GetWorkItems(next.ctx, &req, grpc.MaxCallRecvMsgSize(math.MaxInt32))
		if err != nil {
			next.cancel()
			return fmt.Errorf("failed to get work item stream: %w", err)
		}
		current = next
		historyCache.reset()
		return nil
	}

	c.logger.Infof("connecting work item listener stream")
	err := initStream()
	if err != nil {
		return err
	}

	go func() {
		c.logger.Info("starting background processor")
		cancelKeepalive := c.startKeepaliveLoop(ctx)
		defer func() {
			cancelKeepalive()
			c.logger.Info("stopping background processor")
			// We must use a background context here as the stream's context is likely canceled
			shutdownErr := executor.Shutdown(context.Background())
			if shutdownErr != nil {
				c.logger.Warnf("error while shutting down background processor: %v", shutdownErr)
			}
		}()
		resetBackoff := reportResetBackoff{base: c.reportResetBackoff, calm: c.reportResetCalm}
		if resetBackoff.base <= 0 {
			resetBackoff.base = defaultReportResetBackoff
		}
		if resetBackoff.calm <= 0 {
			resetBackoff.calm = defaultReportResetCalm
		}
		for {
			workItem, err := stream.Recv()

			if err != nil {
				// user wants to stop the listener
				if ctx.Err() != nil {
					c.logger.Infof("stopping background processor: %v", err)
					return
				}

				// The stream is over: cancel the work that arrived on it,
				// which the sidecar runs again, before reconnecting.
				current.cancel()

				retriable := false

				c.logger.Errorf("background processor received stream error: %v", err)

				if errors.Is(err, io.EOF) {
					retriable = true
				} else if grpcStatus, ok := status.FromError(err); ok {
					c.logger.Warnf("received grpc error code %v", grpcStatus.Code().String())
					switch grpcStatus.Code() {
					case codes.Unavailable, codes.Canceled:
						retriable = true
					default:
						retriable = true
					}
				}

				if !retriable {
					c.logger.Infof("stopping background processor, non retriable error: %v", err)
					return
				}

				if failure := current.failedReport.Load(); failure != nil {
					delay := resetBackoff.next(failure.since.Sub(current.opened))
					c.logger.Warnf("work item stream closed after a failed report (%d in a row), reconnecting in %v: %v", resetBackoff.resets, delay, failure.err)
					select {
					case <-ctx.Done():
						c.logger.Infof("stopping background processor: %v", ctx.Err())
						return
					case <-time.After(delay):
					}
				} else {
					resetBackoff.clear()
				}

				err = backoff.Retry(
					func() error {
						// user wants to stop the listener
						if ctx.Err() != nil {
							return backoff.Permanent(ctx.Err())
						}

						c.logger.Infof("reconnecting work item listener stream")
						streamErr := initStream()
						if streamErr != nil {
							c.logger.Errorf("error initializing work item listener stream %v", streamErr)
							return streamErr
						}
						return nil
					},
					// retry forever since we don't have a way of asynchronously return errors to the user
					newInfiniteRetries(),
				)
				if err != nil {
					c.logger.Infof("stopping background processor, unable to reconnect stream: %v", err)
					return
				}
				c.logger.Infof("successfully reconnected work item listener stream...")
				cancelKeepalive()
				cancelKeepalive = c.startKeepaliveLoop(ctx)
				// continue iterating
				continue
			}

			if orchReq := workItem.GetWorkflowRequest(); orchReq != nil {
				// Capture this stream so the handler tears down the stream it
				// arrived on, not a later reconnected one.
				arrivedOn := current
				if c.statefulHistoryEnabled() {
					historyCache.noteDispatch(api.InstanceID(orchReq.GetInstanceId()), workItem.GetCompletionToken())
				}
				go c.processWorkflowWorkItem(ctx, executor, historyCache, orchReq, workItem.GetCompletionToken(), arrivedOn)
			} else if actReq := workItem.GetActivityRequest(); actReq != nil {
				go c.processActivityWorkItem(ctx, executor, actReq, workItem.GetCompletionToken(), current)
			} else if workItem.GetHealthPing() != nil {
				continue
			} else {
				c.logger.Warnf("received unknown work item type: %v", workItem)
			}
		}
	}()
	return nil
}

func (c *TaskHubGrpcClient) processWorkflowWorkItem(
	ctx context.Context,
	executor backend.Executor,
	historyCache *workflowHistoryCache,
	workItem *protos.WorkflowRequest,
	completionToken string,
	arrivedOn *workItemStream,
) {
	iid := api.InstanceID(workItem.InstanceId)
	if arrivedOn.closed() {
		return
	}

	// Reconstruct the full committed history. When the sidecar sent a delta
	// (cachedHistory), prepend the prefix we cached from the previous turn; on a
	// cache miss, recover the full history via the GetInstanceHistory RPC.
	pastEvents, err := c.resolveWorkflowHistory(arrivedOn.ctx, historyCache, workItem)
	if err != nil {
		// The cache-miss fallback fetch failed. There is no per-item NACK in the
		// protocol, so tear down this stream to force a reconnect: the sidecar's
		// disconnect handler cancels this still-pending task (CancelWorkflowTask)
		// and the backend redelivers it promptly, rather than waiting for the
		// work item's lease to expire. The retried turn is a full-history send on
		// the fresh (cold) stream, which needs no cache. This also redelivers the
		// stream's other in-flight tasks, which is acceptable for this rare path
		// (the fetch almost only fails when the connection is already gone).
		if arrivedOn.closed() {
			return
		}
		c.logger.Errorf("%s: failed to resolve workflow history, resetting stream: %v", iid, err)
		arrivedOn.cancel()
		return
	}

	opts := backend.ExecuteOptions{
		PropagatedHistory: workItem.GetPropagatedHistory(),
	}
	results, err := executor.ExecuteWorkflow(arrivedOn.ctx, iid, pastEvents, workItem.NewEvents, opts)
	if arrivedOn.closed() {
		c.logger.Infof("%s: work item stream closed while the workflow task ran, not reporting it: the sidecar runs it again", iid)
		return
	}

	// Refresh the cache so the next turn can be served as a delta. The cached
	// prefix is exactly the committed history we just replayed (never the
	// not-yet-committed NewEvents). Drop it once the instance completes or
	// continues-as-new, since its history no longer extends this prefix. Skipped
	// entirely when the stateful-history optimization is disabled, and skipped
	// when this dispatch has been superseded: the sidecar discards a stale
	// handler's RESPONSE by completion token, but the cache write below would
	// otherwise overwrite the newer dispatch's prefix and poison the next
	// delta reconstruction.
	if err == nil && c.statefulHistoryEnabled() && historyCache.isLatestDispatch(iid, completionToken) {
		if workflowHistoryReset(results) {
			historyCache.delete(iid)
			historyCache.forgetDispatch(iid)
		} else {
			historyCache.put(iid, pastEvents)
		}
	}

	// Echo the dispatch's completion token so the sidecar can correlate this
	// response with the dispatch that requested it and discard stale or
	// duplicate deliveries.
	resp := protos.WorkflowResponse{InstanceId: workItem.InstanceId, CompletionToken: completionToken}
	if err != nil {
		// NOTE: At the time of writing, there's no known case where this error is returned.
		//       We add error handling here anyways, just in case.
		resp.Actions = []*protos.WorkflowAction{
			{
				Id: -1,
				WorkflowActionType: &protos.WorkflowAction_CompleteWorkflow{
					CompleteWorkflow: &protos.CompleteWorkflowAction{
						WorkflowStatus: protos.OrchestrationStatus_ORCHESTRATION_STATUS_FAILED,
						Result:         wrapperspb.String("An internal error occurred while executing the orchestration."),
						FailureDetails: &protos.TaskFailureDetails{
							ErrorType:    fmt.Sprintf("%T", err),
							ErrorMessage: err.Error(),
						},
					},
				},
			},
		}
	} else {
		resp.Actions = results.Actions
		resp.CustomStatus = results.GetCustomStatus()
		resp.Version = results.GetVersion()
	}

	// See reportOptions.once. A sidecar that answers Aborted dispatches the
	// turn again itself.
	turn := reportOptions{once: completionToken == "", abortedIsFinal: true}
	c.reportResult(ctx, fmt.Sprintf("workflow task of '%s'", iid), arrivedOn, turn, &resp, func(ctx context.Context) error {
		_, err := c.client.CompleteWorkflowTask(ctx, &resp)
		return err
	}, func(errorType string, reason error) {
		// The workflow ends here, so its history is of no more use. Only
		// what the sidecar gave is kept: anything else may be what cannot
		// be reported.
		if c.statefulHistoryEnabled() && historyCache.isLatestDispatch(iid, completionToken) {
			historyCache.delete(iid)
			historyCache.forgetDispatch(iid)
		}
		resp.CustomStatus = nil
		resp.Version = nil
		resp.Actions = []*protos.WorkflowAction{
			{
				Id: -1,
				WorkflowActionType: &protos.WorkflowAction_CompleteWorkflow{
					CompleteWorkflow: &protos.CompleteWorkflowAction{
						WorkflowStatus: protos.OrchestrationStatus_ORCHESTRATION_STATUS_FAILED,
						FailureDetails: &protos.TaskFailureDetails{
							ErrorType:    errorType,
							ErrorMessage: reason.Error(),
						},
					},
				},
			},
		}
	})
}

func (c *TaskHubGrpcClient) processActivityWorkItem(
	ctx context.Context,
	executor backend.Executor,
	req *protos.ActivityRequest,
	completionToken string,
	arrivedOn *workItemStream,
) {
	if arrivedOn.closed() {
		return
	}
	opts := backend.ExecuteOptions{
		PropagatedHistory: req.GetPropagatedHistory(),
	}
	var ptc *protos.TraceContext = req.ParentTraceContext
	// The activity runs on its stream's context. Its result is reported on
	// the listener's, so that an attempt in flight is not cut short when the
	// stream closes; no retry follows it (see reportResult).
	runCtx, err := helpers.ContextFromTraceContext(arrivedOn.ctx, ptc)
	if err != nil {
		c.logger.Warnf("%s: failed to parse trace context: %v", req.Name, err)
	}
	ctx, _ = helpers.ContextFromTraceContext(ctx, ptc)

	event := &protos.HistoryEvent{
		EventId:   req.TaskId,
		Timestamp: timestamppb.New(time.Now()),
		EventType: &protos.HistoryEvent_TaskScheduled{
			TaskScheduled: &protos.TaskScheduledEvent{
				Name:               req.Name,
				Version:            req.Version,
				Input:              req.Input,
				TaskExecutionId:    req.TaskExecutionId,
				ParentTraceContext: ptc,
			},
		},
	}
	result, err := executor.ExecuteActivity(runCtx, api.InstanceID(req.WorkflowInstance.InstanceId), event, opts)
	if arrivedOn.closed() {
		c.logger.Infof("%s: work item stream closed while activity '%s#%d' ran, not reporting it: the sidecar runs it again", req.WorkflowInstance.InstanceId, req.Name, req.TaskId)
		return
	}

	resp := protos.ActivityResponse{InstanceId: req.WorkflowInstance.InstanceId, TaskId: req.TaskId, CompletionToken: completionToken}
	if err != nil {
		resp.FailureDetails = &protos.TaskFailureDetails{
			ErrorType:    fmt.Sprintf("%T", err),
			ErrorMessage: err.Error(),
		}
	} else if tc := result.GetTaskCompleted(); tc != nil {
		resp.Result = tc.Result
	} else if tf := result.GetTaskFailed(); tf != nil {
		resp.FailureDetails = tf.FailureDetails
	} else {
		resp.FailureDetails = &protos.TaskFailureDetails{
			ErrorType:    "UnknownTaskResult",
			ErrorMessage: "Unknown task result",
		}
	}

	what := fmt.Sprintf("activity task '%s#%d' of '%s'", req.Name, req.TaskId, req.WorkflowInstance.InstanceId)
	c.reportResult(ctx, what, arrivedOn, reportOptions{once: completionToken == ""}, &resp, func(ctx context.Context) error {
		_, err := c.client.CompleteActivityTask(ctx, &resp)
		return err
	}, func(errorType string, reason error) {
		resp.Result = nil
		resp.FailureDetails = &protos.TaskFailureDetails{
			ErrorType:    errorType,
			ErrorMessage: reason.Error(),
		}
	})
}

// The error types of the failure reported in place of a result that cannot
// be encoded, that is larger than a message may be, and that the sidecar
// rejected as invalid.
const (
	unsendableResultErrorType = "UnsendableResult"
	resultTooLargeErrorType   = "ResultTooLarge"
	reportRejectedErrorType   = "ReportRejected"
)

// reportOptions is how the report of one kind of work item differs from the
// rule of reportResult.
type reportOptions struct {
	// once: a report that failed is not sent again. The stream is closed at
	// once, so that the sidecar runs the work again. It is set for a work
	// item without a completion token: its sidecar matches a report by the
	// instance alone (a workflow's turn) or by instance and task ID (an
	// activity, whose task ID a workflow that continues as new uses again).
	// A report sent again after it was in fact taken could then be taken
	// for the next turn, or for the next activity with that ID.
	once bool
	// abortedIsFinal: after an Aborted answer the sidecar runs the work
	// again by itself, so the report is neither sent again nor is the
	// stream closed.
	abortedIsFinal bool
}

// reportResult sends a work item's result to the sidecar. The sidecar that
// dispatched the work item waits for the result for as long as the stream the
// work item arrived on stays open, and the report may be served by another
// sidecar, so a result that is dropped here leaves the workflow waiting
// forever. A report that keeps failing, or hanging past reportTimeout,
// therefore closes that stream (arrivedOn): the dispatching sidecar cancels
// the work and runs it again. This holds for every error but two kinds.
//
// A report for a task or workflow that is gone (isGoneReportError) is
// dropped: nothing waits for it.
//
// A result that is itself at fault (resultAtFault: too large, rejected as
// invalid, or impossible to encode) is not taken however often the work is
// run again. fail is then called once to turn resp into a failure, which is
// reported in its place like any other result.
//
// Once the stream is closed, nothing more is sent, neither a retry nor a
// failure in the result's place: the sidecar runs the work again, and one
// that matches reports without a completion token could take it for the
// result of that new run. An attempt in flight when the stream closes runs
// to its end.
func (c *TaskHubGrpcClient) reportResult(
	ctx context.Context,
	what string,
	arrivedOn *workItemStream,
	opts reportOptions,
	resp proto.Message,
	send func(context.Context) error,
	fail func(errorType string, reason error),
) {
	timeout := c.reportTimeout
	if timeout <= 0 {
		timeout = defaultReportTimeout
	}
	budget := c.reportBudget
	if budget <= 0 {
		budget = defaultReportBudget
	}
	failed := false
	first := time.Now()
	start := first
	calls := 0
	delay := reportRetryBase
	for attempt := 1; ; attempt++ {
		if arrivedOn.closed() {
			c.logger.Warnf("not completing %s, whose work item stream is closed: the sidecar runs it again", what)
			return
		}
		calls++
		attemptTimeout := timeout
		if !opts.once {
			attemptTimeout = min(timeout, time.Until(start.Add(budget)))
		}
		sendCtx, cancel := context.WithTimeout(ctx, attemptTimeout)
		err := send(sendCtx)
		cancel()
		if err == nil {
			return
		}
		if ctx.Err() != nil {
			c.logger.Warnf("failed to complete %s: context canceled", what)
			return
		}
		if arrivedOn.closed() {
			c.logger.Warnf("failed to complete %s, whose work item stream is closed: the sidecar runs it again: %v", what, err)
			return
		}
		if !failed {
			if errorType, reason := resultAtFault(resp, err); reason != nil {
				c.logger.Errorf("the result of %s cannot be reported, reporting it as failed: %v", what, reason)
				fail(errorType, reason)
				failed = true
				// The failure is a report of its own, with a budget of its own.
				attempt = 0
				start = time.Now()
				delay = reportRetryBase
				continue
			}
		}
		if isGoneReportError(err) {
			c.logger.Warnf("failed to complete %s, which the sidecar no longer waits for: %v", what, err)
			return
		}
		if opts.abortedIsFinal && status.Code(err) == codes.Aborted {
			c.logger.Warnf("failed to complete %s, which the sidecar runs again: %v", what, err)
			return
		}
		wait := jitteredReportRetryDelay(delay)
		if opts.once || !retryFits(time.Until(start.Add(budget)), wait) {
			replaced := ""
			if failed {
				replaced = ", its result replaced by a failure"
			}
			c.logger.Errorf("failed to complete %s after %d attempts in %v%s, resetting stream: %v",
				what, calls, time.Since(first).Round(time.Millisecond), replaced, err)
			arrivedOn.closeForFailedReport(err, first)
			return
		}
		c.logger.Warnf("failed to complete %s (attempt %d), retrying in %v: %v", what, attempt, wait.Round(time.Millisecond), err)
		select {
		case <-ctx.Done():
			c.logger.Warnf("failed to complete %s: context canceled", what)
			return
		case <-arrivedOn.ctx.Done():
			if ctx.Err() == nil {
				c.logger.Warnf("failed to complete %s, whose work item stream is closed: the sidecar runs it again", what)
			}
			return
		case <-time.After(wait):
		}
		delay = nextReportRetryDelay(delay)
	}
}

// isGoneReportError says whether the sidecar refused a report because the
// task or its workflow no longer exists. Nothing waits for that result, so
// it is dropped. Every other error may leave a workflow waiting.
//
// The backends in this repository answer a task they do not hold with a
// plain error (codes.Unknown), which is retried: behind a load balancer,
// another sidecar may hold the task and wait for its result.
func isGoneReportError(err error) bool {
	switch status.Code(err) {
	case codes.NotFound, codes.AlreadyExists:
		return true
	default:
		return false
	}
}

// resultAtFault says whether a report failed because of the result it
// carries (resp), which neither sending it again nor running the work again
// can change. It returns the error type and the reason of the failure to
// report in the result's place, or a nil reason when the result is not at
// fault.
func resultAtFault(resp proto.Message, err error) (errorType string, reason error) {
	s := status.Convert(err)
	switch {
	case isMessageTooLargeError(err):
		return resultTooLargeErrorType, fmt.Errorf("the task's response is too large to send: %s", s.Message())
	case s.Code() == codes.InvalidArgument, s.Code() == codes.OutOfRange:
		return reportRejectedErrorType, fmt.Errorf("the sidecar rejected the task's response: %s: %s", s.Code(), s.Message())
	case s.Code() == codes.Internal:
		// gRPC answers Internal when it cannot encode a message, and for
		// much else.
		if _, encodeErr := proto.Marshal(resp); encodeErr != nil {
			return unsendableResultErrorType, fmt.Errorf("the task's response could not be encoded: %w", encodeErr)
		}
	}
	return "", nil
}

// isMessageTooLargeError says whether a report failed because it is larger
// than a message may be. gRPC has no code of its own for this: it answers
// ResourceExhausted, as a rate limit does (which is retried), so the two
// are told apart by gRPC's own message. grpc-go words it as
// "trying to send message larger than max (%d vs. %d)" on the sending side
// (stream.go) and "grpc: received message larger than max (%d vs. %d)" on
// the receiving side (rpc_util.go), with variants for a compressed message
// that all hold "larger than max".
func isMessageTooLargeError(err error) bool {
	s := status.Convert(err)
	return s.Code() == codes.ResourceExhausted && strings.Contains(s.Message(), "larger than max")
}

func newInfiniteRetries() *backoff.ExponentialBackOff {
	b := backoff.NewExponentialBackOff()
	// max wait of 15 seconds between retries
	b.MaxInterval = 15 * time.Second
	// retry forever
	b.MaxElapsedTime = 0
	b.Reset()
	return b
}
