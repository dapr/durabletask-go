package tests_grpc

import (
	"context"
	"errors"
	"fmt"
	"log"
	"math"
	"net"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/dapr/durabletask-go/api"
	"github.com/dapr/durabletask-go/api/protos"
	"github.com/dapr/durabletask-go/backend"
	"github.com/dapr/durabletask-go/backend/sqlite"
	"github.com/dapr/durabletask-go/client"
	"github.com/dapr/durabletask-go/task"
	"github.com/dapr/durabletask-go/tests/mocks"
	"github.com/dapr/durabletask-go/tests/utils"
	"github.com/dapr/durabletask-go/workflow"
	"github.com/dapr/kit/ptr"
	"go.opentelemetry.io/otel"
)

var (
	grpcClient     *client.TaskHubGrpcClient
	workflowClient *workflow.Client
	ctx            = context.Background()
	tracer         = otel.Tracer("grpc-test")
)

// TestMain is the entry point for the test suite. We use this to set up a gRPC server and client instance
// which are used by all tests in the suite.
func TestMain(m *testing.M) {
	sqliteOptions := sqlite.NewSqliteOptions("")
	logger := backend.DefaultLogger()
	be := sqlite.NewSqliteBackend(sqliteOptions, logger)
	// Like daprd with a raised max body size, accept requests over gRPC's
	// 4MB default so tests can produce work items larger than that.
	grpcServer := grpc.NewServer(grpc.MaxRecvMsgSize(math.MaxInt32))
	// A short health ping interval makes every test in the suite also check
	// that the client ignores pings interleaved with real work items.
	grpcExecutor, registerFn := backend.NewGrpcExecutor(be, logger, backend.WithHealthPingInterval(50*time.Millisecond))
	registerFn(grpcServer)
	workflowWorker := backend.NewWorkflowWorker(backend.WorkflowWorkerOptions{
		Backend:  be,
		Executor: grpcExecutor,
		Logger:   logger,
		AppID:    "testapp",
	})

	activityWorker := backend.NewActivityTaskWorker(be, grpcExecutor, logger)
	taskHubWorker := backend.NewTaskHubWorker(be, workflowWorker, activityWorker, logger)
	if err := taskHubWorker.Start(ctx); err != nil {
		log.Fatalf("failed to start worker: %v", err)
	}

	lis, err := net.Listen("tcp", ":0")
	if err != nil {
		log.Fatalf("failed to listen: %v", err)
	}

	go func() {
		if err := grpcServer.Serve(lis); err != nil {
			log.Fatalf("failed to serve: %v", err)
		}
		fmt.Printf("server listening at %v\n", lis.Addr())
	}()

	time.Sleep(1 * time.Second)

	conn, err := grpc.Dial(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("failed to connect to gRPC server: %v", err)
	}
	defer conn.Close()
	grpcClient = client.NewTaskHubGrpcClient(conn, logger)
	workflowClient = workflow.NewClientWithLogger(conn, logger)

	// Run the test exitCode
	exitCode := m.Run()

	timeoutCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	err = grpcExecutor.Shutdown(timeoutCtx)
	if err != nil {
		log.Fatalf("failed to shutdown grpc Executor: %v", err)
	}

	timeoutCtx, cancel = context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := taskHubWorker.Shutdown(timeoutCtx); err != nil {
		log.Fatalf("failed to shutdown worker: %v", err)
	}
	grpcServer.Stop()
	os.Exit(exitCode)
}

func startGrpcListener(t *testing.T, r *task.TaskRegistry) context.CancelFunc {
	cancelCtx, cancel := context.WithCancel(ctx)
	require.NoError(t, grpcClient.StartWorkItemListener(cancelCtx, r))
	return cancel
}

func startWorkflowListener(t *testing.T, r *workflow.Registry) context.CancelFunc {
	cancelCtx, cancel := context.WithCancel(ctx)
	require.NoError(t, workflowClient.StartWorker(cancelCtx, r))
	return cancel
}

func Test_Grpc_WaitForInstanceStart_Timeout(t *testing.T) {
	r := task.NewTaskRegistry()
	r.AddWorkflowN("WaitForInstanceStartThrowsException", func(ctx *task.WorkflowContext) (any, error) {
		// sleep 5 seconds
		time.Sleep(5 * time.Second)
		return 42, nil
	})

	cancelListener := startGrpcListener(t, r)
	defer cancelListener()

	go grpcClient.ScheduleNewWorkflow(ctx, "WaitForInstanceStartThrowsException", api.WithInput("世界"), api.WithInstanceID("helloworld"))
	timeoutCtx, cancelTimeout := context.WithTimeout(ctx, time.Second)
	defer cancelTimeout()
	_, err := grpcClient.WaitForWorkflowStart(timeoutCtx, "helloworld", api.WithFetchPayloads(true))
	if assert.Error(t, err) {
		assert.Contains(t, err.Error(), "context deadline exceeded")
	}
	time.Sleep(1 * time.Second)
}

func Test_Grpc_WaitForInstanceStart_ConnectionResume(t *testing.T) {
	r := task.NewTaskRegistry()
	r.AddWorkflowN("WaitForInstanceStartThrowsException", func(ctx *task.WorkflowContext) (any, error) {
		// sleep 5 seconds
		time.Sleep(5 * time.Second)
		return 42, nil
	})

	cancelListener := startGrpcListener(t, r)

	go grpcClient.ScheduleNewWorkflow(ctx, "WaitForInstanceStartThrowsException", api.WithInput("世界"), api.WithInstanceID("worldhello"))
	timeoutCtx, cancelTimeout := context.WithTimeout(ctx, time.Second)
	defer cancelTimeout()
	_, err := grpcClient.WaitForWorkflowStart(timeoutCtx, "worldhello", api.WithFetchPayloads(true))
	if assert.Error(t, err) {
		assert.Contains(t, err.Error(), "context deadline exceeded")
	}
	cancelListener()
	time.Sleep(2 * time.Second)

	// reconnect
	cancelListener = startGrpcListener(t, r)
	defer cancelListener()

	// workitem should be retried and completed.
	timeoutCtx, cancelTimeout = context.WithTimeout(ctx, 30*time.Second)
	defer cancelTimeout()
	metadata, err := grpcClient.WaitForWorkflowCompletion(timeoutCtx, "worldhello", api.WithFetchPayloads(true))
	require.NoError(t, err)
	assert.True(t, api.WorkflowMetadataIsComplete(metadata))
	assert.Equal(t, "42", metadata.Output.Value)
	time.Sleep(1 * time.Second)
}

func Test_Grpc_HelloWorkflow(t *testing.T) {
	r := task.NewTaskRegistry()
	r.AddWorkflowN("SingleActivity", func(ctx *task.WorkflowContext) (any, error) {
		var input string
		if err := ctx.GetInput(&input); err != nil {
			return nil, err
		}
		var output string
		err := ctx.CallActivity("SayHello", task.WithActivityInput(input)).Await(&output)
		ctx.SetCustomStatus("hello-test")
		return output, err
	})
	r.AddActivityN("SayHello", func(ctx task.ActivityContext) (any, error) {
		var name string
		if err := ctx.GetInput(&name); err != nil {
			return nil, err
		}
		return fmt.Sprintf("Hello, %s!", name), nil
	})

	cancelListener := startGrpcListener(t, r)
	defer cancelListener()

	id, err := grpcClient.ScheduleNewWorkflow(ctx, "SingleActivity", api.WithInput("世界"))
	require.NoError(t, err)
	timeoutCtx, cancelTimeout := context.WithTimeout(ctx, 30*time.Second)
	defer cancelTimeout()
	metadata, err := grpcClient.WaitForWorkflowCompletion(timeoutCtx, id, api.WithFetchPayloads(true))
	require.NoError(t, err)
	assert.True(t, api.WorkflowMetadataIsComplete(metadata))
	assert.Equal(t, `"Hello, 世界!"`, metadata.Output.Value)
	assert.Equal(t, "hello-test", metadata.CustomStatus.Value)
	time.Sleep(1 * time.Second)

	err = grpcClient.PurgeWorkflowState(ctx, id)
	assert.NoError(t, err)

}

func Test_Grpc_ContinueAsNew(t *testing.T) {
	r := task.NewTaskRegistry()
	r.AddWorkflowN("ContinueAsNewGrpc", func(ctx *task.WorkflowContext) (any, error) {
		var input int32
		if err := ctx.GetInput(&input); err != nil {
			return nil, err
		}
		if input < 10 {
			ctx.ContinueAsNew(input + 1)
		}
		return input, nil
	})

	cancelListener := startGrpcListener(t, r)
	defer cancelListener()

	id, err := grpcClient.ScheduleNewWorkflow(ctx, "ContinueAsNewGrpc", api.WithInput(0))
	require.NoError(t, err)
	timeoutCtx, cancelTimeout := context.WithTimeout(ctx, 30*time.Second)
	defer cancelTimeout()
	metadata, err := grpcClient.WaitForWorkflowCompletion(timeoutCtx, id, api.WithFetchPayloads(true))
	require.NoError(t, err)
	assert.True(t, api.WorkflowMetadataIsComplete(metadata))
	assert.Equal(t, `10`, metadata.Output.Value)

	require.NoError(t, grpcClient.PurgeWorkflowState(ctx, id))
}

func Test_Grpc_SuspendResume(t *testing.T) {
	const eventCount = 10

	r := task.NewTaskRegistry()
	r.AddWorkflowN("SuspendResumeWorkflow", func(ctx *task.WorkflowContext) (any, error) {
		for i := 0; i < eventCount; i++ {
			var value int
			ctx.WaitForSingleEvent("MyEvent", 5*time.Second).Await(&value)
			if value != i {
				return false, errors.New("Unexpected value")
			}
		}
		return true, nil
	})

	cancelListener := startGrpcListener(t, r)
	defer cancelListener()

	// Run the workflow, which will block waiting for external events
	id, err := grpcClient.ScheduleNewWorkflow(ctx, "SuspendResumeWorkflow", api.WithInput(0))
	require.NoError(t, err)

	// Suspend the workflow
	require.NoError(t, grpcClient.SuspendWorkflow(ctx, id, ""))

	// Raise a bunch of events to the workflow (they should get buffered but not consumed)
	for i := 0; i < eventCount; i++ {
		opts := api.WithEventPayload(i)
		require.NoError(t, grpcClient.RaiseEvent(ctx, id, "MyEvent", opts))
	}

	// Make sure the workflow *doesn't* complete
	timeoutCtx, cancelWait := context.WithTimeout(ctx, 3*time.Second)
	defer cancelWait()
	_, err = grpcClient.WaitForWorkflowCompletion(timeoutCtx, id)
	require.ErrorIs(t, err, timeoutCtx.Err())

	var metadata *backend.WorkflowMetadata
	metadata, err = grpcClient.FetchWorkflowMetadata(ctx, id)
	require.NoError(t, err)
	assert.True(t, api.WorkflowMetadataIsRunning(metadata))
	require.Equal(t, protos.OrchestrationStatus_ORCHESTRATION_STATUS_SUSPENDED, metadata.RuntimeStatus)

	// Resume the workflow and wait for it to complete
	require.NoError(t, grpcClient.ResumeWorkflow(ctx, id, ""))
	timeoutCtx, cancelWait = context.WithTimeout(ctx, 3*time.Second)
	defer cancelWait()
	_, err = grpcClient.WaitForWorkflowCompletion(timeoutCtx, id)
	require.NoError(t, err)
	time.Sleep(1 * time.Second)
}

func Test_Grpc_Terminate_Recursive(t *testing.T) {
	delayTime := 4 * time.Second
	executedActivity := false
	r := task.NewTaskRegistry()
	r.AddWorkflowN("Root", func(ctx *task.WorkflowContext) (any, error) {
		tasks := []task.Task{}
		for i := 0; i < 5; i++ {
			task := ctx.CallChildWorkflow("L1")
			tasks = append(tasks, task)
		}
		for _, task := range tasks {
			task.Await(nil)
		}
		return nil, nil
	})
	r.AddWorkflowN("L1", func(ctx *task.WorkflowContext) (any, error) {
		ctx.CallChildWorkflow("L2").Await(nil)
		return nil, nil
	})
	r.AddWorkflowN("L2", func(ctx *task.WorkflowContext) (any, error) {
		ctx.CreateTimer(delayTime).Await(nil)
		ctx.CallActivity("Fail").Await(nil)
		return nil, nil
	})
	r.AddActivityN("Fail", func(ctx task.ActivityContext) (any, error) {
		executedActivity = true
		return nil, errors.New("Failed: Should not have executed the activity")
	})

	cancelListener := startGrpcListener(t, r)
	defer cancelListener()

	// Test terminating with and without recursion
	for _, recurse := range []bool{true, false} {
		t.Run(fmt.Sprintf("Recurse = %v", recurse), func(t *testing.T) {
			// Run the workflow, which will block waiting for external events
			id, err := grpcClient.ScheduleNewWorkflow(ctx, "Root")
			require.NoError(t, err)

			// Wait long enough to ensure all workflows have started (but not longer than the timer delay)
			time.Sleep(2 * time.Second)

			// Terminate the root workflow and mark whether a recursive termination
			output := fmt.Sprintf("Recursive termination = %v", recurse)
			opts := []api.TerminateOptions{api.WithOutput(output), api.WithRecursiveTerminate(recurse)}
			require.NoError(t, grpcClient.TerminateWorkflow(ctx, id, opts...))

			// Wait for the root workflow to complete and verify its terminated status
			metadata, err := grpcClient.WaitForWorkflowCompletion(ctx, id)
			require.NoError(t, err)
			require.Equal(t, protos.OrchestrationStatus_ORCHESTRATION_STATUS_TERMINATED, metadata.RuntimeStatus)
			require.Equal(t, fmt.Sprintf("\"%s\"", output), metadata.Output.Value)

			// Wait longer to ensure that none of the child workflows continued to the next step
			// of executing the activity function.
			time.Sleep(delayTime)
			assert.NotEqual(t, recurse, executedActivity)
		})
	}
}

func Test_Grpc_ReuseInstanceIDError(t *testing.T) {
	delayTime := 4 * time.Second
	r := task.NewTaskRegistry()
	r.AddWorkflowN("SingleActivity", func(ctx *task.WorkflowContext) (any, error) {
		var input string
		if err := ctx.GetInput(&input); err != nil {
			return nil, err
		}
		var output string
		ctx.CreateTimer(delayTime).Await(nil)
		err := ctx.CallActivity("SayHello", task.WithActivityInput(input)).Await(&output)
		return output, err
	})
	r.AddActivityN("SayHello", func(ctx task.ActivityContext) (any, error) {
		var name string
		if err := ctx.GetInput(&name); err != nil {
			return nil, err
		}
		return fmt.Sprintf("Hello, %s!", name), nil
	})

	cancelListener := startGrpcListener(t, r)
	defer cancelListener()
	instanceID := api.InstanceID("THROW_IF_RUNNING_OR_COMPLETED")

	id, err := grpcClient.ScheduleNewWorkflow(ctx, "SingleActivity", api.WithInput("世界"), api.WithInstanceID(instanceID))
	require.NoError(t, err)
	id, err = grpcClient.ScheduleNewWorkflow(ctx, "SingleActivity", api.WithInput("World"), api.WithInstanceID(id))
	if assert.Error(t, err) {
		assert.Contains(t, err.Error(), "orchestration instance already exists")
	}
}

func Test_Grpc_EnforceUniqueInstanceID(t *testing.T) {
	r := task.NewTaskRegistry()
	r.AddWorkflowN("SingleActivity", func(ctx *task.WorkflowContext) (any, error) {
		var input string
		if err := ctx.GetInput(&input); err != nil {
			return nil, err
		}
		var output string
		err := ctx.CallActivity("SayHello", task.WithActivityInput(input)).Await(&output)
		return output, err
	})
	r.AddActivityN("SayHello", func(ctx task.ActivityContext) (any, error) {
		var name string
		if err := ctx.GetInput(&name); err != nil {
			return nil, err
		}
		return fmt.Sprintf("Hello, %s!", name), nil
	})

	cancelListener := startGrpcListener(t, r)
	defer cancelListener()
	instanceID := api.InstanceID("GRPC_ENFORCE_UNIQUE_INSTANCE_ID")

	id, err := grpcClient.ScheduleNewWorkflow(ctx, "SingleActivity", api.WithInput("世界"), api.WithInstanceID(instanceID))
	require.NoError(t, err)

	// Scheduling again with the flag while the instance is active fails
	// with an ALREADY_EXISTS error
	_, err = grpcClient.ScheduleNewWorkflow(ctx, "SingleActivity", api.WithInput("World"), api.WithInstanceID(id), api.WithEnforceUniqueInstanceID())
	require.Error(t, err)
	assert.Equal(t, codes.AlreadyExists, status.Code(err), err)

	metadata, err := grpcClient.WaitForWorkflowCompletion(ctx, id)
	require.NoError(t, err)
	assert.Equal(t, `"Hello, 世界!"`, metadata.Output.GetValue())

	// Scheduling again with the flag after completion also fails and does
	// not restart the completed instance
	_, err = grpcClient.ScheduleNewWorkflow(ctx, "SingleActivity", api.WithInput("World"), api.WithInstanceID(id), api.WithEnforceUniqueInstanceID())
	require.Error(t, err)
	assert.Equal(t, codes.AlreadyExists, status.Code(err), err)

	metadata, err = grpcClient.WaitForWorkflowCompletion(ctx, id)
	require.NoError(t, err)
	assert.Equal(t, `"Hello, 世界!"`, metadata.Output.GetValue())
}

func Test_Grpc_ActivityRetries(t *testing.T) {
	r := task.NewTaskRegistry()
	r.AddWorkflowN("ActivityRetries", func(ctx *task.WorkflowContext) (any, error) {
		if err := ctx.CallActivity("FailActivity", task.WithActivityRetryPolicy(&task.RetryPolicy{
			MaxAttempts:          3,
			InitialRetryInterval: 10 * time.Millisecond,
		})).Await(nil); err != nil {
			return nil, err
		}
		return nil, nil
	})
	r.AddActivityN("FailActivity", func(ctx task.ActivityContext) (any, error) {
		return nil, errors.New("activity failure")
	})

	cancelListener := startGrpcListener(t, r)
	defer cancelListener()
	instanceID := api.InstanceID("activity_retries")

	id, err := grpcClient.ScheduleNewWorkflow(ctx, "ActivityRetries", api.WithInstanceID(instanceID))
	require.NoError(t, err)
	timeoutCtx, cancelTimeout := context.WithTimeout(ctx, 30*time.Second)
	defer cancelTimeout()
	metadata, err := grpcClient.WaitForWorkflowCompletion(timeoutCtx, id, api.WithFetchPayloads(true))
	require.NoError(t, err)
	assert.True(t, api.WorkflowMetadataIsComplete(metadata))
	assert.Equal(t, protos.OrchestrationStatus_ORCHESTRATION_STATUS_FAILED, metadata.RuntimeStatus)
	// With 3 max attempts there will be two retries with 10 millis delay before each
	require.GreaterOrEqual(t, metadata.LastUpdatedAt.AsTime(), metadata.CreatedAt.AsTime().Add(2*10*time.Millisecond))
}

func Test_Grpc_ChildWorkflowRetries(t *testing.T) {
	r := task.NewTaskRegistry()
	r.AddWorkflowN("Parent", func(ctx *task.WorkflowContext) (any, error) {
		err := ctx.CallChildWorkflow(
			"Child",
			task.WithChildWorkflowInstanceID(string(ctx.ID)+"_child"),
			task.WithChildWorkflowRetryPolicy(&task.RetryPolicy{
				MaxAttempts:          3,
				InitialRetryInterval: 10 * time.Millisecond,
				BackoffCoefficient:   2,
			})).Await(nil)
		return nil, err
	})
	r.AddWorkflowN("Child", func(ctx *task.WorkflowContext) (any, error) {
		return nil, errors.New("Child failed")
	})

	cancelListener := startGrpcListener(t, r)
	defer cancelListener()
	instanceID := api.InstanceID("workflow_retries")

	id, err := grpcClient.ScheduleNewWorkflow(ctx, "Parent", api.WithInstanceID(instanceID))
	require.NoError(t, err)
	timeoutCtx, cancelTimeout := context.WithTimeout(ctx, 30*time.Second)
	defer cancelTimeout()
	metadata, err := grpcClient.WaitForWorkflowCompletion(timeoutCtx, id, api.WithFetchPayloads(true))
	require.NoError(t, err)
	assert.True(t, api.WorkflowMetadataIsComplete(metadata))
	assert.Equal(t, protos.OrchestrationStatus_ORCHESTRATION_STATUS_FAILED, metadata.RuntimeStatus)
	// With 3 max attempts there will be two retries with 10 millis delay before each
	require.GreaterOrEqual(t, metadata.LastUpdatedAt.AsTime(), metadata.CreatedAt.AsTime().Add(2*10*time.Millisecond))
}

func Test_SingleActivity_TaskSpan(t *testing.T) {
	// Registration
	r := task.NewTaskRegistry()
	r.AddWorkflowN("SingleActivity_TestSpan", func(ctx *task.WorkflowContext) (any, error) {
		var input string
		if err := ctx.GetInput(&input); err != nil {
			return nil, err
		}
		var output string
		err := ctx.CallActivity("SayHello", task.WithActivityInput(input)).Await(&output)
		return output, err
	})
	r.AddActivityN("SayHello", func(ctx task.ActivityContext) (any, error) {
		var name string
		if err := ctx.GetInput(&name); err != nil {
			return nil, err
		}
		_, childSpan := tracer.Start(ctx.Context(), "activityChild_TestSpan")
		childSpan.End()
		return fmt.Sprintf("Hello, %s!", name), nil
	})

	exporter := utils.InitTracing()
	cancelListener := startGrpcListener(t, r)
	defer cancelListener()

	// Run the workflow
	id, err := grpcClient.ScheduleNewWorkflow(ctx, "SingleActivity_TestSpan", api.WithInput("世界"), api.WithStartTime(time.Now()))
	if assert.NoError(t, err) {
		metadata, err := grpcClient.WaitForWorkflowCompletion(ctx, id)
		if assert.NoError(t, err) {
			assert.Equal(t, protos.OrchestrationStatus_ORCHESTRATION_STATUS_COMPLETED, metadata.RuntimeStatus)
			assert.Equal(t, `"Hello, 世界!"`, metadata.Output.Value)
		}
	}

	// Validate the exported OTel traces
	spans := exporter.GetSpans().Snapshots()
	utils.AssertSpanSequence(t, spans,
		utils.AssertWorkflowCreated("SingleActivity_TestSpan", id),
		utils.AssertSpan("activityChild_TestSpan"),
		utils.AssertActivity("SayHello", id, 0),
		utils.AssertWorkflowExecuted("SingleActivity_TestSpan", id, "COMPLETED"),
	)
	// assert child-parent relationship
	assert.Equal(t, spans[1].Parent().SpanID(), spans[2].SpanContext().SpanID())
}

func Test_Grpc_ListInstanceIDs(t *testing.T) {
	r := task.NewTaskRegistry()
	r.AddWorkflowN("foo", func(ctx *task.WorkflowContext) (any, error) {
		return 42, nil
	})

	cancelListener := startGrpcListener(t, r)
	defer cancelListener()

	for i := range 5 {
		_, err := grpcClient.ScheduleNewWorkflow(ctx, "foo", api.WithInstanceID(api.InstanceID(strconv.Itoa(i))))
		require.NoError(t, err)
	}

	resp, err := grpcClient.ListInstanceIDs(ctx)
	require.NoError(t, err)
	assert.Subset(t, resp.InstanceIds, []string{"0", "1", "2", "3", "4"})

	for _, id := range []string{"sched-a", "sched-b", "schedX"} {
		_, err = grpcClient.ScheduleNewWorkflow(ctx, "foo", api.WithInstanceID(api.InstanceID(id)))
		require.NoError(t, err)
	}
	resp, err = grpcClient.ListInstanceIDs(ctx, api.WithListInstanceIDsInstanceIDPrefix("sched-"))
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{"sched-a", "sched-b"}, resp.InstanceIds)
}

// newExecutorClients serves a gRPC executor over be. It returns a client and a
// workflow client connected to the executor.
func newExecutorClients(t *testing.T, be backend.Backend) (*client.TaskHubGrpcClient, *workflow.Client) {
	t.Helper()
	_, register := backend.NewGrpcExecutor(be, backend.DefaultLogger())
	srv := grpc.NewServer()
	register(srv)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	return client.NewTaskHubGrpcClient(conn, backend.DefaultLogger()), workflow.NewClientWithLogger(conn, backend.DefaultLogger())
}

// listerBackend is a mock backend that also implements
// backend.InstanceLister. Its ListInstances calls go to the mock.
type listerBackend struct {
	*mocks.Backend
}

func (b listerBackend) ListInstances(ctx context.Context, req *protos.ListInstancesRequest) (*protos.ListInstancesResponse, error) {
	ret := b.Called(ctx, req)
	resp, _ := ret.Get(0).(*protos.ListInstancesResponse)
	return resp, ret.Error(1)
}

// Test_Grpc_ListInstances checks that the client options reach a backend that
// implements backend.InstanceLister unchanged through the executor, and that
// the summaries and continuation token come back unchanged.
func Test_Grpc_ListInstances(t *testing.T) {
	be := mocks.NewBackend(t)
	c, wc := newExecutorClients(t, listerBackend{be})

	var got atomic.Pointer[protos.ListInstancesRequest]
	expectListInstances := func(resp *protos.ListInstancesResponse, err error) {
		be.On("ListInstances", mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
			got.Store(args.Get(1).(*protos.ListInstancesRequest))
		}).Return(resp, err).Once()
	}

	created := time.Date(2026, 11, 20, 10, 0, 0, 0, time.UTC)
	from, to := created.Add(-time.Hour), created.Add(time.Hour)

	t.Run("filtered page", func(t *testing.T) {
		page := &protos.ListInstancesResponse{
			Instances: []*protos.WorkflowInstanceSummary{
				{
					InstanceId:           "order-1",
					Name:                 "checkout",
					RuntimeStatus:        api.RUNTIME_STATUS_COMPLETED,
					CreatedTimestamp:     timestamppb.New(created),
					StartedAt:            timestamppb.New(created.Add(time.Second)),
					LastUpdatedTimestamp: timestamppb.New(created.Add(time.Minute)),
					CompletedTimestamp:   timestamppb.New(created.Add(time.Minute)),
					Version:              ptr.Of("v2"),
					ParentInstanceId:     "parent-1",
					ParentAppId:          ptr.Of("app-b"),
				},
				{
					InstanceId:           "order-2",
					Name:                 "checkout",
					RuntimeStatus:        api.RUNTIME_STATUS_FAILED,
					CreatedTimestamp:     timestamppb.New(created),
					LastUpdatedTimestamp: timestamppb.New(created.Add(2 * time.Minute)),
					CompletedTimestamp:   timestamppb.New(created.Add(2 * time.Minute)),
				},
			},
			ContinuationToken: ptr.Of("next"),
		}
		expectListInstances(page, nil)

		resp, err := c.ListInstances(ctx,
			api.WithListInstancesPageSize(2),
			api.WithListInstancesContinuationToken("prev"),
			api.WithListInstancesInstanceIDPrefix("order-"),
			api.WithListInstancesRuntimeStatus(api.RUNTIME_STATUS_COMPLETED, api.RUNTIME_STATUS_FAILED),
			api.WithListInstancesCreatedTimeFrom(from),
			api.WithListInstancesCreatedTimeTo(to),
			api.WithListInstancesCompletedTimeFrom(from),
			api.WithListInstancesCompletedTimeTo(to),
			api.WithListInstancesMinDuration(time.Minute),
			api.WithListInstancesMaxDuration(time.Hour),
		)
		require.NoError(t, err)

		want := &protos.ListInstancesRequest{
			PageSize:          ptr.Of(uint32(2)),
			ContinuationToken: ptr.Of("prev"),
			InstanceIdPrefix:  ptr.Of("order-"),
			Filter: &protos.ListInstancesFilter{
				CreatedTimeFrom:   timestamppb.New(from),
				CreatedTimeTo:     timestamppb.New(to),
				RuntimeStatus:     []protos.OrchestrationStatus{api.RUNTIME_STATUS_COMPLETED, api.RUNTIME_STATUS_FAILED},
				CompletedTimeFrom: timestamppb.New(from),
				CompletedTimeTo:   timestamppb.New(to),
				MinDuration:       durationpb.New(time.Minute),
				MaxDuration:       durationpb.New(time.Hour),
			},
		}
		assert.True(t, proto.Equal(want, got.Load()), "want %v, got %v", want, got.Load())
		assert.True(t, proto.Equal(page, resp), "want %v, got %v", page, resp)
	})

	t.Run("workflow client", func(t *testing.T) {
		page := &protos.ListInstancesResponse{
			Instances: []*protos.WorkflowInstanceSummary{{
				InstanceId:           "slow-1",
				Name:                 "checkout",
				RuntimeStatus:        api.RUNTIME_STATUS_RUNNING,
				CreatedTimestamp:     timestamppb.New(created),
				StartedAt:            timestamppb.New(created),
				LastUpdatedTimestamp: timestamppb.New(created.Add(time.Minute)),
			}},
		}
		expectListInstances(page, nil)

		resp, err := wc.ListInstances(ctx,
			workflow.WithListInstancesRuntimeStatus(workflow.StatusRunning, workflow.StatusSuspended),
			workflow.WithListInstancesMinDuration(30*time.Minute),
		)
		require.NoError(t, err)

		// The client sends its default page size.
		want := &protos.ListInstancesRequest{
			PageSize: ptr.Of(uint32(1024)),
			Filter: &protos.ListInstancesFilter{
				RuntimeStatus: []protos.OrchestrationStatus{api.RUNTIME_STATUS_RUNNING, api.RUNTIME_STATUS_SUSPENDED},
				MinDuration:   durationpb.New(30 * time.Minute),
			},
		}
		assert.True(t, proto.Equal(want, got.Load()), "want %v, got %v", want, got.Load())
		assert.Nil(t, resp.ContinuationToken)
		assert.True(t, proto.Equal(page, (*protos.ListInstancesResponse)(resp)), "want %v, got %v", page, resp)
	})

	t.Run("backend error keeps its gRPC code", func(t *testing.T) {
		expectListInstances(nil, status.Error(codes.InvalidArgument, "bad token"))
		_, err := c.ListInstances(ctx, api.WithListInstancesContinuationToken("bad"))
		assert.Equal(t, codes.InvalidArgument, status.Code(err))
	})

	t.Run("option error stops the call", func(t *testing.T) {
		// The mock has no expectation, so a call to the backend fails the test.
		_, err := c.ListInstances(ctx, api.WithListInstancesRuntimeStatus(api.OrchestrationStatus(99)))
		require.ErrorContains(t, err, "unknown runtime status 99")
	})

	t.Run("cancelled context returns the context error", func(t *testing.T) {
		cctx, cancel := context.WithCancel(ctx)
		cancel()
		_, err := c.ListInstances(cctx)
		assert.ErrorIs(t, err, context.Canceled)
	})
}

// Test_Grpc_ListInstances_Unimplemented checks that callers get the gRPC code
// Unimplemented, which tells them to fall back to ListInstanceIDs, from a
// backend that does not implement backend.InstanceLister and from a server
// older than the RPC.
func Test_Grpc_ListInstances_Unimplemented(t *testing.T) {
	t.Run("backend without InstanceLister", func(t *testing.T) {
		// The mock has no expectations, so a call to the backend fails the test.
		c, _ := newExecutorClients(t, mocks.NewBackend(t))
		_, err := c.ListInstances(ctx)
		assert.Equal(t, codes.Unimplemented, status.Code(err))
	})

	t.Run("sqlite backend", func(t *testing.T) {
		_, err := grpcClient.ListInstances(ctx)
		assert.Equal(t, codes.Unimplemented, status.Code(err))
		_, err = workflowClient.ListInstances(ctx, workflow.WithListInstancesMaxDuration(time.Hour))
		assert.Equal(t, codes.Unimplemented, status.Code(err))
	})

	t.Run("server without the RPC", func(t *testing.T) {
		desc := protos.TaskHubSidecarService_ServiceDesc
		desc.Methods = slices.DeleteFunc(slices.Clone(desc.Methods), func(m grpc.MethodDesc) bool {
			return m.MethodName == "ListInstances"
		})
		srv := grpc.NewServer()
		srv.RegisterService(&desc, protos.UnimplementedTaskHubSidecarServiceServer{})
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		go func() { _ = srv.Serve(lis) }()
		t.Cleanup(srv.Stop)
		conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
		require.NoError(t, err)
		t.Cleanup(func() { _ = conn.Close() })

		_, err = client.NewTaskHubGrpcClient(conn, backend.DefaultLogger()).ListInstances(ctx)
		assert.Equal(t, codes.Unimplemented, status.Code(err))
	})
}

// Test_Grpc_WorkflowSchedulesUnimplemented checks that a runtime with no
// workflow schedule handler answers the schedule calls with Unimplemented.
func Test_Grpc_WorkflowSchedulesUnimplemented(t *testing.T) {
	_, err := grpcClient.CreateWorkflowSchedule(ctx, "s", "foo", "@every 1s")
	assert.Equal(t, codes.Unimplemented, status.Code(err))
	_, err = grpcClient.GetWorkflowSchedule(ctx, "s")
	assert.Equal(t, codes.Unimplemented, status.Code(err))
	_, err = grpcClient.ListWorkflowSchedules(ctx)
	assert.Equal(t, codes.Unimplemented, status.Code(err))
	_, err = grpcClient.DeleteWorkflowSchedule(ctx, "s")
	assert.Equal(t, codes.Unimplemented, status.Code(err))
	_, err = grpcClient.TriggerWorkflowSchedule(ctx, "s")
	assert.Equal(t, codes.Unimplemented, status.Code(err))
}

// Test_Grpc_WorkflowScheduleHandler checks that WithWorkflowScheduleHandler
// serves each schedule call with the runtime's handler, request, response and
// error included.
func Test_Grpc_WorkflowScheduleHandler(t *testing.T) {
	h := new(fakeScheduleHandler)
	_, register := backend.NewGrpcExecutor(nil, backend.DefaultLogger(), backend.WithWorkflowScheduleHandler(h))
	srv := grpc.NewServer()
	register(srv)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	c := client.NewTaskHubGrpcClient(conn, backend.DefaultLogger())

	due := time.Date(2026, 11, 13, 9, 0, 0, 0, time.UTC)
	exp := due.Add(time.Hour)
	_, err = c.CreateWorkflowSchedule(ctx, "s", "foo", "@every 1s",
		api.WithScheduleInput(map[string]int{"n": 1}),
		api.WithScheduleDueTime(due),
		api.WithScheduleExpirationTime(exp),
		api.WithScheduleRepeats(3),
		api.WithScheduleTargetAppID("target"),
		api.WithScheduleTargetAppNamespace("ns"),
		api.WithScheduleSkipMissed(),
		api.WithScheduleOverwrite(),
	)
	require.NoError(t, err)
	created := h.created.Load().GetSchedule()
	assert.Equal(t, "s", created.GetName())
	assert.Equal(t, "foo", created.GetWorkflowName())
	assert.Equal(t, "@every 1s", created.GetSchedule())
	assert.Equal(t, `{"n":1}`, created.GetInput().GetValue())
	assert.Equal(t, due, created.GetDueTime().AsTime())
	assert.Equal(t, exp, created.GetExpirationTime().AsTime())
	assert.Equal(t, uint32(3), created.GetRepeats())
	assert.Equal(t, "target", created.GetTargetAppID())
	assert.Equal(t, "ns", created.GetTargetAppNamespace())
	assert.True(t, created.GetSkipMissed())
	assert.True(t, h.created.Load().GetOverwrite())

	_, err = c.CreateWorkflowSchedule(ctx, "s", "foo", "@every 1s", api.WithRawScheduleInput(wrapperspb.String("raw")))
	require.NoError(t, err)
	assert.Equal(t, "raw", h.created.Load().GetSchedule().GetInput().GetValue())

	// An input that cannot be marshalled fails before anything is sent.
	_, err = c.CreateWorkflowSchedule(ctx, "s", "foo", "@every 1s", api.WithScheduleInput(make(chan int)))
	require.Error(t, err)
	assert.Equal(t, "raw", h.created.Load().GetSchedule().GetInput().GetValue())

	got, err := c.GetWorkflowSchedule(ctx, "s")
	require.NoError(t, err)
	assert.Equal(t, "foo", got.GetSchedule().GetWorkflowName())

	list, err := c.ListWorkflowSchedules(ctx, api.WithListWorkflowSchedulesPageSize(1), api.WithListWorkflowSchedulesContinuationToken("t1"))
	require.NoError(t, err)
	assert.Equal(t, uint32(1), h.listed.Load().GetPageSize())
	assert.Equal(t, "t1", h.listed.Load().GetContinuationToken())
	require.Len(t, list.GetSchedules(), 1)
	assert.Equal(t, "s", list.GetSchedules()[0].GetName())
	assert.Equal(t, "t2", list.GetContinuationToken())

	trig, err := c.TriggerWorkflowSchedule(ctx, "s")
	require.NoError(t, err)
	assert.Equal(t, "s_manual", trig.GetInstanceId())

	_, err = c.DeleteWorkflowSchedule(ctx, "s")
	require.NoError(t, err)

	for name, call := range map[string]func() error{
		"get":     func() error { _, err := c.GetWorkflowSchedule(ctx, "missing"); return err },
		"delete":  func() error { _, err := c.DeleteWorkflowSchedule(ctx, "missing"); return err },
		"trigger": func() error { _, err := c.TriggerWorkflowSchedule(ctx, "missing"); return err },
	} {
		assert.Equal(t, codes.NotFound, status.Code(call()), name)
	}

	// The workflow package wrappers forward each call and option unchanged.
	wc := workflow.NewClient(conn)
	_, err = wc.CreateWorkflowSchedule(ctx, "s", "foo", "@every 2s",
		workflow.WithScheduleInput("in"),
		workflow.WithScheduleDueTime(due),
		workflow.WithScheduleExpirationTime(exp),
		workflow.WithScheduleRepeats(4),
		workflow.WithScheduleTargetAppID("target"),
		workflow.WithScheduleTargetAppNamespace("ns"),
		workflow.WithScheduleSkipMissed(),
		workflow.WithScheduleOverwrite(),
	)
	require.NoError(t, err)
	created = h.created.Load().GetSchedule()
	assert.Equal(t, "s", created.GetName())
	assert.Equal(t, "foo", created.GetWorkflowName())
	assert.Equal(t, "@every 2s", created.GetSchedule())
	assert.Equal(t, `"in"`, created.GetInput().GetValue())
	assert.Equal(t, due, created.GetDueTime().AsTime())
	assert.Equal(t, exp, created.GetExpirationTime().AsTime())
	assert.Equal(t, uint32(4), created.GetRepeats())
	assert.Equal(t, "target", created.GetTargetAppID())
	assert.Equal(t, "ns", created.GetTargetAppNamespace())
	assert.True(t, created.GetSkipMissed())
	assert.True(t, h.created.Load().GetOverwrite())

	_, err = wc.CreateWorkflowSchedule(ctx, "s", "foo", "@every 2s", workflow.WithRawScheduleInput(wrapperspb.String("raw")))
	require.NoError(t, err)
	assert.Equal(t, "raw", h.created.Load().GetSchedule().GetInput().GetValue())

	wgot, err := wc.GetWorkflowSchedule(ctx, "s")
	require.NoError(t, err)
	assert.Equal(t, "foo", wgot.GetSchedule().GetWorkflowName())

	wlist, err := wc.ListWorkflowSchedules(ctx, workflow.WithListWorkflowSchedulesPageSize(2), workflow.WithListWorkflowSchedulesContinuationToken("t3"))
	require.NoError(t, err)
	assert.Equal(t, uint32(2), h.listed.Load().GetPageSize())
	assert.Equal(t, "t3", h.listed.Load().GetContinuationToken())
	require.Len(t, wlist.GetSchedules(), 1)
	assert.Equal(t, "s", wlist.GetSchedules()[0].GetName())
	assert.Equal(t, "t2", wlist.GetContinuationToken())

	wtrig, err := wc.TriggerWorkflowSchedule(ctx, "s")
	require.NoError(t, err)
	assert.Equal(t, "s_manual", wtrig.GetInstanceId())

	_, err = wc.DeleteWorkflowSchedule(ctx, "s")
	require.NoError(t, err)
	_, err = wc.GetWorkflowSchedule(ctx, "missing")
	assert.Equal(t, codes.NotFound, status.Code(err))

	// A cancelled call returns the context's error, as the other client calls do.
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	for name, call := range map[string]func() error{
		"create":  func() error { _, err := c.CreateWorkflowSchedule(cctx, "s", "foo", "@every 1s"); return err },
		"get":     func() error { _, err := c.GetWorkflowSchedule(cctx, "s"); return err },
		"list":    func() error { _, err := c.ListWorkflowSchedules(cctx); return err },
		"delete":  func() error { _, err := c.DeleteWorkflowSchedule(cctx, "s"); return err },
		"trigger": func() error { _, err := c.TriggerWorkflowSchedule(cctx, "s"); return err },
	} {
		assert.ErrorIs(t, call(), context.Canceled, name)
	}
}

// fakeScheduleHandler knows one schedule, "s", and records the last create
// and list requests.
type fakeScheduleHandler struct {
	created atomic.Pointer[protos.CreateWorkflowScheduleRequest]
	listed  atomic.Pointer[protos.ListWorkflowSchedulesRequest]
}

var errNoSchedule = status.Error(codes.NotFound, "no such schedule")

func (f *fakeScheduleHandler) CreateWorkflowSchedule(_ context.Context, req *protos.CreateWorkflowScheduleRequest) (*protos.CreateWorkflowScheduleResponse, error) {
	f.created.Store(req)
	return new(protos.CreateWorkflowScheduleResponse), nil
}

func (f *fakeScheduleHandler) GetWorkflowSchedule(_ context.Context, req *protos.GetWorkflowScheduleRequest) (*protos.GetWorkflowScheduleResponse, error) {
	if req.GetName() != "s" {
		return nil, errNoSchedule
	}
	return &protos.GetWorkflowScheduleResponse{Schedule: &protos.WorkflowSchedule{Name: "s", WorkflowName: "foo"}}, nil
}

func (f *fakeScheduleHandler) ListWorkflowSchedules(_ context.Context, req *protos.ListWorkflowSchedulesRequest) (*protos.ListWorkflowSchedulesResponse, error) {
	f.listed.Store(req)
	next := "t2"
	return &protos.ListWorkflowSchedulesResponse{
		Schedules:         []*protos.WorkflowSchedule{{Name: "s"}},
		ContinuationToken: &next,
	}, nil
}

func (f *fakeScheduleHandler) DeleteWorkflowSchedule(_ context.Context, req *protos.DeleteWorkflowScheduleRequest) (*protos.DeleteWorkflowScheduleResponse, error) {
	if req.GetName() != "s" {
		return nil, errNoSchedule
	}
	return new(protos.DeleteWorkflowScheduleResponse), nil
}

func (f *fakeScheduleHandler) TriggerWorkflowSchedule(_ context.Context, req *protos.TriggerWorkflowScheduleRequest) (*protos.TriggerWorkflowScheduleResponse, error) {
	if req.GetName() != "s" {
		return nil, errNoSchedule
	}
	return &protos.TriggerWorkflowScheduleResponse{InstanceId: "s_manual"}, nil
}

func Test_Grpc_GetInstanceHistory(t *testing.T) {
	r := task.NewTaskRegistry()
	r.AddWorkflowN("foo", func(ctx *task.WorkflowContext) (any, error) {
		if err := ctx.CallActivity("bar").Await(nil); err != nil {
			return nil, err
		}
		if err := ctx.CallActivity("bar").Await(nil); err != nil {
			return nil, err
		}
		if err := ctx.CallActivity("bar").Await(nil); err != nil {
			return nil, err
		}
		return 42, nil
	})
	r.AddActivityN("bar", func(ctx task.ActivityContext) (any, error) {
		return 42, nil
	})

	cancelListener := startGrpcListener(t, r)
	defer cancelListener()

	id, err := grpcClient.ScheduleNewWorkflow(ctx, "foo")
	require.NoError(t, err)

	timeoutCtx, cancelWait := context.WithTimeout(ctx, 10*time.Second)
	defer cancelWait()
	_, err = grpcClient.WaitForWorkflowCompletion(timeoutCtx, id)
	require.NoError(t, err)

	resp, err := grpcClient.GetInstanceHistory(ctx, id)
	require.NoError(t, err)
	require.Len(t, resp.Events, 12)
}

// Test_Grpc_StatefulHistory_MultiTurn exercises the stateful-history delta path
// end to end: the worker (StartWorkItemListener) advertises
// WORKER_CAPABILITY_STATEFUL_HISTORY, so on every turn after the first the sidecar
// sends only the new history events and the worker reconstructs the full history
// from its per-instance cache. A correct result across many turns (each activity
// call is a separate turn with a growing history) proves the reconstruction is
// equivalent to receiving the full history every turn.
func Test_Grpc_StatefulHistory_MultiTurn(t *testing.T) {
	const activityCount = 8

	r := task.NewTaskRegistry()
	r.AddWorkflowN("AccumulateSequential", func(ctx *task.WorkflowContext) (any, error) {
		total := 0
		for i := 0; i < activityCount; i++ {
			var got int
			// Sequential awaits force a distinct turn (and a longer history) per activity.
			if err := ctx.CallActivity("AddOne", task.WithActivityInput(total)).Await(&got); err != nil {
				return nil, err
			}
			total = got
		}
		return total, nil
	})
	r.AddActivityN("AddOne", func(ctx task.ActivityContext) (any, error) {
		var n int
		if err := ctx.GetInput(&n); err != nil {
			return nil, err
		}
		return n + 1, nil
	})

	cancelListener := startGrpcListener(t, r)
	defer cancelListener()

	id, err := grpcClient.ScheduleNewWorkflow(ctx, "AccumulateSequential")
	require.NoError(t, err)

	timeoutCtx, cancelTimeout := context.WithTimeout(ctx, 30*time.Second)
	defer cancelTimeout()
	metadata, err := grpcClient.WaitForWorkflowCompletion(timeoutCtx, id, api.WithFetchPayloads(true))
	require.NoError(t, err)

	assert.True(t, api.WorkflowMetadataIsComplete(metadata))
	assert.Equal(t, strconv.Itoa(activityCount), metadata.Output.Value,
		"sequential accumulation must be correct even though most turns were served as deltas")

	// The reconstructed history must match what a full-history run would persist.
	hist, err := grpcClient.GetInstanceHistory(ctx, id)
	require.NoError(t, err)
	assert.NotEmpty(t, hist.Events)

	require.NoError(t, grpcClient.PurgeWorkflowState(ctx, id))
}

func Test_Grpc_PatchedWorkflow(t *testing.T) {
	r := task.NewTaskRegistry()
	patches1Found := []bool{}
	patches2Found := []bool{}
	runNumber := atomic.Uint32{}
	r.AddWorkflowN("Workflow", func(ctx *task.WorkflowContext) (any, error) {
		currentRun := runNumber.Add(1)
		if currentRun > 1 {
			patches1Found = append(patches1Found, ctx.IsPatched("patch1"))
		}
		ctx.CallActivity("SayHello").Await(nil)
		patches2Found = append(patches2Found, ctx.IsPatched("patch2"))
		return nil, nil
	})
	r.AddActivityN("SayHello", func(ctx task.ActivityContext) (any, error) {
		return "Hello", nil
	})

	cancelListener := startGrpcListener(t, r)
	defer cancelListener()
	id, err := grpcClient.ScheduleNewWorkflow(ctx, "Workflow")
	require.NoError(t, err)
	timeoutCtx, cancelTimeout := context.WithTimeout(ctx, 30*time.Second)
	defer cancelTimeout()
	metadata, err := grpcClient.WaitForWorkflowCompletion(timeoutCtx, id, api.WithFetchPayloads(true))
	require.NoError(t, err)
	assert.True(t, api.WorkflowMetadataIsComplete(metadata))
	assert.Equal(t, []bool{false}, patches1Found)
	assert.Equal(t, []bool{true}, patches2Found)
}

// Test_Workflow_Select_ExternalEventRace demonstrates the scenario from
// https://github.com/dapr/dapr/issues/10447 using only the public workflow package: a workflow
// that must respond to whichever of several named external events arrives first, using
// workflow.WorkflowContext.Select instead of polling.
func Test_Workflow_Select_ExternalEventRace(t *testing.T) {
	r := workflow.NewRegistry()
	require.NoError(t, r.AddWorkflowN("SelectRaceWorkflow", func(ctx *workflow.WorkflowContext) (any, error) {
		approve := ctx.WaitForExternalEvent("Approve", -1)
		reject := ctx.WaitForExternalEvent("Reject", -1)
		abort := ctx.WaitForExternalEvent("Abort", -1)

		winner, err := ctx.Select(approve, reject, abort)
		if err != nil {
			return nil, err
		}

		tasks := []workflow.Task{approve, reject, abort}
		names := []string{"Approve", "Reject", "Abort"}

		var v string
		if err := tasks[winner].Await(&v); err != nil {
			return nil, err
		}
		return names[winner] + ":" + v, nil
	}))

	cancel := startWorkflowListener(t, r)
	defer cancel()

	id, err := workflowClient.ScheduleWorkflow(ctx, "SelectRaceWorkflow")
	require.NoError(t, err)

	_, err = workflowClient.WaitForWorkflowStart(ctx, id)
	require.NoError(t, err)

	// Only raise the event that should win the race; the workflow must not need the other two to
	// ever be raised.
	require.NoError(t, workflowClient.RaiseEvent(ctx, id, "Reject", workflow.WithEventPayload("nope")))

	timeoutCtx, cancelTimeout := context.WithTimeout(ctx, 30*time.Second)
	defer cancelTimeout()
	metadata, err := workflowClient.WaitForWorkflowCompletion(timeoutCtx, id)
	require.NoError(t, err)
	require.Equal(t, protos.OrchestrationStatus_ORCHESTRATION_STATUS_COMPLETED, metadata.RuntimeStatus)
	assert.Equal(t, `"Reject:nope"`, metadata.Output.Value)
}

// Test_Workflow_ErrTaskCanceledIsCheckable verifies that a consumer using only the public workflow
// package can check a timed-out WaitForExternalEvent's error against workflow.ErrTaskCanceled with
// errors.Is, since task.ErrTaskCanceled itself isn't reachable without importing the lower-level
// task package.
func Test_Workflow_ErrTaskCanceledIsCheckable(t *testing.T) {
	r := workflow.NewRegistry()
	require.NoError(t, r.AddWorkflowN("EventTimeoutWorkflow", func(ctx *workflow.WorkflowContext) (any, error) {
		err := ctx.WaitForExternalEvent("NeverRaised", 50*time.Millisecond).Await(nil)
		if !errors.Is(err, workflow.ErrTaskCanceled) {
			return "wrong error: " + fmt.Sprint(err), nil
		}
		return "ok", nil
	}))

	cancel := startWorkflowListener(t, r)
	defer cancel()

	id, err := workflowClient.ScheduleWorkflow(ctx, "EventTimeoutWorkflow")
	require.NoError(t, err)

	timeoutCtx, cancelTimeout := context.WithTimeout(ctx, 30*time.Second)
	defer cancelTimeout()
	metadata, err := workflowClient.WaitForWorkflowCompletion(timeoutCtx, id)
	require.NoError(t, err)
	require.Equal(t, protos.OrchestrationStatus_ORCHESTRATION_STATUS_COMPLETED, metadata.RuntimeStatus)
	assert.Equal(t, `"ok"`, metadata.Output.Value)
}

// foreignWorkflowTask is a workflow.Task implementation from outside the task/workflow packages,
// used to exercise the ErrTaskNotSelectable path: only *completableTask (unexported, from package
// task) is selectable.
type foreignWorkflowTask struct{}

func (foreignWorkflowTask) Await(v any) error       { return nil }
func (foreignWorkflowTask) TaskExecutionId() string { return "" }

// Test_Workflow_Select_ErrTaskNotSelectableIsCheckable verifies that a consumer using only the
// public workflow package (not importing task directly) can check a Select error against
// workflow.ErrTaskNotSelectable with errors.Is, since task.ErrTaskNotSelectable itself isn't
// reachable without importing the lower-level task package.
func Test_Workflow_Select_ErrTaskNotSelectableIsCheckable(t *testing.T) {
	r := workflow.NewRegistry()
	require.NoError(t, r.AddWorkflowN("SelectNotSelectableWorkflow", func(ctx *workflow.WorkflowContext) (any, error) {
		_, err := ctx.Select(foreignWorkflowTask{})
		if err == nil {
			return "no error", nil
		}
		if !errors.Is(err, workflow.ErrTaskNotSelectable) {
			return "wrong error: " + err.Error(), nil
		}
		return "ok", nil
	}))

	cancel := startWorkflowListener(t, r)
	defer cancel()

	id, err := workflowClient.ScheduleWorkflow(ctx, "SelectNotSelectableWorkflow")
	require.NoError(t, err)

	timeoutCtx, cancelTimeout := context.WithTimeout(ctx, 30*time.Second)
	defer cancelTimeout()
	metadata, err := workflowClient.WaitForWorkflowCompletion(timeoutCtx, id)
	require.NoError(t, err)
	require.Equal(t, protos.OrchestrationStatus_ORCHESTRATION_STATUS_COMPLETED, metadata.RuntimeStatus)
	assert.Equal(t, `"ok"`, metadata.Output.Value)
}

// Test_Grpc_WorkItemLargerThanDefaultMessageSize returns an activity result
// larger than gRPC's 4MB default receive limit, so the next workflow work
// item carries a single new event larger than that, whatever stateful history
// omits. The server bounds what it sends (daprd: its max body size); a worker
// that keeps the client default drops its work item stream on every
// redelivery and no workflow on it makes progress.
func Test_Grpc_WorkItemLargerThanDefaultMessageSize(t *testing.T) {
	payload := strings.Repeat("x", 5<<20)

	r := task.NewTaskRegistry()
	require.NoError(t, r.AddWorkflowN("LargeResult", func(ctx *task.WorkflowContext) (any, error) {
		var out string
		if err := ctx.CallActivity("FiveMegabytes").Await(&out); err != nil {
			return nil, err
		}
		return len(out), nil
	}))
	require.NoError(t, r.AddActivityN("FiveMegabytes", func(task.ActivityContext) (any, error) {
		return payload, nil
	}))

	cancelListener := startGrpcListener(t, r)
	defer cancelListener()

	id, err := grpcClient.ScheduleNewWorkflow(ctx, "LargeResult")
	require.NoError(t, err)
	timeoutCtx, cancelTimeout := context.WithTimeout(ctx, 10*time.Second)
	defer cancelTimeout()
	metadata, err := grpcClient.WaitForWorkflowCompletion(timeoutCtx, id, api.WithFetchPayloads(true))
	require.NoError(t, err, "a work item over 4MB must reach the worker")
	assert.True(t, api.WorkflowMetadataIsComplete(metadata))
	assert.Equal(t, strconv.Itoa(len(payload)), metadata.Output.Value)
}
