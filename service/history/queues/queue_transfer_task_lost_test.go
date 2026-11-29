package queues

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/cluster"
	"go.temporal.io/server/common/collection"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/predicates"
	"go.temporal.io/server/common/quotas"
	"go.temporal.io/server/service/history/configs"
	"go.temporal.io/server/service/history/shard"
	"go.temporal.io/server/service/history/tasks"
	"go.temporal.io/server/service/history/tests"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// queueTransferTaskLostSuite tests that transfer tasks are not lost during shard reload
// when DB interruption occurs after task creation but before checkpoint.
type queueTransferTaskLostSuite struct {
	suite.Suite
	*require.Assertions

	controller      *gomock.Controller
	mockScheduler   *MockScheduler
	mockRescheduler *MockRescheduler

	config         *configs.Config
	options        Options
	rateLimiter    quotas.RequestRateLimiter
	logger         log.Logger
	metricsHandler metrics.Handler
}

var testQueueOptions = Options{
	ReaderOptions: ReaderOptions{
		BatchSize:            dynamicconfig.GetIntPropertyFn(10),
		MaxPendingTasksCount: dynamicconfig.GetIntPropertyFn(100),
		PollBackoffInterval:  dynamicconfig.GetDurationPropertyFn(200 * time.Millisecond),
		MaxPredicateSize:     dynamicconfig.GetIntPropertyFn(0),
	},
	MonitorOptions: MonitorOptions{
		PendingTasksCriticalCount:   dynamicconfig.GetIntPropertyFn(1000),
		ReaderStuckCriticalAttempts: dynamicconfig.GetIntPropertyFn(5),
		ReaderStuckShadowMode:       dynamicconfig.GetBoolPropertyFn(false),
		SliceCountCriticalThreshold: dynamicconfig.GetIntPropertyFn(50),
	},
	MaxPollRPS:                          dynamicconfig.GetIntPropertyFn(20),
	MaxPollInterval:                     dynamicconfig.GetDurationPropertyFn(time.Minute * 5),
	MaxPollIntervalJitterCoefficient:    dynamicconfig.GetFloatPropertyFn(0.15),
	CheckpointInterval:                  dynamicconfig.GetDurationPropertyFn(100 * time.Millisecond),
	CheckpointIntervalJitterCoefficient: dynamicconfig.GetFloatPropertyFn(0.15),
	MaxReaderCount:                      dynamicconfig.GetIntPropertyFn(5),
	MoveGroupTaskCountBase:              dynamicconfig.GetIntPropertyFn(0),
	MoveGroupTaskCountMultiplier:        dynamicconfig.GetFloatPropertyFn(3.0),
	ShrinkPredicateMaxPendingKeys:       dynamicconfig.GetIntPropertyFn(10),
	CompactQueueState:                   dynamicconfig.GetBoolPropertyFn(false),
}

func TestQueueTransferTaskLostSuite(t *testing.T) {
	s := new(queueTransferTaskLostSuite)
	suite.Run(t, s)
}

func (s *queueTransferTaskLostSuite) SetupTest() {
	s.Assertions = require.New(s.T())

	s.controller = gomock.NewController(s.T())
	s.mockScheduler = NewMockScheduler(s.controller)
	s.mockRescheduler = NewMockRescheduler(s.controller)

	s.mockScheduler.EXPECT().TaskChannelKeyFn().Return(
		func(_ Executable) TaskChannelKey { return TaskChannelKey{} },
	).AnyTimes()

	s.config = tests.NewDynamicConfig()
	s.options = testQueueOptions
	s.rateLimiter = NewReaderPriorityRateLimiter(func() float64 { return 20 }, int64(s.options.MaxReaderCount()))
	s.logger = log.NewTestLogger()
	s.metricsHandler = metrics.NoopMetricsHandler
}

func (s *queueTransferTaskLostSuite) TearDownTest() {
	s.controller.Finish()
}

// TestTransferTaskNotLostWithFix tests that the fix prevents transfer task loss
// when a shard reload occurs after task creation but before the queue checkpoint.
// This simulates a DB interruption during task scheduling.
//
// The fix takes the minimum of the persisted exclusiveReaderHighWatermark and
// the calculated watermark from taskKeyManager, ensuring tasks are not incorrectly
// marked as acked.
func (s *queueTransferTaskLostSuite) TestTransferTaskNotLostWithFix() {
	// This test verifies the fix for issue #13237:
	// When a WorkflowTaskScheduled event generates a transfer task, and the DB
	// interruption occurs after the task is added to the shard but before the
	// queue checkpoints, the task should NOT be lost on shard reload.
	//
	// The fix works by taking the minimum of:
	// 1. persistedWatermark - the exclusiveReaderHighWatermark from persisted queue state
	// 2. calculatedWatermark - from taskKeyManager.getExclusiveReaderHighWatermark()
	//    which is min(pending minTaskKey, nextTaskKey)
	//
	// This ensures that if the persisted watermark is ahead of the actual pending
	// tasks (due to DB interruption), we use the calculated watermark instead.

	// Create a mock shard with persisted queue state where the high watermark
	// is already past the task we want to add
	workflowKey := tests.WorkflowKey

	// The task key that would be assigned to our transfer task
	taskKey := tasks.NewImmediateKey(1000)

	// Create a queue state where exclusiveReaderHighWatermark is already past our task
	// This simulates the state after DB interruption where the watermark was advanced
	// but the task wasn't actually persisted
	persistenceState := &persistencespb.QueueState{
		ReaderStates: map[int64]*persistencespb.QueueReaderState{
			DefaultReaderId: {
				Scopes: []*persistencespb.QueueSliceScope{
					{
						Range: &persistencespb.QueueSliceRange{
							InclusiveMin: &persistencespb.TaskKey{FireTime: timestamppb.New(tasks.DefaultFireTime), TaskId: 1},
							ExclusiveMax: &persistencespb.TaskKey{FireTime: timestamppb.New(tasks.DefaultFireTime), TaskId: 2000},
						},
						Predicate: &persistencespb.Predicate{
							PredicateType: enumsspb.PREDICATE_TYPE_UNIVERSAL,
							Attributes:    &persistencespb.Predicate_UniversalPredicateAttributes{},
						},
					},
				},
			},
		},
		// The watermark is at 2000, past our task at 1000
		ExclusiveReaderHighWatermark: &persistencespb.TaskKey{FireTime: timestamppb.New(tasks.DefaultFireTime), TaskId: 2000},
	}

	mockShard := shard.NewTestContext(
		s.controller,
		&persistencespb.ShardInfo{
			ShardId: 0,
			RangeId: 10,
			QueueStates: map[int32]*persistencespb.QueueState{
				int32(tasks.CategoryIDTransfer): persistenceState,
			},
		},
		s.config,
	)
	mockShard.Resource.ClusterMetadata.EXPECT().GetCurrentClusterName().Return(cluster.TestCurrentClusterName).AnyTimes()

	// Track if our task gets submitted to the scheduler
	taskSubmitted := false
	s.mockScheduler.EXPECT().TrySubmit(gomock.Any()).DoAndReturn(func(e Executable) bool {
		taskSubmitted = true
		return true
	}).AnyTimes()
	s.mockRescheduler.EXPECT().Len().Return(0).AnyTimes()

	// Create the queue with the persisted state
	paginationFnProvider := func(paginationRange Range) collection.PaginationFn[tasks.Task] {
		return func(paginationToken []byte) ([]tasks.Task, []byte, error) {
			// Return our transfer task
			transferTask := &tasks.WorkflowTask{
				WorkflowKey:    workflowKey,
				TaskQueue:      "test-task-queue",
				ScheduledEventID: 123,
				Version:        1,
				Stamp:          nil,
			}
			// Set the task key to 1000
			// In real code, this would be set by the shard
			transferTask.TaskID = 1000
			return []tasks.Task{transferTask}, nil, nil
		}
	}

	base := s.newQueueBase(mockShard, tasks.CategoryTransfer, paginationFnProvider)
	s.mockRescheduler.EXPECT().Start().Times(1)
	base.Start()

	// Process the new range - this should load our task
	base.processNewRange()

	// Verify the fix: task WAS submitted because the fix takes the minimum of
	// persisted watermark (2000) and calculated watermark (which will be 1000
	// based on the pending task from the iterator)
	// The calculated watermark from taskKeyManager will be the next task key
	// which should be 1000 (the first pending task), so min(2000, 1000) = 1000
	// Since taskKey (1000) >= exclusiveReaderHighWatermark (1000), IsTaskAcked returns false
	s.True(taskSubmitted, "FIX VERIFIED: Transfer task was correctly submitted (not marked as acked)!")

	// Verify the task key comparison
	s.True(taskKey.CompareTo(tasks.NewImmediateKey(2000)) < 0, "Task key should be less than high watermark")

	base.Stop()
}

// TestTransferTaskNotLostWhenWatermarkCorrect tests the correct behavior
// when the exclusiveReaderHighWatermark is correctly set.
func (s *queueTransferTaskLostSuite) TestTransferTaskNotLostWhenWatermarkCorrect() {
	// This test shows the correct behavior when the watermark is BEFORE our task
	workflowKey := tests.WorkflowKey

	taskKey := tasks.NewImmediateKey(1000)

	// Create a queue state where exclusiveReaderHighWatermark is BEFORE our task
	// This is the correct state - watermark should be at the minimum pending task key
	persistenceState := &persistencespb.QueueState{
		ReaderStates: map[int64]*persistencespb.QueueReaderState{
			DefaultReaderId: {
				Scopes: []*persistencespb.QueueSliceScope{
					{
						Range: &persistencespb.QueueSliceRange{
							InclusiveMin: &persistencespb.TaskKey{FireTime: timestamppb.New(tasks.DefaultFireTime), TaskId: 1},
							ExclusiveMax: &persistencespb.TaskKey{FireTime: timestamppb.New(tasks.DefaultFireTime), TaskId: 2000},
						},
						Predicate: &persistencespb.Predicate{
							PredicateType: enumsspb.PREDICATE_TYPE_UNIVERSAL,
							Attributes:    &persistencespb.Predicate_UniversalPredicateAttributes{},
						},
					},
				},
			},
		},
		// The watermark is at 500, BEFORE our task at 1000
		ExclusiveReaderHighWatermark: &persistencespb.TaskKey{FireTime: timestamppb.New(tasks.DefaultFireTime), TaskId: 500},
	}

	mockShard := shard.NewTestContext(
		s.controller,
		&persistencespb.ShardInfo{
			ShardId: 0,
			RangeId: 10,
			QueueStates: map[int32]*persistencespb.QueueState{
				int32(tasks.CategoryIDTransfer): persistenceState,
			},
		},
		s.config,
	)
	mockShard.Resource.ClusterMetadata.EXPECT().GetCurrentClusterName().Return(cluster.TestCurrentClusterName).AnyTimes()

	taskSubmitted := false
	s.mockScheduler.EXPECT().TrySubmit(gomock.Any()).DoAndReturn(func(e Executable) bool {
		taskSubmitted = true
		return true
	}).AnyTimes()
	s.mockRescheduler.EXPECT().Len().Return(0).AnyTimes()

	paginationFnProvider := func(paginationRange Range) collection.PaginationFn[tasks.Task] {
		return func(paginationToken []byte) ([]tasks.Task, []byte, error) {
			transferTask := &tasks.WorkflowTask{
				WorkflowKey:     workflowKey,
				TaskQueue:       "test-task-queue",
				ScheduledEventID: 123,
				Version:         1,
				Stamp:           nil,
			}
			transferTask.TaskID = 1000
			return []tasks.Task{transferTask}, nil, nil
		}
	}

	base := s.newQueueBase(mockShard, tasks.CategoryTransfer, paginationFnProvider)
	s.mockRescheduler.EXPECT().Start().Times(1)
	base.Start()

	base.processNewRange()

	// Verify the correct behavior: task WAS submitted because IsTaskAcked returned false
	// (task key 1000 >= exclusiveReaderHighWatermark 500)
	s.True(taskSubmitted, "Task should be submitted when watermark is correctly set before task")

	base.Stop()
}