package dbos

import (
	"context"
	"time"
)

// WorkflowRunInfo describes one execution of a workflow body, as the
// workflow's status row reads when the execution starts.
type WorkflowRunInfo struct {
	ID                string
	Name              string
	QueueName         string // empty for a workflow started without a queue
	QueuePartitionKey string
	Priority          int
	ParentWorkflowID  string    // empty for a root workflow
	CreatedAt         time.Time // when the workflow was first started or enqueued
	DelayUntil        time.Time // zero unless the workflow was enqueued with a delay
	RecoveryAttempts  int       // the row's recovery_attempts after this execution claimed it
	Attributes        map[string]any
}

// WorkflowRunHook is called in a workflow's goroutine before each execution
// of its body: the first run, a dequeue, or a recovery. The body, and every
// step it runs, gets runCtx, which must derive from ctx. end is called with
// the body's error when the body returns.
//
// The hook is not durable: a recovered workflow calls it again. Use it for
// observability, not for anything the body depends on.
type WorkflowRunHook func(ctx context.Context, info WorkflowRunInfo) (runCtx context.Context, end func(error))
