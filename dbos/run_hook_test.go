package dbos

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type runHookKey struct{}

// runHookRecorder records each call of a WorkflowRunHook and the error its end
// function received, keyed by workflow ID.
type runHookRecorder struct {
	mu    sync.Mutex
	infos map[string]WorkflowRunInfo
	ends  map[string]error
}

func (r *runHookRecorder) hook(ctx context.Context, info WorkflowRunInfo) (context.Context, func(error)) {
	r.mu.Lock()
	r.infos[info.ID] = info
	r.mu.Unlock()
	return context.WithValue(ctx, runHookKey{}, "run:"+info.ID), func(err error) {
		r.mu.Lock()
		r.ends[info.ID] = err
		r.mu.Unlock()
	}
}

func (r *runHookRecorder) get(id string) (WorkflowRunInfo, error, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	info, ok := r.infos[id]
	return info, r.ends[id], ok
}

func TestWorkflowRunHook(t *testing.T) {
	rec := &runHookRecorder{infos: map[string]WorkflowRunInfo{}, ends: map[string]error{}}
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true, workflowRunHook: rec.hook})

	errBody := errors.New("body failed")
	child := func(ctx Context, input string) (string, error) {
		return input, nil
	}
	// The body and its step must both see the hook's context.
	body := func(ctx Context, input string) (string, error) {
		fromStep, err := RunAsStep(ctx, func(stepCtx context.Context) (string, error) {
			v, _ := stepCtx.Value(runHookKey{}).(string)
			return v, nil
		})
		if err != nil {
			return "", err
		}
		fromBody, _ := ctx.Value(runHookKey{}).(string)
		if input == "fail" {
			return "", errBody
		}
		if input == "parent" {
			h, err := RunWorkflow(ctx, child, "child", WithWorkflowID("hook-child"))
			if err != nil {
				return "", err
			}
			if _, err := h.GetResult(); err != nil {
				return "", err
			}
		}
		return fromBody + "|" + fromStep, nil
	}
	RegisterWorkflow(dbosCtx, child)
	RegisterWorkflow(dbosCtx, body, WithWorkflowName("hooked"))
	queue, err := registerWFQ(dbosCtx, "hook-queue", WithPartitionQueue())
	require.NoError(t, err)
	require.NoError(t, Launch(dbosCtx))

	t.Run("Queued", func(t *testing.T) {
		before := time.Now().Add(-time.Second)
		attrs := map[string]any{"traceparent": "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"}
		h, err := RunWorkflow(dbosCtx, body, "ok", WithWorkflowID("hook-queued"),
			WithQueue(queue), WithQueuePartitionKey("tenant:a"), WithWorkflowAttributes(attrs))
		require.NoError(t, err)
		got, err := h.GetResult()
		require.NoError(t, err)
		assert.Equal(t, "run:hook-queued|run:hook-queued", got)

		info, endErr, ok := rec.get("hook-queued")
		require.True(t, ok, "hook was not called")
		assert.Equal(t, "hooked", info.Name)
		assert.Equal(t, "hook-queue", info.QueueName)
		assert.Equal(t, "tenant:a", info.QueuePartitionKey)
		assert.Empty(t, info.ParentWorkflowID)
		assert.Equal(t, attrs, info.Attributes)
		assert.True(t, info.CreatedAt.After(before) && !info.CreatedAt.After(time.Now()), "created at %v", info.CreatedAt)
		assert.True(t, info.DelayUntil.IsZero())
		assert.NoError(t, endErr)
	})

	t.Run("Delayed", func(t *testing.T) {
		h, err := RunWorkflow(dbosCtx, body, "ok", WithWorkflowID("hook-delayed"),
			WithQueue(queue), WithQueuePartitionKey("tenant:a"), WithDelay(50*time.Millisecond))
		require.NoError(t, err)
		_, err = h.GetResult()
		require.NoError(t, err)
		info, _, ok := rec.get("hook-delayed")
		require.True(t, ok)
		assert.False(t, info.DelayUntil.IsZero(), "delay not reported")
		assert.True(t, info.DelayUntil.After(info.CreatedAt))
	})

	t.Run("ChildAndDirect", func(t *testing.T) {
		h, err := RunWorkflow(dbosCtx, body, "parent", WithWorkflowID("hook-parent"))
		require.NoError(t, err)
		_, err = h.GetResult()
		require.NoError(t, err)
		parent, _, ok := rec.get("hook-parent")
		require.True(t, ok)
		assert.Empty(t, parent.QueueName)
		childInfo, _, ok := rec.get("hook-child")
		require.True(t, ok, "hook was not called for the child")
		assert.Equal(t, "hook-parent", childInfo.ParentWorkflowID)
	})

	t.Run("BodyError", func(t *testing.T) {
		h, err := RunWorkflow(dbosCtx, body, "fail", WithWorkflowID("hook-fail"))
		require.NoError(t, err)
		_, err = h.GetResult()
		require.Error(t, err)
		_, endErr, ok := rec.get("hook-fail")
		require.True(t, ok)
		assert.ErrorIs(t, endErr, errBody)
	})
}

func TestWithEnqueueAttributeMerges(t *testing.T) {
	caller := map[string]any{"tenant": "a"}
	var opts enqueueOptions
	for _, opt := range []EnqueueOption{WithEnqueueAttributes(caller), WithEnqueueAttribute("traceparent", "tp")} {
		opt(&opts)
	}
	assert.Equal(t, map[string]any{"tenant": "a", "traceparent": "tp"}, opts.attributes)
	assert.Equal(t, map[string]any{"tenant": "a"}, caller, "caller's map was modified")

	opts = enqueueOptions{}
	WithEnqueueAttribute("traceparent", "tp")(&opts)
	assert.Equal(t, map[string]any{"traceparent": "tp"}, opts.attributes)
}
