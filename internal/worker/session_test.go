package worker

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	v1 "github.com/mao360/jobqueue-proto/gen/go/jobqueue/v1"
	"github.com/mao360/jobqueue-worker/internal/domain"
)

// expiredDeadline возвращает контекст, у которого дедлайн уже в прошлом:
// Err() сразу отдаёт DeadlineExceeded, без ожидания и Sleep.
func expiredDeadline(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Hour))
	t.Cleanup(cancel)
	return ctx
}

func cancelledCtx(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	return ctx
}

// classify — ядро cancel/timeout-семантики воркера. Ключевое здесь: порядок
// веток. Состояние jobCtx (deadline/cancel) имеет приоритет над ошибкой
// хэндлера, иначе отменённая задача, чей хэндлер вернул свою ошибку, была бы
// классифицирована как failed вместо cancelled.
func TestClassify(t *testing.T) {
	t.Parallel()

	handlerErr := errors.New("boom")

	tests := []struct {
		name       string
		jobCtx     context.Context
		output     []byte
		err        error
		wantStatus domain.Status
		wantOutput []byte
		wantError  string
	}{
		{
			name:       "succeeded",
			jobCtx:     context.Background(),
			output:     []byte("ok"),
			err:        nil,
			wantStatus: domain.StatusSucceeded,
			wantOutput: []byte("ok"),
		},
		{
			name:       "handler error",
			jobCtx:     context.Background(),
			err:        handlerErr,
			wantStatus: domain.StatusFailed,
			wantError:  "boom",
		},
		{
			name:       "timeout",
			jobCtx:     expiredDeadline(t),
			err:        nil,
			wantStatus: domain.StatusFailed,
			wantError:  "timeout",
		},
		{
			name:       "cancelled",
			jobCtx:     cancelledCtx(t),
			err:        nil,
			wantStatus: domain.StatusCancelled,
		},
		{
			// deadline имеет приоритет над ошибкой хэндлера
			name:       "timeout wins over handler error",
			jobCtx:     expiredDeadline(t),
			err:        handlerErr,
			wantStatus: domain.StatusFailed,
			wantError:  "timeout",
		},
		{
			// cancel имеет приоритет над ошибкой хэндлера
			name:       "cancel wins over handler error",
			jobCtx:     cancelledCtx(t),
			err:        handlerErr,
			wantStatus: domain.StatusCancelled,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := classify("job-1", tt.jobCtx, tt.output, tt.err)

			require.Equal(t, domain.TaskID("job-1"), got.TaskID)
			require.Equal(t, tt.wantStatus, got.Status)
			require.Equal(t, tt.wantOutput, got.Output)
			require.Equal(t, tt.wantError, got.Error)
		})
	}
}

func TestJobStatus(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		in   domain.Status
		want v1.JobStatus
	}{
		{name: "succeeded", in: domain.StatusSucceeded, want: v1.JobStatus_JOB_STATUS_SUCCEEDED},
		{name: "failed", in: domain.StatusFailed, want: v1.JobStatus_JOB_STATUS_FAILED},
		{name: "cancelled", in: domain.StatusCancelled, want: v1.JobStatus_JOB_STATUS_CANCELLED},
		{name: "unknown -> unspecified", in: domain.Status(0), want: v1.JobStatus_JOB_STATUS_UNSPECIFIED},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			require.Equal(t, tt.want, jobStatus(tt.in))
		})
	}
}

func newSession(maxJobs int32) *Session {
	return NewSession(nil, Config{WorkerID: "worker-1", MaxConcurrentJobs: maxJobs})
}

// register отвечает за дедуп задач и лимит параллелизма — без него один и тот
// же job_id мог бы запуститься дважды, а воркер — превысить заявленную ёмкость.
func TestSession_RegisterDedupAndCapacity(t *testing.T) {
	t.Parallel()

	s := newSession(2)
	ctx := context.Background()

	_, ok := s.register(ctx, "a")
	require.True(t, ok)
	require.Equal(t, int32(1), s.activeCount())

	_, ok = s.register(ctx, "a")
	require.False(t, ok, "повторный register того же job_id должен отбиваться")
	require.Equal(t, int32(1), s.activeCount())

	_, ok = s.register(ctx, "b")
	require.True(t, ok)
	require.Equal(t, int32(2), s.activeCount())

	_, ok = s.register(ctx, "c")
	require.False(t, ok, "на полной ёмкости register должен отбиваться")
	require.Equal(t, int32(2), s.activeCount())
}

func TestSession_CancelStopsJobContext(t *testing.T) {
	t.Parallel()

	s := newSession(4)

	jobCtx, ok := s.register(context.Background(), "a")
	require.True(t, ok)

	s.cancel("a")

	require.Error(t, jobCtx.Err())
	require.ErrorIs(t, jobCtx.Err(), context.Canceled)

	// cancel несуществующего job_id — no-op, не паникует
	require.NotPanics(t, func() { s.cancel("ghost") })
}

func TestSession_FinishReleasesSlot(t *testing.T) {
	t.Parallel()

	s := newSession(4)

	jobCtx, ok := s.register(context.Background(), "a")
	require.True(t, ok)
	require.Equal(t, int32(1), s.activeCount())

	s.finish("a")

	require.Equal(t, int32(0), s.activeCount())
	require.ErrorIs(t, jobCtx.Err(), context.Canceled, "finish обязан отменить контекст задачи")

	// слот освободился — тот же id снова регистрируется
	_, ok = s.register(context.Background(), "a")
	require.True(t, ok)
}

// Гоняется под -race: конкурентные register/finish не должны ловить гонку на
// map активных задач.
func TestSession_ConcurrentRegisterFinish(t *testing.T) {
	t.Parallel()

	const goroutines = 16
	s := newSession(goroutines)
	ctx := context.Background()

	var wg sync.WaitGroup
	for g := range goroutines {
		wg.Add(1)
		go func() {
			defer wg.Done()
			id := string(rune('a' + g))
			_, ok := s.register(ctx, id)
			require.True(t, ok)
			s.finish(id)
		}()
	}
	wg.Wait()

	require.Equal(t, int32(0), s.activeCount())
}