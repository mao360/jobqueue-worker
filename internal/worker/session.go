package worker

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"sync"
	"time"

	"connectrpc.com/connect"
	v1 "github.com/mao360/jobqueue-proto/gen/go/jobqueue/v1"
	"github.com/mao360/jobqueue-proto/gen/go/jobqueue/v1/jobqueuev1connect"
	"github.com/mao360/jobqueue-worker/internal/domain"
	"github.com/mao360/jobqueue-worker/internal/handler"
)

type Config struct {
	WorkerID           string
	SupportedTaskTypes []string
	MaxConcurrentJobs  int32
}

type bidiStream = connect.BidiStreamForClient[v1.ConnectRequest, v1.ConnectResponse]

type Session struct {
	client   jobqueuev1connect.WorkerGatewayServiceClient
	cfg      Config
	handlers handler.Registry

	sends chan *v1.ConnectRequest

	mu     sync.Mutex
	active map[string]context.CancelFunc
	jobs   sync.WaitGroup
}

func NewSession(client jobqueuev1connect.WorkerGatewayServiceClient, cfg Config) *Session {
	return &Session{
		client:   client,
		cfg:      cfg,
		handlers: handler.Default(),
		sends:    make(chan *v1.ConnectRequest),
		active:   make(map[string]context.CancelFunc),
	}
}

func (s *Session) Run(ctx context.Context) error {
	sessCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	stream := s.client.Connect(sessCtx)

	if err := stream.Send(hello(s.cfg)); err != nil {
		return fmt.Errorf("send hello: %w", err)
	}

	writerDone := s.startWriter(sessCtx, stream)

	err := s.receive(sessCtx, stream)

	cancel()
	s.jobs.Wait()
	<-writerDone
	return err
}

func (s *Session) startWriter(ctx context.Context, stream *bidiStream) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-ctx.Done():
				return
			case msg := <-s.sends:
				if err := stream.Send(msg); err != nil {
					log.Printf("stream send: %v", err)
					return
				}
			}
		}
	}()
	return done
}

func (s *Session) receive(ctx context.Context, stream *bidiStream) error {
	for {
		resp, err := stream.Receive()
		if err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, context.Canceled) {
				return nil
			}
			return err
		}

		switch m := resp.Message.(type) {
		case *v1.ConnectResponse_Welcome:
			log.Printf("connected, assigned worker id %q", m.Welcome.AssignedWorkerId)
		case *v1.ConnectResponse_JobAssignment:
			s.assign(ctx, m.JobAssignment.Job)
		case *v1.ConnectResponse_Cancel:
			s.cancel(m.Cancel.JobId)
		case *v1.ConnectResponse_Heartbeat:
			s.emit(ctx, heartbeat(s.activeCount()))
		}
	}
}

func (s *Session) assign(ctx context.Context, job *v1.Job) {
	id := domain.TaskID(job.Id)

	h, ok := s.handlers[job.TaskType]
	if !ok {
		s.emit(ctx, result(domain.Failed(id, fmt.Errorf("unsupported task type %q", job.TaskType))))
		return
	}

	jobCtx, ok := s.register(ctx, job.Id)
	if !ok {
		s.emit(ctx, result(domain.Failed(id, errors.New("worker at capacity"))))
		return
	}

	s.emit(ctx, accepted(job.Id))

	s.jobs.Add(1)
	go func() {
		defer s.jobs.Done()
		defer s.finish(job.Id)
		s.run(ctx, jobCtx, job, h)
	}()
}

func (s *Session) run(sessCtx, jobCtx context.Context, job *v1.Job, h handler.Handler) {
	if job.TimeoutSeconds > 0 {
		var cancel context.CancelFunc
		jobCtx, cancel = context.WithTimeout(jobCtx, time.Duration(job.TimeoutSeconds)*time.Second)
		defer cancel()
	}

	s.emit(sessCtx, statusChanged(job.Id, v1.JobStatus_JOB_STATUS_PENDING, v1.JobStatus_JOB_STATUS_RUNNING))

	progress := func(percent int32, msg string) {
		s.emit(sessCtx, progressEvent(job.Id, percent, msg))
	}

	output, err := h(jobCtx, job.Payload, progress)
	s.emit(sessCtx, result(classify(job.Id, jobCtx, output, err)))
}

func (s *Session) register(parent context.Context, jobID string) (context.Context, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.active[jobID]; exists {
		return nil, false
	}
	if len(s.active) >= int(s.cfg.MaxConcurrentJobs) {
		return nil, false
	}
	jobCtx, cancel := context.WithCancel(parent)
	s.active[jobID] = cancel
	return jobCtx, true
}

func (s *Session) finish(jobID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if cancel, ok := s.active[jobID]; ok {
		cancel()
		delete(s.active, jobID)
	}
}

func (s *Session) cancel(jobID string) {
	s.mu.Lock()
	cancel, ok := s.active[jobID]
	s.mu.Unlock()
	if ok {
		cancel()
	}
}

func (s *Session) activeCount() int32 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return int32(len(s.active))
}

func (s *Session) emit(ctx context.Context, msg *v1.ConnectRequest) {
	select {
	case s.sends <- msg:
	case <-ctx.Done():
	}
}

func classify(jobID string, jobCtx context.Context, output []byte, err error) domain.Result {
	id := domain.TaskID(jobID)
	switch {
	case errors.Is(jobCtx.Err(), context.DeadlineExceeded):
		return domain.Failed(id, errors.New("timeout"))
	case errors.Is(jobCtx.Err(), context.Canceled):
		return domain.Cancelled(id)
	case err != nil:
		return domain.Failed(id, err)
	default:
		return domain.Succeeded(id, output)
	}
}