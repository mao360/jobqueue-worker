package app

import (
	"context"
	"crypto/tls"
	"log"
	"net"
	"net/http"
	"time"

	"connectrpc.com/connect"
	"github.com/mao360/jobqueue-proto/gen/go/jobqueue/v1/jobqueuev1connect"
	"github.com/mao360/jobqueue-worker/internal/worker"
	"golang.org/x/net/http2"
)

const (
	schedulerURL     = "http://localhost:8080"
	workerID         = "worker-1"
	reconnectBackoff = time.Second
)

type App struct {
	client jobqueuev1connect.WorkerGatewayServiceClient
	cfg    worker.Config
}

func New() *App {
	httpClient := &http.Client{
		Transport: &http2.Transport{
			AllowHTTP: true,
			DialTLSContext: func(ctx context.Context, network, addr string, _ *tls.Config) (net.Conn, error) {
				var d net.Dialer
				return d.DialContext(ctx, network, addr)
			},
		},
	}

	client := jobqueuev1connect.NewWorkerGatewayServiceClient(
		httpClient,
		schedulerURL,
		connect.WithGRPC(),
	)

	return &App{
		client: client,
		cfg: worker.Config{
			WorkerID:           workerID,
			SupportedTaskTypes: []string{"echo", "sleep", "hash"},
			MaxConcurrentJobs:  4,
		},
	}
}

func (a *App) Run(ctx context.Context) error {
	for {
		session := worker.NewSession(a.client, a.cfg)
		if err := session.Run(ctx); err != nil {
			log.Printf("session ended: %v", err)
		}

		select {
		case <-ctx.Done():
			return nil
		case <-time.After(reconnectBackoff):
			log.Printf("reconnecting to %s", schedulerURL)
		}
	}
}