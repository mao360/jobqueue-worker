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
	"github.com/mao360/jobqueue-worker/internal/config"
	"github.com/mao360/jobqueue-worker/internal/worker"
	"golang.org/x/net/http2"
)

const reconnectBackoff = time.Second

type App struct {
	client       jobqueuev1connect.WorkerGatewayServiceClient
	cfg          worker.Config
	schedulerURL string
}

func New() (*App, error) {
	cfg, err := config.Load()
	if err != nil {
		return nil, err
	}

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
		cfg.SchedulerURL,
		connect.WithGRPC(),
	)

	return &App{
		client:       client,
		schedulerURL: cfg.SchedulerURL,
		cfg: worker.Config{
			WorkerID:           cfg.WorkerID,
			SupportedTaskTypes: cfg.SupportedTaskTypes,
			MaxConcurrentJobs:  cfg.MaxConcurrentJobs,
		},
	}, nil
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
			log.Printf("reconnecting to %s", a.schedulerURL)
		}
	}
}