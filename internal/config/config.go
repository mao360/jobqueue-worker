package config

import "github.com/caarlos0/env/v11"

type Config struct {
	SchedulerURL       string   `env:"SCHEDULER_URL" envDefault:"http://localhost:8080"`
	WorkerID           string   `env:"WORKER_ID" envDefault:"worker-1"`
	SupportedTaskTypes []string `env:"SUPPORTED_TASK_TYPES" envDefault:"echo,sleep,hash"`
	MaxConcurrentJobs  int32    `env:"MAX_CONCURRENT_JOBS" envDefault:"4"`
}

func Load() (Config, error) {
	return env.ParseAs[Config]()
}
