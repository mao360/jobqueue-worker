package worker

import (
	v1 "github.com/mao360/jobqueue-proto/gen/go/jobqueue/v1"
	"github.com/mao360/jobqueue-worker/internal/domain"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func hello(cfg Config) *v1.ConnectRequest {
	return &v1.ConnectRequest{Message: &v1.ConnectRequest_Hello{
		Hello: &v1.WorkerHello{
			WorkerId:           cfg.WorkerID,
			SupportedTaskTypes: cfg.SupportedTaskTypes,
			MaxConcurrentJobs:  cfg.MaxConcurrentJobs,
		},
	}}
}

func accepted(jobID string) *v1.ConnectRequest {
	return &v1.ConnectRequest{Message: &v1.ConnectRequest_JobAccepted{
		JobAccepted: &v1.JobAccepted{JobId: jobID},
	}}
}

func heartbeat(active int32) *v1.ConnectRequest {
	return &v1.ConnectRequest{Message: &v1.ConnectRequest_Heartbeat{
		Heartbeat: &v1.WorkerHeartbeat{ActiveJobs: active},
	}}
}

func progressEvent(jobID string, percent int32, msg string) *v1.ConnectRequest {
	return &v1.ConnectRequest{Message: &v1.ConnectRequest_JobEvent{
		JobEvent: &v1.JobEvent{
			JobId: jobID,
			At:    timestamppb.Now(),
			Event: &v1.JobEvent_Progress{
				Progress: &v1.JobProgress{Percent: percent, Message: msg},
			},
		},
	}}
}

func statusChanged(jobID string, from, to v1.JobStatus) *v1.ConnectRequest {
	return &v1.ConnectRequest{Message: &v1.ConnectRequest_JobEvent{
		JobEvent: &v1.JobEvent{
			JobId: jobID,
			At:    timestamppb.Now(),
			Event: &v1.JobEvent_StatusChanged{
				StatusChanged: &v1.JobStatusChanged{OldStatus: from, NewStatus: to},
			},
		},
	}}
}

func result(r domain.Result) *v1.ConnectRequest {
	return &v1.ConnectRequest{Message: &v1.ConnectRequest_JobResult{
		JobResult: &v1.JobResult{
			JobId:       string(r.TaskID),
			FinalStatus: jobStatus(r.Status),
			Result:      r.Output,
			Error:       r.Error,
		},
	}}
}

func jobStatus(s domain.Status) v1.JobStatus {
	switch s {
	case domain.StatusSucceeded:
		return v1.JobStatus_JOB_STATUS_SUCCEEDED
	case domain.StatusFailed:
		return v1.JobStatus_JOB_STATUS_FAILED
	case domain.StatusCancelled:
		return v1.JobStatus_JOB_STATUS_CANCELLED
	default:
		return v1.JobStatus_JOB_STATUS_UNSPECIFIED
	}
}