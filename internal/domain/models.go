package domain

import "time"

type TaskID string

type Task struct {
	ID      TaskID
	Type    string
	Payload []byte
	Timeout time.Duration
}

type Status int

const (
	StatusSucceeded Status = iota + 1
	StatusFailed
	StatusCancelled
)

type Result struct {
	TaskID TaskID
	Status Status
	Output []byte
	Error  string
}

func Succeeded(id TaskID, output []byte) Result {
	return Result{TaskID: id, Status: StatusSucceeded, Output: output}
}

func Failed(id TaskID, err error) Result {
	var msg string
	if err != nil {
		msg = err.Error()
	}
	return Result{TaskID: id, Status: StatusFailed, Error: msg}
}

func Cancelled(id TaskID) Result {
	return Result{TaskID: id, Status: StatusCancelled}
}