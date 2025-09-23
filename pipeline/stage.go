package pipeline

import (
	"context"
	"time"
)

// StageStatus represents the current status of a stage
type StageStatus string

const (
	StageStatusPending   StageStatus = "pending"
	StageStatusRunning   StageStatus = "running"
	StageStatusCompleted StageStatus = "completed"
	StageStatusFailed    StageStatus = "failed"
	StageStatusStopped   StageStatus = "stopped"
)

// Stage defines the interface for a pipeline stage
type Stage interface {
	// Start begins the execution of the stage
	// It should return immediately and run in the background
	Start(ctx context.Context) error

	// Stop halts the execution of the stage
	Stop() error

	// Status returns the current status of the stage
	Status() StageStatus

	// Name returns the name of the stage
	Name() string

	// Result returns the result of the stage execution
	// It should block until the stage is completed or failed
	Result() (interface{}, error)

	// Error returns the error if the stage failed
	Error() error

	// StartTime returns when the stage started executing
	StartTime() time.Time

	// EndTime returns when the stage finished executing
	EndTime() time.Time
}