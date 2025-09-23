package pipeline

import (
	"context"
	"time"
)

// PipelineStatus represents the current status of a pipeline
type PipelineStatus string

const (
	PipelineStatusPending   PipelineStatus = "pending"
	PipelineStatusRunning   PipelineStatus = "running"
	PipelineStatusCompleted PipelineStatus = "completed"
	PipelineStatusFailed    PipelineStatus = "failed"
	PipelineStatusStopped   PipelineStatus = "stopped"
)

// ExecutionMode defines how stages are executed
type ExecutionMode string

const (
	ExecutionModeSerial   ExecutionMode = "serial"
	ExecutionModeParallel ExecutionMode = "parallel"
)

// Pipeline defines the interface for a pipeline
type Pipeline interface {
	// Start begins the execution of the pipeline
	// It should return immediately and run in the background
	Start(ctx context.Context) error

	// Stop halts the execution of the pipeline and all its stages
	Stop() error

	// Status returns the current status of the pipeline
	Status() PipelineStatus

	// Name returns the name of the pipeline
	Name() string

	// AddStage adds a stage to the pipeline
	AddStage(stage Stage, mode ExecutionMode) error

	// Stages returns all stages in the pipeline
	Stages() []Stage

	// Result returns the result of the pipeline execution
	// It should block until the pipeline is completed or failed
	Result() (interface{}, error)

	// Error returns the error if the pipeline failed
	Error() error

	// StartTime returns when the pipeline started executing
	StartTime() time.Time

	// EndTime returns when the pipeline finished executing
	EndTime() time.Time
}