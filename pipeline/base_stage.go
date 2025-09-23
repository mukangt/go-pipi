package pipeline

import (
	"context"
	"fmt"
	"sync"
	"time"
)

// BaseStage provides a basic implementation of the Stage interface
type BaseStage struct {
	name      string
	status    StageStatus
	startTime time.Time
	endTime   time.Time
	result    interface{}
	err       error
	mutex     sync.RWMutex
	cancel    context.CancelFunc
}

// NewBaseStage creates a new BaseStage with the given name
func NewBaseStage(name string) *BaseStage {
	return &BaseStage{
		name:   name,
		status: StageStatusPending,
	}
}

// Start begins the execution of the stage
func (s *BaseStage) Start(ctx context.Context) error {
	s.mutex.Lock()
	if s.status != StageStatusPending {
		s.mutex.Unlock()
		return fmt.Errorf("stage %s is not in pending state", s.name)
	}
	s.status = StageStatusRunning
	s.startTime = time.Now()
	s.mutex.Unlock()

	// Create a context with cancel for this stage
	ctx, cancel := context.WithCancel(ctx)
	s.cancel = cancel

	// In a real implementation, this would do actual work
	// For now, we'll just simulate work with a sleep
	go func() {
		defer func() {
			s.mutex.Lock()
			s.endTime = time.Now()
			s.mutex.Unlock()
		}()

		select {
		case <-time.After(2 * time.Second):
			s.mutex.Lock()
			s.status = StageStatusCompleted
			s.result = fmt.Sprintf("Stage %s completed successfully", s.name)
			s.mutex.Unlock()
		case <-ctx.Done():
			s.mutex.Lock()
			s.status = StageStatusStopped
			s.err = ctx.Err()
			s.mutex.Unlock()
		}
	}()

	return nil
}

// Stop halts the execution of the stage
func (s *BaseStage) Stop() error {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	if s.status != StageStatusRunning {
		return fmt.Errorf("stage %s is not running", s.name)
	}

	if s.cancel != nil {
		s.cancel()
	}

	s.status = StageStatusStopped
	s.endTime = time.Now()
	return nil
}

// Status returns the current status of the stage
func (s *BaseStage) Status() StageStatus {
	s.mutex.RLock()
	defer s.mutex.RUnlock()
	return s.status
}

// Name returns the name of the stage
func (s *BaseStage) Name() string {
	return s.name
}

// Result returns the result of the stage execution
func (s *BaseStage) Result() (interface{}, error) {
	s.mutex.RLock()
	defer s.mutex.RUnlock()
	return s.result, s.err
}

// Error returns the error if the stage failed
func (s *BaseStage) Error() error {
	s.mutex.RLock()
	defer s.mutex.RUnlock()
	return s.err
}

// StartTime returns when the stage started executing
func (s *BaseStage) StartTime() time.Time {
	s.mutex.RLock()
	defer s.mutex.RUnlock()
	return s.startTime
}

// EndTime returns when the stage finished executing
func (s *BaseStage) EndTime() time.Time {
	s.mutex.RLock()
	defer s.mutex.RUnlock()
	return s.endTime
}