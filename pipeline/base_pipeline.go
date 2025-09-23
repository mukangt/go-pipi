package pipeline

import (
	"context"
	"fmt"
	"sync"
	"time"
)

// stageNode represents a stage in the pipeline with its execution mode
type stageNode struct {
	stage Stage
	mode  ExecutionMode
}

// BasePipeline provides a basic implementation of the Pipeline interface
type BasePipeline struct {
	name      string
	status    PipelineStatus
	startTime time.Time
	endTime   time.Time
	result    interface{}
	err       error
	stages    []stageNode
	mutex     sync.RWMutex
	cancel    context.CancelFunc
}

// NewBasePipeline creates a new BasePipeline with the given name
func NewBasePipeline(name string) *BasePipeline {
	return &BasePipeline{
		name:   name,
		status: PipelineStatusPending,
		stages: make([]stageNode, 0),
	}
}

// Start begins the execution of the pipeline
func (p *BasePipeline) Start(ctx context.Context) error {
	p.mutex.Lock()
	if p.status != PipelineStatusPending {
		p.mutex.Unlock()
		return fmt.Errorf("pipeline %s is not in pending state", p.name)
	}
	p.status = PipelineStatusRunning
	p.startTime = time.Now()
	p.mutex.Unlock()

	// Create a context with cancel for this pipeline
	ctx, cancel := context.WithCancel(ctx)
	p.cancel = cancel

	// Execute stages according to their mode
	go func() {
		defer func() {
			p.mutex.Lock()
			p.endTime = time.Now()
			p.mutex.Unlock()
		}()

		for _, node := range p.stages {
			if p.Status() == PipelineStatusStopped {
				return
			}

			switch node.mode {
			case ExecutionModeSerial:
				if err := p.executeStage(ctx, node.stage); err != nil {
					p.mutex.Lock()
					p.status = PipelineStatusFailed
					p.err = err
					p.mutex.Unlock()
					return
				}
			case ExecutionModeParallel:
				if err := p.executeStagesParallel(ctx, p.getParallelStages(node)); err != nil {
					p.mutex.Lock()
					p.status = PipelineStatusFailed
					p.err = err
					p.mutex.Unlock()
					return
				}
			}
		}

		// All stages completed successfully
		p.mutex.Lock()
		p.status = PipelineStatusCompleted
		p.result = fmt.Sprintf("Pipeline %s completed successfully", p.name)
		p.mutex.Unlock()
	}()

	return nil
}

// executeStage executes a single stage and waits for its completion
func (p *BasePipeline) executeStage(ctx context.Context, stage Stage) error {
	if err := stage.Start(ctx); err != nil {
		return err
	}

	// Wait for stage completion
	_, err := stage.Result()
	return err
}

// getParallelStages gets all consecutive stages with parallel execution mode
func (p *BasePipeline) getParallelStages(startNode stageNode) []Stage {
	var parallelStages []Stage
	for _, node := range p.stages {
		if node.mode == ExecutionModeParallel {
			parallelStages = append(parallelStages, node.stage)
		} else {
			break
		}
	}
	return parallelStages
}

// executeStagesParallel executes multiple stages in parallel
func (p *BasePipeline) executeStagesParallel(ctx context.Context, stages []Stage) error {
	var wg sync.WaitGroup
	errChan := make(chan error, len(stages))

	for _, stage := range stages {
		wg.Add(1)
		go func(s Stage) {
			defer wg.Done()
			if err := p.executeStage(ctx, s); err != nil {
				errChan <- err
			}
		}(stage)
	}

	wg.Wait()
	close(errChan)

	// Check if any stage failed
	for err := range errChan {
		if err != nil {
			return err
		}
	}

	return nil
}

// Stop halts the execution of the pipeline and all its stages
func (p *BasePipeline) Stop() error {
	p.mutex.Lock()
	defer p.mutex.Unlock()

	if p.status != PipelineStatusRunning {
		return fmt.Errorf("pipeline %s is not running", p.name)
	}

	if p.cancel != nil {
		p.cancel()
	}

	// Stop all running stages
	for _, node := range p.stages {
		if node.stage.Status() == StageStatusRunning {
			node.stage.Stop()
		}
	}

	p.status = PipelineStatusStopped
	p.endTime = time.Now()
	return nil
}

// Status returns the current status of the pipeline
func (p *BasePipeline) Status() PipelineStatus {
	p.mutex.RLock()
	defer p.mutex.RUnlock()
	return p.status
}

// Name returns the name of the pipeline
func (p *BasePipeline) Name() string {
	return p.name
}

// AddStage adds a stage to the pipeline
func (p *BasePipeline) AddStage(stage Stage, mode ExecutionMode) error {
	p.mutex.Lock()
	defer p.mutex.Unlock()

	if p.status != PipelineStatusPending {
		return fmt.Errorf("cannot add stage to pipeline %s that is not in pending state", p.name)
	}

	p.stages = append(p.stages, stageNode{stage: stage, mode: mode})
	return nil
}

// Stages returns all stages in the pipeline
func (p *BasePipeline) Stages() []Stage {
	p.mutex.RLock()
	defer p.mutex.RUnlock()

	stages := make([]Stage, len(p.stages))
	for i, node := range p.stages {
		stages[i] = node.stage
	}
	return stages
}

// Result returns the result of the pipeline execution
func (p *BasePipeline) Result() (interface{}, error) {
	p.mutex.RLock()
	defer p.mutex.RUnlock()
	return p.result, p.err
}

// Error returns the error if the pipeline failed
func (p *BasePipeline) Error() error {
	p.mutex.RLock()
	defer p.mutex.RUnlock()
	return p.err
}

// StartTime returns when the pipeline started executing
func (p *BasePipeline) StartTime() time.Time {
	p.mutex.RLock()
	defer p.mutex.RUnlock()
	return p.startTime
}

// EndTime returns when the pipeline finished executing
func (p *BasePipeline) EndTime() time.Time {
	p.mutex.RLock()
	defer p.mutex.RUnlock()
	return p.endTime
}