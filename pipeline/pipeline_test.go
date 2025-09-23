package pipeline

import (
	"context"
	"testing"
	"time"
)

func TestBaseStage(t *testing.T) {
	stage := NewBaseStage("test-stage")

	// Test initial status
	if stage.Status() != StageStatusPending {
		t.Errorf("Expected status to be pending, got %s", stage.Status())
	}

	// Test starting the stage
	ctx := context.Background()
	if err := stage.Start(ctx); err != nil {
		t.Errorf("Failed to start stage: %v", err)
	}

	// Test status after start
	if stage.Status() != StageStatusRunning {
		t.Errorf("Expected status to be running, got %s", stage.Status())
	}

	// Wait for stage to complete
	result, err := stage.Result()
	if err != nil {
		t.Errorf("Stage failed: %v", err)
	}

	// Test status after completion
	if stage.Status() != StageStatusCompleted {
		t.Errorf("Expected status to be completed, got %s", stage.Status())
	}

	// Test result
	if result == nil {
		t.Error("Expected result to be non-nil")
	}
}

func TestBasePipeline(t *testing.T) {
	pipeline := NewBasePipeline("test-pipeline")

	// Test initial status
	if pipeline.Status() != PipelineStatusPending {
		t.Errorf("Expected status to be pending, got %s", pipeline.Status())
	}

	// Add stages
	stage1 := NewBaseStage("stage-1")
	stage2 := NewBaseStage("stage-2")

	pipeline.AddStage(stage1, ExecutionModeSerial)
	pipeline.AddStage(stage2, ExecutionModeSerial)

	// Test starting the pipeline
	ctx := context.Background()
	if err := pipeline.Start(ctx); err != nil {
		t.Errorf("Failed to start pipeline: %v", err)
	}

	// Test status after start
	if pipeline.Status() != PipelineStatusRunning {
		t.Errorf("Expected status to be running, got %s", pipeline.Status())
	}

	// Wait for pipeline to complete
	result, err := pipeline.Result()
	if err != nil {
		t.Errorf("Pipeline failed: %v", err)
	}

	// Test status after completion
	if pipeline.Status() != PipelineStatusCompleted {
		t.Errorf("Expected status to be completed, got %s", pipeline.Status())
	}

	// Test result
	if result == nil {
		t.Error("Expected result to be non-nil")
	}

	// Test stages
	stages := pipeline.Stages()
	if len(stages) != 2 {
		t.Errorf("Expected 2 stages, got %d", len(stages))
	}
}