# Go Pipi

A Go library for creating and managing pipelines with serial and parallel stage execution.

## Features

1. Design a task flow tool that supports pipelines and stages
2. Stages can be executed in parallel or serially
3. Each pipeline supports start, stop, and status query
4. Each stage also supports individual start, stop, and status query

## Installation

```bash
go get github.com/hat1wx/go-pipi
```

## Usage

```go
// Create a new pipeline
p := pipeline.NewBasePipeline("example-pipeline")

// Create some stages
stage1 := pipeline.NewBaseStage("stage-1")
stage2 := pipeline.NewBaseStage("stage-2")
stage3 := pipeline.NewBaseStage("stage-3")

// Add stages to the pipeline
// First stage runs serially
p.AddStage(stage1, pipeline.ExecutionModeSerial)
// Next two stages run in parallel
p.AddStage(stage2, pipeline.ExecutionModeParallel)
p.AddStage(stage3, pipeline.ExecutionModeParallel)

// Start the pipeline
ctx := context.Background()
if err := p.Start(ctx); err != nil {
    fmt.Printf("Error starting pipeline: %v\n", err)
    return
}

// Wait for pipeline to complete
result, err := p.Result()
if err != nil {
    fmt.Printf("Pipeline failed: %v\n", err)
    return
}

fmt.Printf("Pipeline completed successfully: %v\n", result)
```

## Interfaces

### Stage Interface

The Stage interface defines the contract for a pipeline stage:

```go
type Stage interface {
    // Start begins the execution of the stage
    Start(ctx context.Context) error

    // Stop halts the execution of the stage
    Stop() error

    // Status returns the current status of the stage
    Status() StageStatus

    // Name returns the name of the stage
    Name() string

    // Result returns the result of the stage execution
    Result() (interface{}, error)

    // Error returns the error if the stage failed
    Error() error

    // StartTime returns when the stage started executing
    StartTime() time.Time

    // EndTime returns when the stage finished executing
    EndTime() time.Time
}
```

### Pipeline Interface

The Pipeline interface defines the contract for a pipeline:

```go
type Pipeline interface {
    // Start begins the execution of the pipeline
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
    Result() (interface{}, error)

    // Error returns the error if the pipeline failed
    Error() error

    // StartTime returns when the pipeline started executing
    StartTime() time.Time

    // EndTime returns when the pipeline finished executing
    EndTime() time.Time
}
```

## Implementation

The library provides base implementations of both interfaces:

- `BaseStage`: A basic implementation of the Stage interface
- `BasePipeline`: A basic implementation of the Pipeline interface that supports both serial and parallel stage execution

## License

MIT