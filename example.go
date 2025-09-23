// Package main provides an example of how to use the pipeline package.
package main

import (
	"context"
	"fmt"
	"time"

	"github.com/hat1wx/go-pipi/pipeline"
)

func main() {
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

	fmt.Println("Pipeline started, waiting for completion...")

	// Wait for pipeline to complete (with timeout)
	timeoutCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	// Create a channel to receive the result
	resultChan := make(chan interface{}, 1)
	errChan := make(chan error, 1)

	go func() {
		result, err := p.Result()
		if err != nil {
			errChan <- err
			return
		}
		resultChan <- result
	}()

	select {
	case result := <-resultChan:
		fmt.Printf("Pipeline completed successfully: %v\n", result)
		fmt.Printf("Pipeline status: %s\n", p.Status())

		// Print stage results
		for _, stage := range p.Stages() {
			result, err := stage.Result()
			if err != nil {
				fmt.Printf("Stage %s failed: %v\n", stage.Name(), err)
			} else {
				fmt.Printf("Stage %s completed: %v\n", stage.Name(), result)
			}
			fmt.Printf("Stage %s status: %s\n", stage.Name(), stage.Status())
		}
	case err := <-errChan:
		fmt.Printf("Pipeline failed: %v\n", err)
	case <-timeoutCtx.Done():
		fmt.Println("Pipeline timed out")
		p.Stop()
	}
}