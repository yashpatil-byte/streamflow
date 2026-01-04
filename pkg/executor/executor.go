package executor

import (
	"streamflow/pkg/event"
	"streamflow/pkg/operator"
	"sync"
)

// Executor manages parallel execution
type Executor struct {
	numWorkers int
	operators  []operator.Operator
}

func NewExecutor(numWorkers int) *Executor {
	return &Executor{
		numWorkers: numWorkers,
		operators:  make([]operator.Operator, 0),
	}
}

// ExecuteParallel runs operator with multiple workers
func (e *Executor) ExecuteParallel(op operator.Operator, in <-chan *event.Event, out chan<- *event.Event) {
	var wg sync.WaitGroup

	// Create per-worker channels
	workerInputs := make([]chan *event.Event, e.numWorkers)
	workerOutputs := make([]chan *event.Event, e.numWorkers)

	for i := 0; i < e.numWorkers; i++ {
		workerInputs[i] = make(chan *event.Event, 100)
		workerOutputs[i] = make(chan *event.Event, 100)
	}

	// Start workers
	for i := 0; i < e.numWorkers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			op.Process(workerInputs[idx], workerOutputs[idx])
		}(i)
	}

	// Distribute input events by key hash
	go func() {
		for evt := range in {
			workerIdx := hash(evt.Key) % e.numWorkers
			workerInputs[workerIdx] <- evt
		}

		// Close all worker inputs
		for i := 0; i < e.numWorkers; i++ {
			close(workerInputs[i])
		}
	}()

	// Merge worker outputs
	go func() {
		wg.Wait()
		for i := 0; i < e.numWorkers; i++ {
			close(workerOutputs[i])
		}
	}()

	// Collect from all workers
	mergeWg := sync.WaitGroup{}
	for i := 0; i < e.numWorkers; i++ {
		mergeWg.Add(1)
		go func(idx int) {
			defer mergeWg.Done()
			for evt := range workerOutputs[idx] {
				out <- evt
			}
		}(i)
	}

	mergeWg.Wait()
	close(out)
}

func hash(key string) int {
	h := 0
	for _, c := range key {
		h = 31*h + int(c)
	}
	if h < 0 {
		h = -h
	}
	return h
}

