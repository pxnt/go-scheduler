package pkg

import (
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"temp/domain"
)

type WorkersConfig struct {
	NumberOfWorkers int
}

type Scheduler struct {
	mu             sync.Mutex
	runningWorkers []*Worker

	jobsChan  chan Job
	hooksChan chan domain.Hook

	workersConfig WorkersConfig
}

var _i = atomic.Int32{}

func NewScheduler(workersConfig WorkersConfig) *Scheduler {
	return &Scheduler{
		mu:             sync.Mutex{},
		runningWorkers: []*Worker{},

		jobsChan:  make(chan Job, 10),
		hooksChan: make(chan domain.Hook),

		workersConfig: workersConfig,
	}
}

func (sc *Scheduler) AddJob(job Job) {
	sc.jobsChan <- job
}

func (sc *Scheduler) Start() {
	// spinup workers
	sc.manageWorkers()
}

func (sc *Scheduler) SetWorkers(limit int) {
	sc.workersConfig.NumberOfWorkers = limit
	sc.manageWorkers()
}

func (sc *Scheduler) manageWorkers() {
	_runningWorkers := len(sc.runningWorkers)

	if _runningWorkers == sc.workersConfig.NumberOfWorkers {
		return // do nothing
	} else if _runningWorkers < sc.workersConfig.NumberOfWorkers {
		// scaleUp
		increaseBy := sc.workersConfig.NumberOfWorkers - _runningWorkers
		sc.scaleUpWorkers(increaseBy)
	} else {
		// scaleDown
		decreaseBy := _runningWorkers - sc.workersConfig.NumberOfWorkers
		sc.scaleDownWorkers(decreaseBy)
	}
}

func (sc *Scheduler) scaleUpWorkers(limit int) {
	for range limit {
		id := _i.Add(1)
		worker := NewWorker(int(id), sc.jobsChan)

		sc.mu.Lock()
		sc.runningWorkers = append(sc.runningWorkers, worker)
		sc.mu.Unlock()

		go worker.Start()
		go sc.addListener(worker)
	}

	fmt.Printf("Scaled up: %d - Total: %d \n", limit, len(sc.runningWorkers))
}

func (sc *Scheduler) scaleDownWorkers(limit int) {
	workerIdxsToStop := map[int]bool{}
	// find n <limit> random index to stop
	for {
		if len(workerIdxsToStop) == limit {
			break
		}
		randIdx := rand.Intn(len(sc.runningWorkers))
		workerIdxsToStop[randIdx] = true
	}

	for idx := range workerIdxsToStop {
		worker := sc.runningWorkers[idx]

		quitHook := domain.Hook{
			Id:     -1,
			Status: -1,
		}
		worker.GetInBoundChan() <- quitHook
	}
}

func (sc *Scheduler) addListener(worker *Worker) {
	for {
		select {
		case hook := <-worker.GetOutBoundChan():
			sc.handleWorkerMessages(hook)
		}
	}
}

func (sc *Scheduler) handleWorkerMessages(hook domain.Hook) {
	if hook.Status == -1 {
		_newRunningWorkers := []*Worker{}
		sc.mu.Lock()
		defer sc.mu.Unlock()

		for _, worker := range sc.runningWorkers {
			if worker.Id != hook.Id {
				_newRunningWorkers = append(_newRunningWorkers, worker)
			}
		}

		sc.runningWorkers = _newRunningWorkers
	}
}
