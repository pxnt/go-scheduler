package pkg

import (
	"fmt"
	"sync/atomic"
	"temp/domain"
)

type Scheduler struct {
	runningWorkers atomic.Int32
	maxWorkers     int

	jobsChan  chan Job
	hooksChan chan domain.Hook
}

func NewScheduler(maxWorkers int) *Scheduler {
	return &Scheduler{
		maxWorkers:     maxWorkers,
		runningWorkers: atomic.Int32{},

		jobsChan:  make(chan Job, 10),
		hooksChan: make(chan domain.Hook),
	}
}

func (sc *Scheduler) AddJob(job Job) {
	sc.jobsChan <- job
}

func (sc *Scheduler) Start() {
	close(sc.jobsChan)
	// spinup workers
	sc.spinUpWorkers(sc.maxWorkers)
	// start listening hooks
	sc.hooksListener()
}

func (sc *Scheduler) spinUpWorkers(limit int) {
	for i := range limit {
		worker := NewWorker(i, sc.jobsChan, sc.hooksChan)
		sc.runningWorkers.Add(1)
		go worker.Start()
	}
	fmt.Println("Running workers: ", sc.runningWorkers.Load())
}

func (sc *Scheduler) hooksListener() {
	for {
		select {

		case hook := <-sc.hooksChan:
			switch hook.Status {
			case 0:
				sc.runningWorkers.Add(-1)
				_runningWorkers := sc.runningWorkers.Load()
				fmt.Println("Running workers: ", _runningWorkers)

				// exit
				if _runningWorkers == 0 {
					return
				}
			}

		}
	}
}
