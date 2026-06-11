package pkg

import (
	"fmt"
	"temp/domain"
)

type Worker struct {
	id int

	jobsChan  chan Job
	hooksChan chan domain.Hook
}

func NewWorker(id int, jobsChan chan Job, hooksChan chan domain.Hook) *Worker {
	return &Worker{
		id:        id,
		jobsChan:  jobsChan,
		hooksChan: hooksChan,
	}
}

func (wrk *Worker) Start() {
	// start consuming
	for job := range wrk.jobsChan {
		fmt.Println(fmt.Sprintf("Worker %d - %s [%dms]", wrk.id, job.Name, job.Duration))
		job.Exec()
	}

	// send end hook
	wrk.hooksChan <- domain.Hook{
		Id:     wrk.id,
		Status: 0,
	}
}
