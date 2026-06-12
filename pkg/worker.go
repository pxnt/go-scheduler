package pkg

import (
	"fmt"
	"temp/domain"
)

type Worker struct {
	Id int

	jobsChan     chan Job
	outboundChan chan domain.Hook
	inboundChan  chan domain.Hook
}

func NewWorker(id int, jobsChan chan Job) *Worker {
	return &Worker{
		Id:       id,
		jobsChan: jobsChan,

		outboundChan: make(chan domain.Hook),
		inboundChan:  make(chan domain.Hook),
	}
}

func (wrk *Worker) Start() {
	fmt.Printf("Worker %d up\n", wrk.Id)

	for {
		select {
		case hook := <-wrk.inboundChan:
			wrk.handleInboundHook(hook)
			return
		default:
		}

		select {
		case hook := <-wrk.inboundChan:
			wrk.handleInboundHook(hook)
			return
		case job := <-wrk.jobsChan:
			wrk.handleJob(job)
		}
	}
}

func (wrk *Worker) handleJob(job Job) {
	fmt.Printf("Worker %d - %s [%dms]\n", wrk.Id, job.Name, job.Duration)
	job.Exec()
}

func (wrk *Worker) handleInboundHook(hook domain.Hook) {
	if hook.Status == -1 {
		// close
		wrk.quit()
	}
}

func (wrk *Worker) quit() {
	// to remove from runningWorkers array
	wrk.outboundChan <- domain.Hook{
		Id: wrk.Id,
		Status: -1,
	}

	close(wrk.outboundChan)
	close(wrk.inboundChan)

	fmt.Printf("Worker %d down\n", wrk.Id)
}

func (wrk *Worker) GetOutBoundChan() chan domain.Hook {
	return wrk.outboundChan
}

func (wrk *Worker) GetInBoundChan() chan domain.Hook {
	return wrk.inboundChan
}
