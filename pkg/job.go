package pkg

import (
	"time"
)

type Job struct {
	Name     string
	Duration int
}

func NewJob(name string, duration int) *Job {
	return &Job{
		Name:     name,
		Duration: duration,
	}
}

func (job *Job) Exec() {
	// fmt.Printf("Job %s: start\n", job.Name)
	time.Sleep(time.Duration(job.Duration) * time.Millisecond)
	// fmt.Printf("Job %s: done\n", job.Name)
}
