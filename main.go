package main

import (
	"fmt"
	"temp/pkg"
	"time"
)

func main() {
	scheduler := pkg.NewScheduler(pkg.WorkersConfig{
		NumberOfWorkers: 2,
	})
	scheduler.Start()

	scheduler.AddJob(*pkg.NewJob("Task1", 1000))
	scheduler.AddJob(*pkg.NewJob("Task2", 3000))
	scheduler.AddJob(*pkg.NewJob("Task3", 1000))
	scheduler.AddJob(*pkg.NewJob("Task4", 1000))
	scheduler.AddJob(*pkg.NewJob("Task5", 1000))
	scheduler.AddJob(*pkg.NewJob("Task6", 1000))

	time.Sleep(10 * time.Second)

	// scaleUp
	fmt.Printf("\n\n----------Scaling up....----------\n\n")
	scheduler.SetWorkers(4)

	scheduler.AddJob(*pkg.NewJob("Task7", 1000))
	scheduler.AddJob(*pkg.NewJob("Task8", 1000))
	scheduler.AddJob(*pkg.NewJob("Task9", 1000))
	scheduler.AddJob(*pkg.NewJob("Task10", 1000))
	scheduler.AddJob(*pkg.NewJob("Task11", 1000))
	scheduler.AddJob(*pkg.NewJob("Task12", 1000))
	scheduler.AddJob(*pkg.NewJob("Task13", 1000))

	time.Sleep(10 * time.Second)

	// scaleDown
	fmt.Printf("\n\n----------Scaling down....----------\n\n")
	scheduler.SetWorkers(2)

	scheduler.AddJob(*pkg.NewJob("Task14", 1000))
	scheduler.AddJob(*pkg.NewJob("Task15", 1000))
	scheduler.AddJob(*pkg.NewJob("Task16", 1000))
	scheduler.AddJob(*pkg.NewJob("Task17", 1000))
	scheduler.AddJob(*pkg.NewJob("Task18", 1000))
	scheduler.AddJob(*pkg.NewJob("Task19", 1000))

	time.Sleep(10 * time.Second)
	// select{}

	fmt.Println("Exit")
}
