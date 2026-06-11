package main

import (
	"fmt"
	"temp/pkg"
)

func main() {
	scheduler := pkg.NewScheduler(2)

	scheduler.AddJob(*pkg.NewJob("Task1", 1000))
	scheduler.AddJob(*pkg.NewJob("Task2", 2000))
	scheduler.AddJob(*pkg.NewJob("Task3", 1000))
	scheduler.AddJob(*pkg.NewJob("Task4", 1000))

	scheduler.Start()

	fmt.Println("Exit")
}
