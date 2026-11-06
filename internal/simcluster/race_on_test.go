//go:build race

package simcluster

// defaultSchedules is small under the race detector. A schedule runs on one goroutine,
// so the detector finds nothing in it and costs six times the CPU. The ci job named
// simulate runs thousands without it.
const defaultSchedules = 150
