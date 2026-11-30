//go:build race

package simcluster

// A schedule runs on one goroutine, so the race detector finds nothing in it and costs
// six times the CPU, which starves the rest of go test -race. Under the detector this
// package keeps a small seeded run. The ci job named simulate runs all of it without.
const (
	defaultSchedules = 25
	underRace        = true
)
