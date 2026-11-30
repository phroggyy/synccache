package main

import (
	"cmp"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"
)

// answer is what one read of one key returned, judged against what the cluster promised.
type answer uint8

const (
	// correct is a value at the acknowledged seq or newer for a live key, and a miss for a
	// deleted one.
	correct answer = iota
	// behind is an older value of a live key, or any value of a deleted one.
	behind
	// missing is a miss on a live key.
	missing
	// failed means no answer came back, or it was an error.
	failed
	answers
)

func (a answer) String() string {
	return [...]string{"correct", "behind", "missing", "failed"}[a]
}

// reply is one HTTP read: the seq it returned, or that it missed, or why it failed.
type reply struct {
	seq  uint64
	hit  bool
	fail bool
	why  string
}

// promise is what the cluster acknowledged for one key.
type promise struct {
	key     string
	seq     uint64
	deleted bool
}

func (p promise) judge(r reply) answer {
	switch {
	case r.fail:
		return failed
	case p.deleted && r.hit:
		return behind
	case p.deleted:
		return correct
	case !r.hit:
		return missing
	case r.seq < p.seq:
		return behind
	default:
		return correct
	}
}

// truth holds every promise. A key leaves it when a Delete starts, because a Delete that fails
// may still land, and it returns as deleted only once the Delete is acknowledged.
type truth struct {
	mu       sync.Mutex
	promises map[string]promise
}

func newTruth() *truth { return &truth{promises: make(map[string]promise)} }

func (t *truth) acked(key string, seq uint64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if p, ok := t.promises[key]; !ok || seq > p.seq {
		t.promises[key] = promise{key: key, seq: seq}
	}
}

func (t *truth) deleting(key string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.promises, key)
}

func (t *truth) deleted(key string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.promises[key] = promise{key: key, deleted: true}
}

func (t *truth) of(key string) (promise, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	p, ok := t.promises[key]
	return p, ok
}

func (t *truth) all() []promise {
	t.mu.Lock()
	defer t.mu.Unlock()
	return slices.SortedFunc(maps.Values(t.promises), func(a, b promise) int { return cmp.Compare(a.key, b.key) })
}

const (
	writtenOncePrefix = "f"
	pairPrefix        = "p"
	reversePrefix     = "q"

	setThenDelete = "Set then Delete"
	deleteThenSet = "Delete then Set"
)

func isWrittenOnce(key string) bool { return strings.HasPrefix(key, writtenOncePrefix) }

// countPrefix counts the promises of one kind of pair.
func countPrefix(promises []promise, prefix string) int {
	n := 0
	for _, p := range promises {
		if strings.HasPrefix(p.key, prefix) {
			n++
		}
	}
	return n
}

// under counts the windows shorter than limit.
func under(windows []time.Duration, limit time.Duration) int {
	n := 0
	for _, w := range windows {
		if w < limit {
			n++
		}
	}
	return n
}

// tally counts answers by kind.
type tally [answers]int

func (t tally) String() string {
	return fmt.Sprintf("correct=%d behind=%d missing=%d failed=%d", t[correct], t[behind], t[missing], t[failed])
}

func (t tally) clean() bool { return t[behind]+t[missing]+t[failed] == 0 }

// sheet is the latest answer for every promise on every route. A key's row is settled once
// every route answered correctly.
type sheet struct {
	routes  []string
	answers map[promise][]answer
}

func newSheet(routes []string, promises []promise) *sheet {
	s := &sheet{routes: routes, answers: make(map[promise][]answer, len(promises))}
	for _, p := range promises {
		row := make([]answer, len(routes))
		for i := range row {
			row[i] = failed
		}
		s.answers[p] = row
	}
	return s
}

func (s *sheet) unsettled() []promise {
	var out []promise
	for p, row := range s.answers {
		if slices.ContainsFunc(row, func(a answer) bool { return a != correct }) {
			out = append(out, p)
		}
	}
	return out
}

// summary is one route group's view of a sheet. Still counts the live keys that were written
// once and never again, so only a handoff can have kept them. Live counts the rest.
type summary struct {
	Still, Live, Deleted tally
}

func (s summary) clean() bool { return s.Still.clean() && s.Live.clean() && s.Deleted.clean() }

func (s *summary) add(other summary) {
	for a := range answers {
		s.Still[a] += other.Still[a]
		s.Live[a] += other.Live[a]
		s.Deleted[a] += other.Deleted[a]
	}
}

// summarize counts the answers of the routes keep picks.
func (s *sheet) summarize(keep func(route string) bool) summary {
	var out summary
	for p, row := range s.answers {
		for i, a := range row {
			if !keep(s.routes[i]) {
				continue
			}
			switch {
			case p.deleted:
				out.Deleted[a]++
			case isWrittenOnce(p.key):
				out.Still[a]++
			default:
				out.Live[a]++
			}
		}
	}
	return out
}

// lost lists live keys no route could return at their acknowledged seq, though a route did
// answer. resurrected lists deleted keys some route still returned.
func (s *sheet) lost() (lost []promise, resurrected []promise) {
	for p, row := range s.answers {
		if p.deleted {
			if slices.Contains(row, behind) {
				resurrected = append(resurrected, p)
			}
			continue
		}
		if !slices.Contains(row, correct) && slices.ContainsFunc(row, func(a answer) bool { return a != failed }) {
			lost = append(lost, p)
		}
	}
	return lost, resurrected
}
