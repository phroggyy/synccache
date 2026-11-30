package main

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestAReadIsJudgedAgainstWhatTheClusterPromised(t *testing.T) {
	live, gone := promise{key: "k", seq: 5}, promise{key: "k", deleted: true}
	tests := []struct {
		name string
		p    promise
		r    reply
		want answer
	}{
		{"the acknowledged seq", live, reply{seq: 5, hit: true}, correct},
		{"a newer seq", live, reply{seq: 6, hit: true}, correct},
		{"an older seq", live, reply{seq: 4, hit: true}, behind},
		{"a miss on a live key", live, reply{}, missing},
		{"a read that failed", live, reply{fail: true}, failed},
		{"a miss on a deleted key", gone, reply{}, correct},
		{"a deleted key that came back", gone, reply{seq: 1, hit: true}, behind},
		{"a failed read of a deleted key", gone, reply{fail: true}, failed},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.p.judge(tt.r); got != tt.want {
				t.Fatalf("got %s, want %s", got, tt.want)
			}
		})
	}
}

func TestADeleteVoidsThePromiseUntilItIsAcknowledged(t *testing.T) {
	tr := newTruth()
	tr.acked("k", 3)
	tr.deleting("k")
	if _, ok := tr.of("k"); ok {
		t.Fatal("a Delete in flight may land, so neither state is promised")
	}
	tr.deleted("k")
	if p, ok := tr.of("k"); !ok || !p.deleted {
		t.Fatalf("got %+v, %v", p, ok)
	}
}

func TestAnOlderAckNeverLowersAPromise(t *testing.T) {
	tr := newTruth()
	tr.acked("k", 7)
	tr.acked("k", 3)
	if p, _ := tr.of("k"); p.seq != 7 {
		t.Fatalf("seq %d", p.seq)
	}
}

func TestALostKeyIsOneNoRouteCouldReturn(t *testing.T) {
	gone := promise{key: "a", seq: 1}
	lagging := promise{key: "b", seq: 1}
	unread := promise{key: "c", seq: 1}
	back := promise{key: "d", deleted: true}
	s := newSheet([]string{"service", "pod-1"}, []promise{gone, lagging, unread, back})
	s.answers[gone] = []answer{missing, behind}
	s.answers[lagging] = []answer{correct, behind}
	s.answers[unread] = []answer{failed, failed}
	s.answers[back] = []answer{correct, behind}

	lost, resurrected := s.lost()
	if len(lost) != 1 || lost[0] != gone {
		t.Fatalf("lost %v", lost)
	}
	if len(resurrected) != 1 || resurrected[0] != back {
		t.Fatalf("resurrected %v", resurrected)
	}
	if got := len(s.unsettled()); got != 4 {
		t.Fatalf("%d keys unsettled", got)
	}
}

func TestASummaryCountsOnlyTheRoutesItPicks(t *testing.T) {
	live, gone, once := promise{key: "k1", seq: 1}, promise{key: "d1-1", deleted: true}, promise{key: writtenOncePrefix + "1", seq: 1}
	s := newSheet([]string{"service", "pod-1", "pod-2"}, []promise{live, gone, once})
	s.answers[live] = []answer{correct, behind, missing}
	s.answers[gone] = []answer{correct, correct, failed}
	s.answers[once] = []answer{correct, correct, behind}

	service := s.summarize(isService)
	if service.Live != (tally{correct: 1}) || service.Deleted != (tally{correct: 1}) || service.Still != (tally{correct: 1}) {
		t.Fatalf("service %+v", service)
	}
	pods := s.summarize(isPod)
	if pods.Live != (tally{behind: 1, missing: 1}) || pods.Deleted != (tally{correct: 1, failed: 1}) || pods.Still != (tally{correct: 1, behind: 1}) {
		t.Fatalf("pods %+v", pods)
	}
	if service.clean() != true || pods.clean() != false {
		t.Fatal("a summary is clean only when every answer is correct")
	}
}

func fakePod(t *testing.T, status int) route {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(status) }))
	t.Cleanup(srv.Close)
	return route{name: "pod", base: srv.URL, client: srv.Client()}
}

func TestAPairPromisesADeleteOnlyOnceTheDeleteIsAcknowledged(t *testing.T) {
	up, down := fakePod(t, http.StatusOK), fakePod(t, http.StatusServiceUnavailable)
	tests := []struct {
		name          string
		first, second route
		promised      bool
	}{
		{"both acknowledged", up, up, true},
		{"the Set failed, so the Delete never ran", down, up, false},
		{"the Delete failed, so the key may hold either state", up, down, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d := newDriver(options{value: 1})
			d.setThenDelete(tt.first, tt.second, pairPrefix+"1-0")
			p, ok := d.truth.of(pairPrefix + "1-0")
			if ok != tt.promised || (ok && !p.deleted) {
				t.Fatalf("promise %+v, %v", p, ok)
			}
			if got := len(d.windows[setThenDelete]) == 1; got != tt.promised {
				t.Fatalf("%d windows", len(d.windows[setThenDelete]))
			}
		})
	}
}

func TestAPairPromisesTheSetOnlyOnceBothWritesAreAcknowledged(t *testing.T) {
	up, down := fakePod(t, http.StatusOK), fakePod(t, http.StatusServiceUnavailable)
	tests := []struct {
		name          string
		first, second route
		promised      bool
	}{
		{"both acknowledged", up, up, true},
		{"the Delete failed, so the Set never ran", down, up, false},
		{"the Set failed", up, down, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d := newDriver(options{value: 1})
			d.seq.Store(4)
			d.truth.acked(reversePrefix+"1-0", 4)
			d.deleteThenSet(tt.first, tt.second, reversePrefix+"1-0")
			p, ok := d.truth.of(reversePrefix + "1-0")
			if ok != tt.promised || (ok && (p.deleted || p.seq != 5)) {
				t.Fatalf("promise %+v, %v", p, ok)
			}
			if got := len(d.windows[deleteThenSet]) == 1; got != tt.promised {
				t.Fatalf("%d windows", len(d.windows[deleteThenSet]))
			}
		})
	}
}

func TestOnlyAPairsKeyCountsAsAPairThatLost(t *testing.T) {
	promises := []promise{
		{key: pairPrefix + "1-7", deleted: true},
		{key: "d1-7", deleted: true},
		{key: pairPrefix + "2-0", deleted: true},
		{key: reversePrefix + "2-0", seq: 3},
	}
	if got := countPrefix(promises, pairPrefix); got != 2 {
		t.Fatalf("%d pairs undone", got)
	}
	if got := countPrefix(promises, reversePrefix); got != 1 {
		t.Fatalf("%d sets beaten", got)
	}
}

func TestAWindowCountsOnlyUnderItsLimit(t *testing.T) {
	windows := []time.Duration{500 * time.Microsecond, time.Millisecond, 3 * time.Millisecond}
	if got := under(windows, time.Millisecond); got != 1 {
		t.Fatalf("%d under 1ms", got)
	}
	if got := under(windows, 5*time.Millisecond); got != 3 {
		t.Fatalf("%d under 5ms", got)
	}
}

func TestOverlapSeesALaterWaveStartWhileAnEarlierOneTerminates(t *testing.T) {
	at := func(s float64) time.Time { return time.Unix(1000, 0).Add(time.Duration(s * float64(time.Second))) }
	lives := []life{
		{Name: "old-a", Created: at(0), Ready: at(1), Deleting: at(10), Gone: at(25), Exit: &exitLine{Took: "12s"}},
		{Name: "old-b", Created: at(0), Ready: at(1), Deleting: at(10), Gone: at(11), Exit: &exitLine{Took: "1s"}},
		{Name: "new-a", Created: at(10.1), Ready: at(13)},
		{Name: "old-c", Created: at(0), Ready: at(1), Deleting: at(13.1), Gone: at(14), Exit: &exitLine{Took: "1s"}},
		{Name: "old-d", Created: at(0), Ready: at(1), Deleting: at(30), Gone: at(31), Exit: &exitLine{Took: "1s"}},
		{Name: "new-b", Created: at(32), Ready: at(33)},
	}
	got := measureOverlap(lives)
	want := overlap{Peak: 2, Created: 1, Waves: 1, DrainWaves: 1}
	if got != want {
		t.Fatalf("got %+v, want %+v", got, want)
	}
}

func TestPodsOfOneWaveAreNotCountedAsALaterWave(t *testing.T) {
	at := func(s float64) time.Time { return time.Unix(1000, 0).Add(time.Duration(s * float64(time.Second))) }
	lives := []life{
		{Name: "a", Created: at(0), Ready: at(1), Deleting: at(10), Gone: at(12), Exit: &exitLine{Took: "2s"}},
		{Name: "b", Created: at(0), Ready: at(1), Deleting: at(10.01), Gone: at(12), Exit: &exitLine{Took: "2s"}},
	}
	if got := measureOverlap(lives); got.Waves != 0 || got.Peak != 2 {
		t.Fatalf("got %+v", got)
	}
}

func TestTheCriticalPathSumsToTheRollout(t *testing.T) {
	at := func(s float64) time.Time { return time.Unix(1000, 0).Add(time.Duration(s * float64(time.Second))) }
	second := func(s float64) time.Duration { return time.Duration(s * float64(time.Second)) }
	fresh := []life{
		{Name: "a", Created: at(1), Running: at(2), Opened: second(0.1), Serving: second(0.3), Ready: at(3)},
		{Name: "side", Created: at(1), Running: at(2.5), Opened: second(0.1), Serving: second(0.3), Ready: at(3.5)},
		{Name: "b", Created: at(3.2), Running: at(4.2), Opened: second(0.2), Serving: second(0.5), Ready: at(5.2)},
		{Name: "c", Created: at(5.3), Running: at(6.3), Opened: second(0.1), Serving: second(0.2), Ready: at(7)},
	}
	began, done := at(0), at(7.5)
	p := walkPath(fresh, began, done)
	if p.Hops != 3 {
		t.Fatalf("hops %d, path %+v", p.Hops, p)
	}
	sum := p.Lead + p.Tail + p.Start + p.Open + p.Sync + p.Probe + p.Gaps
	if sum != done.Sub(began) {
		t.Fatalf("path sums to %s of %s: %+v", sum, done.Sub(began), p)
	}
	if p.Gaps != second(0.3) || p.Tail != second(0.5) || p.Lead != second(1) {
		t.Fatalf("path %+v", p)
	}
}

func TestAnOldPodCountsAsReportedOnlyOnceItHasGoneAndSpoken(t *testing.T) {
	old := []life{{Name: "a"}}
	stillUp := []life{{Name: "a"}, {Name: "b"}}
	justGone := []life{{Name: "a", Gone: time.Now()}}
	goneLongAgo := []life{{Name: "a", Gone: time.Now().Add(-time.Minute)}}
	spoke := []life{{Name: "a", Gone: time.Now(), Exit: &exitLine{}}}
	reported := oldPodsReported(old)
	if reported(stillUp) || reported(justGone) {
		t.Fatal("a pod that is up or has only just gone may still have a line to give")
	}
	if !reported(goneLongAgo) || !reported(spoke) {
		t.Fatal("a pod that spoke, or that has stayed silent past the wait, is done")
	}
}

func TestAnExitLineIsCleanOnlyWithNothingLeftBehind(t *testing.T) {
	var none *exitLine
	if none.clean() {
		t.Fatal("a pod with no exit line reported nothing, which is not clean")
	}
	for _, dirty := range []exitLine{{Relaxed: 1}, {Abandoned: 1}, {Writes: 1}, {Err: "x"}} {
		if dirty.clean() {
			t.Fatalf("%+v counted as clean", dirty)
		}
	}
	if !(&exitLine{}).clean() {
		t.Fatal("an empty report is a clean exit")
	}
}
