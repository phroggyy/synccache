package simcluster

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/phroggyy/synccache/internal/protocol"
	"github.com/phroggyy/synccache/internal/store"
)

func keyWith(c *Cluster, writer, deleter *Pod, writerOwns, deleterOwns bool) string {
	for i := 0; ; i++ {
		key := fmt.Sprintf("key-%d", i)
		owners := ownersOf(c, "t", key)
		if slices.Contains(owners, writer) == writerOwns && slices.Contains(owners, deleter) == deleterOwns {
			return key
		}
	}
}

// highOriginFirst orders two pods so that the first wins a tie on Origin, which is the order
// that shows a delete losing.
func highOriginFirst(a, b *Pod) (*Pod, *Pod) {
	if a.tag > b.tag {
		return a, b
	}
	return b, a
}

func cluster(seed uint64, broken protocol.Broken) *Cluster {
	opts := Defaults(seed)
	opts.Protocol.Broken = broken
	return New(opts)
}

func TestADeleteBeatsASetInItsOwnMillisecond(t *testing.T) {
	tests := []struct {
		name                    string
		writerOwns, deleterOwns bool
		earlierWrites           int
	}{
		{"the Set arrives second", false, true, 0},
		{"the Delete arrives second", true, false, 0},
		{"each owner applies its own first", true, true, 0},
		{"both travel", false, false, 0},
		{"the writer ticked first in that millisecond", true, false, 5},
	}
	for _, tt := range tests {
		run := func(t *testing.T, broken protocol.Broken) (returned int) {
			c := cluster(21, broken)
			pods := up(t, c, 4)
			writer, deleter := highOriginFirst(pods[0], pods[1])
			key := keyWith(c, writer, deleter, tt.writerOwns, tt.deleterOwns)
			for i := range tt.earlierWrites {
				c.Set(writer, "t", fmt.Sprintf("earlier-%d", i), []byte("x"), 0)
			}
			c.Set(writer, "t", key, []byte("v"), 0)
			w := c.Delete(deleter, "t", key, 0)
			c.Run(time.Second)
			noLoss(t, c)
			if err := w.Err(); err != nil {
				t.Fatalf("the Delete returned %v", err)
			}
			for _, p := range c.Pods() {
				if _, hit := p.Stores["t"].Get(key); hit {
					returned++
				}
			}
			return returned
		}
		t.Run(tt.name, func(t *testing.T) {
			if returned := run(t, protocol.Broken{}); returned != 0 {
				t.Fatalf("%d pods still return the value", returned)
			}
			if returned := run(t, protocol.Broken{DeleteStampedAsAWrite: true}); returned != 2 {
				t.Fatalf("under the old tie %d pods return the value, not both owners, so this test proves nothing", returned)
			}
		})
	}
}

// The mirror of that rule. The Set was acknowledged and now reads as a miss, and that is the
// rule working: the delete is newer in the one order every replica applies, so it holds the
// promise as a later write would. The promise stays open, so the delete has to stay held.
func TestAnAcknowledgedSetADeleteBeatIsCoveredWhileTheDeleteIsHeld(t *testing.T) {
	for name, config := range map[string]store.Config{
		"one promise a key":   {TTL: time.Hour},
		"one promise a class": {TTL: time.Hour, MaxBytes: 1 << 20, Eviction: store.LRU},
	} {
		t.Run(name, func(t *testing.T) {
			opts := Defaults(22)
			opts.Tables[0].Config = config
			c := New(opts)
			pods := up(t, c, 4)
			writer, deleter := pods[0], pods[1]
			key := keyWith(c, writer, deleter, true, false)
			set := c.Set(writer, "t", key, []byte("v"), 1)
			c.Delete(deleter, "t", key, 0)
			c.Run(time.Second)
			noLoss(t, c)
			select {
			case <-set.Done():
			default:
				t.Fatal("the Set was not acknowledged")
			}
			if set.Err() != nil {
				t.Fatal(set.Err())
			}
			owners := ownersOf(c, "t", key)
			for _, p := range owners {
				if value, hit := p.Stores["t"].Get(key); hit {
					t.Fatalf("%s returns %q", p.ID, value)
				}
			}
			for _, p := range owners {
				c.Crash(p)
			}
			c.Run(time.Second)
			if c.Broken() == nil {
				t.Fatal("nobody holds the delete, so nothing covers the Set, and the oracle said nothing")
			}
		})
	}
}

func TestAnOlderDeleteCoversNothing(t *testing.T) {
	c := cluster(23, protocol.Broken{})
	pods := up(t, c, 3)
	writer, deleter := pods[0], pods[1]
	key := keyWith(c, writer, deleter, true, true)
	c.Delete(deleter, "t", key, 2)
	c.Run(time.Second)
	noLoss(t, c)
	c.Set(writer, "t", key, []byte("v"), 1)
	c.Crash(writer)
	c.Run(time.Second)
	if c.Broken() == nil {
		t.Fatal("the last copy of an acknowledged Set died beside an older delete, and the oracle said nothing")
	}
}

func readThrough(t *testing.T, c *Cluster, p *Pod, key string) []byte {
	t.Helper()
	value, _, remote, err := p.Node.Get("t", key)
	if err != nil {
		t.Fatal(err)
	}
	if remote == nil {
		return value
	}
	defer p.Node.EndRead(remote)
	p.Node.Ask(remote, remote.Peers[0])
	c.Run(50 * time.Millisecond)
	return (<-remote.Answers).Value
}

// Stamps carry order only to a node that holds or reads them, so these rows are what the docs
// may claim about a second write behind a faster clock, for a Delete and a Set alike.
func TestWhatOrdersASecondWriteBehindAFasterClock(t *testing.T) {
	seconds := []struct {
		name   string
		write  func(c *Cluster, p *Pod, key string)
		landed func(value []byte, hit bool) bool
	}{
		{
			"Delete",
			func(c *Cluster, p *Pod, key string) { c.Delete(p, "t", key, 0) },
			func(_ []byte, hit bool) bool { return !hit },
		},
		{
			"Set",
			func(c *Cluster, p *Pod, key string) { c.Set(p, "t", key, []byte("second"), 0) },
			func(value []byte, _ bool) bool { return string(value) == "second" },
		},
	}
	owner := func(_, _ *Pod, owners []*Pod) *Pod { return owners[0] }
	outsider := func(_, outside *Pod, _ []*Pod) *Pod { return outside }
	writer := func(fast, _ *Pod, _ []*Pod) *Pod { return fast }
	rows := []struct {
		name      string
		writeAcks int
		replicate bool
		through   func(fast, outside *Pod, owners []*Pod) *Pod
		readFirst bool
		lands     bool
	}{
		{"through a node outside the write set", 0, true, outsider, false, false},
		{"through an owner the first write has not reached", 0, false, owner, false, false},
		{"through an owner the first write has reached", 0, true, owner, false, true},
		{"WriteAcks equal to R, through an owner", 2, true, owner, false, true},
		{"WriteAcks equal to R, through a node outside the write set", 2, true, outsider, false, false},
		{"after that node read the first write", 0, true, outsider, true, true},
		{"through the node that wrote", 0, false, writer, false, true},
	}
	for _, second := range seconds {
		for _, row := range rows {
			t.Run(second.name+" "+row.name, func(t *testing.T) {
				c := cluster(24, protocol.Broken{})
				pods := up(t, c, 4)
				fast, outside := pods[0], pods[3]
				key := keyWith(c, fast, outside, false, false)
				owners := ownersOf(c, "t", key)
				c.Skew(fast, time.Second)
				first := c.Set(fast, "t", key, []byte("first"), row.writeAcks)
				if row.replicate {
					c.Run(100 * time.Millisecond)
					if err := first.Err(); err != nil {
						t.Fatal(err)
					}
				}
				through := row.through(fast, outside, owners)
				if row.readFirst {
					if got := readThrough(t, c, through, key); string(got) != "first" {
						t.Fatalf("the read returned %q", got)
					}
				}
				second.write(c, through, key)
				c.Run(time.Second)
				noLoss(t, c)
				for _, p := range owners {
					value, hit := p.Stores["t"].Get(key)
					if second.landed(value, hit) != row.lands {
						t.Fatalf("%s holds %q, hit %v, and the second write should land: %v", p.ID, value, hit, row.lands)
					}
				}
			})
		}
	}
}

func TestAReadOfAnOlderValueOrdersNothing(t *testing.T) {
	c := cluster(25, protocol.Broken{})
	pods := up(t, c, 4)
	fast, outside := pods[0], pods[3]
	key := keyWith(c, fast, outside, false, false)
	owners := ownersOf(c, "t", key)
	c.Set(owners[0], "t", key, []byte("older"), 2)
	c.Run(100 * time.Millisecond)
	c.Skew(fast, time.Second)
	c.Set(fast, "t", key, []byte("newer"), 0)
	if got := readThrough(t, c, owners[0], key); string(got) != "older" {
		t.Fatalf("the read returned %q", got)
	}
	c.Delete(owners[0], "t", key, 0)
	c.Run(time.Second)
	noLoss(t, c)
	for _, p := range owners {
		if value, _ := p.Stores["t"].Get(key); string(value) != "newer" {
			t.Fatalf("%s holds %q", p.ID, value)
		}
	}
}
