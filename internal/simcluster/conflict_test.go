package simcluster

import (
	"fmt"
	"slices"
	"testing"
	"time"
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
		t.Run(tt.name, func(t *testing.T) {
			c := newCluster(21, 2, 0)
			pods := up(t, c, 4)
			writer, deleter := highOriginFirst(pods[0], pods[1])
			key := keyWith(c, writer, deleter, tt.writerOwns, tt.deleterOwns)
			for i := range tt.earlierWrites {
				c.Set(writer, "t", fmt.Sprintf("earlier-%d", i), []byte("x"), 0)
			}
			c.Set(writer, "t", key, []byte("v"), 0)
			c.Delete(deleter, "t", key, 0)
			c.Run(time.Second)
			noLoss(t, c)
			for _, p := range c.Pods() {
				if value, hit := p.Stores["t"].Get(key); hit {
					t.Fatalf("%s still returns %q after a delete in the millisecond of its Set", p.ID, value)
				}
			}
		})
	}
}
