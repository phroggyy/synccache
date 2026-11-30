package peer

import (
	"encoding/binary"
	"fmt"

	"github.com/phroggyy/synccache/internal/phase"
)

const (
	metaVersion = 1
	metaBytes   = 4
)

// meta is what this node says about itself in gossip. Its data port rides here because
// memberlist knows only the gossip port.
type meta struct {
	phase    phase.Phase
	dataPort uint16
}

func (m meta) encode() []byte {
	b := []byte{metaVersion, byte(m.phase)}
	return binary.BigEndian.AppendUint16(b, m.dataPort)
}

// parseMeta is the gossip boundary, and it refuses a phase with no rule. A phase that got
// past here would panic in Place on every node that heard it.
func parseMeta(b []byte) (meta, error) {
	if len(b) != metaBytes || b[0] != metaVersion {
		return meta{}, fmt.Errorf("peer: node meta %x", b)
	}
	m := meta{phase: phase.Phase(b[1]), dataPort: binary.BigEndian.Uint16(b[2:])}
	if !m.phase.Valid() || m.dataPort == 0 {
		return meta{}, fmt.Errorf("peer: node meta %x", b)
	}
	return m, nil
}
