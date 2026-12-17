package dl

import (
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"
)

// BenchmarkValidateFmp4Segment measures warm-cache validation of a fragment
// with four top-level boxes. It deliberately excludes fixture setup.
func BenchmarkValidateFmp4Segment(b *testing.B) {
	const segmentSize = 1280 * 1024
	data := make([]byte, segmentSize)
	for i, box := range []string{"ftyp", "moov", "moof", "mdat"} {
		off := i * 64
		size := 64
		if box == "mdat" {
			size = len(data) - off
		}
		binary.BigEndian.PutUint32(data[off:], uint32(size))
		copy(data[off+4:], box)
	}
	path := filepath.Join(b.TempDir(), "segment.mp4")
	if err := os.WriteFile(path, data, 0600); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		if err := validateFmp4Segment(path); err != nil {
			b.Fatal(err)
		}
	}
}
