package dl

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestParseDoesNotAppendSegments(t *testing.T) {
	srv := newSegmentServer(t, "")
	d := New(Config{M3U8URL: srv.URL + "/index.m3u8", OutputDir: t.TempDir()})
	for range 2 {
		if err := d.Parse(); err != nil {
			t.Fatal(err)
		}
		if n := d.SegmentCount(); n != 3 {
			t.Fatalf("got %d segments, want 3", n)
		}
	}
}

func TestParseRejectsMasterPlaylist(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, "#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=10000\nvariant.m3u8\n")
	}))
	defer srv.Close()
	d := New(Config{M3U8URL: srv.URL + "/index.m3u8", OutputDir: t.TempDir()})
	if err := d.Parse(); !errors.Is(err, errMasterPlaylist) || d.SegmentCount() != 0 {
		t.Fatalf("Parse = %v with %d segments; want master-playlist error and no segments", err, d.SegmentCount())
	}
}

func TestParseManualStartsAtZero(t *testing.T) {
	d := &Downloader{
		m3u8Host: "https://example.test",
		m3u8Body: "#EXTM3U\r\n#EXT-X-KEY:METHOD=AES-128,URI=\"key\"\r\nseg1.ts\r\nseg2.ts",
	}
	if err := d.parseManual(); err != nil {
		t.Fatal(err)
	}
	if len(d.segments) != 2 || d.segments[0].Index != 0 || d.segments[1].Index != 1 {
		t.Fatalf("unexpected segments: %+v", d.segments)
	}
	k0, k1 := d.segments[0].Key, d.segments[1].Key
	if k0 == nil || k1 == nil || k0 == k1 || k0.URI != "https://example.test/key" || k0.URI != k1.URI {
		t.Fatalf("want independent copies of the key, got %v and %v", k0, k1)
	}
}
