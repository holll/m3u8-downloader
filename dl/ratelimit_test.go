package dl

import (
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestRateLimiter_PacingAndDisable(t *testing.T) {
	l := NewRateLimiter()
	l.SetLimit(1000) // 1KB/s
	start := time.Now()
	l.Wait(100)
	l.Wait(100)
	if d := time.Since(start); d < 150*time.Millisecond {
		t.Fatalf("Wait paced %v for 200 bytes at 1KB/s, want >=150ms", d)
	}
	if got := l.Limit(); got != 1000 {
		t.Fatalf("Limit() = %d, want 1000", got)
	}

	l.SetLimit(0)
	start = time.Now()
	l.Wait(1 << 20)
	if d := time.Since(start); d > 50*time.Millisecond {
		t.Fatalf("Wait after SetLimit(0) took %v, want immediate", d)
	}
}

func TestRateLimitedReader(t *testing.T) {
	r := &rateLimitedReader{
		r:       &fixedReader{chunks: [][]byte{[]byte("abc"), []byte("def")}},
		limiter: func() *RateLimiter { l := NewRateLimiter(); l.SetLimit(60); return l }(),
	}
	start := time.Now()
	buf := make([]byte, 16)
	for {
		n, err := r.Read(buf)
		if n > 0 {
			buf = buf[n:]
		}
		if err != nil {
			break
		}
	}
	// 6 字节 / 60B/s = 100ms
	if d := time.Since(start); d < 70*time.Millisecond {
		t.Fatalf("rateLimitedReader took %v for 6 bytes at 60B/s, want >=70ms", d)
	}
}

type fixedReader struct {
	chunks [][]byte
}

func (f *fixedReader) Read(p []byte) (int, error) {
	if len(f.chunks) == 0 {
		return 0, io.EOF
	}
	n := copy(p, f.chunks[0])
	if n == len(f.chunks[0]) {
		f.chunks = f.chunks[1:]
	} else {
		f.chunks[0] = f.chunks[0][n:]
	}
	return n, nil
}

func TestFetch_AppliesCustomHeaders(t *testing.T) {
	var gotX []string
	var gotUA, gotCookie string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotX = append([]string(nil), r.Header.Values("X-Test")...)
		gotUA = r.Header.Get("User-Agent")
		gotCookie = r.Header.Get("Cookie")
		_, _ = w.Write([]byte("m3u8"))
	}))
	defer srv.Close()

	d := New(Config{
		M3U8URL:    srv.URL + "/index.m3u8",
		OutputDir:  t.TempDir(),
		MaxWorkers: 1,
		Header:     []string{"X-Test: first", "X-Test: second\nUser-Agent: custom-agent"},
		Cookie:     "sid=1",
	})
	body, err := d.fetch(srv.URL + "/index.m3u8")
	if err != nil {
		t.Fatalf("fetch: %v", err)
	}
	if string(body) != "m3u8" {
		t.Fatalf("body = %q", body)
	}
	if len(gotX) != 2 || gotX[0] != "first" || gotX[1] != "second" {
		t.Fatalf("X-Test values = %q, want [first second]", gotX)
	}
	if gotUA != "custom-agent" {
		t.Fatalf("User-Agent = %q, want custom-agent", gotUA)
	}
	if gotCookie != "sid=1" {
		t.Fatalf("Cookie = %q, want sid=1", gotCookie)
	}
}

func TestFetch_RespectsLimiter(t *testing.T) {
	payload := make([]byte, 300)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write(payload)
	}))
	defer srv.Close()

	l := NewRateLimiter()
	l.SetLimit(1000) // 300 bytes => 300ms
	d := New(Config{
		M3U8URL:    srv.URL + "/index.m3u8",
		OutputDir:  t.TempDir(),
		MaxWorkers: 1,
		Limiter:    l,
	})
	start := time.Now()
	body, err := d.fetch(srv.URL + "/index.m3u8")
	if err != nil {
		t.Fatalf("fetch: %v", err)
	}
	if len(body) != len(payload) {
		t.Fatalf("body len = %d, want %d", len(body), len(payload))
	}
	if elapsed := time.Since(start); elapsed < 200*time.Millisecond {
		t.Fatalf("fetch took %v for 300 bytes at 1KB/s, want >=200ms", elapsed)
	}
}
