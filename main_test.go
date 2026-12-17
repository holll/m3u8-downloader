package main

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/urfave/cli/v2"
	"m3u8-downloader/dl"
)

func TestRunCLIDoesNotMergeAfterSegmentFailure(t *testing.T) {
	const playlist = "#EXTM3U\n#EXT-X-TARGETDURATION:4\n#EXTINF:4,\n0.ts\n#EXTINF:4,\n1.ts\n#EXT-X-ENDLIST\n"
	mux := http.NewServeMux()
	mux.HandleFunc("/test.m3u8", func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, playlist) })
	mux.HandleFunc("/0.ts", func(w http.ResponseWriter, r *http.Request) { w.Write([]byte{0x47, 0x40, 0, 0x10}) })
	srv := httptest.NewServer(mux)
	defer srv.Close()
	dir := t.TempDir()
	app := &cli.App{Flags: globalFlags(), Action: runCLI}
	err := app.Run([]string{"m3u8-downloader", "-u", srv.URL + "/test.m3u8", "-sp", dir, "-o", "out", "-n", "2", "-max-retry", "1"})
	status, ok := errors.AsType[*dl.HTTPStatusError](err)
	if !ok || status.Status != http.StatusNotFound {
		t.Fatalf("runCLI error = %v, want missing segment in error chain", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "out.ts")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("there should be no merged output, stat error = %v", err)
	}
}
