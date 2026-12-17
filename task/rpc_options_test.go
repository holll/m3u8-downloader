package task

import (
	"path/filepath"
	"slices"
	"testing"
)

func TestOptionsFromMap_HeaderAndByteLimit(t *testing.T) {
	opts := OptionsFromMap(map[string]any{
		"dir":                       t.TempDir(),
		"out":                       "x",
		"header":                    []any{"X-A: 1", "X-B: 2\nX-C: 3"},
		"max-connection-per-server": "4",
		"max-retry":                 "7",
		"pause":                     "true",
	}, 2)
	if !slices.Equal(opts.Header, []string{"X-A: 1", "X-B: 2", "X-C: 3"}) {
		t.Fatalf("header = %#v", opts.Header)
	}
	if opts.MaxWorkers != 4 || opts.MaxRetry != 7 || !opts.Pause {
		t.Fatalf("opts = %+v", opts)
	}

	opts = OptionsFromMap(map[string]any{"header": "X-A: 1\nX-B: 2"}, 2)
	if !slices.Equal(opts.Header, []string{"X-A: 1", "X-B: 2"}) {
		t.Fatalf("string header = %#v", opts.Header)
	}

	if got := formatHeaderValues([]string{"X-A: 1", "X-B: 2"}); got != "X-A: 1\nX-B: 2\n" {
		t.Fatalf("formatHeaderValues = %q", got)
	}
	if got := formatHeaderValues(nil); got != "" {
		t.Fatalf("formatHeaderValues(nil) = %q", got)
	}

	for _, tc := range []struct {
		in   any
		want int64
		ok   bool
	}{
		{"0", 0, true},
		{"1024", 1024, true},
		{"12K", 12 * 1024, true},
		{"1M", 1024 * 1024, true},
		{"2g", 2 * 1024 * 1024 * 1024, true},
		{float64(123), 123, true},
		{-1, 0, false},
		{"-1", 0, false},
		{"12KB", 0, false},
		{"", 0, false},
		{"99999999999999999999", 0, false},
		{"99999999999999999999G", 0, false},
	} {
		got, ok := parseByteLimit(tc.in)
		if ok != tc.ok || got != tc.want {
			t.Errorf("parseByteLimit(%#v) = (%d,%v), want (%d,%v)", tc.in, got, ok, tc.want, tc.ok)
		}
	}
}

func TestTaskOptionsRoundTripSession(t *testing.T) {
	tsk := NewTask("http://example.com/x.m3u8", Options{
		Dir: t.TempDir(), Out: "x", Cookie: "c=1",
		Header: []string{"X-A: 1", "X-B: 2"}, MaxRetry: 7,
	}, nil)

	opts := tsk.GetOption()
	if opts["header"] != "X-A: 1\nX-B: 2\n" {
		t.Fatalf("GetOption header = %q", opts["header"])
	}
	if opts["cookie"] != "c=1" || opts["max-retry"] != "7" {
		t.Fatalf("GetOption = %#v", opts)
	}

	if err := tsk.ChangeOption(map[string]any{
		"header":    []any{"X-C: 3"},
		"cookie":    "c=2",
		"max-retry": "9",
	}); err != nil {
		t.Fatalf("ChangeOption: %v", err)
	}
	entry := tsk.SessionEntry()
	if !slices.Equal(entry.Header, []string{"X-C: 3"}) || entry.MaxRetry != 9 || entry.Cookie != "c=2" {
		t.Fatalf("SessionEntry = %+v", entry)
	}

	restored := RestoreTask(entry, nil)
	opts = restored.GetOption()
	if opts["header"] != "X-C: 3\n" || opts["cookie"] != "c=2" || opts["max-retry"] != "9" {
		t.Fatalf("restored GetOption = %#v", opts)
	}
}

func TestManagerGlobalLimitAndSessionOptions(t *testing.T) {
	mgr := NewManager(1, 2, t.TempDir(), "")
	if err := mgr.ChangeGlobalOption(map[string]any{"max-overall-download-limit": "12K"}); err != nil {
		t.Fatalf("ChangeGlobalOption: %v", err)
	}
	if got := mgr.GlobalOption()["max-overall-download-limit"]; got != "12288" {
		t.Fatalf("global limit = %q, want 12288", got)
	}
	if err := mgr.ChangeGlobalOption(map[string]any{"max-overall-download-limit": "0"}); err != nil {
		t.Fatalf("ChangeGlobalOption reset: %v", err)
	}
	if got := mgr.GlobalOption()["max-overall-download-limit"]; got != "0" {
		t.Fatalf("global limit after reset = %q, want 0", got)
	}

	gid, err := mgr.AddURI("http://127.0.0.1:9/x.m3u8", Options{
		Dir: t.TempDir(), Out: "paused", Pause: true,
		Header: []string{"X-Session: 1"}, MaxRetry: 7,
	})
	if err != nil {
		t.Fatalf("AddURI: %v", err)
	}
	opt, err := mgr.GetOption(gid)
	if err != nil {
		t.Fatalf("GetOption: %v", err)
	}
	if opt["header"] != "X-Session: 1\n" || opt["max-retry"] != "7" {
		t.Fatalf("manager GetOption = %#v", opt)
	}

	session := filepath.Join(t.TempDir(), "session.json")
	if err := mgr.SaveSession(session); err != nil {
		t.Fatalf("SaveSession: %v", err)
	}
	mgr2 := NewManager(1, 2, t.TempDir(), "")
	if err := mgr2.LoadSession(session); err != nil {
		t.Fatalf("LoadSession: %v", err)
	}
	opt2, err := mgr2.GetOption(gid)
	if err != nil {
		t.Fatalf("restored GetOption: %v", err)
	}
	if opt2["header"] != "X-Session: 1\n" || opt2["max-retry"] != "7" {
		t.Fatalf("restored manager GetOption = %#v", opt2)
	}
}
