package rpc

import (
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"m3u8-downloader/task"
)

func compatPost(t *testing.T, srv *Server, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/jsonrpc", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rr := httptest.NewRecorder()
	srv.handlePost(rr, req)
	return rr
}

func compatGet(t *testing.T, srv *Server, query string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, "/jsonrpc?"+query, nil)
	rr := httptest.NewRecorder()
	srv.handleGet(rr, req)
	return rr
}

func decodeResponse(t *testing.T, rr *httptest.ResponseRecorder) Response {
	t.Helper()
	var resp Response
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal response %q: %v", rr.Body.String(), err)
	}
	return resp
}

func TestHTTP_ErrorStatusAndAuthContract(t *testing.T) {
	mgr := task.NewManager(1, 3, t.TempDir(), "")
	srv := NewServer("127.0.0.1:0", mgr, "sec")

	rr := compatPost(t, srv, `{"jsonrpc":"2.0","id":"bad","method":"aria2.getVersion","params":["token:wrong"]}`)
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("wrong token HTTP status = %d, want 400", rr.Code)
	}
	resp := decodeResponse(t, rr)
	if resp.Error == nil || resp.Error.Code != 1 || resp.ID != "bad" {
		t.Fatalf("wrong token response = %+v, want code 1 and id bad", resp)
	}

	rr = compatPost(t, srv, `{"jsonrpc":"2.0","id":"bare","method":"aria2.getVersion","params":["sec"]}`)
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("bare secret HTTP status = %d, want 400", rr.Code)
	}
	resp = decodeResponse(t, rr)
	if resp.Error == nil || resp.Error.Code != 1 || resp.ID != "bare" {
		t.Fatalf("bare secret response = %+v", resp)
	}

	// system.listMethods 免 token
	rr = compatPost(t, srv, `{"jsonrpc":"2.0","id":"sys","method":"system.listMethods","params":[]}`)
	if rr.Code != http.StatusOK {
		t.Fatalf("listMethods HTTP status = %d, want 200", rr.Code)
	}
	resp = decodeResponse(t, rr)
	if resp.Error != nil {
		t.Fatalf("listMethods error = %+v", resp.Error)
	}
	methods, ok := resp.Result.([]any)
	if !ok || len(methods) == 0 {
		t.Fatalf("listMethods result = %#v", resp.Result)
	}

	rr = compatPost(t, srv, `{"jsonrpc":"2.0","id":"ok","method":"aria2.getVersion","params":["token:sec"]}`)
	if rr.Code != http.StatusOK {
		t.Fatalf("valid token HTTP status = %d, want 200", rr.Code)
	}
	if resp = decodeResponse(t, rr); resp.Error != nil {
		t.Fatalf("valid token error = %+v", resp.Error)
	}

	rr = compatPost(t, srv, `{"jsonrpc":"2.0","id":"nf","method":"aria2.noSuchMethod","params":["token:sec"]}`)
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("unknown method HTTP status = %d, want 400", rr.Code)
	}
	if resp = decodeResponse(t, rr); resp.Error == nil || resp.Error.Code != ErrMethod || resp.ID != "nf" {
		t.Fatalf("unknown method response = %+v", resp)
	}

	// HTTP 模式无 id 的 notification 被 aria2 视为 Invalid Request
	rr = compatPost(t, srv, `{"jsonrpc":"2.0","method":"aria2.getVersion","params":["token:sec"]}`)
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("notification HTTP status = %d, want 400", rr.Code)
	}
	if resp = decodeResponse(t, rr); resp.Error == nil || resp.Error.Code != ErrInvalidReq {
		t.Fatalf("notification response = %+v", resp)
	}
}

func TestBatch_LeadingWhitespaceAndPerChildAuth(t *testing.T) {
	mgr := task.NewManager(1, 3, t.TempDir(), "")
	srv := NewServer("127.0.0.1:0", mgr, "sec")

	body := "\n\t  [" +
		`{"jsonrpc":"2.0","id":"a","method":"aria2.getVersion","params":["token:sec"]},` +
		`{"jsonrpc":"2.0","id":"b","method":"system.listMethods","params":[]}]`
	rr := compatPost(t, srv, body)
	if rr.Code != http.StatusOK {
		t.Fatalf("batch HTTP status = %d, want 200: %s", rr.Code, rr.Body.String())
	}
	var list []Response
	if err := json.Unmarshal(rr.Body.Bytes(), &list); err != nil {
		t.Fatalf("unmarshal batch: %v (%s)", err, rr.Body.String())
	}
	if len(list) != 2 || list[0].Error != nil || list[1].Error != nil {
		t.Fatalf("batch responses = %+v", list)
	}
	if list[0].ID != "a" || list[1].ID != "b" {
		t.Fatalf("batch ids = %v, %v", list[0].ID, list[1].ID)
	}

	body = `[` +
		`{"jsonrpc":"2.0","id":"a","method":"aria2.getVersion","params":["token:sec"]},` +
		`{"jsonrpc":"2.0","id":"b","method":"aria2.getVersion","params":["token:wrong"]}]`
	rr = compatPost(t, srv, body)
	if rr.Code != http.StatusOK {
		t.Fatalf("auth-failure batch HTTP status = %d, want 200", rr.Code)
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &list); err != nil {
		t.Fatalf("unmarshal batch: %v", err)
	}
	if len(list) != 2 || list[0].Error != nil {
		t.Fatalf("batch first child = %+v", list)
	}
	if list[1].Error == nil || list[1].Error.Code != 1 || list[1].ID != "b" {
		t.Fatalf("batch second child = %+v", list[1])
	}
}

func TestGET_BatchAndJSONP(t *testing.T) {
	mgr := task.NewManager(1, 3, t.TempDir(), "")
	srv := NewServer("127.0.0.1:0", mgr, "sec")

	batch := `[{"jsonrpc":"2.0","id":"a","method":"aria2.getVersion","params":["token:sec"]},` +
		`{"jsonrpc":"2.0","id":"b","method":"system.listMethods","params":[]}]`
	enc := base64.StdEncoding.EncodeToString([]byte(batch))
	rr := compatGet(t, srv, "params="+url.QueryEscape(enc))
	if rr.Code != http.StatusOK {
		t.Fatalf("GET batch HTTP status = %d, want 200: %s", rr.Code, rr.Body.String())
	}
	var list []Response
	if err := json.Unmarshal(rr.Body.Bytes(), &list); err != nil {
		t.Fatalf("unmarshal GET batch: %v", err)
	}
	if len(list) != 2 || list[0].Error != nil || list[1].Error != nil {
		t.Fatalf("GET batch responses = %+v", list)
	}

	params := base64.StdEncoding.EncodeToString([]byte(`["token:sec"]`))
	q := "method=aria2.getVersion&id=abc&params=" + url.QueryEscape(params) + "&jsoncallback=cb"
	rr = compatGet(t, srv, q)
	if rr.Code != http.StatusOK {
		t.Fatalf("JSONP HTTP status = %d, want 200", rr.Code)
	}
	body := rr.Body.String()
	if !strings.HasPrefix(body, "cb(") || !strings.HasSuffix(body, ")\n") {
		t.Fatalf("JSONP body = %q", body)
	}

	rr = compatGet(t, srv, "method=aria2.getVersion&id=abc&jsoncallback=cb;alert(1)")
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("invalid JSONP callback HTTP status = %d, want 400", rr.Code)
	}

	// 单请求鉴权错误必须是非 2xx，AriaNg 依赖 HTTP 状态区分成功/失败。
	q = "method=aria2.getVersion&id=abc&params=" + url.QueryEscape(base64.StdEncoding.EncodeToString([]byte(`["token:wrong"]`)))
	rr = compatGet(t, srv, q)
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("GET wrong token HTTP status = %d, want 400", rr.Code)
	}

	// aria2 的 JSONP 错误同样返回 HTTP 400，只是 body 仍由 callback 包装。
	q = "method=aria2.getVersion&id=abc&params=" + url.QueryEscape(base64.StdEncoding.EncodeToString([]byte(`["token:wrong"]`))) + "&jsoncallback=cb"
	rr = compatGet(t, srv, q)
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("JSONP error HTTP status = %d, want 400", rr.Code)
	}
	jsonpBody := rr.Body.String()
	if !strings.HasPrefix(jsonpBody, "cb(") || !strings.HasSuffix(jsonpBody, ")\n") {
		t.Fatalf("JSONP error body = %q, want cb(...)\n", jsonpBody)
	}
	inner := strings.TrimSuffix(strings.TrimPrefix(jsonpBody, "cb("), ")\n")
	var errResp Response
	if err := json.Unmarshal([]byte(inner), &errResp); err != nil {
		t.Fatalf("unmarshal JSONP error payload: %v (body %q)", err, jsonpBody)
	}
	if errResp.Error == nil || errResp.Error.Code != 1 || errResp.Error.Message != "Unauthorized" {
		t.Fatalf("JSONP error response = %+v, want Unauthorized", errResp)
	}
	if errResp.ID != "abc" {
		t.Fatalf("JSONP error id = %#v, want abc", errResp.ID)
	}
}

func TestMulticall_PerChildAuthAndSystemExemption(t *testing.T) {
	mgr := task.NewManager(1, 3, t.TempDir(), "")
	srv := NewServer("127.0.0.1:0", mgr, "sec")

	body := `{"jsonrpc":"2.0","id":"m","method":"system.multicall","params":[[
		{"methodName":"aria2.getVersion","params":["token:sec"]},
		{"methodName":"aria2.getVersion","params":["token:wrong"]},
		{"methodName":"system.listMethods","params":[]}
	]]}`
	rr := compatPost(t, srv, body)
	if rr.Code != http.StatusOK {
		t.Fatalf("multicall HTTP status = %d, want 200", rr.Code)
	}
	resp := decodeResponse(t, rr)
	if resp.Error != nil {
		t.Fatalf("unexpected top-level error: %+v", resp.Error)
	}
	results, ok := resp.Result.([]any)
	if !ok || len(results) != 3 {
		t.Fatalf("multicall result = %#v", resp.Result)
	}
	first, ok := results[0].([]any)
	if !ok || len(first) != 1 {
		t.Fatalf("first child = %#v, want [value]", results[0])
	}
	fault, ok := results[1].(map[string]any)
	if !ok || fault["code"] != float64(1) || fault["message"] != "Unauthorized" {
		t.Fatalf("second child = %#v, want Unauthorized fault", results[1])
	}
	third, ok := results[2].([]any)
	if !ok || len(third) != 1 {
		t.Fatalf("third child = %#v, want [methods]", results[2])
	}
}

func TestTellKeysProjectionAndGIDPrefix(t *testing.T) {
	mgr := task.NewManager(1, 3, t.TempDir(), "")
	srv := NewServer("127.0.0.1:0", mgr, "sec")
	gid, err := mgr.AddURI("http://127.0.0.1:9/x.m3u8", task.Options{
		Dir: t.TempDir(), Out: "x", Pause: true,
	})
	if err != nil {
		t.Fatalf("AddURI: %v", err)
	}

	body := `{"jsonrpc":"2.0","id":"1","method":"aria2.tellStatus","params":["token:sec","` + gid[:4] + `",["gid","status"]]}`
	rr := compatPost(t, srv, body)
	resp := decodeResponse(t, rr)
	if resp.Error != nil {
		t.Fatalf("tellStatus prefix error: %+v", resp.Error)
	}
	status, ok := resp.Result.(map[string]any)
	if !ok || len(status) != 2 || status["gid"] != gid || status["status"] != "paused" {
		t.Fatalf("tellStatus projected = %#v", resp.Result)
	}

	body = `{"jsonrpc":"2.0","id":"2","method":"aria2.tellWaiting","params":["token:sec",0,10,["gid","status"]]}`
	resp = decodeResponse(t, compatPost(t, srv, body))
	if resp.Error != nil {
		t.Fatalf("tellWaiting error: %+v", resp.Error)
	}
	waiting, ok := resp.Result.([]any)
	if !ok || len(waiting) != 1 {
		t.Fatalf("tellWaiting result = %#v", resp.Result)
	}
	item, ok := waiting[0].(map[string]any)
	if !ok || len(item) != 2 || item["gid"] != gid || item["status"] != "paused" {
		t.Fatalf("tellWaiting item = %#v", waiting[0])
	}

	body = `{"jsonrpc":"2.0","id":"3","method":"aria2.tellActive","params":["token:sec",["gid"]]}`
	resp = decodeResponse(t, compatPost(t, srv, body))
	if resp.Error != nil {
		t.Fatalf("tellActive error: %+v", resp.Error)
	}
	if active, ok := resp.Result.([]any); !ok || len(active) != 0 {
		t.Fatalf("tellActive result = %#v", resp.Result)
	}
}

func TestWebSocket_PerCallAuthKeepsConnection(t *testing.T) {
	mgr := task.NewManager(1, 3, t.TempDir(), "")
	srv := NewServer("127.0.0.1:0", mgr, "sec")
	ts := httptest.NewServer(http.HandlerFunc(srv.handleJSONRPC))
	defer ts.Close()

	conn, br := wsDial(t, ts)
	for i, tc := range []struct {
		payload   string
		wantError bool
	}{
		{`{"jsonrpc":"2.0","id":"1","method":"aria2.getVersion","params":["token:wrong"]}`, true},
		{`{"jsonrpc":"2.0","id":"2","method":"aria2.getVersion","params":["token:sec"]}`, false},
		{`{"jsonrpc":"2.0","id":"3","method":"aria2.getVersion","params":[]}`, true},
		{`{"jsonrpc":"2.0","id":"4","method":"aria2.getVersion","params":["token:sec"]}`, false},
	} {
		wsSendText(t, conn, tc.payload)
		frame, ok := wsReadFrame(t, conn, br, 3*time.Second)
		if !ok {
			t.Fatalf("case %d: no response frame (connection may have closed)", i)
		}
		var resp Response
		if err := json.Unmarshal([]byte(frame), &resp); err != nil {
			t.Fatalf("case %d: unmarshal %q: %v", i, frame, err)
		}
		if tc.wantError {
			if resp.Error == nil || resp.Error.Code != 1 {
				t.Fatalf("case %d: want Unauthorized, got %+v", i, resp)
			}
		} else if resp.Error != nil {
			t.Fatalf("case %d: unexpected error %+v", i, resp.Error)
		}
	}
}
