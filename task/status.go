// Package task 提供 aria2 兼容的任务管理功能。
package task

import (
	"encoding/json"
	"math"
	"strconv"
	"strings"
	"time"
)

// ============================== 状态枚举 ==============================

// Status 任务状态 (aria2 兼容)
type Status int

const (
	StatusWaiting  Status = iota // 排队等待槽位
	StatusActive                 // 正在下载
	StatusPaused                 // 用户暂停
	StatusError                  // 下载失败
	StatusComplete               // 下载完成（已合并）
	StatusRemoved                // 已删除
)

func (s Status) String() string {
	switch s {
	case StatusWaiting:
		return "waiting"
	case StatusActive:
		return "active"
	case StatusPaused:
		return "paused"
	case StatusError:
		return "error"
	case StatusComplete:
		return "complete"
	case StatusRemoved:
		return "removed"
	}
	return "unknown"
}

// MarshalJSON 序列化为 aria2 兼容的字符串
func (s Status) MarshalJSON() ([]byte, error) {
	return json.Marshal(s.String())
}

// ============================== aria2 响应类型 ==============================

// FileInfo aria2 文件信息
type FileInfo struct {
	Index           string    `json:"index"`
	Path            string    `json:"path"`
	Length          string    `json:"length"`
	CompletedLength string    `json:"completedLength"`
	Selected        string    `json:"selected"`
	URIs            []URIInfo `json:"uris"`
}

// URIInfo 文件的 URI 信息
type URIInfo struct {
	URI    string `json:"uri"`
	Status string `json:"status"`
}

// TaskStatus aria2 tellStatus 返回的任务快照
type TaskStatus struct {
	GID             string     `json:"gid"`
	Status          string     `json:"status"`
	TotalLength     string     `json:"totalLength"`
	CompletedLength string     `json:"completedLength"`
	DownloadSpeed   string     `json:"downloadSpeed"`
	UploadSpeed     string     `json:"uploadSpeed"`
	UploadLength    string     `json:"uploadLength"`
	Connections     string     `json:"connections"`
	ErrorCode       string     `json:"errorCode"`
	ErrorMessage    string     `json:"errorMessage,omitempty"`
	Dir             string     `json:"dir"`
	Files           []FileInfo `json:"files"`
	// Bitfield 分片完成位图（每个十六进制字符 4 个分片，高位在前），
	// AriaNg 依此渲染任务详情页的分片进度；缺失时其分片视图恒为 0/N。
	Bitfield string `json:"bitfield,omitempty"`
	// Bittorrent 仅对 BT 任务输出。普通 m3u8 任务保持 nil（omitempty 省略），
	// 避免 AriaNg 因收到 {"bittorrent":{}}（JS 中为空对象也为 truthy）误判为 BT 下载
	// 而去调用 aria2.getPeers。
	Bittorrent  any      `json:"bittorrent,omitempty"`
	InfoHash    string   `json:"infoHash"`
	NumPieces   string   `json:"numPieces"`
	PieceLength string   `json:"pieceLength"`
	FollowedBy  []string `json:"followedBy"`
	BelongsTo   string   `json:"belongsTo"`
}

// GlobalStat aria2.getGlobalStat 返回
type GlobalStat struct {
	DownloadSpeed   string `json:"downloadSpeed"`
	UploadSpeed     string `json:"uploadSpeed"`
	NumActive       string `json:"numActive"`
	NumWaiting      string `json:"numWaiting"`
	NumStopped      string `json:"numStopped"`
	NumStoppedTotal string `json:"numStoppedTotal"`
}

// VersionInfo aria2.getVersion 返回
type VersionInfo struct {
	Version  string   `json:"version"`
	Features []string `json:"enabledFeatures"`
}

// SessionInfo aria2.getSessionInfo 返回
type SessionInfo struct {
	ID string `json:"sessionId"`
}

// ServersFileInfo aria2.getServers 返回：单文件条目
type ServersFileInfo struct {
	Index   string       `json:"index"`
	Servers []ServerInfo `json:"servers"`
}

// ServerInfo 当前连接的下载服务器信息
type ServerInfo struct {
	URI           string `json:"uri"`
	CurrentURI    string `json:"currentUri"`
	DownloadSpeed string `json:"downloadSpeed"`
}

// 辅助：int64 转 aria2 字符串格式
func itoa(v int64) string {
	if v < 0 {
		return "0"
	}
	return json.Number(itoaRaw(v)).String()
}

func itoaRaw(v int64) string {
	return formatInt(v)
}

func formatInt(v int64) string {
	if v == 0 {
		return "0"
	}
	s := ""
	neg := v < 0
	if neg {
		v = -v
	}
	for v > 0 {
		s = string(rune('0'+v%10)) + s
		v /= 10
	}
	if neg {
		s = "-" + s
	}
	return s
}

// ============================== 任务选项 ==============================

// Options addUri 传入的任务选项
type Options struct {
	Dir        string   `json:"dir"`
	Out        string   `json:"out"`
	Cookie     string   `json:"cookie,omitempty"`
	Header     []string `json:"header,omitempty"` // 额外请求头 "Name: value"
	MaxWorkers int      `json:"max-connection-per-server,omitempty"`
	MaxRetry   int      `json:"max-retry,omitempty"` // 分片重试次数（0 = 取默认值 5）
	Pause      bool     `json:"pause,omitempty"`     // 入队即暂停（不自动开始）
}

// OptionsFromMap 将 aria2 addUri 的 options 对象转换为 Options。
// 类型需宽容：AriaNg 重试时会把 getOption 的返回值原样回传，数值型选项是字符串
// （如 "max-connection-per-server":"16"），而新建任务时同一选项可能是数字。
func OptionsFromMap(m map[string]any, defaultWorkers int) Options {
	opts := Options{MaxWorkers: defaultWorkers}
	if s, ok := m["dir"].(string); ok {
		opts.Dir = s
	}
	if s, ok := m["out"].(string); ok {
		opts.Out = s
	}
	if s, ok := m["cookie"].(string); ok {
		opts.Cookie = s
	}
	opts.Header = parseHeaderValues(m["header"])
	if n := toInt(m["max-connection-per-server"]); n > 0 {
		opts.MaxWorkers = n
	}
	if n := toInt(m["split"]); n > 0 {
		opts.MaxWorkers = n
	}
	if n := toInt(m["max-retry"]); n > 0 {
		opts.MaxRetry = n
	}
	opts.Pause = toBool(m["pause"])
	return opts
}

// ============================== 会话持久化 ==============================

// SessionEntry 会话文件中的单个任务条目，用于重启后恢复。
type SessionEntry struct {
	GID               string   `json:"gid"`
	URL               string   `json:"url"`
	Dir               string   `json:"dir"`
	Out               string   `json:"out"`
	Cookie            string   `json:"cookie,omitempty"`
	Header            []string `json:"header,omitempty"`
	MaxWorkers        int      `json:"maxWorkers"`
	MaxRetry          int      `json:"maxRetry,omitempty"`
	Status            string   `json:"status"`
	TempDir           string   `json:"tempDir,omitempty"`
	TotalSegments     int64    `json:"totalSegments"`
	CompletedSegments int64    `json:"completedSegments"`
	BytesReceived     int64    `json:"bytesReceived"`
}

// ============================== 进度持久化 ==============================

// ProgressFile 单个任务的断点续传进度文件 ({gid}.progress)。
// 位于下载临时目录，每完成一批切片后更新。
type ProgressFile struct {
	GID               string    `json:"gid"`
	TotalSegments     int64     `json:"totalSegments"`
	CompletedSegments int64     `json:"completedSegments"`
	BytesReceived     int64     `json:"bytesReceived"`
	UpdatedAt         time.Time `json:"updatedAt"`
}

// ============================== 辅助 ==============================

// toInt 从 interface{} 提取 int 值（支持 float64, json.Number, string）。
func toInt(v any) int {
	switch val := v.(type) {
	case float64:
		return int(val)
	case json.Number:
		n, _ := val.Int64()
		return int(n)
	case string:
		n, _ := strconv.Atoi(val)
		return n
	default:
		return 0
	}
}

// toBool 从 interface{} 提取 bool。
// aria2 的布尔选项在 JSON 中可以是 bool，AriaNg 构造 addUri 时则会写成字符串 "true"。
func toBool(v any) bool {
	switch val := v.(type) {
	case bool:
		return val
	case string:
		b, _ := strconv.ParseBool(val)
		return b
	default:
		return false
	}
}

// parseHeaderValues 宽容解析 aria2 的 header 选项：AriaNg 发送字符串数组，
// 官方 aria2 的 getOption 返回换行分隔的字符串。两者都接受，并去掉空白项。
func parseHeaderValues(v any) []string {
	var raw []string
	switch val := v.(type) {
	case string:
		raw = strings.Split(val, "\n")
	case []string:
		raw = val
	case []any:
		for _, item := range val {
			if s, ok := item.(string); ok {
				raw = append(raw, strings.Split(s, "\n")...)
			}
		}
	}
	out := make([]string, 0, len(raw))
	for _, line := range raw {
		line = strings.TrimSpace(line)
		if line != "" {
			out = append(out, line)
		}
	}
	return out
}

func formatHeaderValues(headers []string) string {
	if len(headers) == 0 {
		return ""
	}
	return strings.Join(headers, "\n") + "\n"
}

// parseByteLimit 解析 aria2 的字节限速值（如 "0"、"12K"、"1M"）。
// K/M/G 按 aria2 的 1024 进制解释（12K = 12288）。
func parseByteLimit(v any) (int64, bool) {
	var raw string
	switch val := v.(type) {
	case string:
		raw = strings.TrimSpace(val)
	case float64:
		if val < 0 || math.IsNaN(val) || math.IsInf(val, 0) {
			return 0, false
		}
		return int64(val), true
	case int:
		if val < 0 {
			return 0, false
		}
		return int64(val), true
	case int64:
		if val < 0 {
			return 0, false
		}
		return val, true
	case json.Number:
		raw = val.String()
	default:
		return 0, false
	}
	if raw == "" {
		return 0, false
	}
	mult := int64(1)
	switch raw[len(raw)-1] {
	case 'k', 'K':
		mult = 1024
		raw = strings.TrimSpace(raw[:len(raw)-1])
	case 'm', 'M':
		mult = 1024 * 1024
		raw = strings.TrimSpace(raw[:len(raw)-1])
	case 'g', 'G':
		mult = 1024 * 1024 * 1024
		raw = strings.TrimSpace(raw[:len(raw)-1])
	}
	n, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || n < 0 || n > math.MaxInt64/mult {
		return 0, false
	}
	return n * mult, true
}

// ============================== 时间 ==============================

var now = time.Now // 允许测试中替换
