package replay

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/thehvshah97/msgbridge/core"
)

// Entry represents a single DLQ message loaded from a JSONL file.
type Entry struct {
	Index        int          `json:"index"`
	Message      core.Message `json:"message"`
	PayloadText  string       `json:"payload_text"`
	DLQError     string       `json:"dlq_error,omitempty"`
	DLQAttempts  string       `json:"dlq_attempts,omitempty"`
	DLQPipeline  string       `json:"dlq_pipeline,omitempty"`
	DLQTimestamp string       `json:"dlq_timestamp,omitempty"`
}

// ReplayRequest configures which DLQ entries to replay.
type ReplayRequest struct {
	Indices         []int `json:"indices,omitempty"`
	StripDLQHeaders *bool `json:"strip_dlq_headers,omitempty"`
}

// ReplayResult summarizes the outcome of a replay request.
type ReplayResult struct {
	Replayed int            `json:"replayed"`
	Failed   int            `json:"failed"`
	Errors   map[int]string `json:"errors,omitempty"`
}

// LoadJSONL reads core.Message envelopes from a JSONL DLQ file.
func LoadJSONL(path string) ([]core.Message, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open dlq file %q: %w", path, err)
	}
	defer func() { _ = f.Close() }()

	var msgs []core.Message
	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 64*1024), 4*1024*1024)
	lineNo := 0
	for scanner.Scan() {
		lineNo++
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var msg core.Message
		if err := json.Unmarshal([]byte(line), &msg); err != nil {
			return nil, fmt.Errorf("parse dlq line %d: %w", lineNo, err)
		}
		msgs = append(msgs, msg)
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("scan dlq file %q: %w", path, err)
	}
	return msgs, nil
}

// Server serves a lightweight web UI and JSON API for inspecting and replaying DLQ messages.
type Server struct {
	mu      sync.RWMutex
	dlqPath string
	sink    core.Sink
}

// NewServer constructs a replay HTTP Server reading from dlqPath and writing replays to sink.
func NewServer(dlqPath string, sink core.Sink) *Server {
	return &Server{dlqPath: dlqPath, sink: sink}
}

// Handler returns the HTTP mux exposing /, /api/messages, and /api/replay.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /", s.handleUI)
	mux.HandleFunc("GET /api/messages", s.handleList)
	mux.HandleFunc("POST /api/replay", s.handleReplay)
	return mux
}

func (s *Server) handleUI(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = w.Write([]byte(uiHTML))
}

func (s *Server) handleList(w http.ResponseWriter, _ *http.Request) {
	s.mu.RLock()
	msgs, err := LoadJSONL(s.dlqPath)
	s.mu.RUnlock()
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}

	entries := make([]Entry, len(msgs))
	for i, m := range msgs {
		payloadText := fmt.Sprintf("<%d bytes binary>", len(m.Payload))
		if utf8.Valid(m.Payload) {
			payloadText = string(m.Payload)
		}
		entries[i] = Entry{
			Index:        i,
			Message:      m,
			PayloadText:  payloadText,
			DLQError:     m.Headers["dlq.error"],
			DLQAttempts:  m.Headers["dlq.attempts"],
			DLQPipeline:  m.Headers["dlq.pipeline"],
			DLQTimestamp: m.Headers["dlq.timestamp"],
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"file":     s.dlqPath,
		"count":    len(entries),
		"messages": entries,
	})
}

func (s *Server) handleReplay(w http.ResponseWriter, r *http.Request) {
	var req ReplayRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON body"})
		return
	}

	strip := true
	if req.StripDLQHeaders != nil {
		strip = *req.StripDLQHeaders
	}

	s.mu.RLock()
	msgs, err := LoadJSONL(s.dlqPath)
	s.mu.RUnlock()
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}

	indices := req.Indices
	if len(indices) == 0 {
		indices = make([]int, len(msgs))
		for i := range msgs {
			indices[i] = i
		}
	}

	res := ReplayResult{Errors: make(map[int]string)}
	for _, idx := range indices {
		if idx < 0 || idx >= len(msgs) {
			res.Failed++
			res.Errors[idx] = "index out of range"
			continue
		}
		out := msgs[idx].Clone()
		if strip && len(out.Headers) > 0 {
			for k := range out.Headers {
				if strings.HasPrefix(k, "dlq.") {
					delete(out.Headers, k)
				}
			}
		}
		if err := s.replayOne(r.Context(), out); err != nil {
			res.Failed++
			res.Errors[idx] = err.Error()
			continue
		}
		res.Replayed++
	}
	if len(res.Errors) == 0 {
		res.Errors = nil
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) replayOne(ctx context.Context, msg core.Message) error {
	return s.sink.Write(ctx, msg)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

const uiHTML = `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>msgbridge · DLQ Replay UI</title>
<style>
  :root { --bg:#0f172a; --panel:#1e293b; --border:#334155; --text:#e2e8f0; --muted:#94a3b8; --accent:#38bdf8; --ok:#34d399; --err:#f87171; }
  * { box-sizing:border-box; }
  body { margin:0; font:14px/1.5 ui-sans-serif,system-ui,sans-serif; background:var(--bg); color:var(--text); }
  header { padding:16px 24px; border-bottom:1px solid var(--border); display:flex; flex-wrap:wrap; gap:12px; align-items:center; justify-content:space-between; }
  h1 { margin:0; font-size:18px; letter-spacing:-0.01em; }
  .meta { color:var(--muted); font-size:12px; }
  main { padding:20px 24px; max-width:1200px; margin:0 auto; }
  .toolbar { display:flex; flex-wrap:wrap; gap:10px; align-items:center; margin-bottom:14px; }
  input[type=search] { background:var(--panel); border:1px solid var(--border); color:var(--text); padding:8px 10px; border-radius:6px; min-width:260px; }
  button { background:var(--accent); color:#0f172a; border:0; border-radius:6px; padding:8px 12px; font-weight:600; cursor:pointer; }
  button.secondary { background:var(--panel); color:var(--text); border:1px solid var(--border); }
  button:disabled { opacity:0.5; cursor:not-allowed; }
  label.check { display:flex; gap:6px; align-items:center; color:var(--muted); font-size:13px; }
  .status { margin-bottom:12px; font-size:13px; min-height:20px; }
  .status.ok { color:var(--ok); }
  .status.err { color:var(--err); }
  table { width:100%; border-collapse:collapse; background:var(--panel); border:1px solid var(--border); border-radius:8px; overflow:hidden; }
  th, td { text-align:left; padding:10px 12px; border-bottom:1px solid var(--border); vertical-align:top; }
  th { font-size:12px; color:var(--muted); text-transform:uppercase; letter-spacing:0.04em; background:#162032; }
  pre { margin:0; white-space:pre-wrap; word-break:break-word; font:12px/1.4 ui-monospace,SFMono-Regular,monospace; color:#cbd5e1; max-height:120px; overflow:auto; }
  .err-text { color:var(--err); font-size:12px; }
  .empty { padding:32px; text-align:center; color:var(--muted); }
</style>
</head>
<body>
<header>
  <div>
    <h1>msgbridge · DLQ Replay UI</h1>
    <div class="meta" id="fileMeta">Loading…</div>
  </div>
  <button class="secondary" onclick="loadMessages()">Refresh</button>
</header>
<main>
  <div class="toolbar">
    <input type="search" id="filter" placeholder="Filter by id, key, error, or payload…" oninput="render()">
    <label class="check"><input type="checkbox" id="stripHeaders" checked> Strip <code>dlq.*</code> headers</label>
    <button onclick="replaySelected()">Replay Selected</button>
    <button class="secondary" onclick="replayAll()">Replay All</button>
  </div>
  <div class="status" id="status"></div>
  <table>
    <thead>
      <tr>
        <th style="width:36px"><input type="checkbox" id="selectAll" onchange="toggleAll(this.checked)"></th>
        <th>ID / Key</th>
        <th>Pipeline / Attempts</th>
        <th>Error</th>
        <th>Payload</th>
        <th style="width:90px">Action</th>
      </tr>
    </thead>
    <tbody id="rows"></tbody>
  </table>
</main>
<script>
let entries = [];
const selected = new Set();

function esc(s) {
  return String(s ?? '').replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
}

async function loadMessages() {
  const res = await fetch('/api/messages');
  const data = await res.json();
  if (!res.ok) { setStatus(data.error || 'Failed to load messages', true); return; }
  entries = data.messages || [];
  document.getElementById('fileMeta').textContent = data.file + ' · ' + data.count + ' message(s)';
  selected.clear();
  document.getElementById('selectAll').checked = false;
  render();
}

function visibleEntries() {
  const q = document.getElementById('filter').value.trim().toLowerCase();
  if (!q) return entries;
  return entries.filter(e =>
    (e.message.id || '').toLowerCase().includes(q) ||
    (e.message.key || '').toLowerCase().includes(q) ||
    (e.dlq_error || '').toLowerCase().includes(q) ||
    (e.payload_text || '').toLowerCase().includes(q)
  );
}

function render() {
  const tbody = document.getElementById('rows');
  const list = visibleEntries();
  if (!list.length) {
    tbody.innerHTML = '<tr><td colspan="6" class="empty">No DLQ messages found.</td></tr>';
    return;
  }
  tbody.innerHTML = list.map(e =>
    '<tr>' +
      '<td><input type="checkbox" ' + (selected.has(e.index) ? 'checked' : '') + ' onchange="toggleOne(' + e.index + ', this.checked)"></td>' +
      '<td><div><strong>' + esc(e.message.id || '#' + e.index) + '</strong></div><div class="meta">' + esc(e.message.key) + '</div></td>' +
      '<td><div>' + esc(e.dlq_pipeline || '-') + '</div><div class="meta">attempts: ' + esc(e.dlq_attempts || '-') + '</div></td>' +
      '<td class="err-text">' + esc(e.dlq_error || '-') + '</td>' +
      '<td><pre>' + esc(e.payload_text) + '</pre></td>' +
      '<td><button class="secondary" onclick="replayIndices([' + e.index + '])">Replay</button></td>' +
    '</tr>'
  ).join('');
}

function toggleOne(idx, checked) {
  if (checked) selected.add(idx); else selected.delete(idx);
}
function toggleAll(checked) {
  visibleEntries().forEach(e => { if (checked) selected.add(e.index); else selected.delete(e.index); });
  render();
}
function setStatus(msg, isErr) {
  const el = document.getElementById('status');
  el.textContent = msg;
  el.className = 'status ' + (isErr ? 'err' : 'ok');
}
async function replayIndices(indices) {
  const strip = document.getElementById('stripHeaders').checked;
  const res = await fetch('/api/replay', {
    method: 'POST',
    headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({indices, strip_dlq_headers: strip})
  });
  const data = await res.json();
  if (!res.ok) { setStatus(data.error || 'Replay failed', true); return; }
  setStatus('Replayed ' + data.replayed + ' message(s), failed ' + data.failed + '.', data.failed > 0);
}
function replaySelected() {
  if (!selected.size) { setStatus('Select at least one message first.', true); return; }
  replayIndices(Array.from(selected));
}
function replayAll() {
  replayIndices([]);
}
loadMessages();
</script>
</body>
</html>
`
