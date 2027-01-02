package replay

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/thehvshah97/msgbridge/core"
	"github.com/thehvshah97/msgbridge/transforms/ratelimit"
)

const defaultPageLimit = 50

// Entry represents a single DLQ message loaded from a JSONL file.
type Entry struct {
	Index        int          `json:"index"`
	Message      core.Message `json:"message"`
	PayloadText  string       `json:"payload_text"`
	DLQError     string       `json:"dlq_error,omitempty"`
	DLQAttempts  string       `json:"dlq_attempts,omitempty"`
	DLQPipeline  string       `json:"dlq_pipeline,omitempty"`
	DLQTimestamp string       `json:"dlq_timestamp,omitempty"`
	ReplayedAt   string       `json:"replayed_at,omitempty"`
	Archived     bool         `json:"archived,omitempty"`
}

// ReplayRequest configures which DLQ entries to replay and optional overrides.
type ReplayRequest struct {
	Indices         []int             `json:"indices,omitempty"`
	StripDLQHeaders *bool             `json:"strip_dlq_headers,omitempty"`
	SkipReplayed    *bool             `json:"skip_replayed,omitempty"`
	RatePerSecond   float64           `json:"rate_per_second,omitempty"`
	OverridePayload *string           `json:"override_payload,omitempty"`
	OverrideHeaders map[string]string `json:"override_headers,omitempty"`
}

// ArchiveRequest marks selected (or all replayed) entries as archived.
type ArchiveRequest struct {
	Indices     []int `json:"indices,omitempty"`
	AllReplayed bool  `json:"all_replayed,omitempty"`
}

// ReplayResult summarizes the outcome of a replay request.
type ReplayResult struct {
	Replayed int            `json:"replayed"`
	Skipped  int            `json:"skipped"`
	Failed   int            `json:"failed"`
	Errors   map[int]string `json:"errors,omitempty"`
}

type replayState struct {
	ReplayedAt map[int]string `json:"replayed_at,omitempty"`
	Archived   map[int]bool   `json:"archived,omitempty"`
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

// Server serves a cached, paginated web UI and JSON API for inspecting and replaying DLQ messages.
type Server struct {
	mu          sync.Mutex
	dlqPath     string
	statePath   string
	sink        core.Sink
	defaultRate float64

	cachedMsgs  []core.Message
	cachedSize  int64
	cachedMtime time.Time
	hasCache    bool
	state       replayState
}

// NewServer constructs a replay HTTP Server reading from dlqPath and writing replays to sink.
func NewServer(dlqPath string, sink core.Sink) *Server {
	s := &Server{
		dlqPath:   dlqPath,
		statePath: dlqPath + ".state.json",
		sink:      sink,
		state: replayState{
			ReplayedAt: make(map[int]string),
			Archived:   make(map[int]bool),
		},
	}
	s.loadStateLocked()
	return s
}

// SetDefaultRate configures the default replay rate limit (messages/sec; 0 = unlimited).
func (s *Server) SetDefaultRate(rate float64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.defaultRate = rate
}

func (s *Server) loadMessagesLocked() ([]core.Message, error) {
	fi, err := os.Stat(s.dlqPath)
	if err != nil {
		return nil, fmt.Errorf("stat dlq file %q: %w", s.dlqPath, err)
	}
	if s.hasCache && fi.Size() == s.cachedSize && fi.ModTime().Equal(s.cachedMtime) {
		return s.cachedMsgs, nil
	}
	msgs, err := LoadJSONL(s.dlqPath)
	if err != nil {
		return nil, err
	}
	s.cachedMsgs = msgs
	s.cachedSize = fi.Size()
	s.cachedMtime = fi.ModTime()
	s.hasCache = true
	return msgs, nil
}

func (s *Server) loadStateLocked() {
	data, err := os.ReadFile(s.statePath)
	if err != nil {
		return
	}
	var st replayState
	if err := json.Unmarshal(data, &st); err != nil {
		return
	}
	if st.ReplayedAt == nil {
		st.ReplayedAt = make(map[int]string)
	}
	if st.Archived == nil {
		st.Archived = make(map[int]bool)
	}
	s.state = st
}

func (s *Server) saveStateLocked() error {
	data, err := json.MarshalIndent(s.state, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(s.statePath, data, 0o644)
}

// Handler returns the HTTP mux exposing /, /api/messages, /api/replay, and /api/archive.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /", s.handleUI)
	mux.HandleFunc("GET /api/messages", s.handleList)
	mux.HandleFunc("POST /api/replay", s.handleReplay)
	mux.HandleFunc("POST /api/archive", s.handleArchive)
	return mux
}

func (s *Server) handleUI(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = w.Write([]byte(uiHTML))
}

func (s *Server) handleList(w http.ResponseWriter, r *http.Request) {
	q := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("q")))
	offset := parseIntParam(r.URL.Query().Get("offset"), 0)
	if offset < 0 {
		offset = 0
	}
	limit := parseIntParam(r.URL.Query().Get("limit"), defaultPageLimit)
	if limit <= 0 || limit > 500 {
		limit = defaultPageLimit
	}
	hideArchived := r.URL.Query().Get("include_archived") != "true"

	s.mu.Lock()
	msgs, err := s.loadMessagesLocked()
	if err != nil {
		s.mu.Unlock()
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}

	filtered := make([]Entry, 0, len(msgs))
	replayedCount := 0
	for i, m := range msgs {
		archived := s.state.Archived[i]
		replayedAt := s.state.ReplayedAt[i]
		if replayedAt != "" {
			replayedCount++
		}
		if hideArchived && archived {
			continue
		}
		payloadText := fmt.Sprintf("<%d bytes binary>", len(m.Payload))
		if utf8.Valid(m.Payload) {
			payloadText = string(m.Payload)
		}
		e := Entry{
			Index:        i,
			Message:      m,
			PayloadText:  payloadText,
			DLQError:     m.Headers["dlq.error"],
			DLQAttempts:  m.Headers["dlq.attempts"],
			DLQPipeline:  m.Headers["dlq.pipeline"],
			DLQTimestamp: m.Headers["dlq.timestamp"],
			ReplayedAt:   replayedAt,
			Archived:     archived,
		}
		if q != "" && !matchesQuery(e, q) {
			continue
		}
		filtered = append(filtered, e)
	}
	totalFile := len(msgs)
	s.mu.Unlock()

	total := len(filtered)
	start := min(offset, total)
	end := min(start+limit, total)

	writeJSON(w, http.StatusOK, map[string]any{
		"file":           s.dlqPath,
		"total_file":     totalFile,
		"replayed_count": replayedCount,
		"count":          total,
		"offset":         start,
		"limit":          limit,
		"messages":       filtered[start:end],
	})
}

func matchesQuery(e Entry, q string) bool {
	return strings.Contains(strings.ToLower(e.Message.ID), q) ||
		strings.Contains(strings.ToLower(e.Message.Key), q) ||
		strings.Contains(strings.ToLower(e.DLQError), q) ||
		strings.Contains(strings.ToLower(e.DLQPipeline), q) ||
		strings.Contains(strings.ToLower(e.PayloadText), q)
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
	skipReplayed := false
	if req.SkipReplayed != nil {
		skipReplayed = *req.SkipReplayed
	}

	s.mu.Lock()
	msgs, err := s.loadMessagesLocked()
	if err != nil {
		s.mu.Unlock()
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	rate := s.defaultRate
	if req.RatePerSecond > 0 {
		rate = req.RatePerSecond
	}
	indices := req.Indices
	if len(indices) == 0 {
		indices = make([]int, 0, len(msgs))
		for i := range msgs {
			if !s.state.Archived[i] {
				indices = append(indices, i)
			}
		}
	}
	alreadyReplayed := make(map[int]bool, len(s.state.ReplayedAt))
	for k, v := range s.state.ReplayedAt {
		if v != "" {
			alreadyReplayed[k] = true
		}
	}
	s.mu.Unlock()

	if (req.OverridePayload != nil || req.OverrideHeaders != nil) && len(indices) != 1 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "payload/header overrides require exactly one index"})
		return
	}

	var limiter *ratelimit.Limiter
	if rate > 0 {
		limiter = ratelimit.NewLimiter(rate, 1)
	}

	res := ReplayResult{Errors: make(map[int]string)}
	replayedIdxs := make([]int, 0, len(indices))
	for _, idx := range indices {
		if idx < 0 || idx >= len(msgs) {
			res.Failed++
			res.Errors[idx] = "index out of range"
			continue
		}
		if skipReplayed && alreadyReplayed[idx] {
			res.Skipped++
			continue
		}
		if limiter != nil {
			if err := limiter.Wait(r.Context()); err != nil {
				res.Failed++
				res.Errors[idx] = err.Error()
				break
			}
		}

		out := msgs[idx].Clone()
		if req.OverridePayload != nil {
			out.Payload = []byte(*req.OverridePayload)
		}
		if req.OverrideHeaders != nil {
			out.Headers = make(map[string]string, len(req.OverrideHeaders))
			for k, v := range req.OverrideHeaders {
				out.Headers[k] = v
			}
		}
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
		replayedIdxs = append(replayedIdxs, idx)
	}

	if len(replayedIdxs) > 0 {
		now := time.Now().UTC().Format(time.RFC3339)
		s.mu.Lock()
		for _, idx := range replayedIdxs {
			s.state.ReplayedAt[idx] = now
		}
		_ = s.saveStateLocked()
		s.mu.Unlock()
	}
	if len(res.Errors) == 0 {
		res.Errors = nil
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleArchive(w http.ResponseWriter, r *http.Request) {
	var req ArchiveRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON body"})
		return
	}

	s.mu.Lock()
	archived := 0
	if req.AllReplayed {
		for idx, ts := range s.state.ReplayedAt {
			if ts != "" && !s.state.Archived[idx] {
				s.state.Archived[idx] = true
				archived++
			}
		}
	} else {
		for _, idx := range req.Indices {
			if !s.state.Archived[idx] {
				s.state.Archived[idx] = true
				archived++
			}
		}
	}
	err := s.saveStateLocked()
	s.mu.Unlock()
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]int{"archived": archived})
}

func (s *Server) replayOne(ctx context.Context, msg core.Message) error {
	return s.sink.Write(ctx, msg)
}

func parseIntParam(s string, def int) int {
	if s == "" {
		return def
	}
	n, err := strconv.Atoi(s)
	if err != nil {
		return def
	}
	return n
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
  main { padding:20px 24px; max-width:1280px; margin:0 auto; }
  .toolbar { display:flex; flex-wrap:wrap; gap:10px; align-items:center; margin-bottom:14px; }
  input[type=search], input[type=number], textarea { background:var(--panel); border:1px solid var(--border); color:var(--text); padding:8px 10px; border-radius:6px; font:inherit; }
  input[type=search] { min-width:240px; }
  input[type=number] { width:92px; }
  button { background:var(--accent); color:#0f172a; border:0; border-radius:6px; padding:8px 12px; font-weight:600; cursor:pointer; }
  button.secondary { background:var(--panel); color:var(--text); border:1px solid var(--border); }
  label.check { display:flex; gap:6px; align-items:center; color:var(--muted); font-size:13px; }
  .status { margin-bottom:12px; font-size:13px; min-height:20px; }
  .status.ok { color:var(--ok); }
  .status.err { color:var(--err); }
  .badge { display:inline-block; padding:2px 6px; border-radius:999px; font-size:11px; background:#064e3b; color:var(--ok); margin-top:4px; }
  table { width:100%; border-collapse:collapse; background:var(--panel); border:1px solid var(--border); border-radius:8px; overflow:hidden; }
  th, td { text-align:left; padding:10px 12px; border-bottom:1px solid var(--border); vertical-align:top; }
  th { font-size:12px; color:var(--muted); text-transform:uppercase; letter-spacing:0.04em; background:#162032; }
  pre { margin:0; white-space:pre-wrap; word-break:break-word; font:12px/1.4 ui-monospace,SFMono-Regular,monospace; color:#cbd5e1; max-height:110px; overflow:auto; }
  .err-text { color:var(--err); font-size:12px; }
  .empty { padding:32px; text-align:center; color:var(--muted); }
  .pager { display:flex; gap:10px; align-items:center; justify-content:flex-end; margin-top:12px; }
  dialog { background:var(--panel); color:var(--text); border:1px solid var(--border); border-radius:10px; padding:18px; width:min(680px,95vw); }
  dialog::backdrop { background:rgba(0,0,0,0.65); }
  dialog textarea { width:100%; min-height:140px; font:12px/1.4 ui-monospace,SFMono-Regular,monospace; margin-top:6px; margin-bottom:12px; }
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
    <input type="search" id="filter" placeholder="Filter by id, key, error, or payload…" oninput="offset=0;loadMessages()">
    <label class="check"><input type="checkbox" id="stripHeaders" checked> Strip <code>dlq.*</code></label>
    <label class="check"><input type="checkbox" id="skipReplayed" checked> Skip replayed</label>
    <label class="check">Rate/s <input type="number" id="rate" min="0" step="1" placeholder="auto"></label>
    <button onclick="replaySelected()">Replay Selected</button>
    <button class="secondary" onclick="replayAll()">Replay All</button>
    <button class="secondary" onclick="archiveReplayed()">Archive Replayed</button>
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
        <th style="width:150px">Actions</th>
      </tr>
    </thead>
    <tbody id="rows"></tbody>
  </table>
  <div class="pager">
    <span class="meta" id="pageInfo"></span>
    <button class="secondary" onclick="prevPage()">Prev</button>
    <button class="secondary" onclick="nextPage()">Next</button>
  </div>
</main>
<dialog id="editor">
  <h3 style="margin-top:0">Edit & Replay Message <span id="editIdx"></span></h3>
  <label class="meta">Payload</label>
  <textarea id="editPayload"></textarea>
  <label class="meta">Headers (JSON object)</label>
  <textarea id="editHeaders" style="min-height:90px"></textarea>
  <div style="display:flex;gap:10px;justify-content:flex-end">
    <button class="secondary" onclick="document.getElementById('editor').close()">Cancel</button>
    <button onclick="submitEditReplay()">Replay Edited</button>
  </div>
</dialog>
<script>
let entries = [], offset = 0, limit = 50, total = 0, editingIdx = null;
const selected = new Set();

function esc(s) {
  return String(s ?? '').replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
}

async function loadMessages() {
  const q = encodeURIComponent(document.getElementById('filter').value.trim());
  const res = await fetch('/api/messages?offset=' + offset + '&limit=' + limit + '&q=' + q);
  const data = await res.json();
  if (!res.ok) { setStatus(data.error || 'Failed to load messages', true); return; }
  entries = data.messages || [];
  total = data.count || 0;
  document.getElementById('fileMeta').textContent =
    data.file + ' · ' + data.total_file + ' total · ' + data.replayed_count + ' replayed';
  document.getElementById('pageInfo').textContent =
    total ? (data.offset + 1) + '-' + (data.offset + entries.length) + ' of ' + total : '0 of 0';
  selected.clear();
  document.getElementById('selectAll').checked = false;
  render();
}

function render() {
  const tbody = document.getElementById('rows');
  if (!entries.length) {
    tbody.innerHTML = '<tr><td colspan="6" class="empty">No DLQ messages found.</td></tr>';
    return;
  }
  tbody.innerHTML = entries.map(e =>
    '<tr>' +
      '<td><input type="checkbox" ' + (selected.has(e.index) ? 'checked' : '') + ' onchange="toggleOne(' + e.index + ', this.checked)"></td>' +
      '<td><div><strong>' + esc(e.message.id || '#' + e.index) + '</strong></div><div class="meta">' + esc(e.message.key) + '</div>' +
      (e.replayed_at ? '<div class="badge">replayed</div>' : '') + '</td>' +
      '<td><div>' + esc(e.dlq_pipeline || '-') + '</div><div class="meta">attempts: ' + esc(e.dlq_attempts || '-') + '</div></td>' +
      '<td class="err-text">' + esc(e.dlq_error || '-') + '</td>' +
      '<td><pre>' + esc(e.payload_text) + '</pre></td>' +
      '<td style="display:flex;gap:6px;flex-wrap:wrap">' +
        '<button class="secondary" onclick="replayIndices([' + e.index + '])">Replay</button>' +
        '<button class="secondary" onclick="openEditor(' + e.index + ')">Edit</button>' +
      '</td>' +
    '</tr>'
  ).join('');
}

function toggleOne(idx, checked) { if (checked) selected.add(idx); else selected.delete(idx); }
function toggleAll(checked) {
  entries.forEach(e => { if (checked) selected.add(e.index); else selected.delete(e.index); });
  render();
}
function prevPage() { if (offset > 0) { offset = Math.max(0, offset - limit); loadMessages(); } }
function nextPage() { if (offset + limit < total) { offset += limit; loadMessages(); } }
function setStatus(msg, isErr) {
  const el = document.getElementById('status');
  el.textContent = msg;
  el.className = 'status ' + (isErr ? 'err' : 'ok');
}
function replayPayload(indices, extra) {
  const rateVal = parseFloat(document.getElementById('rate').value);
  return Object.assign({
    indices,
    strip_dlq_headers: document.getElementById('stripHeaders').checked,
    skip_replayed: document.getElementById('skipReplayed').checked,
    rate_per_second: isNaN(rateVal) ? 0 : rateVal
  }, extra || {});
}
async function replayIndices(indices, extra) {
  const res = await fetch('/api/replay', {
    method: 'POST',
    headers: {'Content-Type': 'application/json'},
    body: JSON.stringify(replayPayload(indices, extra))
  });
  const data = await res.json();
  if (!res.ok) { setStatus(data.error || 'Replay failed', true); return; }
  setStatus('Replayed ' + data.replayed + ', skipped ' + data.skipped + ', failed ' + data.failed + '.', data.failed > 0);
  await loadMessages();
}
function replaySelected() {
  if (!selected.size) { setStatus('Select at least one message first.', true); return; }
  replayIndices(Array.from(selected));
}
function replayAll() { replayIndices([]); }
async function archiveReplayed() {
  const res = await fetch('/api/archive', {
    method: 'POST',
    headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({all_replayed: true})
  });
  const data = await res.json();
  if (!res.ok) { setStatus(data.error || 'Archive failed', true); return; }
  setStatus('Archived ' + data.archived + ' replayed message(s).', false);
  await loadMessages();
}
function openEditor(idx) {
  const e = entries.find(x => x.index === idx);
  if (!e) return;
  editingIdx = idx;
  document.getElementById('editIdx').textContent = '#' + idx;
  document.getElementById('editPayload').value = e.payload_text;
  document.getElementById('editHeaders').value = JSON.stringify(e.message.headers || {}, null, 2);
  document.getElementById('editor').showModal();
}
async function submitEditReplay() {
  let headers;
  try { headers = JSON.parse(document.getElementById('editHeaders').value || '{}'); }
  catch (err) { setStatus('Invalid headers JSON: ' + err.message, true); return; }
  const payload = document.getElementById('editPayload').value;
  document.getElementById('editor').close();
  await replayIndices([editingIdx], {override_payload: payload, override_headers: headers, skip_replayed: false});
}
loadMessages();
</script>
</body>
</html>
`
