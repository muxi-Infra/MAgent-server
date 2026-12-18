package httpapi_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/muxi-Infra/MAgent-server/internal/chat"
	"github.com/muxi-Infra/MAgent-server/internal/config"
	"github.com/muxi-Infra/MAgent-server/internal/httpapi"
	"github.com/muxi-Infra/MAgent-server/internal/runtimehost"
	"github.com/muxi-Infra/MAgent-server/internal/sessionmgr"
	"github.com/muxi-Infra/MAgent-server/internal/store"
	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/runtime"
)

func init() {
	gin.SetMode(gin.TestMode)
}

// scriptedTurn defines a deterministic scripted response for fakeProvider.
type scriptedTurn struct {
	thinkingChunks []string
	textChunks     []string
	usage          ai.Usage
	// If non-nil, fakeProvider closes startedCh after emitting initial chunks,
	// then waits until releaseCh or stream cancellation before finishing.
	startedCh chan struct{}
	releaseCh chan struct{}
	// tailTextChunks are emitted after releaseCh is closed.
	tailTextChunks []string
}

type fakeProvider struct {
	mu       sync.Mutex
	turns    []scriptedTurn
	requests []ai.RequestContext
}

func newFakeProvider(turns ...scriptedTurn) *fakeProvider {
	return &fakeProvider{turns: turns}
}

func (p *fakeProvider) ID() ai.ProviderID          { return "openai" }
func (p *fakeProvider) Name() string               { return "FakeOpenAI" }
func (p *fakeProvider) BaseURL() string            { return "http://fake.local" }
func (p *fakeProvider) Headers() map[string]string { return nil }
func (p *fakeProvider) ChatModels() []*ai.Model    { return nil }

func (p *fakeProvider) Stream(model *ai.Model, reqCtx ai.RequestContext, opts ai.StreamOptions) *ai.AssistantMessageEventStream {
	return p.StreamSimple(model, reqCtx, opts)
}

func (p *fakeProvider) StreamSimple(model *ai.Model, reqCtx ai.RequestContext, opts ai.StreamOptions) *ai.AssistantMessageEventStream {
	stream, sink := ai.NewAssistantMessageEventStream()

	p.mu.Lock()
	p.requests = append(p.requests, reqCtx)
	var turn scriptedTurn
	if len(p.turns) > 0 {
		turn = p.turns[0]
		p.turns = p.turns[1:]
	} else {
		turn = scriptedTurn{
			textChunks: []string{"default reply"},
			usage:      ai.Usage{Input: 10, Output: 5},
		}
	}
	p.mu.Unlock()

	go func() {
		defer sink.Close()

		ctx := opts.Ctx
		if ctx == nil {
			ctx = context.Background()
		}

		now := time.Now().UTC()
		sink.Send(ai.StreamStartEvent{
			Partial: &ai.AssistantMessage{
				API:       model.API,
				Provider:  model.Provider,
				Model:     model.ID,
				Timestamp: now,
			},
		})

		idx := 0
		var content []ai.Content

		if len(turn.thinkingChunks) > 0 {
			thinkIdx := idx
			idx++
			sink.Send(ai.ThinkingStartEvent{Index: thinkIdx})
			var tb strings.Builder
			for _, chunk := range turn.thinkingChunks {
				if isCanceled(ctx, stream) {
					return
				}
				tb.WriteString(chunk)
				sink.Send(ai.ThinkingDeltaEvent{Index: thinkIdx, Delta: chunk})
			}
			sink.Send(ai.ThinkingEndEvent{Index: thinkIdx, Content: tb.String()})
			content = append(content, ai.ThinkingContent{Thinking: tb.String()})
		}

		textIdx := idx
		var sb strings.Builder
		textStarted := false
		if len(turn.textChunks) > 0 || len(turn.tailTextChunks) > 0 {
			textStarted = true
			sink.Send(ai.TextStartEvent{Index: textIdx})
			for _, chunk := range turn.textChunks {
				if isCanceled(ctx, stream) {
					return
				}
				sb.WriteString(chunk)
				sink.Send(ai.TextDeltaEvent{Index: textIdx, Delta: chunk})
			}
		}

		if turn.startedCh != nil {
			close(turn.startedCh)
		}
		if turn.releaseCh != nil {
			select {
			case <-turn.releaseCh:
			case <-ctx.Done():
				return
			case <-stream.Closed():
				return
			}
		}

		for _, chunk := range turn.tailTextChunks {
			if isCanceled(ctx, stream) {
				return
			}
			sb.WriteString(chunk)
			sink.Send(ai.TextDeltaEvent{Index: textIdx, Delta: chunk})
		}

		if textStarted {
			sink.Send(ai.TextEndEvent{Index: textIdx, Content: sb.String()})
			content = append(content, ai.TextContent{Text: sb.String()})
		}

		if isCanceled(ctx, stream) {
			return
		}

		sink.Done(&ai.AssistantMessage{
			Content:    content,
			API:        model.API,
			Provider:   model.Provider,
			Model:      model.ID,
			Usage:      turn.usage,
			StopReason: ai.StopReasonStop,
			Timestamp:  time.Now().UTC(),
		})
	}()

	return stream
}

func (p *fakeProvider) recordedRequests() []ai.RequestContext {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]ai.RequestContext, len(p.requests))
	copy(out, p.requests)
	return out
}

func isCanceled(ctx context.Context, stream *ai.AssistantMessageEventStream) bool {
	select {
	case <-ctx.Done():
		return true
	case <-stream.Closed():
		return true
	default:
		return false
	}
}

type memAddr string

func (a memAddr) Network() string { return string(a) }
func (a memAddr) String() string  { return string(a) }

type memListener struct {
	conns  chan net.Conn
	closed chan struct{}
	once   sync.Once
}

func newMemListener() *memListener {
	return &memListener{
		conns:  make(chan net.Conn),
		closed: make(chan struct{}),
	}
}

func (l *memListener) Accept() (net.Conn, error) {
	select {
	case c := <-l.conns:
		return c, nil
	case <-l.closed:
		return nil, net.ErrClosed
	}
}

func (l *memListener) Close() error {
	l.once.Do(func() { close(l.closed) })
	return nil
}

func (l *memListener) Addr() net.Addr { return memAddr("127.0.0.1:0") }

func (l *memListener) DialContext(ctx context.Context, _, _ string) (net.Conn, error) {
	clientConn, serverConn := net.Pipe()
	select {
	case l.conns <- serverConn:
		return clientConn, nil
	case <-l.closed:
		_ = clientConn.Close()
		_ = serverConn.Close()
		return nil, net.ErrClosed
	case <-ctx.Done():
		_ = clientConn.Close()
		_ = serverConn.Close()
		return nil, ctx.Err()
	}
}

type testEnv struct {
	server   *httptest.Server
	client   *http.Client
	provider *fakeProvider
	mgr      *sessionmgr.Manager
	cfg      config.Config
	dataDir  string
}

func (e *testEnv) httpClient() *http.Client {
	return e.client
}

func newTestEnv(t *testing.T, turns ...scriptedTurn) *testEnv {
	t.Helper()
	return newTestEnvWithDir(t, t.TempDir(), turns...)
}

func newTestEnvWithDir(t *testing.T, dataDir string, turns ...scriptedTurn) *testEnv {
	t.Helper()

	cfg := config.Default()
	cfg.Session.DataDir = dataDir
	cfg.Session.HeartbeatInterval = 5 * time.Second
	cfg.OpenAI.DefaultModel = "gpt-4o-mini"

	provider := newFakeProvider(turns...)
	host, err := runtimehost.NewWithOptions(runtimehost.Options{
		Config:   cfg,
		Provider: provider,
		GetAPIKey: func(_ context.Context, _ ai.ProviderID) (string, error) {
			return "test-key", nil
		},
		Profiles: []runtime.AgentProfile{
			{
				Name:          "assistant",
				Description:   "通用多轮对话智能助手",
				Provider:      "openai",
				Model:         "gpt-4o-mini",
				ThinkingLevel: ai.ThinkingOff,
				MaxTokens:     2048,
				MaxTurns:      10,
				SystemPrompt:  "You are a helpful test assistant.",
			},
		},
		ProfileMeta: map[string]runtimehost.ProfileSummary{
			"assistant": {
				DisplayName:      "AI 助手",
				WelcomeMessage:   "你好，有什么我可以帮你的？",
				SuggestedPrompts: []string{"帮我写一段 Go 代码"},
			},
		},
	})
	if err != nil {
		t.Fatalf("runtimehost.NewWithOptions: %v", err)
	}

	metaStore, err := store.NewFileMetaStore(filepath.Join(dataDir, "meta.json"))
	if err != nil {
		t.Fatalf("NewFileMetaStore: %v", err)
	}

	mgr, err := sessionmgr.New(host, metaStore, cfg.Session)
	if err != nil {
		t.Fatalf("sessionmgr.New: %v", err)
	}

	svc := chat.NewService(host, mgr, metaStore, cfg.Session)
	router := httpapi.NewRouter(cfg, svc)
	ln := newMemListener()
	srv := httptest.NewUnstartedServer(router)
	srv.Listener = ln
	srv.Start()
	client := &http.Client{
		Transport: &http.Transport{
			DialContext: ln.DialContext,
		},
	}

	env := &testEnv{
		server:   srv,
		client:   client,
		provider: provider,
		mgr:      mgr,
		cfg:      cfg,
		dataDir:  dataDir,
	}
	t.Cleanup(func() {
		client.CloseIdleConnections()
		srv.Close()
		_ = mgr.Shutdown(context.Background())
	})
	return env
}

type parsedSSEEvent struct {
	Event string
	Data  map[string]any
	Raw   string
}

func readSSEStream(t *testing.T, body io.Reader) (events []parsedSSEEvent, sawDone bool) {
	t.Helper()
	scanner := bufio.NewScanner(body)
	scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)

	var curEvent string
	for scanner.Scan() {
		line := scanner.Text()
		if line == "" || strings.HasPrefix(line, ":") {
			continue
		}
		if strings.HasPrefix(line, "event: ") {
			curEvent = strings.TrimSpace(strings.TrimPrefix(line, "event: "))
			continue
		}
		if strings.HasPrefix(line, "data: ") {
			raw := strings.TrimSpace(strings.TrimPrefix(line, "data: "))
			if raw == "[DONE]" {
				sawDone = true
				curEvent = ""
				continue
			}
			var payload map[string]any
			if err := json.Unmarshal([]byte(raw), &payload); err != nil {
				t.Fatalf("unmarshal SSE JSON %q: %v", raw, err)
			}
			events = append(events, parsedSSEEvent{
				Event: curEvent,
				Data:  payload,
				Raw:   raw,
			})
			curEvent = ""
		}
	}
	if err := scanner.Err(); err != nil {
		t.Fatalf("scan SSE stream: %v", err)
	}
	return events, sawDone
}

func doJSON(t *testing.T, client *http.Client, method, url, userID string, body any) *http.Response {
	t.Helper()
	var r io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("marshal body: %v", err)
		}
		r = bytes.NewReader(raw)
	}
	req, err := http.NewRequest(method, url, r)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if userID != "" {
		req.Header.Set("X-User-ID", userID)
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, url, err)
	}
	return resp
}

func TestHealthzAndProfiles(t *testing.T) {
	env := newTestEnv(t)

	// GET /api/v1/healthz
	resp := doJSON(t, env.httpClient(), http.MethodGet, env.server.URL+"/api/v1/healthz", "", nil)
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("healthz status = %d, want 200", resp.StatusCode)
	}
	if resp.Header.Get("X-Request-ID") == "" {
		t.Fatalf("missing X-Request-ID header")
	}
	var hz struct {
		Status   string   `json:"status"`
		Profiles []string `json:"profiles"`
		Version  string   `json:"version"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&hz); err != nil {
		t.Fatalf("decode healthz: %v", err)
	}
	if hz.Status != "ok" || hz.Version != config.Version || len(hz.Profiles) != 1 || hz.Profiles[0] != "assistant" {
		t.Fatalf("unexpected healthz payload: %+v", hz)
	}

	// GET /api/v1/profiles
	resp2 := doJSON(t, env.httpClient(), http.MethodGet, env.server.URL+"/api/v1/profiles", "", nil)
	defer resp2.Body.Close()
	if resp2.StatusCode != http.StatusOK {
		t.Fatalf("profiles status = %d, want 200", resp2.StatusCode)
	}
	var pf struct {
		Items []runtimehost.ProfileSummary `json:"items"`
	}
	if err := json.NewDecoder(resp2.Body).Decode(&pf); err != nil {
		t.Fatalf("decode profiles: %v", err)
	}
	if len(pf.Items) != 1 || pf.Items[0].Name != "assistant" || pf.Items[0].DisplayName != "AI 助手" || pf.Items[0].Model != "gpt-4o-mini" {
		t.Fatalf("unexpected profiles: %+v", pf.Items)
	}
}

func TestLazyChatCreationAndSSESequence(t *testing.T) {
	env := newTestEnv(t, scriptedTurn{
		thinkingChunks: []string{"先思考一下", "如何用通俗例子解释。"},
		textChunks:     []string{"Go 的 context ", "就像餐厅的取餐号牌。"},
		usage:          ai.Usage{Input: 128, Output: 64},
	})

	resp := doJSON(t, env.httpClient(), http.MethodPost, env.server.URL+"/api/v1/chat", "alice", map[string]any{
		"conversation_id": "",
		"profile":         "assistant",
		"parts": []map[string]any{
			{"type": "text", "text": "用通俗的例子解释一下 Go 的 context"},
		},
	})
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		raw, _ := io.ReadAll(resp.Body)
		t.Fatalf("chat status = %d, body = %s", resp.StatusCode, raw)
	}
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		t.Fatalf("Content-Type = %q, want text/event-stream", ct)
	}
	if xab := resp.Header.Get("X-Accel-Buffering"); xab != "no" {
		t.Fatalf("X-Accel-Buffering = %q, want no", xab)
	}

	events, sawDone := readSSEStream(t, resp.Body)
	if !sawDone {
		t.Fatalf("expected trailing data: [DONE]")
	}
	if len(events) < 8 {
		t.Fatalf("expected >=8 events, got %d: %+v", len(events), events)
	}

	// Verify exact lifecycle ordering and paired start/delta/end.
	var (
		convID        string
		reasoningBuf  strings.Builder
		textBuf       strings.Builder
		eventTypes    []string
		openPart      string
		reasoningPart string
		textPart      string
	)

	for _, ev := range events {
		if ev.Data["type"] != ev.Event {
			t.Fatalf("SSE event/type mismatch: event=%q data.type=%v", ev.Event, ev.Data["type"])
		}
		eventTypes = append(eventTypes, ev.Event)
		switch ev.Event {
		case "run.started":
			convID, _ = ev.Data["conversation_id"].(string)
			if convID == "" {
				t.Fatalf("run.started missing conversation_id")
			}
			if isNew, _ := ev.Data["is_new_conversation"].(bool); !isNew {
				t.Fatalf("expected is_new_conversation=true on lazy creation")
			}
		case "reasoning.start":
			reasoningPart, _ = ev.Data["part_id"].(string)
			openPart = reasoningPart
		case "reasoning.delta":
			if ev.Data["part_id"] != reasoningPart {
				t.Fatalf("reasoning.delta part_id mismatch: %v vs %s", ev.Data["part_id"], reasoningPart)
			}
			d, _ := ev.Data["delta"].(string)
			reasoningBuf.WriteString(d)
		case "reasoning.end":
			if ev.Data["part_id"] != openPart {
				t.Fatalf("reasoning.end part_id mismatch")
			}
			openPart = ""
		case "text.start":
			textPart, _ = ev.Data["part_id"].(string)
			if textPart == reasoningPart {
				t.Fatalf("text part_id must differ from reasoning part_id")
			}
			openPart = textPart
		case "text.delta":
			if ev.Data["part_id"] != textPart {
				t.Fatalf("text.delta part_id mismatch")
			}
			d, _ := ev.Data["delta"].(string)
			textBuf.WriteString(d)
		case "text.end":
			if ev.Data["part_id"] != openPart {
				t.Fatalf("text.end part_id mismatch")
			}
			openPart = ""
		case "conversation.updated":
			if title, _ := ev.Data["title"].(string); strings.TrimSpace(title) == "" {
				t.Fatalf("conversation.updated missing title")
			}
		case "run.completed":
			if ev.Data["finish_reason"] != "stop" {
				t.Fatalf("finish_reason = %v, want stop", ev.Data["finish_reason"])
			}
			usage, _ := ev.Data["usage"].(map[string]any)
			if usage == nil || int(usage["input_tokens"].(float64)) != 128 || int(usage["output_tokens"].(float64)) != 64 {
				t.Fatalf("unexpected usage: %+v", usage)
			}
		}
	}

	if openPart != "" {
		t.Fatalf("unclosed part remaining: %s", openPart)
	}
	if reasoningBuf.String() != "先思考一下如何用通俗例子解释。" {
		t.Fatalf("reasoning text = %q", reasoningBuf.String())
	}
	if textBuf.String() != "Go 的 context 就像餐厅的取餐号牌。" {
		t.Fatalf("body text = %q", textBuf.String())
	}

	// Verify exact milestone order: run.started -> reasoning.start -> reasoning.end -> text.start -> text.end -> conversation.updated -> run.completed
	milestones := []string{"run.started", "reasoning.start", "reasoning.end", "text.start", "text.end", "conversation.updated", "run.completed"}
	pos := 0
	for _, et := range eventTypes {
		if pos < len(milestones) && et == milestones[pos] {
			pos++
		}
	}
	if pos != len(milestones) {
		t.Fatalf("SSE event sequence %v did not contain milestones %v in order", eventTypes, milestones)
	}
}

func TestMultiTurnAndHistoryRecovery(t *testing.T) {
	dataDir := t.TempDir()
	env := newTestEnvWithDir(t, dataDir,
		scriptedTurn{
			thinkingChunks: []string{"think 1"},
			textChunks:     []string{"reply 1"},
			usage:          ai.Usage{Input: 20, Output: 10},
		},
		scriptedTurn{
			textChunks: []string{"reply 2 remembers turn 1"},
			usage:      ai.Usage{Input: 45, Output: 15},
		},
	)

	// Turn 1: lazy creation via shorthand "text" field.
	resp1 := doJSON(t, env.httpClient(), http.MethodPost, env.server.URL+"/api/v1/chat", "alice", map[string]any{
		"text": "hello turn 1",
	})
	events1, sawDone1 := readSSEStream(t, resp1.Body)
	resp1.Body.Close()
	if !sawDone1 {
		t.Fatalf("turn 1 missing [DONE]")
	}
	convID, _ := events1[0].Data["conversation_id"].(string)
	if convID == "" {
		t.Fatalf("turn 1 missing conversation_id")
	}

	// Turn 2: follow-up on same conversation.
	resp2 := doJSON(t, env.httpClient(), http.MethodPost, env.server.URL+"/api/v1/chat", "alice", map[string]any{
		"conversation_id": convID,
		"text":            "follow-up turn 2",
	})
	_, sawDone2 := readSSEStream(t, resp2.Body)
	resp2.Body.Close()
	if !sawDone2 {
		t.Fatalf("turn 2 missing [DONE]")
	}

	// Confirm the model received prior turn context on turn 2.
	reqs := env.provider.recordedRequests()
	if len(reqs) != 2 {
		t.Fatalf("recorded requests = %d, want 2", len(reqs))
	}
	if len(reqs[1].Messages) != 3 {
		t.Fatalf("turn 2 context messages = %d, want 3 (user1, assistant1, user2)", len(reqs[1].Messages))
	}

	// Verify GET /messages returns all 4 messages.
	mResp := doJSON(t, env.httpClient(), http.MethodGet, env.server.URL+"/api/v1/conversations/"+convID+"/messages", "alice", nil)
	defer mResp.Body.Close()
	if mResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /messages status = %d", mResp.StatusCode)
	}
	var page chat.MessagesPage
	if err := json.NewDecoder(mResp.Body).Decode(&page); err != nil {
		t.Fatalf("decode messages page: %v", err)
	}
	if page.IsStreaming || page.StreamingMessage != nil {
		t.Fatalf("expected idle state, got is_streaming=%v streaming_message=%+v", page.IsStreaming, page.StreamingMessage)
	}
	if len(page.Items) != 4 {
		t.Fatalf("messages count = %d, want 4", len(page.Items))
	}
	if page.Items[0].Role != "user" || page.Items[1].Role != "assistant" || page.Items[2].Role != "user" || page.Items[3].Role != "assistant" {
		t.Fatalf("unexpected roles: %+v", page.Items)
	}
	if len(page.Items[1].Parts) != 2 || page.Items[1].Parts[0].Type != "reasoning" || page.Items[1].Parts[1].Type != "text" {
		t.Fatalf("unexpected assistant1 parts: %+v", page.Items[1].Parts)
	}

	// Verify cursor pagination on messages (limit=2).
	p1Resp := doJSON(t, env.httpClient(), http.MethodGet, env.server.URL+"/api/v1/conversations/"+convID+"/messages?limit=2", "alice", nil)
	var p1 chat.MessagesPage
	_ = json.NewDecoder(p1Resp.Body).Decode(&p1)
	p1Resp.Body.Close()
	if len(p1.Items) != 2 || !p1.HasMore || p1.NextCursor == "" {
		t.Fatalf("unexpected page 1: %+v", p1)
	}
	p2Resp := doJSON(t, env.httpClient(), http.MethodGet, env.server.URL+"/api/v1/conversations/"+convID+"/messages?limit=2&before="+p1.NextCursor, "alice", nil)
	var p2 chat.MessagesPage
	_ = json.NewDecoder(p2Resp.Body).Decode(&p2)
	p2Resp.Body.Close()
	if len(p2.Items) != 2 || p2.HasMore || p2.Items[0].ID != page.Items[0].ID {
		t.Fatalf("unexpected page 2: %+v", p2)
	}

	// Shut down first server and restart on same dataDir to test cold JSONL recovery.
	env.server.Close()
	if err := env.mgr.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}

	env2 := newTestEnvWithDir(t, dataDir)
	coldResp := doJSON(t, env2.httpClient(), http.MethodGet, env2.server.URL+"/api/v1/conversations/"+convID+"/messages", "alice", nil)
	defer coldResp.Body.Close()
	if coldResp.StatusCode != http.StatusOK {
		t.Fatalf("cold GET /messages status = %d", coldResp.StatusCode)
	}
	var coldPage chat.MessagesPage
	if err := json.NewDecoder(coldResp.Body).Decode(&coldPage); err != nil {
		t.Fatalf("decode cold messages: %v", err)
	}
	if len(coldPage.Items) != 4 {
		t.Fatalf("cold recovered messages = %d, want 4", len(coldPage.Items))
	}
}

func TestMidStreamGetMessagesAndConcurrentBusy(t *testing.T) {
	startedCh := make(chan struct{})
	releaseCh := make(chan struct{})

	env := newTestEnv(t,
		scriptedTurn{
			textChunks: []string{"turn 1 done"},
			usage:      ai.Usage{Input: 10, Output: 5},
		},
		scriptedTurn{
			thinkingChunks: []string{"partial thinking"},
			textChunks:     []string{"partial body "},
			startedCh:      startedCh,
			releaseCh:      releaseCh,
			tailTextChunks: []string{"and finished!"},
			usage:          ai.Usage{Input: 30, Output: 20},
		},
	)

	// Turn 1 settles so we have committed history.
	resp1 := doJSON(t, env.httpClient(), http.MethodPost, env.server.URL+"/api/v1/chat", "alice", map[string]any{
		"text": "turn 1 prompt",
	})
	events1, _ := readSSEStream(t, resp1.Body)
	resp1.Body.Close()
	convID := events1[0].Data["conversation_id"].(string)

	// Start turn 2 in background goroutine.
	streamDone := make(chan struct{})
	runStartedCh := make(chan string, 1)
	firstTextCh := make(chan struct{}, 1)
	go func() {
		defer close(streamDone)
		resp := doJSON(t, env.httpClient(), http.MethodPost, env.server.URL+"/api/v1/chat", "alice", map[string]any{
			"conversation_id": convID,
			"text":            "turn 2 slow prompt",
		})
		defer resp.Body.Close()
		scanner := bufio.NewScanner(resp.Body)
		var curEvent string
		for scanner.Scan() {
			line := scanner.Text()
			if strings.HasPrefix(line, "event: ") {
				curEvent = strings.TrimSpace(strings.TrimPrefix(line, "event: "))
			} else if strings.HasPrefix(line, "data: ") {
				raw := strings.TrimSpace(strings.TrimPrefix(line, "data: "))
				if raw == "[DONE]" {
					return
				}
				var payload map[string]any
				if json.Unmarshal([]byte(raw), &payload) == nil {
					if curEvent == "run.started" {
						runStartedCh <- payload["run_id"].(string)
					} else if curEvent == "text.delta" {
						select {
						case firstTextCh <- struct{}{}:
						default:
						}
					}
				}
			}
		}
	}()

	var runID string
	select {
	case runID = <-runStartedCh:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for turn 2 run.started")
	}
	select {
	case <-startedCh:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for fake provider partial emit")
	}
	select {
	case <-firstTextCh:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for first text.delta")
	}

	// 1. Mid-stream GET /messages MUST NOT leak ErrBusy and MUST return is_streaming + streaming_message.
	msgResp := doJSON(t, env.httpClient(), http.MethodGet, env.server.URL+"/api/v1/conversations/"+convID+"/messages", "alice", nil)
	var midPage chat.MessagesPage
	if msgResp.StatusCode != http.StatusOK {
		raw, _ := io.ReadAll(msgResp.Body)
		msgResp.Body.Close()
		t.Fatalf("mid-stream GET /messages status = %d, body = %s", msgResp.StatusCode, raw)
	}
	if err := json.NewDecoder(msgResp.Body).Decode(&midPage); err != nil {
		msgResp.Body.Close()
		t.Fatalf("decode mid-stream messages: %v", err)
	}
	msgResp.Body.Close()

	if !midPage.IsStreaming {
		t.Fatalf("expected is_streaming=true mid-stream")
	}
	if len(midPage.Items) != 2 {
		t.Fatalf("expected 2 committed items mid-stream, got %d", len(midPage.Items))
	}
	if midPage.StreamingMessage == nil || midPage.StreamingMessage.Status != "streaming" {
		t.Fatalf("expected non-nil streaming_message with status=streaming, got %+v", midPage.StreamingMessage)
	}

	// 2. GET /conversations/:id reports live is_streaming & active_run_id.
	convResp := doJSON(t, env.httpClient(), http.MethodGet, env.server.URL+"/api/v1/conversations/"+convID, "alice", nil)
	var conv chat.Conversation
	_ = json.NewDecoder(convResp.Body).Decode(&conv)
	convResp.Body.Close()
	if !conv.IsStreaming || conv.ActiveRunID != runID {
		t.Fatalf("expected is_streaming=true active_run_id=%q, got %+v", runID, conv)
	}

	// 3. Concurrent POST /api/v1/chat on same conversation returns 409 session_busy.
	busyResp := doJSON(t, env.httpClient(), http.MethodPost, env.server.URL+"/api/v1/chat", "alice", map[string]any{
		"conversation_id": convID,
		"text":            "concurrent conflict",
	})
	var errResp struct {
		Error struct {
			Code      string `json:"code"`
			Message   string `json:"message"`
			RequestID string `json:"request_id"`
		} `json:"error"`
	}
	_ = json.NewDecoder(busyResp.Body).Decode(&errResp)
	busyResp.Body.Close()
	if busyResp.StatusCode != http.StatusConflict || errResp.Error.Code != "session_busy" || errResp.Error.RequestID == "" {
		t.Fatalf("expected 409 session_busy, got status=%d body=%+v", busyResp.StatusCode, errResp)
	}

	// Release turn 2 and verify clean completion.
	close(releaseCh)
	select {
	case <-streamDone:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for turn 2 stream to finish")
	}

	afterResp := doJSON(t, env.httpClient(), http.MethodGet, env.server.URL+"/api/v1/conversations/"+convID+"/messages", "alice", nil)
	var afterPage chat.MessagesPage
	_ = json.NewDecoder(afterResp.Body).Decode(&afterPage)
	afterResp.Body.Close()
	if afterPage.IsStreaming || afterPage.StreamingMessage != nil || len(afterPage.Items) != 4 {
		t.Fatalf("unexpected post-stream messages: is_streaming=%v len=%d", afterPage.IsStreaming, len(afterPage.Items))
	}
}

func TestStopRunMatchingAndMismatch(t *testing.T) {
	startedCh := make(chan struct{})
	releaseCh := make(chan struct{})

	env := newTestEnv(t, scriptedTurn{
		textChunks: []string{"streaming..."},
		startedCh:  startedCh,
		releaseCh:  releaseCh,
		usage:      ai.Usage{Input: 10, Output: 5},
	})

	// Create conversation first so we know its ID immediately.
	cResp := doJSON(t, env.httpClient(), http.MethodPost, env.server.URL+"/api/v1/conversations", "alice", map[string]any{
		"profile": "assistant",
	})
	var conv chat.Conversation
	_ = json.NewDecoder(cResp.Body).Decode(&conv)
	cResp.Body.Close()

	runIDCh := make(chan string, 1)
	finishReasonCh := make(chan string, 1)
	sawDoneCh := make(chan bool, 1)

	go func() {
		resp := doJSON(t, env.httpClient(), http.MethodPost, env.server.URL+"/api/v1/chat", "alice", map[string]any{
			"conversation_id": conv.ID,
			"text":            "long running prompt",
		})
		defer resp.Body.Close()
		scanner := bufio.NewScanner(resp.Body)
		var (
			curEvent     string
			finishReason string
			sawDone      bool
		)
		for scanner.Scan() {
			line := scanner.Text()
			if strings.HasPrefix(line, "event: ") {
				curEvent = strings.TrimSpace(strings.TrimPrefix(line, "event: "))
			} else if strings.HasPrefix(line, "data: ") {
				raw := strings.TrimSpace(strings.TrimPrefix(line, "data: "))
				if raw == "[DONE]" {
					sawDone = true
					continue
				}
				var payload map[string]any
				if json.Unmarshal([]byte(raw), &payload) == nil {
					if curEvent == "run.started" {
						runIDCh <- payload["run_id"].(string)
					} else if curEvent == "run.completed" {
						finishReason, _ = payload["finish_reason"].(string)
					}
				}
			}
		}
		finishReasonCh <- finishReason
		sawDoneCh <- sawDone
	}()

	var runID string
	select {
	case runID = <-runIDCh:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for run.started")
	}
	select {
	case <-startedCh:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for provider start")
	}

	// 1. Stop with WRONG run_id must NOT abort the run.
	wrongResp := doJSON(t, env.httpClient(), http.MethodPost, env.server.URL+"/api/v1/conversations/"+conv.ID+"/stop", "alice", map[string]any{
		"run_id": "run_wrong_id",
	})
	var wrongRes chat.StopResult
	_ = json.NewDecoder(wrongResp.Body).Decode(&wrongRes)
	wrongResp.Body.Close()
	if wrongResp.StatusCode != http.StatusOK || wrongRes.Stopped {
		t.Fatalf("wrong run_id stop should return stopped=false, got status=%d res=%+v", wrongResp.StatusCode, wrongRes)
	}

	// Verify still streaming.
	checkResp := doJSON(t, env.httpClient(), http.MethodGet, env.server.URL+"/api/v1/conversations/"+conv.ID, "alice", nil)
	var checkConv chat.Conversation
	_ = json.NewDecoder(checkResp.Body).Decode(&checkConv)
	checkResp.Body.Close()
	if !checkConv.IsStreaming || checkConv.ActiveRunID != runID {
		t.Fatalf("expected run still active after mismatched stop, got %+v", checkConv)
	}

	// 2. Stop with MATCHING run_id aborts cleanly.
	okResp := doJSON(t, env.httpClient(), http.MethodPost, env.server.URL+"/api/v1/conversations/"+conv.ID+"/stop", "alice", map[string]any{
		"run_id": runID,
	})
	var okRes chat.StopResult
	_ = json.NewDecoder(okResp.Body).Decode(&okRes)
	okResp.Body.Close()
	if okResp.StatusCode != http.StatusOK || !okRes.Stopped || okRes.RunID != runID {
		t.Fatalf("matching stop failed: status=%d res=%+v", okResp.StatusCode, okRes)
	}

	select {
	case reason := <-finishReasonCh:
		if reason != "aborted" {
			t.Fatalf("finish_reason = %q, want aborted", reason)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for aborted run.completed")
	}
	if !<-sawDoneCh {
		t.Fatalf("expected trailing [DONE] after abort")
	}

	// 3. Subsequent stop when idle returns 200 stopped=false.
	idleResp := doJSON(t, env.httpClient(), http.MethodPost, env.server.URL+"/api/v1/conversations/"+conv.ID+"/stop", "alice", nil)
	var idleRes chat.StopResult
	_ = json.NewDecoder(idleResp.Body).Decode(&idleRes)
	idleResp.Body.Close()
	if idleResp.StatusCode != http.StatusOK || idleRes.Stopped {
		t.Fatalf("idle stop expected stopped=false, got status=%d res=%+v", idleResp.StatusCode, idleRes)
	}
}

func TestOwnerIsolationAndCRUD(t *testing.T) {
	env := newTestEnv(t)

	// Alice creates two conversations.
	c1Resp := doJSON(t, env.httpClient(), http.MethodPost, env.server.URL+"/api/v1/conversations", "alice", map[string]any{
		"title": "First",
	})
	if c1Resp.StatusCode != http.StatusCreated {
		t.Fatalf("create status = %d, want 201", c1Resp.StatusCode)
	}
	var c1 chat.Conversation
	_ = json.NewDecoder(c1Resp.Body).Decode(&c1)
	c1Resp.Body.Close()

	c2Resp := doJSON(t, env.httpClient(), http.MethodPost, env.server.URL+"/api/v1/conversations", "alice", map[string]any{
		"title": "Second",
	})
	var c2 chat.Conversation
	_ = json.NewDecoder(c2Resp.Body).Decode(&c2)
	c2Resp.Body.Close()

	// Cross-user isolation: Bob gets 404 on every endpoint targeting Alice's conversation.
	checks := []struct {
		method string
		path   string
		body   any
	}{
		{http.MethodGet, "/api/v1/conversations/" + c1.ID, nil},
		{http.MethodPatch, "/api/v1/conversations/" + c1.ID, map[string]any{"title": "Hacked"}},
		{http.MethodDelete, "/api/v1/conversations/" + c1.ID, nil},
		{http.MethodGet, "/api/v1/conversations/" + c1.ID + "/messages", nil},
		{http.MethodPost, "/api/v1/conversations/" + c1.ID + "/stop", nil},
		{http.MethodPost, "/api/v1/chat", map[string]any{"conversation_id": c1.ID, "text": "hijack"}},
	}
	for _, tc := range checks {
		resp := doJSON(t, env.httpClient(), tc.method, env.server.URL+tc.path, "bob", tc.body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusNotFound {
			t.Fatalf("bob %s %s status = %d, want 404", tc.method, tc.path, resp.StatusCode)
		}
	}

	// Bob's conversation list is empty.
	bobList := doJSON(t, env.httpClient(), http.MethodGet, env.server.URL+"/api/v1/conversations", "bob", nil)
	var bobPage chat.ConversationsPage
	_ = json.NewDecoder(bobList.Body).Decode(&bobPage)
	bobList.Body.Close()
	if len(bobPage.Items) != 0 {
		t.Fatalf("expected empty list for bob, got %d", len(bobPage.Items))
	}

	// Alice renames and pins c1 -> c1 moves to top of Alice's list.
	patchResp := doJSON(t, env.httpClient(), http.MethodPatch, env.server.URL+"/api/v1/conversations/"+c1.ID, "alice", map[string]any{
		"title":  "Pinned First",
		"pinned": true,
	})
	var patched chat.Conversation
	_ = json.NewDecoder(patchResp.Body).Decode(&patched)
	patchResp.Body.Close()
	if patchResp.StatusCode != http.StatusOK || patched.Title != "Pinned First" || !patched.Pinned {
		t.Fatalf("unexpected patch result: status=%d conv=%+v", patchResp.StatusCode, patched)
	}

	aliceList := doJSON(t, env.httpClient(), http.MethodGet, env.server.URL+"/api/v1/conversations", "alice", nil)
	var alicePage chat.ConversationsPage
	_ = json.NewDecoder(aliceList.Body).Decode(&alicePage)
	aliceList.Body.Close()
	if len(alicePage.Items) != 2 || alicePage.Items[0].ID != c1.ID || alicePage.Items[1].ID != c2.ID {
		t.Fatalf("expected pinned c1 first, got %+v", alicePage.Items)
	}

	// Alice deletes c1 -> 204, subsequent GET -> 404, JSONL file removed.
	delResp := doJSON(t, env.httpClient(), http.MethodDelete, env.server.URL+"/api/v1/conversations/"+c1.ID, "alice", nil)
	delResp.Body.Close()
	if delResp.StatusCode != http.StatusNoContent {
		t.Fatalf("delete status = %d, want 204", delResp.StatusCode)
	}
	getDeleted := doJSON(t, env.httpClient(), http.MethodGet, env.server.URL+"/api/v1/conversations/"+c1.ID, "alice", nil)
	getDeleted.Body.Close()
	if getDeleted.StatusCode != http.StatusNotFound {
		t.Fatalf("GET after delete status = %d, want 404", getDeleted.StatusCode)
	}

	// Ensure no JSONL file for c1 remains on disk.
	_ = filepath.WalkDir(env.dataDir, func(path string, d os.DirEntry, err error) error {
		if err == nil && !d.IsDir() && strings.Contains(d.Name(), c1.ID) {
			t.Fatalf("expected deleted conversation file to be removed, found %s", path)
		}
		return nil
	})
}

func TestValidationAndCORS(t *testing.T) {
	env := newTestEnv(t)

	// Empty input -> 400 invalid_input
	resp := doJSON(t, env.httpClient(), http.MethodPost, env.server.URL+"/api/v1/chat", "alice", map[string]any{
		"text": "   ",
	})
	var errEnv struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&errEnv)
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest || errEnv.Error.Code != "invalid_input" {
		t.Fatalf("empty input: status=%d code=%q", resp.StatusCode, errEnv.Error.Code)
	}

	// Unknown profile -> 400 profile_not_found
	resp2 := doJSON(t, env.httpClient(), http.MethodPost, env.server.URL+"/api/v1/chat", "alice", map[string]any{
		"profile": "nonexistent",
		"text":    "hi",
	})
	_ = json.NewDecoder(resp2.Body).Decode(&errEnv)
	resp2.Body.Close()
	if resp2.StatusCode != http.StatusBadRequest || errEnv.Error.Code != "profile_not_found" {
		t.Fatalf("unknown profile: status=%d code=%q", resp2.StatusCode, errEnv.Error.Code)
	}

	// Invalid conversation ID (path traversal attempt) -> 400 invalid_input
	resp3 := doJSON(t, env.httpClient(), http.MethodPost, env.server.URL+"/api/v1/chat", "alice", map[string]any{
		"conversation_id": "../secret",
		"text":            "hi",
	})
	_ = json.NewDecoder(resp3.Body).Decode(&errEnv)
	resp3.Body.Close()
	if resp3.StatusCode != http.StatusBadRequest || errEnv.Error.Code != "invalid_input" {
		t.Fatalf("traversal id: status=%d code=%q", resp3.StatusCode, errEnv.Error.Code)
	}

	// CORS preflight
	req, _ := http.NewRequest(http.MethodOptions, env.server.URL+"/api/v1/chat", nil)
	req.Header.Set("Origin", "http://localhost:3000")
	optResp, err := env.httpClient().Do(req)
	if err != nil {
		t.Fatalf("OPTIONS: %v", err)
	}
	optResp.Body.Close()
	if optResp.StatusCode != http.StatusNoContent {
		t.Fatalf("OPTIONS status = %d, want 204", optResp.StatusCode)
	}
	if got := optResp.Header.Get("Access-Control-Allow-Origin"); got != "http://localhost:3000" {
		t.Fatalf("ACAO = %q, want http://localhost:3000", got)
	}
}

func TestHeartbeatAndDisconnectAbort(t *testing.T) {
	// 1. Verify SSE heartbeat (: ping) is emitted during idle stream intervals.
	startedCh := make(chan struct{})
	releaseCh := make(chan struct{})
	dataDir := t.TempDir()

	cfg := config.Default()
	cfg.Session.DataDir = dataDir
	cfg.Session.HeartbeatInterval = 25 * time.Millisecond
	cfg.Session.AbortOnDisconnect = true

	turn2Started := make(chan struct{})
	provider := newFakeProvider(
		scriptedTurn{
			textChunks:     []string{"hello "},
			startedCh:      startedCh,
			releaseCh:      releaseCh,
			tailTextChunks: []string{"world"},
			usage:          ai.Usage{Input: 5, Output: 5},
		},
		scriptedTurn{
			textChunks: []string{"will abort"},
			startedCh:  turn2Started,
			releaseCh:  make(chan struct{}),
		},
		scriptedTurn{
			textChunks: []string{"recovered after disconnect"},
			usage:      ai.Usage{Input: 5, Output: 5},
		},
	)
	host, err := runtimehost.NewWithOptions(runtimehost.Options{
		Config:   cfg,
		Provider: provider,
		GetAPIKey: func(_ context.Context, _ ai.ProviderID) (string, error) {
			return "test-key", nil
		},
		Profiles: []runtime.AgentProfile{
			{Name: "assistant", Provider: "openai", Model: "gpt-4o-mini", SystemPrompt: "test"},
		},
	})
	if err != nil {
		t.Fatalf("NewWithOptions: %v", err)
	}
	metaStore, err := store.NewFileMetaStore(filepath.Join(dataDir, "meta.json"))
	if err != nil {
		t.Fatalf("NewFileMetaStore: %v", err)
	}
	mgr, err := sessionmgr.New(host, metaStore, cfg.Session)
	if err != nil {
		t.Fatalf("sessionmgr.New: %v", err)
	}
	svc := chat.NewService(host, mgr, metaStore, cfg.Session)
	router := httpapi.NewRouter(cfg, svc)
	ln := newMemListener()
	srv := httptest.NewUnstartedServer(router)
	srv.Listener = ln
	srv.Start()
	client := &http.Client{Transport: &http.Transport{DialContext: ln.DialContext}}
	t.Cleanup(func() {
		client.CloseIdleConnections()
		srv.Close()
		_ = mgr.Shutdown(context.Background())
	})

	// Hold turn 1 open briefly so at least one ": ping" heartbeat fires.
	go func() {
		<-startedCh
		time.Sleep(80 * time.Millisecond)
		close(releaseCh)
	}()

	resp := doJSON(t, client, http.MethodPost, srv.URL+"/api/v1/chat", "", map[string]any{
		"text": "heartbeat test",
	})
	rawBytes, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil {
		t.Fatalf("read heartbeat stream: %v", err)
	}
	bodyStr := string(rawBytes)
	if !strings.Contains(bodyStr, ": ping\n\n") {
		t.Fatalf("expected SSE heartbeat ': ping', got body:\n%s", bodyStr)
	}
	if !strings.Contains(bodyStr, "data: [DONE]\n\n") {
		t.Fatalf("expected trailing [DONE], got body:\n%s", bodyStr)
	}

	// Extract conversation_id created under default_dev_user (no X-User-ID header sent!).
	events, _ := readSSEStream(t, strings.NewReader(bodyStr))
	convID := events[0].Data["conversation_id"].(string)

	// 2. Client disconnects mid-stream -> abort_on_disconnect frees session for turn 3.
	cancelCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	reqBody, _ := json.Marshal(map[string]any{"conversation_id": convID, "text": "disconnect me"})
	req, _ := http.NewRequestWithContext(cancelCtx, http.MethodPost, srv.URL+"/api/v1/chat", bytes.NewReader(reqBody))
	req.Header.Set("Content-Type", "application/json")
	resp2, err := client.Do(req)
	if err != nil {
		t.Fatalf("turn 2 request: %v", err)
	}
	sc := bufio.NewScanner(resp2.Body)
	for sc.Scan() {
		if strings.HasPrefix(sc.Text(), "event: run.started") {
			// Wait until fake provider has actually started turn 2 before disconnecting,
			// so abort_on_disconnect cancels turn 2 mid-stream rather than before turn 2 starts.
			select {
			case <-turn2Started:
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for turn 2 provider start")
			}
			cancel()
			break
		}
	}
	resp2.Body.Close()

	// Wait briefly for server disconnect abort cleanup, then verify turn 3 succeeds.
	deadline := time.Now().Add(3 * time.Second)
	for {
		resp3 := doJSON(t, client, http.MethodPost, srv.URL+"/api/v1/chat", "", map[string]any{
			"conversation_id": convID,
			"text":            "after disconnect",
		})
		if resp3.StatusCode == http.StatusConflict && time.Now().Before(deadline) {
			resp3.Body.Close()
			time.Sleep(20 * time.Millisecond)
			continue
		}
		if resp3.StatusCode != http.StatusOK {
			raw, _ := io.ReadAll(resp3.Body)
			resp3.Body.Close()
			t.Fatalf("turn 3 after disconnect status=%d body=%s", resp3.StatusCode, raw)
		}
		_, sawDone := readSSEStream(t, resp3.Body)
		resp3.Body.Close()
		if !sawDone {
			t.Fatalf("turn 3 missing [DONE]")
		}
		break
	}
}
