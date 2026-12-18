package chat

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/muxi-Infra/MAgent-server/internal/sessionmgr"
	metastore "github.com/muxi-Infra/MAgent-server/internal/store"
	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/session"
)

const eventQueueCapacity = 256

type settledSignal struct {
	err   *session.RunError
	usage Usage
}

type internalEvent struct {
	sse     *SSEEvent
	settled *settledSignal
}

// streamAdapter converts synchronous MAgent session events into ordered, paired
// SSE events pushed onto a bounded channel so Subscribe callbacks never block on HTTP I/O.
type streamAdapter struct {
	mu              sync.Mutex
	partSeq         int
	sentThink       int
	sentText        int
	openThinkPartID string
	openTextPartID  string
	toolPartID      map[string]string
	toolStartedAt   map[string]time.Time
	totalInput      int
	totalOutput     int
	settled         bool

	ch     chan internalEvent
	closed chan struct{}
	once   sync.Once
}

func newStreamAdapter() *streamAdapter {
	return &streamAdapter{
		toolPartID:    make(map[string]string),
		toolStartedAt: make(map[string]time.Time),
		ch:            make(chan internalEvent, eventQueueCapacity),
		closed:        make(chan struct{}),
	}
}

func (a *streamAdapter) closeConsumer() {
	a.once.Do(func() {
		close(a.closed)
	})
}

func (a *streamAdapter) nextPartIDLocked() string {
	a.partSeq++
	return fmt.Sprintf("p_%d", a.partSeq)
}

func (a *streamAdapter) enqueue(ev internalEvent) {
	select {
	case a.ch <- ev:
	case <-a.closed:
	}
}

func (a *streamAdapter) emitSSE(event string, data any) {
	a.enqueue(internalEvent{
		sse: &SSEEvent{
			Event: event,
			Data:  data,
		},
	})
}

func (a *streamAdapter) closeOpenReasoningLocked() {
	if a.openThinkPartID != "" {
		pid := a.openThinkPartID
		a.openThinkPartID = ""
		a.emitSSE("reasoning.end", map[string]any{
			"type":    "reasoning.end",
			"part_id": pid,
		})
	}
}

func (a *streamAdapter) closeOpenTextLocked() {
	if a.openTextPartID != "" {
		pid := a.openTextPartID
		a.openTextPartID = ""
		a.emitSSE("text.end", map[string]any{
			"type":    "text.end",
			"part_id": pid,
		})
	}
}

func (a *streamAdapter) emitAssistantDiffLocked(msg *ai.AssistantMessage) {
	if msg == nil {
		return
	}
	think, text := extractAssistantBlocks(msg)
	if len(think) > a.sentThink {
		a.closeOpenTextLocked()
		if a.openThinkPartID == "" {
			a.openThinkPartID = a.nextPartIDLocked()
			a.emitSSE("reasoning.start", map[string]any{
				"type":    "reasoning.start",
				"part_id": a.openThinkPartID,
			})
		}
		delta := think[a.sentThink:]
		a.sentThink = len(think)
		a.emitSSE("reasoning.delta", map[string]any{
			"type":    "reasoning.delta",
			"part_id": a.openThinkPartID,
			"delta":   delta,
		})
	}
	if len(text) > a.sentText {
		a.closeOpenReasoningLocked()
		if a.openTextPartID == "" {
			a.openTextPartID = a.nextPartIDLocked()
			a.emitSSE("text.start", map[string]any{
				"type":    "text.start",
				"part_id": a.openTextPartID,
			})
		}
		delta := text[a.sentText:]
		a.sentText = len(text)
		a.emitSSE("text.delta", map[string]any{
			"type":    "text.delta",
			"part_id": a.openTextPartID,
			"delta":   delta,
		})
	}
}

// onEvent is registered with Session.Subscribe. It never performs HTTP I/O.
func (a *streamAdapter) onEvent(_ context.Context, ev session.Event) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.settled {
		return
	}

	switch e := ev.(type) {
	case session.MessageUpdate:
		a.emitAssistantDiffLocked(e.Partial)

	case session.MessageEnd:
		if am, ok := unwrapAssistantMessage(e.Message); ok {
			// Flush any final delta present only on the completed message.
			a.emitAssistantDiffLocked(am)
			a.closeOpenReasoningLocked()
			a.closeOpenTextLocked()
			a.totalInput += am.Usage.Input
			a.totalOutput += am.Usage.Output
			a.sentThink = 0
			a.sentText = 0
		}

	case session.ToolExecutionStart:
		a.closeOpenReasoningLocked()
		a.closeOpenTextLocked()
		partID := a.nextPartIDLocked()
		a.toolPartID[e.ToolCallID] = partID
		a.toolStartedAt[e.ToolCallID] = time.Now()
		var input any = map[string]any{}
		if len(e.Arguments) > 0 && json.Valid(e.Arguments) {
			input = json.RawMessage(e.Arguments)
		}
		a.emitSSE("tool.start", map[string]any{
			"type":         "tool.start",
			"part_id":      partID,
			"tool_call_id": e.ToolCallID,
			"name":         e.ToolName,
			"input":        input,
		})

	case session.ToolExecutionUpdate:
		partID := a.toolPartID[e.ToolCallID]
		if partID == "" {
			partID = a.nextPartIDLocked()
			a.toolPartID[e.ToolCallID] = partID
		}
		a.emitSSE("tool.update", map[string]any{
			"type":         "tool.update",
			"part_id":      partID,
			"tool_call_id": e.ToolCallID,
			"text":         extractTextFromContents(e.Partial.Content),
		})

	case session.ToolExecutionEnd:
		partID := a.toolPartID[e.ToolCallID]
		if partID == "" {
			partID = a.nextPartIDLocked()
		}
		delete(a.toolPartID, e.ToolCallID)
		var durationMs int64
		if started, ok := a.toolStartedAt[e.ToolCallID]; ok {
			durationMs = time.Since(started).Milliseconds()
			delete(a.toolStartedAt, e.ToolCallID)
		}
		state := "completed"
		if e.Result.IsError {
			state = "error"
		}
		payload := map[string]any{
			"type":         "tool.end",
			"part_id":      partID,
			"tool_call_id": e.ToolCallID,
			"name":         e.ToolName,
			"state":        state,
			"duration_ms":  durationMs,
		}
		outputText := extractTextFromContents(e.Result.Content)
		if e.Result.IsError {
			if outputText != "" {
				payload["error"] = outputText
			}
		} else if outputText != "" {
			payload["output"] = map[string]any{"text": outputText}
		}
		a.emitSSE("tool.end", payload)

	case session.AgentSettled:
		a.closeOpenReasoningLocked()
		a.closeOpenTextLocked()
		a.settled = true
		var errCopy *session.RunError
		if e.Err != nil {
			v := *e.Err
			errCopy = &v
		}
		a.enqueue(internalEvent{
			settled: &settledSignal{
				err: errCopy,
				usage: Usage{
					InputTokens:  a.totalInput,
					OutputTokens: a.totalOutput,
				},
			},
		})
	}
}

// SSEWriter is implemented by the HTTP layer to write SSE frames, heartbeats, and [DONE].
type SSEWriter interface {
	WriteEvent(ev SSEEvent) error
	WriteHeartbeat() error
	WriteDone() error
}

// ChatStream drives a single active chat run from run.started through [DONE].
type ChatStream struct {
	svc               *Service
	lease             *sessionmgr.Lease
	adapter           *streamAdapter
	unsub             func()
	runID             string
	conversationID    string
	assistantMsgID    string
	clientMessageID   string
	modelID           string
	isNewConversation bool
	userText          string
	heartbeatInterval time.Duration
	abortOnDisconnect bool
}

// WriteTo streams all SSE frames to w until the run completes, errors, or ctx is canceled.
func (cs *ChatStream) WriteTo(ctx context.Context, w SSEWriter) {
	started := map[string]any{
		"type":                 "run.started",
		"run_id":               cs.runID,
		"conversation_id":      cs.conversationID,
		"assistant_message_id": cs.assistantMsgID,
		"model":                cs.modelID,
		"is_new_conversation":  cs.isNewConversation,
	}
	if cs.clientMessageID != "" {
		started["user_message_id"] = cs.clientMessageID
	}
	if err := w.WriteEvent(SSEEvent{Event: "run.started", Data: started}); err != nil {
		cs.handleDisconnect()
		return
	}

	heartbeat := time.NewTicker(cs.heartbeatInterval)
	defer heartbeat.Stop()

	for {
		select {
		case ev := <-cs.adapter.ch:
			heartbeat.Reset(cs.heartbeatInterval)
			if ev.sse != nil {
				if err := w.WriteEvent(*ev.sse); err != nil {
					cs.handleDisconnect()
					return
				}
				continue
			}
			if ev.settled != nil {
				cs.handleSettled(w, ev.settled)
				return
			}

		case <-heartbeat.C:
			if err := w.WriteHeartbeat(); err != nil {
				cs.handleDisconnect()
				return
			}

		case <-ctx.Done():
			cs.handleDisconnect()
			return
		}
	}
}

func (cs *ChatStream) handleSettled(w SSEWriter, sig *settledSignal) {
	cs.unsub()
	cs.adapter.closeConsumer()

	bgCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// WaitForIdle guarantees s.settling is cleared so ActivePath succeeds.
	if sess := cs.lease.Session(); sess != nil {
		_ = sess.WaitForIdle(bgCtx)
	}
	_ = cs.lease.RefreshCommitted(bgCtx)

	finalAssistantID := cs.assistantMsgID
	if entries, ok := cs.lease.CommittedEntries(); ok && len(entries) > 0 {
		if msgs := entriesToMessages(entries); len(msgs) > 0 {
			last := msgs[len(msgs)-1]
			if last.Role == "assistant" && last.ID != "" {
				finalAssistantID = last.ID
			}
		}
	}

	// Update conversation title on first successful settled turn, otherwise touch updated_at.
	if sig.err == nil {
		if meta, err := cs.svc.meta.Get(bgCtx, cs.conversationID); err == nil {
			if strings.TrimSpace(meta.Title) == "" {
				title := generateTitle(cs.userText)
				if updated, err := cs.svc.meta.Update(bgCtx, cs.conversationID, metastore.ConversationPatch{
					Title: &title,
				}); err == nil {
					_ = w.WriteEvent(SSEEvent{
						Event: "conversation.updated",
						Data: map[string]any{
							"type":            "conversation.updated",
							"conversation_id": updated.ID,
							"title":           updated.Title,
							"updated_at":      updated.UpdatedAt.UTC(),
						},
					})
				}
			} else {
				_, _ = cs.svc.meta.Touch(bgCtx, cs.conversationID, time.Now().UTC())
			}
		}
	} else {
		_, _ = cs.svc.meta.Touch(bgCtx, cs.conversationID, time.Now().UTC())
	}

	cs.lease.FinishRun(cs.runID)
	cs.lease.Release()

	switch {
	case sig.err == nil:
		payload := map[string]any{
			"type":                 "run.completed",
			"run_id":               cs.runID,
			"conversation_id":      cs.conversationID,
			"finish_reason":        "stop",
			"assistant_message_id": finalAssistantID,
		}
		if sig.usage.InputTokens > 0 || sig.usage.OutputTokens > 0 {
			payload["usage"] = sig.usage
		}
		_ = w.WriteEvent(SSEEvent{Event: "run.completed", Data: payload})

	case sig.err.Kind == session.RunErrorAborted:
		payload := map[string]any{
			"type":                 "run.completed",
			"run_id":               cs.runID,
			"conversation_id":      cs.conversationID,
			"finish_reason":        "aborted",
			"assistant_message_id": finalAssistantID,
		}
		if sig.usage.InputTokens > 0 || sig.usage.OutputTokens > 0 {
			payload["usage"] = sig.usage
		}
		_ = w.WriteEvent(SSEEvent{Event: "run.completed", Data: payload})

	default:
		code, retryable := mapRunError(sig.err)
		_ = w.WriteEvent(SSEEvent{
			Event: "run.error",
			Data: map[string]any{
				"type":      "run.error",
				"run_id":    cs.runID,
				"code":      code,
				"message":   sig.err.Error(),
				"retryable": retryable,
			},
		})
	}

	_ = w.WriteDone()
}

func (cs *ChatStream) handleDisconnect() {
	cs.unsub()
	cs.adapter.closeConsumer()

	if cs.abortOnDisconnect {
		bgCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if sess := cs.lease.Session(); sess != nil {
			_ = sess.Abort(bgCtx)
			_ = sess.WaitForIdle(bgCtx)
		}
		_ = cs.lease.RefreshCommitted(bgCtx)
		_, _ = cs.svc.meta.Touch(bgCtx, cs.conversationID, time.Now().UTC())
		cs.lease.FinishRun(cs.runID)
		cs.lease.Release()
		return
	}

	// Continue running in background until settled, then clean up lease and refresh snapshot.
	go func() {
		bgCtx := context.Background()
		if sess := cs.lease.Session(); sess != nil {
			_ = sess.WaitForIdle(bgCtx)
		}
		_ = cs.lease.RefreshCommitted(bgCtx)
		if meta, err := cs.svc.meta.Get(bgCtx, cs.conversationID); err == nil {
			if strings.TrimSpace(meta.Title) == "" {
				title := generateTitle(cs.userText)
				_, _ = cs.svc.meta.Update(bgCtx, cs.conversationID, metastore.ConversationPatch{Title: &title})
			} else {
				_, _ = cs.svc.meta.Touch(bgCtx, cs.conversationID, time.Now().UTC())
			}
		}
		cs.lease.FinishRun(cs.runID)
		cs.lease.Release()
	}()
}

func extractAssistantBlocks(msg *ai.AssistantMessage) (thinking, text string) {
	var thinkBuf, textBuf strings.Builder
	for _, block := range msg.Content {
		switch b := block.(type) {
		case ai.ThinkingContent:
			thinkBuf.WriteString(b.Thinking)
		case ai.TextContent:
			textBuf.WriteString(b.Text)
		}
	}
	return thinkBuf.String(), textBuf.String()
}

func unwrapAssistantMessage(msg agent.AgentMessage) (*ai.AssistantMessage, bool) {
	switch m := msg.(type) {
	case agent.StandardMessage:
		am, ok := m.Message.(*ai.AssistantMessage)
		return am, ok
	case *agent.StandardMessage:
		if m == nil {
			return nil, false
		}
		am, ok := m.Message.(*ai.AssistantMessage)
		return am, ok
	default:
		return nil, false
	}
}

func mapRunError(err *session.RunError) (code string, retryable bool) {
	if err == nil {
		return "internal_error", false
	}
	switch err.Kind {
	case session.RunErrorLimit:
		return "limit_exceeded", false
	case session.RunErrorStorage:
		return "storage_error", true
	case session.RunErrorModel:
		var me *ai.ModelsError
		if errors.As(err, &me) {
			return "model_error", me.Retryable
		}
		return "model_error", true
	case session.RunErrorAuth:
		return "model_error", false
	default:
		return "internal_error", false
	}
}

// generateTitle produces a concise single-line conversation title from the first user prompt.
func generateTitle(userText string) string {
	clean := strings.Join(strings.Fields(strings.TrimSpace(userText)), " ")
	if clean == "" {
		return "新对话"
	}
	const maxRunes = 24
	if utf8.RuneCountInString(clean) <= maxRunes {
		return clean
	}
	runes := []rune(clean)
	return string(runes[:maxRunes]) + "…"
}
