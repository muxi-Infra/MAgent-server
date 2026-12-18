package chat

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/session"
	sdkstore "github.com/muxi-Infra/MAgent/pkg/session/store"
)

const (
	DefaultMessagesLimit = 50
	MaxMessagesLimit     = 100
)

type messageCursor struct {
	ID string `json:"id"`
}

// entriesToMessages converts MAgent's active-path store entries into unified API Messages.
// Consecutive assistant and toolResult entries within the same turn are aggregated into
// ordered parts[] on a single assistant Message.
func entriesToMessages(entries []sdkstore.Entry) []Message {
	out := make([]Message, 0, len(entries))
	var (
		curAssistant    *Message
		curToolIdxByID  map[string]int
		partSeq         int
		lastCompletedID string
	)

	flushAssistant := func() {
		if curAssistant == nil {
			return
		}
		if curAssistant.Parts == nil {
			curAssistant.Parts = []Part{}
		}
		out = append(out, *curAssistant)
		lastCompletedID = curAssistant.ID
		curAssistant = nil
		curToolIdxByID = nil
		partSeq = 0
	}

	nextPartID := func() string {
		partSeq++
		return fmt.Sprintf("p_%d", partSeq)
	}

	for _, rawEntry := range entries {
		me, ok := rawEntry.(*sdkstore.MessageEntry)
		if !ok {
			continue
		}

		switch ai.Role(me.Role) {
		case ai.RoleUser:
			flushAssistant()
			var um ai.UserMessage
			if err := json.Unmarshal(me.Payload, &um); err != nil {
				continue
			}
			parts := make([]Part, 0, len(um.Content))
			for i, block := range um.Content {
				switch b := block.(type) {
				case ai.TextContent:
					parts = append(parts, Part{
						ID:   fmt.Sprintf("p_u%d", i+1),
						Type: "text",
						Text: b.Text,
					})
				case ai.ImageContent:
					parts = append(parts, Part{
						ID:       fmt.Sprintf("img_%d", i+1),
						Type:     "image",
						MIMEType: b.MIMEType,
					})
				}
			}
			ts := me.Timestamp.UTC()
			if ts.IsZero() && !um.Timestamp.IsZero() {
				ts = um.Timestamp.UTC()
			}
			msg := Message{
				ID:        string(me.ID),
				ParentID:  lastCompletedID,
				Role:      "user",
				Status:    "completed",
				Parts:     parts,
				CreatedAt: ts,
			}
			out = append(out, msg)
			lastCompletedID = msg.ID

		case ai.RoleAssistant:
			var am ai.AssistantMessage
			if err := json.Unmarshal(me.Payload, &am); err != nil {
				continue
			}
			ts := me.Timestamp.UTC()
			if ts.IsZero() && !am.Timestamp.IsZero() {
				ts = am.Timestamp.UTC()
			}
			if curAssistant == nil {
				curAssistant = &Message{
					ID:        string(me.ID),
					ParentID:  lastCompletedID,
					Role:      "assistant",
					Status:    stopReasonToStatus(am.StopReason),
					Parts:     make([]Part, 0, len(am.Content)),
					CreatedAt: ts,
				}
				curToolIdxByID = make(map[string]int)
				partSeq = 0
			} else {
				curAssistant.ID = string(me.ID)
				curAssistant.Status = stopReasonToStatus(am.StopReason)
				if !ts.IsZero() {
					curAssistant.CreatedAt = ts
				}
			}

			for _, block := range am.Content {
				switch b := block.(type) {
				case ai.ThinkingContent:
					if b.Thinking == "" {
						continue
					}
					curAssistant.Parts = append(curAssistant.Parts, Part{
						ID:   nextPartID(),
						Type: "reasoning",
						Text: b.Thinking,
					})
				case ai.TextContent:
					if b.Text == "" {
						continue
					}
					curAssistant.Parts = append(curAssistant.Parts, Part{
						ID:   nextPartID(),
						Type: "text",
						Text: b.Text,
					})
				case ai.ToolCall:
					partID := b.ID
					if partID == "" {
						partID = nextPartID()
					}
					var input json.RawMessage
					if len(b.Arguments) > 0 && json.Valid(b.Arguments) {
						input = b.Arguments
					}
					idx := len(curAssistant.Parts)
					curAssistant.Parts = append(curAssistant.Parts, Part{
						ID:         partID,
						Type:       "tool",
						ToolCallID: b.ID,
						Name:       b.Name,
						State:      "running",
						Input:      input,
					})
					if b.ID != "" {
						curToolIdxByID[b.ID] = idx
					}
				}
			}

			if am.Usage.Input > 0 || am.Usage.Output > 0 {
				if curAssistant.Usage == nil {
					curAssistant.Usage = &Usage{}
				}
				curAssistant.Usage.InputTokens += am.Usage.Input
				curAssistant.Usage.OutputTokens += am.Usage.Output
			}

		case ai.RoleToolResult:
			var trm ai.ToolResultMessage
			if err := json.Unmarshal(me.Payload, &trm); err != nil {
				continue
			}
			if curAssistant == nil {
				continue
			}
			state := "completed"
			if trm.IsError {
				state = "error"
			}
			outputText := extractTextFromContents(trm.Content)
			durationMs := int64(trm.Duration / time.Millisecond)

			if idx, ok := curToolIdxByID[trm.ToolCallID]; ok && idx >= 0 && idx < len(curAssistant.Parts) {
				curAssistant.Parts[idx].State = state
				curAssistant.Parts[idx].DurationMs = durationMs
				if outputText != "" {
					curAssistant.Parts[idx].Output = map[string]any{"text": outputText}
				}
			}
		}
	}

	flushAssistant()
	return out
}

func stopReasonToStatus(reason ai.StopReason) string {
	switch reason {
	case ai.StopReasonAborted:
		return "aborted"
	case ai.StopReasonError:
		return "error"
	default:
		return "completed"
	}
}

func streamingMessageFromState(st session.State, assistantMsgID, parentID string) *Message {
	if assistantMsgID == "" {
		assistantMsgID = "streaming"
	}
	msg := &Message{
		ID:        assistantMsgID,
		ParentID:  parentID,
		Role:      "assistant",
		Status:    "streaming",
		Parts:     []Part{},
		CreatedAt: time.Now().UTC(),
	}
	if st.StreamingMessage == nil {
		return msg
	}

	am := st.StreamingMessage
	if !am.Timestamp.IsZero() {
		msg.CreatedAt = am.Timestamp.UTC()
	}

	partSeq := 0
	nextPartID := func() string {
		partSeq++
		return fmt.Sprintf("p_%d", partSeq)
	}

	for _, block := range am.Content {
		switch b := block.(type) {
		case ai.ThinkingContent:
			if b.Thinking == "" {
				continue
			}
			msg.Parts = append(msg.Parts, Part{
				ID:   nextPartID(),
				Type: "reasoning",
				Text: b.Thinking,
			})
		case ai.TextContent:
			if b.Text == "" {
				continue
			}
			msg.Parts = append(msg.Parts, Part{
				ID:   nextPartID(),
				Type: "text",
				Text: b.Text,
			})
		case ai.ToolCall:
			partID := b.ID
			if partID == "" {
				partID = nextPartID()
			}
			var input json.RawMessage
			if len(b.Arguments) > 0 && json.Valid(b.Arguments) {
				input = b.Arguments
			}
			msg.Parts = append(msg.Parts, Part{
				ID:         partID,
				Type:       "tool",
				ToolCallID: b.ID,
				Name:       b.Name,
				State:      "running",
				Input:      input,
			})
		}
	}
	if am.Usage.Input > 0 || am.Usage.Output > 0 {
		msg.Usage = &Usage{
			InputTokens:  am.Usage.Input,
			OutputTokens: am.Usage.Output,
		}
	}
	return msg
}

func paginateMessages(all []Message, before string, limit int) (items []Message, nextCursor string, hasMore bool, err error) {
	if limit <= 0 {
		limit = DefaultMessagesLimit
	}
	if limit > MaxMessagesLimit {
		limit = MaxMessagesLimit
	}

	end := len(all)
	if trimmed := strings.TrimSpace(before); trimmed != "" {
		targetID, err := decodeMessageCursor(trimmed)
		if err != nil {
			return nil, "", false, err
		}
		idx := -1
		for i := range all {
			if all[i].ID == targetID {
				idx = i
				break
			}
		}
		if idx < 0 {
			return []Message{}, "", false, nil
		}
		end = idx
	}

	start := end - limit
	if start < 0 {
		start = 0
	}
	items = make([]Message, end-start)
	copy(items, all[start:end])

	hasMore = start > 0
	if hasMore && len(items) > 0 {
		nextCursor = encodeMessageCursor(items[0].ID)
	}
	return items, nextCursor, hasMore, nil
}

func encodeMessageCursor(id string) string {
	raw, _ := json.Marshal(messageCursor{ID: id})
	return base64.RawURLEncoding.EncodeToString(raw)
}

func decodeMessageCursor(token string) (string, error) {
	raw, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil {
		return "", ErrInvalidInput
	}
	var c messageCursor
	if err := json.Unmarshal(raw, &c); err != nil || c.ID == "" {
		return "", ErrInvalidInput
	}
	return c.ID, nil
}

func extractTextFromContents(contents []ai.Content) string {
	var sb strings.Builder
	for _, c := range contents {
		if t, ok := c.(ai.TextContent); ok {
			sb.WriteString(t.Text)
		}
	}
	return sb.String()
}
