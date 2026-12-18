package chat

import (
	"encoding/json"
	"errors"
	"time"
)

var (
	ErrInvalidInput = errors.New("chat: invalid input")
)

// Conversation is the external API representation of a conversation.
type Conversation struct {
	ID          string    `json:"id"`
	Profile     string    `json:"profile"`
	Title       string    `json:"title"`
	Pinned      bool      `json:"pinned"`
	IsStreaming bool      `json:"is_streaming"`
	ActiveRunID string    `json:"active_run_id"`
	CreatedAt   time.Time `json:"created_at"`
	UpdatedAt   time.Time `json:"updated_at"`
}

// ConversationsPage is the cursor-paginated response for GET /api/v1/conversations.
type ConversationsPage struct {
	Items      []Conversation `json:"items"`
	NextCursor string         `json:"next_cursor"`
	HasMore    bool           `json:"has_more"`
}

// Usage represents token usage statistics for a message or run.
type Usage struct {
	InputTokens  int `json:"input_tokens"`
	OutputTokens int `json:"output_tokens"`
}

// Part is a discriminated content block inside a Message (text, reasoning, tool, image).
type Part struct {
	ID         string          `json:"id"`
	Type       string          `json:"type"`
	Text       string          `json:"text,omitempty"`
	ToolCallID string          `json:"tool_call_id,omitempty"`
	Name       string          `json:"name,omitempty"`
	State      string          `json:"state,omitempty"`
	Input      json.RawMessage `json:"input,omitempty"`
	Output     any             `json:"output,omitempty"`
	DurationMs int64           `json:"duration_ms,omitempty"`
	MIMEType   string          `json:"mime_type,omitempty"`
	URL        string          `json:"url,omitempty"`
}

// Message is the unified historical and streaming message representation.
type Message struct {
	ID        string    `json:"id"`
	ParentID  string    `json:"parent_id"`
	Role      string    `json:"role"`
	Status    string    `json:"status"`
	Parts     []Part    `json:"parts"`
	Usage     *Usage    `json:"usage,omitempty"`
	CreatedAt time.Time `json:"created_at"`
}

// MessagesPage is the response for GET /api/v1/conversations/:id/messages.
type MessagesPage struct {
	ConversationID   string    `json:"conversation_id"`
	Items            []Message `json:"items"`
	IsStreaming      bool      `json:"is_streaming"`
	StreamingMessage *Message  `json:"streaming_message"`
	NextCursor       string    `json:"next_cursor"`
	HasMore          bool      `json:"has_more"`
}

// ChatPartInput represents a single part in POST /api/v1/chat.
type ChatPartInput struct {
	Type     string `json:"type"`
	Text     string `json:"text,omitempty"`
	MIMEType string `json:"mime_type,omitempty"`
	URL      string `json:"url,omitempty"`
}

// ChatRequest is the request body for POST /api/v1/chat.
type ChatRequest struct {
	ConversationID  string          `json:"conversation_id"`
	Profile         string          `json:"profile"`
	ClientMessageID string          `json:"client_message_id"`
	ParentMessageID string          `json:"parent_message_id"`
	Parts           []ChatPartInput `json:"parts"`
	Text            string          `json:"text"`
}

// CreateConversationRequest is the request body for POST /api/v1/conversations.
type CreateConversationRequest struct {
	Profile string `json:"profile"`
	Title   string `json:"title"`
}

// UpdateConversationRequest is the request body for PATCH /api/v1/conversations/:id.
type UpdateConversationRequest struct {
	Title  *string `json:"title"`
	Pinned *bool   `json:"pinned"`
}

// StopRequest is the optional request body for POST /api/v1/conversations/:id/stop.
type StopRequest struct {
	RunID string `json:"run_id"`
}

// StopResult is the response body for POST /api/v1/conversations/:id/stop.
type StopResult struct {
	Stopped bool   `json:"stopped"`
	RunID   string `json:"run_id"`
}

// SSEEvent represents a single SSE frame to be written to the HTTP response.
type SSEEvent struct {
	Event string
	Data  any
}
