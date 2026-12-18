package chat

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/muxi-Infra/MAgent-server/internal/auth"
	"github.com/muxi-Infra/MAgent-server/internal/config"
	"github.com/muxi-Infra/MAgent-server/internal/runtimehost"
	"github.com/muxi-Infra/MAgent-server/internal/sessionmgr"
	metastore "github.com/muxi-Infra/MAgent-server/internal/store"
	"github.com/muxi-Infra/MAgent/pkg/session"
)

// Service orchestrates conversation CRUD, history recovery, streaming chat runs, and run aborts.
type Service struct {
	host              *runtimehost.Host
	mgr               *sessionmgr.Manager
	meta              metastore.MetaStore
	maxInputChars     int
	abortOnDisconnect bool
	heartbeatInterval time.Duration
}

// NewService constructs a ChatService.
func NewService(
	host *runtimehost.Host,
	mgr *sessionmgr.Manager,
	meta metastore.MetaStore,
	cfg config.SessionConfig,
) *Service {
	maxChars := cfg.MaxInputChars
	if maxChars <= 0 {
		maxChars = 32000
	}
	heartbeat := cfg.HeartbeatInterval
	if heartbeat <= 0 {
		heartbeat = 15 * time.Second
	}
	return &Service{
		host:              host,
		mgr:               mgr,
		meta:              meta,
		maxInputChars:     maxChars,
		abortOnDisconnect: cfg.AbortOnDisconnect,
		heartbeatInterval: heartbeat,
	}
}

// ListProfiles returns public metadata for all loaded agent profiles.
func (s *Service) ListProfiles() []runtimehost.ProfileSummary {
	return s.host.ProfileSummaries()
}

// ProfileNames returns the ordered profile names for /healthz.
func (s *Service) ProfileNames() []string {
	return s.host.ProfileNames()
}

// CreateConversation explicitly creates an empty persisted conversation.
func (s *Service) CreateConversation(ctx context.Context, identity auth.Identity, req CreateConversationRequest) (Conversation, error) {
	lease, err := s.mgr.Create(ctx, identity, req.Profile, req.Title)
	if err != nil {
		return Conversation{}, err
	}
	meta := lease.Meta()
	lease.Release()
	return s.toConversation(meta), nil
}

// ListConversations returns a cursor-paginated list of conversations owned by identity.
func (s *Service) ListConversations(ctx context.Context, identity auth.Identity, cursor string, limit int) (ConversationsPage, error) {
	res, err := s.meta.ListByOwner(ctx, identity.OwnerKey(), cursor, limit)
	if err != nil {
		if errors.Is(err, metastore.ErrInvalidCursor) {
			return ConversationsPage{}, ErrInvalidInput
		}
		return ConversationsPage{}, err
	}
	items := make([]Conversation, 0, len(res.Items))
	for _, meta := range res.Items {
		items = append(items, s.toConversation(meta))
	}
	return ConversationsPage{
		Items:      items,
		NextCursor: res.NextCursor,
		HasMore:    res.HasMore,
	}, nil
}

// GetConversation returns a single conversation if owned by identity.
func (s *Service) GetConversation(ctx context.Context, identity auth.Identity, convID string) (Conversation, error) {
	if err := sessionmgr.ValidateConversationID(convID); err != nil {
		return Conversation{}, err
	}
	meta, err := s.meta.Get(ctx, convID)
	if err != nil {
		if errors.Is(err, metastore.ErrNotFound) {
			return Conversation{}, sessionmgr.ErrNotFound
		}
		return Conversation{}, err
	}
	if meta.OwnerID != identity.OwnerKey() {
		return Conversation{}, sessionmgr.ErrNotFound
	}
	return s.toConversation(meta), nil
}

// UpdateConversation updates title and/or pinned state for a conversation owned by identity.
func (s *Service) UpdateConversation(ctx context.Context, identity auth.Identity, convID string, req UpdateConversationRequest) (Conversation, error) {
	if err := sessionmgr.ValidateConversationID(convID); err != nil {
		return Conversation{}, err
	}
	if req.Title == nil && req.Pinned == nil {
		return Conversation{}, fmt.Errorf("%w: at least one field (title or pinned) is required", ErrInvalidInput)
	}
	meta, err := s.meta.Get(ctx, convID)
	if err != nil {
		if errors.Is(err, metastore.ErrNotFound) {
			return Conversation{}, sessionmgr.ErrNotFound
		}
		return Conversation{}, err
	}
	if meta.OwnerID != identity.OwnerKey() {
		return Conversation{}, sessionmgr.ErrNotFound
	}

	updated, err := s.meta.Update(ctx, convID, metastore.ConversationPatch{
		Title:  req.Title,
		Pinned: req.Pinned,
	})
	if err != nil {
		if errors.Is(err, metastore.ErrNotFound) {
			return Conversation{}, sessionmgr.ErrNotFound
		}
		return Conversation{}, err
	}
	return s.toConversation(updated), nil
}

// DeleteConversation aborts any active run, removes metadata, and deletes the persisted transcript.
func (s *Service) DeleteConversation(ctx context.Context, identity auth.Identity, convID string) error {
	return s.mgr.Delete(ctx, identity, convID)
}

// ListMessages loads active-path history for convID, falling back cleanly to the last-committed
// snapshot plus a streaming_message snapshot when the session is actively streaming (ErrBusy).
func (s *Service) ListMessages(ctx context.Context, identity auth.Identity, convID, before string, limit int) (MessagesPage, error) {
	lease, err := s.mgr.Acquire(ctx, identity, convID)
	if err != nil {
		return MessagesPage{}, err
	}
	defer lease.Release()

	sess := lease.Session()
	state := sess.State()
	rtState := lease.RuntimeState()
	isStreaming := state.IsStreaming || rtState.IsStreaming

	var messages []Message
	entries, err := sess.ActivePath(ctx)
	if err != nil {
		if errors.Is(err, session.ErrBusy) {
			isStreaming = true
			if cached, ok := lease.CommittedEntries(); ok {
				messages = entriesToMessages(cached)
			} else {
				messages = []Message{}
			}
		} else {
			return MessagesPage{}, err
		}
	} else {
		lease.SetCommittedEntries(entries.Items)
		messages = entriesToMessages(entries.Items)
	}

	items, nextCursor, hasMore, err := paginateMessages(messages, before, limit)
	if err != nil {
		return MessagesPage{}, err
	}

	var streamingMsg *Message
	if isStreaming {
		parentID := ""
		if len(messages) > 0 {
			parentID = messages[len(messages)-1].ID
		}
		streamingMsg = streamingMessageFromState(state, rtState.AssistantMessageID, parentID)
	}

	return MessagesPage{
		ConversationID:   convID,
		Items:            items,
		IsStreaming:      isStreaming,
		StreamingMessage: streamingMsg,
		NextCursor:       nextCursor,
		HasMore:          hasMore,
	}, nil
}

// StartStream validates input, lazily creates or acquires the conversation, reserves the run lock,
// subscribes an EventAdapter, starts sess.Prompt, and returns a ChatStream ready to stream SSE.
// Any pre-stream validation/ownership/busy errors are returned before SSE headers are written.
func (s *Service) StartStream(ctx context.Context, identity auth.Identity, req ChatRequest) (*ChatStream, error) {
	userText, err := s.extractUserText(req)
	if err != nil {
		return nil, err
	}

	convID := strings.TrimSpace(req.ConversationID)
	var (
		lease *sessionmgr.Lease
		isNew bool
	)
	if convID == "" {
		lease, err = s.mgr.Create(ctx, identity, req.Profile, "")
		if err != nil {
			return nil, err
		}
		convID = lease.Meta().ID
		isNew = true
	} else {
		lease, err = s.mgr.Acquire(ctx, identity, convID)
		if err != nil {
			return nil, err
		}
	}

	cleanupNew := func() {
		lease.Release()
		if isNew {
			_ = s.mgr.Delete(context.Background(), identity, convID)
		}
	}

	runID, err := generatePrefixedID("run_")
	if err != nil {
		cleanupNew()
		return nil, err
	}
	assistantMsgID, err := generatePrefixedID("msg_")
	if err != nil {
		cleanupNew()
		return nil, err
	}

	if err := lease.TryStartRun(runID, assistantMsgID); err != nil {
		cleanupNew()
		return nil, err
	}

	// Ensure committed history snapshot is up to date before entering streaming state.
	_ = lease.RefreshCommitted(ctx)

	sess := lease.Session()
	adapter := newStreamAdapter()
	unsub := sess.Subscribe(adapter.onEvent)

	// Pass identity-enriched context to Prompt (MAgent preserves ctx.Value via context.WithoutCancel).
	promptCtx := auth.WithIdentity(ctx, identity)
	if _, err := sess.Prompt(promptCtx, session.Input{Text: userText}); err != nil {
		unsub()
		adapter.closeConsumer()
		lease.FinishRun(runID)
		cleanupNew()
		switch {
		case errors.Is(err, session.ErrBusy):
			return nil, sessionmgr.ErrSessionBusy
		case errors.Is(err, session.ErrInvalidInput):
			return nil, ErrInvalidInput
		default:
			return nil, err
		}
	}

	modelID := ""
	if st := sess.State(); st.Model != nil {
		modelID = string(st.Model.ID)
	}

	return &ChatStream{
		svc:               s,
		lease:             lease,
		adapter:           adapter,
		unsub:             unsub,
		runID:             runID,
		conversationID:    convID,
		assistantMsgID:    assistantMsgID,
		clientMessageID:   strings.TrimSpace(req.ClientMessageID),
		modelID:           modelID,
		isNewConversation: isNew,
		userText:          userText,
		heartbeatInterval: s.heartbeatInterval,
		abortOnDisconnect: s.abortOnDisconnect,
	}, nil
}

// StopRun aborts the active run on convID when owned by identity and matching req.RunID (if set).
func (s *Service) StopRun(ctx context.Context, identity auth.Identity, convID string, req StopRequest) (StopResult, error) {
	stopped, runID, err := s.mgr.StopRun(ctx, identity, convID, req.RunID)
	if err != nil {
		return StopResult{}, err
	}
	return StopResult{
		Stopped: stopped,
		RunID:   runID,
	}, nil
}

func (s *Service) toConversation(meta metastore.ConversationMeta) Conversation {
	rt := s.mgr.RuntimeState(meta.ID)
	return Conversation{
		ID:          meta.ID,
		Profile:     meta.Profile,
		Title:       meta.Title,
		Pinned:      meta.Pinned,
		IsStreaming: rt.IsStreaming,
		ActiveRunID: rt.ActiveRunID,
		CreatedAt:   meta.CreatedAt.UTC(),
		UpdatedAt:   meta.UpdatedAt.UTC(),
	}
}

func (s *Service) extractUserText(req ChatRequest) (string, error) {
	var text string
	if len(req.Parts) > 0 {
		var parts []string
		for _, p := range req.Parts {
			switch strings.TrimSpace(p.Type) {
			case "", "text":
				if p.Text != "" {
					parts = append(parts, p.Text)
				}
			default:
				return "", fmt.Errorf("%w: unsupported input part type %q in M1", ErrInvalidInput, p.Type)
			}
		}
		text = strings.Join(parts, "\n")
	} else {
		text = req.Text
	}

	if strings.TrimSpace(text) == "" {
		return "", fmt.Errorf("%w: message text is required", ErrInvalidInput)
	}
	if utf8.RuneCountInString(text) > s.maxInputChars {
		return "", fmt.Errorf("%w: message exceeds max length (%d chars)", ErrInvalidInput, s.maxInputChars)
	}
	return text, nil
}

func generatePrefixedID(prefix string) (string, error) {
	var buf [8]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return "", err
	}
	return prefix + hex.EncodeToString(buf[:]), nil
}
