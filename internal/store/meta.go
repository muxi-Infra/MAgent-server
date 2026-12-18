package store

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
)

const (
	DefaultListLimit = 20
	MaxListLimit     = 100
)

var (
	ErrNotFound      = errors.New("store: conversation not found")
	ErrAlreadyExists = errors.New("store: conversation already exists")
	ErrInvalidCursor = errors.New("store: invalid cursor")
)

// ConversationMeta stores persistent metadata for a single conversation.
type ConversationMeta struct {
	ID        string    `json:"id"`
	OwnerID   string    `json:"owner_id"`
	Channel   string    `json:"channel,omitempty"`
	Profile   string    `json:"profile"`
	Title     string    `json:"title"`
	Pinned    bool      `json:"pinned"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

// ConversationPatch defines optional fields to update on a conversation.
type ConversationPatch struct {
	Title  *string
	Pinned *bool
}

// ListResult is a cursor-paginated slice of conversations.
type ListResult struct {
	Items      []ConversationMeta
	NextCursor string
	HasMore    bool
}

// MetaStore abstracts conversation metadata persistence.
type MetaStore interface {
	Create(ctx context.Context, meta ConversationMeta) error
	Get(ctx context.Context, id string) (ConversationMeta, error)
	ListByOwner(ctx context.Context, ownerID, cursor string, limit int) (ListResult, error)
	Update(ctx context.Context, id string, patch ConversationPatch) (ConversationMeta, error)
	Touch(ctx context.Context, id string, updatedAt time.Time) (ConversationMeta, error)
	Delete(ctx context.Context, id string) error
}

type fileMetaPayload struct {
	Version int                `json:"version"`
	Items   []ConversationMeta `json:"items"`
}

type listCursor struct {
	Pinned      bool   `json:"p"`
	UpdatedAtNs int64  `json:"u"`
	ID          string `json:"i"`
}

// FileMetaStore is a thread-safe, atomic-rename JSON file implementation of MetaStore.
type FileMetaStore struct {
	mu   sync.RWMutex
	path string
	byID map[string]ConversationMeta
}

// NewFileMetaStore loads an existing metadata JSON file or initializes an empty store.
func NewFileMetaStore(path string) (*FileMetaStore, error) {
	if strings.TrimSpace(path) == "" {
		return nil, errors.New("store: meta file path is required")
	}
	absPath, err := filepath.Abs(path)
	if err != nil {
		return nil, fmt.Errorf("store: resolve meta path: %w", err)
	}
	if err := os.MkdirAll(filepath.Dir(absPath), 0o755); err != nil {
		return nil, fmt.Errorf("store: create meta dir: %w", err)
	}

	s := &FileMetaStore{
		path: absPath,
		byID: make(map[string]ConversationMeta),
	}

	raw, err := os.ReadFile(absPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return s, nil
		}
		return nil, fmt.Errorf("store: read meta file: %w", err)
	}
	if len(strings.TrimSpace(string(raw))) == 0 {
		return s, nil
	}

	var payload fileMetaPayload
	if err := json.Unmarshal(raw, &payload); err != nil {
		return nil, fmt.Errorf("store: decode meta file: %w", err)
	}
	for _, item := range payload.Items {
		if item.ID == "" {
			continue
		}
		item.CreatedAt = item.CreatedAt.UTC()
		item.UpdatedAt = item.UpdatedAt.UTC()
		s.byID[item.ID] = item
	}
	return s, nil
}

func (s *FileMetaStore) Create(ctx context.Context, meta ConversationMeta) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if meta.ID == "" || meta.OwnerID == "" {
		return errors.New("store: conversation id and owner_id are required")
	}
	now := time.Now().UTC()
	if meta.CreatedAt.IsZero() {
		meta.CreatedAt = now
	} else {
		meta.CreatedAt = meta.CreatedAt.UTC()
	}
	if meta.UpdatedAt.IsZero() {
		meta.UpdatedAt = meta.CreatedAt
	} else {
		meta.UpdatedAt = meta.UpdatedAt.UTC()
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.byID[meta.ID]; exists {
		return ErrAlreadyExists
	}
	s.byID[meta.ID] = meta
	if err := s.persistLocked(); err != nil {
		delete(s.byID, meta.ID)
		return err
	}
	return nil
}

func (s *FileMetaStore) Get(ctx context.Context, id string) (ConversationMeta, error) {
	if err := ctx.Err(); err != nil {
		return ConversationMeta{}, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	meta, ok := s.byID[id]
	if !ok {
		return ConversationMeta{}, ErrNotFound
	}
	return meta, nil
}

func (s *FileMetaStore) ListByOwner(ctx context.Context, ownerID, cursor string, limit int) (ListResult, error) {
	if err := ctx.Err(); err != nil {
		return ListResult{}, err
	}
	if limit <= 0 {
		limit = DefaultListLimit
	}
	if limit > MaxListLimit {
		limit = MaxListLimit
	}

	var (
		hasCursor bool
		cur       listCursor
	)
	if strings.TrimSpace(cursor) != "" {
		var err error
		cur, err = decodeCursor(cursor)
		if err != nil {
			return ListResult{}, err
		}
		hasCursor = true
	}

	s.mu.RLock()
	items := make([]ConversationMeta, 0)
	for _, meta := range s.byID {
		if meta.OwnerID != ownerID {
			continue
		}
		items = append(items, meta)
	}
	s.mu.RUnlock()

	slices.SortFunc(items, compareConversationMeta)

	if hasCursor {
		filtered := make([]ConversationMeta, 0, len(items))
		for _, item := range items {
			if isAfterCursor(item, cur) {
				filtered = append(filtered, item)
			}
		}
		items = filtered
	}

	hasMore := len(items) > limit
	if hasMore {
		items = items[:limit]
	}

	var nextCursor string
	if hasMore && len(items) > 0 {
		last := items[len(items)-1]
		nextCursor = encodeCursor(listCursor{
			Pinned:      last.Pinned,
			UpdatedAtNs: last.UpdatedAt.UTC().UnixNano(),
			ID:          last.ID,
		})
	}

	return ListResult{
		Items:      items,
		NextCursor: nextCursor,
		HasMore:    hasMore,
	}, nil
}

func (s *FileMetaStore) Update(ctx context.Context, id string, patch ConversationPatch) (ConversationMeta, error) {
	if err := ctx.Err(); err != nil {
		return ConversationMeta{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	prev, ok := s.byID[id]
	if !ok {
		return ConversationMeta{}, ErrNotFound
	}
	updated := prev
	changed := false
	if patch.Title != nil {
		updated.Title = strings.TrimSpace(*patch.Title)
		changed = true
	}
	if patch.Pinned != nil {
		updated.Pinned = *patch.Pinned
		changed = true
	}
	if changed {
		updated.UpdatedAt = time.Now().UTC()
		s.byID[id] = updated
		if err := s.persistLocked(); err != nil {
			s.byID[id] = prev
			return ConversationMeta{}, err
		}
	}
	return updated, nil
}

func (s *FileMetaStore) Touch(ctx context.Context, id string, updatedAt time.Time) (ConversationMeta, error) {
	if err := ctx.Err(); err != nil {
		return ConversationMeta{}, err
	}
	if updatedAt.IsZero() {
		updatedAt = time.Now().UTC()
	} else {
		updatedAt = updatedAt.UTC()
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	prev, ok := s.byID[id]
	if !ok {
		return ConversationMeta{}, ErrNotFound
	}
	updated := prev
	updated.UpdatedAt = updatedAt
	s.byID[id] = updated
	if err := s.persistLocked(); err != nil {
		s.byID[id] = prev
		return ConversationMeta{}, err
	}
	return updated, nil
}

func (s *FileMetaStore) Delete(ctx context.Context, id string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	prev, ok := s.byID[id]
	if !ok {
		return ErrNotFound
	}
	delete(s.byID, id)
	if err := s.persistLocked(); err != nil {
		s.byID[id] = prev
		return err
	}
	return nil
}

func (s *FileMetaStore) persistLocked() error {
	items := make([]ConversationMeta, 0, len(s.byID))
	for _, meta := range s.byID {
		items = append(items, meta)
	}
	slices.SortFunc(items, compareConversationMeta)

	data, err := json.MarshalIndent(fileMetaPayload{
		Version: 1,
		Items:   items,
	}, "", "  ")
	if err != nil {
		return fmt.Errorf("store: encode meta file: %w", err)
	}
	data = append(data, '\n')

	dir := filepath.Dir(s.path)
	tmp, err := os.CreateTemp(dir, ".meta-*.tmp")
	if err != nil {
		return fmt.Errorf("store: create temp meta file: %w", err)
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("store: write temp meta file: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("store: sync temp meta file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("store: close temp meta file: %w", err)
	}
	if err := os.Rename(tmpPath, s.path); err != nil {
		return fmt.Errorf("store: rename temp meta file: %w", err)
	}
	cleanup = false
	return nil
}

// compareConversationMeta sorts by pinned DESC, updated_at DESC, id DESC.
func compareConversationMeta(a, b ConversationMeta) int {
	if a.Pinned != b.Pinned {
		if a.Pinned {
			return -1
		}
		return 1
	}
	at, bt := a.UpdatedAt.UTC().UnixNano(), b.UpdatedAt.UTC().UnixNano()
	if at != bt {
		if at > bt {
			return -1
		}
		return 1
	}
	return strings.Compare(b.ID, a.ID)
}

func isAfterCursor(item ConversationMeta, cur listCursor) bool {
	if item.Pinned != cur.Pinned {
		// pinned=true comes first; if cursor is pinned=true and item is pinned=false, item is after cursor.
		return cur.Pinned && !item.Pinned
	}
	itemTs := item.UpdatedAt.UTC().UnixNano()
	if itemTs != cur.UpdatedAtNs {
		return itemTs < cur.UpdatedAtNs
	}
	return item.ID < cur.ID
}

func encodeCursor(c listCursor) string {
	raw, _ := json.Marshal(c)
	return base64.RawURLEncoding.EncodeToString(raw)
}

func decodeCursor(token string) (listCursor, error) {
	raw, err := base64.RawURLEncoding.DecodeString(strings.TrimSpace(token))
	if err != nil {
		return listCursor{}, ErrInvalidCursor
	}
	var c listCursor
	if err := json.Unmarshal(raw, &c); err != nil || c.ID == "" {
		return listCursor{}, ErrInvalidCursor
	}
	return c, nil
}
