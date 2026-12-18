package sessionmgr

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/muxi-Infra/MAgent-server/internal/auth"
	"github.com/muxi-Infra/MAgent-server/internal/config"
	"github.com/muxi-Infra/MAgent-server/internal/runtimehost"
	metastore "github.com/muxi-Infra/MAgent-server/internal/store"
	"github.com/muxi-Infra/MAgent/pkg/runtime"
	"github.com/muxi-Infra/MAgent/pkg/session"
	sdkstore "github.com/muxi-Infra/MAgent/pkg/session/store"
	"github.com/muxi-Infra/MAgent/pkg/session/store/jsonl"
)

var (
	ErrNotFound              = errors.New("sessionmgr: conversation not found")
	ErrInvalidConversationID = errors.New("sessionmgr: invalid conversation id")
	ErrSessionBusy           = errors.New("sessionmgr: session busy")
	ErrRateLimited           = errors.New("sessionmgr: concurrent run limit exceeded")
	ErrSessionLocked         = errors.New("sessionmgr: session file locked")
	ErrManagerClosed         = errors.New("sessionmgr: manager closed")

	convIDPattern = regexp.MustCompile(`^[a-zA-Z0-9_-]{6,64}$`)
)

// ValidateConversationID checks conversation IDs against the safe allowlist to prevent path traversal.
func ValidateConversationID(id string) error {
	if !convIDPattern.MatchString(id) {
		return ErrInvalidConversationID
	}
	return nil
}

// RuntimeState summarizes the live in-memory streaming state of a conversation.
type RuntimeState struct {
	IsStreaming        bool
	ActiveRunID        string
	AssistantMessageID string
}

type managedSession struct {
	mu                 sync.Mutex
	id                 string
	ownerID            string
	profile            string
	path               string
	sess               *session.Session
	activeRunID        string
	assistantMessageID string
	refCount           int
	lastActive         time.Time
	cachedEntries      []sdkstore.Entry
	hasCache           bool
	removed            bool
}

// Lease represents an active checked-out reference to a managedSession.
// Callers must call Release() when finished.
type Lease struct {
	mgr *Manager
	ms  *managedSession
	// meta is the metadata snapshot at acquisition time.
	meta     metastore.ConversationMeta
	released sync.Once
}

// Session returns the underlying MAgent *session.Session.
func (l *Lease) Session() *session.Session {
	l.ms.mu.Lock()
	defer l.ms.mu.Unlock()
	return l.ms.sess
}

// Meta returns the conversation metadata snapshot captured at acquire/create time.
func (l *Lease) Meta() metastore.ConversationMeta {
	return l.meta
}

// CommittedEntries returns a snapshot of the last committed active path entries,
// safe to read even while the underlying session is streaming (when ActivePath returns ErrBusy).
func (l *Lease) CommittedEntries() ([]sdkstore.Entry, bool) {
	l.ms.mu.Lock()
	defer l.ms.mu.Unlock()
	if !l.ms.hasCache {
		return nil, false
	}
	return slices.Clone(l.ms.cachedEntries), true
}

// SetCommittedEntries updates the cached active path entries snapshot.
func (l *Lease) SetCommittedEntries(entries []sdkstore.Entry) {
	l.ms.mu.Lock()
	l.ms.cachedEntries = slices.Clone(entries)
	l.ms.hasCache = true
	l.ms.lastActive = time.Now()
	l.ms.mu.Unlock()
}

// RefreshCommitted reloads the committed active path from the idle session into the cache.
func (l *Lease) RefreshCommitted(ctx context.Context) error {
	sess := l.Session()
	if sess == nil {
		return nil
	}
	entries, err := sess.ActivePath(ctx)
	if err != nil {
		return err
	}
	l.SetCommittedEntries(entries.Items)
	return nil
}

// RuntimeState returns the current active run metadata for this session.
func (l *Lease) RuntimeState() RuntimeState {
	l.ms.mu.Lock()
	defer l.ms.mu.Unlock()
	streaming := l.ms.activeRunID != ""
	if !streaming && l.ms.sess != nil {
		streaming = l.ms.sess.State().IsStreaming
	}
	return RuntimeState{
		IsStreaming:        streaming,
		ActiveRunID:        l.ms.activeRunID,
		AssistantMessageID: l.ms.assistantMessageID,
	}
}

// TryStartRun atomically reserves both the per-conversation run lock and the
// per-user concurrent run quota. Returns ErrSessionBusy or ErrRateLimited on conflict.
func (l *Lease) TryStartRun(runID, assistantMsgID string) error {
	l.ms.mu.Lock()
	if l.ms.activeRunID != "" || (l.ms.sess != nil && l.ms.sess.State().IsStreaming) {
		l.ms.mu.Unlock()
		return ErrSessionBusy
	}
	if err := l.mgr.acquireUserRunSlot(l.ms.ownerID); err != nil {
		l.ms.mu.Unlock()
		return err
	}
	l.ms.activeRunID = runID
	l.ms.assistantMessageID = assistantMsgID
	l.ms.lastActive = time.Now()
	l.ms.mu.Unlock()
	return nil
}

// FinishRun releases the per-conversation run lock and per-user run quota.
func (l *Lease) FinishRun(runID string) {
	var releaseOwner string
	l.ms.mu.Lock()
	if l.ms.activeRunID == runID {
		l.ms.activeRunID = ""
		l.ms.assistantMessageID = ""
		l.ms.lastActive = time.Now()
		releaseOwner = l.ms.ownerID
	}
	l.ms.mu.Unlock()
	if releaseOwner != "" {
		l.mgr.releaseUserRunSlot(releaseOwner)
	}
}

// Release decrements the lease reference count and updates lastActive.
func (l *Lease) Release() {
	l.released.Do(func() {
		l.ms.mu.Lock()
		if l.ms.refCount > 0 {
			l.ms.refCount--
		}
		l.ms.lastActive = time.Now()
		l.ms.mu.Unlock()
	})
}

// Manager manages the in-memory pool of active MAgent sessions, enforcing
// per-conversation serialization, ownership isolation, TTL eviction, and clean shutdown.
type Manager struct {
	host              *runtimehost.Host
	meta              metastore.MetaStore
	dataDir           string
	idleTTL           time.Duration
	reapInterval      time.Duration
	maxActive         int
	maxConcurrentRuns int

	mu       sync.RWMutex
	sessions map[string]*managedSession
	userRuns map[string]int
	closed   bool

	stopCh   chan struct{}
	reapDone chan struct{}
	stopOnce sync.Once
}

// New creates a Manager and starts its background idle session reaper.
func New(host *runtimehost.Host, meta metastore.MetaStore, cfg config.SessionConfig) (*Manager, error) {
	if host == nil || meta == nil {
		return nil, errors.New("sessionmgr: host and meta store are required")
	}
	dataDir, err := filepath.Abs(cfg.DataDir)
	if err != nil {
		return nil, fmt.Errorf("sessionmgr: resolve data dir: %w", err)
	}
	if err := os.MkdirAll(filepath.Join(dataDir, "sessions"), 0o755); err != nil {
		return nil, fmt.Errorf("sessionmgr: create sessions dir: %w", err)
	}

	idleTTL := cfg.IdleTTL
	if idleTTL <= 0 {
		idleTTL = 15 * time.Minute
	}
	reapInterval := cfg.ReapInterval
	if reapInterval <= 0 {
		reapInterval = 1 * time.Minute
	}
	maxActive := cfg.MaxActive
	if maxActive <= 0 {
		maxActive = 500
	}
	maxConcurrentRuns := cfg.MaxConcurrentRuns
	if maxConcurrentRuns <= 0 {
		maxConcurrentRuns = 2
	}

	m := &Manager{
		host:              host,
		meta:              meta,
		dataDir:           dataDir,
		idleTTL:           idleTTL,
		reapInterval:      reapInterval,
		maxActive:         maxActive,
		maxConcurrentRuns: maxConcurrentRuns,
		sessions:          make(map[string]*managedSession),
		userRuns:          make(map[string]int),
		stopCh:            make(chan struct{}),
		reapDone:          make(chan struct{}),
	}

	go m.reapLoop()
	return m, nil
}

// Create creates a new persisted MAgent session, writes its metadata, and returns an active Lease.
func (m *Manager) Create(ctx context.Context, identity auth.Identity, profileName, title string) (*Lease, error) {
	resolvedProfile, err := m.host.ResolveProfile(profileName)
	if err != nil {
		return nil, err
	}

	m.mu.RLock()
	closed := m.closed
	m.mu.RUnlock()
	if closed {
		return nil, ErrManagerClosed
	}

	convID, err := generateConversationID()
	if err != nil {
		return nil, err
	}
	ownerID := identity.OwnerKey()
	path := m.sessionFilePath(ownerID, convID)

	m.evictIfNeeded(ctx)

	sess, err := m.host.Runtime().CreateSession(ctx, path, resolvedProfile, runtime.SessionCreateOptions{
		ID:  convID,
		Cwd: m.dataDir,
	})
	if err != nil {
		if errors.Is(err, session.ErrLocked) || errors.Is(err, sdkstore.ErrLocked) {
			return nil, ErrSessionLocked
		}
		return nil, err
	}

	now := time.Now().UTC()
	meta := metastore.ConversationMeta{
		ID:        convID,
		OwnerID:   ownerID,
		Channel:   identity.Channel,
		Profile:   resolvedProfile,
		Title:     strings.TrimSpace(title),
		Pinned:    false,
		CreatedAt: now,
		UpdatedAt: now,
	}
	if err := m.meta.Create(ctx, meta); err != nil {
		_ = sess.Close(context.Background())
		_ = os.Remove(path)
		return nil, err
	}

	ms := &managedSession{
		id:            convID,
		ownerID:       ownerID,
		profile:       resolvedProfile,
		path:          path,
		sess:          sess,
		refCount:      1,
		lastActive:    now,
		cachedEntries: []sdkstore.Entry{},
		hasCache:      true,
	}

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		_ = sess.Close(context.Background())
		_ = m.meta.Delete(context.Background(), convID)
		_ = os.Remove(path)
		return nil, ErrManagerClosed
	}
	m.sessions[convID] = ms
	m.mu.Unlock()

	return &Lease{mgr: m, ms: ms, meta: meta}, nil
}

// Acquire verifies ownership, lazily loads the session from disk if not in memory,
// increments refCount, and returns a Lease.
func (m *Manager) Acquire(ctx context.Context, identity auth.Identity, convID string) (*Lease, error) {
	if err := ValidateConversationID(convID); err != nil {
		return nil, err
	}

	meta, err := m.meta.Get(ctx, convID)
	if err != nil {
		if errors.Is(err, metastore.ErrNotFound) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	if meta.OwnerID != identity.OwnerKey() {
		return nil, ErrNotFound
	}

	for {
		m.mu.Lock()
		if m.closed {
			m.mu.Unlock()
			return nil, ErrManagerClosed
		}
		ms, ok := m.sessions[convID]
		if !ok {
			ms = &managedSession{
				id:         convID,
				ownerID:    meta.OwnerID,
				profile:    meta.Profile,
				path:       m.sessionFilePath(meta.OwnerID, convID),
				lastActive: time.Now(),
			}
			m.sessions[convID] = ms
		}
		m.mu.Unlock()

		ms.mu.Lock()
		if ms.removed {
			ms.mu.Unlock()
			continue
		}
		if ms.sess == nil {
			ms.mu.Unlock()
			m.evictIfNeeded(ctx)
			ms.mu.Lock()
			if ms.removed {
				ms.mu.Unlock()
				continue
			}
		}
		if ms.sess == nil {
			st, err := jsonl.OpenWithOptions(ctx, ms.path, jsonl.Options{
				RecoverTruncatedTail: true,
			})
			if err != nil {
				ms.mu.Unlock()
				if errors.Is(err, sdkstore.ErrLocked) {
					return nil, ErrSessionLocked
				}
				if errors.Is(err, os.ErrNotExist) {
					return nil, ErrNotFound
				}
				return nil, err
			}
			sess, err := m.host.Runtime().OpenSession(ctx, st, ms.profile)
			if err != nil {
				_ = st.Close()
				ms.mu.Unlock()
				return nil, err
			}
			ms.sess = sess
			if entries, err := sess.ActivePath(ctx); err == nil {
				ms.cachedEntries = slices.Clone(entries.Items)
				ms.hasCache = true
			}
		}

		ms.refCount++
		ms.lastActive = time.Now()
		ms.mu.Unlock()

		return &Lease{mgr: m, ms: ms, meta: meta}, nil
	}
}

// RuntimeState returns live streaming metadata for a conversation without loading it from disk.
func (m *Manager) RuntimeState(convID string) RuntimeState {
	m.mu.RLock()
	ms, ok := m.sessions[convID]
	m.mu.RUnlock()
	if !ok {
		return RuntimeState{}
	}
	ms.mu.Lock()
	defer ms.mu.Unlock()
	streaming := ms.activeRunID != ""
	if !streaming && ms.sess != nil {
		streaming = ms.sess.State().IsStreaming
	}
	return RuntimeState{
		IsStreaming:        streaming,
		ActiveRunID:        ms.activeRunID,
		AssistantMessageID: ms.assistantMessageID,
	}
}

// StopRun aborts the active run for convID if owned by identity and (when expectedRunID != "")
// the active run_id matches expectedRunID.
func (m *Manager) StopRun(ctx context.Context, identity auth.Identity, convID, expectedRunID string) (stopped bool, runID string, err error) {
	if err := ValidateConversationID(convID); err != nil {
		return false, "", err
	}
	meta, err := m.meta.Get(ctx, convID)
	if err != nil {
		if errors.Is(err, metastore.ErrNotFound) {
			return false, "", ErrNotFound
		}
		return false, "", err
	}
	if meta.OwnerID != identity.OwnerKey() {
		return false, "", ErrNotFound
	}

	m.mu.RLock()
	ms, ok := m.sessions[convID]
	m.mu.RUnlock()
	if !ok {
		return false, "", nil
	}

	ms.mu.Lock()
	sess := ms.sess
	currentRunID := ms.activeRunID
	if sess == nil || (currentRunID == "" && !sess.State().IsStreaming) {
		ms.mu.Unlock()
		return false, "", nil
	}
	expectedRunID = strings.TrimSpace(expectedRunID)
	if expectedRunID != "" && currentRunID != expectedRunID {
		ms.mu.Unlock()
		return false, "", nil
	}
	ms.mu.Unlock()

	if err := sess.Abort(ctx); err != nil {
		if errors.Is(err, session.ErrNotRunning) || errors.Is(err, session.ErrClosed) {
			return false, "", nil
		}
		return false, currentRunID, err
	}
	return true, currentRunID, nil
}

// Delete aborts and closes any active session, removes metadata, and deletes the JSONL transcript file.
func (m *Manager) Delete(ctx context.Context, identity auth.Identity, convID string) error {
	if err := ValidateConversationID(convID); err != nil {
		return err
	}
	meta, err := m.meta.Get(ctx, convID)
	if err != nil {
		if errors.Is(err, metastore.ErrNotFound) {
			return ErrNotFound
		}
		return err
	}
	if meta.OwnerID != identity.OwnerKey() {
		return ErrNotFound
	}

	m.mu.Lock()
	ms, ok := m.sessions[convID]
	if ok {
		delete(m.sessions, convID)
	}
	m.mu.Unlock()

	if ok {
		var releaseOwner string
		ms.mu.Lock()
		ms.removed = true
		if ms.sess != nil {
			_ = ms.sess.Close(ctx)
			ms.sess = nil
		}
		if ms.activeRunID != "" {
			releaseOwner = ms.ownerID
			ms.activeRunID = ""
			ms.assistantMessageID = ""
		}
		ms.mu.Unlock()
		if releaseOwner != "" {
			m.releaseUserRunSlot(releaseOwner)
		}
	}

	if err := m.meta.Delete(ctx, convID); err != nil && !errors.Is(err, metastore.ErrNotFound) {
		return err
	}

	path := m.sessionFilePath(meta.OwnerID, convID)
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

// Shutdown stops the background reaper and gracefully closes all active sessions.
func (m *Manager) Shutdown(ctx context.Context) error {
	m.mu.Lock()
	m.closed = true
	snapshot := make([]*managedSession, 0, len(m.sessions))
	for _, ms := range m.sessions {
		snapshot = append(snapshot, ms)
	}
	m.sessions = make(map[string]*managedSession)
	m.mu.Unlock()

	m.stopOnce.Do(func() {
		close(m.stopCh)
	})
	<-m.reapDone

	var (
		wg      sync.WaitGroup
		errMu   sync.Mutex
		errs    []error
	)
	for _, ms := range snapshot {
		wg.Add(1)
		go func(ms *managedSession) {
			defer wg.Done()
			ms.mu.Lock()
			ms.removed = true
			sess := ms.sess
			ms.sess = nil
			ms.mu.Unlock()
			if sess != nil {
				if err := sess.Close(ctx); err != nil {
					errMu.Lock()
					errs = append(errs, err)
					errMu.Unlock()
				}
			}
		}(ms)
	}
	wg.Wait()
	return errors.Join(errs...)
}

func (m *Manager) acquireUserRunSlot(ownerID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.userRuns[ownerID] >= m.maxConcurrentRuns {
		return ErrRateLimited
	}
	m.userRuns[ownerID]++
	return nil
}

func (m *Manager) releaseUserRunSlot(ownerID string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.userRuns[ownerID] > 1 {
		m.userRuns[ownerID]--
	} else {
		delete(m.userRuns, ownerID)
	}
}

func (m *Manager) reapLoop() {
	defer close(m.reapDone)
	ticker := time.NewTicker(m.reapInterval)
	defer ticker.Stop()

	for {
		select {
		case <-m.stopCh:
			return
		case <-ticker.C:
			m.reapIdle(context.Background())
		}
	}
}

func (m *Manager) reapIdle(ctx context.Context) {
	m.mu.RLock()
	candidates := make([]*managedSession, 0, len(m.sessions))
	for _, ms := range m.sessions {
		candidates = append(candidates, ms)
	}
	m.mu.RUnlock()

	now := time.Now()
	for _, ms := range candidates {
		ms.mu.Lock()
		if ms.removed || ms.refCount > 0 || ms.sess == nil || ms.activeRunID != "" {
			ms.mu.Unlock()
			continue
		}
		if ms.sess.State().IsStreaming || now.Sub(ms.lastActive) < m.idleTTL {
			ms.mu.Unlock()
			continue
		}
		closeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		_ = ms.sess.Close(closeCtx)
		cancel()
		ms.sess = nil
		ms.removed = true
		id := ms.id
		ms.mu.Unlock()

		m.mu.Lock()
		if cur, ok := m.sessions[id]; ok && cur == ms {
			delete(m.sessions, id)
		}
		m.mu.Unlock()
	}
}

func (m *Manager) evictIfNeeded(ctx context.Context) {
	m.mu.RLock()
	total := len(m.sessions)
	if total < m.maxActive {
		m.mu.RUnlock()
		return
	}
	candidates := make([]*managedSession, 0, total)
	for _, ms := range m.sessions {
		candidates = append(candidates, ms)
	}
	m.mu.RUnlock()

	var (
		victim     *managedSession
		oldestTime time.Time
	)
	for _, ms := range candidates {
		ms.mu.Lock()
		eligible := !ms.removed && ms.refCount == 0 && ms.sess != nil && ms.activeRunID == "" && !ms.sess.State().IsStreaming
		la := ms.lastActive
		ms.mu.Unlock()
		if !eligible {
			continue
		}
		if victim == nil || la.Before(oldestTime) {
			victim = ms
			oldestTime = la
		}
	}
	if victim == nil {
		return
	}

	victim.mu.Lock()
	if victim.removed || victim.refCount > 0 || victim.sess == nil || victim.activeRunID != "" || victim.sess.State().IsStreaming {
		victim.mu.Unlock()
		return
	}
	closeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	_ = victim.sess.Close(closeCtx)
	cancel()
	victim.sess = nil
	victim.removed = true
	id := victim.id
	victim.mu.Unlock()

	m.mu.Lock()
	if cur, ok := m.sessions[id]; ok && cur == victim {
		delete(m.sessions, id)
	}
	m.mu.Unlock()
}

func (m *Manager) sessionFilePath(ownerID, convID string) string {
	sum := sha256.Sum256([]byte(ownerID))
	ownerHash := hex.EncodeToString(sum[:16])
	return filepath.Join(m.dataDir, "sessions", ownerHash, convID+".jsonl")
}

func generateConversationID() (string, error) {
	var buf [8]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return "", fmt.Errorf("sessionmgr: generate conversation id: %w", err)
	}
	return "conv_" + hex.EncodeToString(buf[:]), nil
}
