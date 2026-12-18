package store

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"
)

func TestFileMetaStoreCRUDAndPagination(t *testing.T) {
	ctx := context.Background()
	metaPath := filepath.Join(t.TempDir(), "meta.json")

	st, err := NewFileMetaStore(metaPath)
	if err != nil {
		t.Fatalf("NewFileMetaStore: %v", err)
	}

	base := time.Date(2026, 12, 18, 7, 0, 0, 0, time.UTC)
	items := []ConversationMeta{
		{ID: "conv_000001", OwnerID: "alice", Profile: "assistant", Title: "Old unpinned", Pinned: false, CreatedAt: base, UpdatedAt: base},
		{ID: "conv_000002", OwnerID: "alice", Profile: "assistant", Title: "Mid unpinned", Pinned: false, CreatedAt: base, UpdatedAt: base.Add(1 * time.Minute)},
		{ID: "conv_000003", OwnerID: "alice", Profile: "assistant", Title: "New unpinned", Pinned: false, CreatedAt: base, UpdatedAt: base.Add(2 * time.Minute)},
		{ID: "conv_000004", OwnerID: "alice", Profile: "assistant", Title: "Old pinned", Pinned: true, CreatedAt: base, UpdatedAt: base},
		{ID: "conv_000005", OwnerID: "alice", Profile: "assistant", Title: "New pinned", Pinned: true, CreatedAt: base, UpdatedAt: base.Add(30 * time.Second)},
		{ID: "conv_000006", OwnerID: "bob", Profile: "assistant", Title: "Bob conv", Pinned: true, CreatedAt: base, UpdatedAt: base.Add(5 * time.Minute)},
	}
	for _, it := range items {
		if err := st.Create(ctx, it); err != nil {
			t.Fatalf("Create %s: %v", it.ID, err)
		}
	}

	// Verify pinned DESC, updated_at DESC across pages of size 2.
	expectedOrder := []string{"conv_000005", "conv_000004", "conv_000003", "conv_000002", "conv_000001"}
	var gotOrder []string
	cursor := ""
	for {
		page, err := st.ListByOwner(ctx, "alice", cursor, 2)
		if err != nil {
			t.Fatalf("ListByOwner: %v", err)
		}
		for _, it := range page.Items {
			gotOrder = append(gotOrder, it.ID)
		}
		if !page.HasMore {
			if page.NextCursor != "" {
				t.Fatalf("expected empty next_cursor when has_more is false, got %q", page.NextCursor)
			}
			break
		}
		if page.NextCursor == "" {
			t.Fatalf("expected non-empty next_cursor when has_more is true")
		}
		cursor = page.NextCursor
	}
	if len(gotOrder) != len(expectedOrder) {
		t.Fatalf("order length mismatch: got %v, want %v", gotOrder, expectedOrder)
	}
	for i := range expectedOrder {
		if gotOrder[i] != expectedOrder[i] {
			t.Fatalf("order[%d] = %s, want %s (full=%v)", i, gotOrder[i], expectedOrder[i], gotOrder)
		}
	}

	// Update title & pin, reload from disk, and verify persistence.
	newTitle := "Renamed"
	pinned := true
	updated, err := st.Update(ctx, "conv_000001", ConversationPatch{Title: &newTitle, Pinned: &pinned})
	if err != nil {
		t.Fatalf("Update: %v", err)
	}
	if updated.Title != "Renamed" || !updated.Pinned {
		t.Fatalf("unexpected updated meta: %+v", updated)
	}

	reloaded, err := NewFileMetaStore(metaPath)
	if err != nil {
		t.Fatalf("reload NewFileMetaStore: %v", err)
	}
	got, err := reloaded.Get(ctx, "conv_000001")
	if err != nil {
		t.Fatalf("reloaded Get: %v", err)
	}
	if got.Title != "Renamed" || !got.Pinned {
		t.Fatalf("reloaded meta mismatch: %+v", got)
	}

	if err := reloaded.Delete(ctx, "conv_000001"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if _, err := reloaded.Get(ctx, "conv_000001"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound after delete, got %v", err)
	}
}
