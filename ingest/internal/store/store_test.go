package store_test

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"solarradar/ingest/internal/feeds"
	. "solarradar/ingest/internal/store"
)

// Every registered feed id must be persistable. Regression: sun_HMIIC was
// rejected by a lower-case-only pattern, so the HMI image was lost on restart.
func TestEveryRegisteredFeedPersists(t *testing.T) {
	s, err := New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range feeds.Registry() {
		want := Meta{FetchedAt: time.Date(2026, 11, 25, 18, 0, 0, 0, time.UTC), ETag: `"x"`}
		if err := s.Save(f.ID, []byte("payload"), want); err != nil {
			t.Fatalf("save %s: %v", f.ID, err)
		}
		body, got, err := s.Load(f.ID)
		if err != nil || string(body) != "payload" || !got.FetchedAt.Equal(want.FetchedAt) || got.ETag != want.ETag {
			t.Fatalf("load %s: %q %+v %v", f.ID, body, got, err)
		}
	}
}

func TestRejectsUnsafeIDs(t *testing.T) {
	s, _ := New(t.TempDir())
	for _, id := range []string{"", "../etc", "a/b", "a.b", "kp 3h"} {
		if err := s.Save(id, nil, Meta{}); err == nil {
			t.Errorf("id %q accepted", id)
		}
	}
	if _, _, err := s.Load("never_saved"); !errors.Is(err, ErrNotFound) {
		t.Errorf("missing feed: got %v", err)
	}
}

func TestLoadAfterInterruptedWrite(t *testing.T) {
	v1 := Meta{FetchedAt: time.Date(2026, 11, 25, 18, 0, 0, 0, time.UTC), ETag: `"v1"`}
	setup := func(t *testing.T) (*Store, string) {
		t.Helper()
		dir := t.TempDir()
		s, err := New(dir)
		if err != nil {
			t.Fatal(err)
		}
		if err := s.Save("kp", []byte("v1"), v1); err != nil {
			t.Fatal(err)
		}
		return s, dir
	}

	t.Run("corrupt meta", func(t *testing.T) {
		s, dir := setup(t)
		if err := os.WriteFile(filepath.Join(dir, "kp.meta.json"), []byte("{"), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, _, err := s.Load("kp"); err == nil {
			t.Fatal("loaded a feed with corrupt metadata")
		}
	})

	t.Run("meta without body", func(t *testing.T) {
		s, dir := setup(t)
		if err := os.Remove(filepath.Join(dir, "kp.body")); err != nil {
			t.Fatal(err)
		}
		if _, _, err := s.Load("kp"); err == nil {
			t.Fatal("loaded a feed with no body")
		}
	})

	t.Run("body without meta", func(t *testing.T) {
		s, dir := setup(t)
		if err := os.Remove(filepath.Join(dir, "kp.meta.json")); err != nil {
			t.Fatal(err)
		}
		if _, _, err := s.Load("kp"); !errors.Is(err, ErrNotFound) {
			t.Fatalf("got %v, want ErrNotFound", err)
		}
	})

	t.Run("new body with old meta", func(t *testing.T) {
		s, dir := setup(t)
		// Save replaced the body but stopped before updating the fetch time.
		if err := os.WriteFile(filepath.Join(dir, "kp.body"), []byte("v2"), 0o600); err != nil {
			t.Fatal(err)
		}
		body, got, err := s.Load("kp")
		if err != nil || string(body) != "v2" || got != v1 {
			t.Fatalf("want v2 body with v1 metadata, got %q %+v %v", body, got, err)
		}
	})

	t.Run("leftover temp file", func(t *testing.T) {
		s, dir := setup(t)
		if err := os.WriteFile(filepath.Join(dir, ".tmp-123"), []byte("partial"), 0o600); err != nil {
			t.Fatal(err)
		}
		body, got, err := s.Load("kp")
		if err != nil || string(body) != "v1" || got != v1 {
			t.Fatalf("load with temp file: %q %+v %v", body, got, err)
		}
		v2 := Meta{FetchedAt: v1.FetchedAt.Add(time.Minute), ETag: `"v2"`}
		if err := s.Save("kp", []byte("v2"), v2); err != nil {
			t.Fatal(err)
		}
		body, got, err = s.Load("kp")
		if err != nil || string(body) != "v2" || got != v2 {
			t.Fatalf("load after save: %q %+v %v", body, got, err)
		}
	})
}
