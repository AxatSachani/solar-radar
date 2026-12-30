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

func TestLoadCorruptMeta(t *testing.T) {
	dir := t.TempDir()
	s, err := New(dir)
	if err != nil {
		t.Fatal(err)
	}
	want := Meta{FetchedAt: time.Date(2026, 11, 25, 18, 0, 0, 0, time.UTC), ETag: `"x"`}
	if err := s.Save("kp", []byte("payload"), want); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "kp.meta.json"), []byte("{not json"), 0o600); err != nil {
		t.Fatal(err)
	}

	body, got, err := s.Load("kp")
	if err == nil {
		t.Fatalf("Load with corrupt meta: body %q, meta %+v, want an error", body, got)
	}
	if body != nil {
		t.Errorf("Load with corrupt meta returned body %q, want nil", body)
	}
	if !got.FetchedAt.IsZero() || got.ETag != "" || got.LastModified != "" {
		t.Errorf("Load with corrupt meta returned non-zero meta %+v", got)
	}
}

func TestLoadMetaWithoutBody(t *testing.T) {
	dir := t.TempDir()
	s, err := New(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Save("kp", []byte("payload"), Meta{FetchedAt: time.Now().UTC()}); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(dir, "kp.body")); err != nil {
		t.Fatal(err)
	}

	body, _, err := s.Load("kp")
	if err == nil {
		t.Fatalf("Load without body returned body %q, want an error", body)
	}
	if body != nil {
		t.Errorf("Load without body returned body %q, want nil", body)
	}
}

func TestLoadBodyWithoutMeta(t *testing.T) {
	dir := t.TempDir()
	s, err := New(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "kp.body"), []byte("payload"), 0o600); err != nil {
		t.Fatal(err)
	}

	body, got, err := s.Load("kp")
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("Load body without meta: body %q, meta %+v, err %v, want ErrNotFound", body, got, err)
	}
	if body != nil {
		t.Errorf("Load body without meta returned body %q, want nil", body)
	}
}

func TestLoadAfterCrashBetweenBodyAndMeta(t *testing.T) {
	dir := t.TempDir()
	s, err := New(dir)
	if err != nil {
		t.Fatal(err)
	}
	v1Meta := Meta{FetchedAt: time.Date(2026, 11, 25, 18, 0, 0, 0, time.UTC), ETag: `"v1"`}
	if err := s.Save("kp", []byte("body-v1"), v1Meta); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "kp.body"), []byte("body-v2"), 0o600); err != nil {
		t.Fatal(err)
	}

	body, got, err := s.Load("kp")
	if err != nil {
		t.Fatalf("Load after interrupted write: %v", err)
	}
	if string(body) != "body-v2" {
		t.Errorf("body = %q, want body-v2", body)
	}
	if !got.FetchedAt.Equal(v1Meta.FetchedAt) || got.ETag != v1Meta.ETag {
		t.Errorf("meta = %+v, want v1 meta %+v", got, v1Meta)
	}
}

func TestLoadIgnoresLeftoverTempFileAndSaveStillWorks(t *testing.T) {
	dir := t.TempDir()
	s, err := New(dir)
	if err != nil {
		t.Fatal(err)
	}
	v1 := Meta{FetchedAt: time.Date(2026, 11, 25, 18, 0, 0, 0, time.UTC), ETag: `"v1"`}
	if err := s.Save("kp", []byte("body-v1"), v1); err != nil {
		t.Fatal(err)
	}
	leftover := filepath.Join(dir, ".tmp-leftover")
	if err := os.WriteFile(leftover, []byte("partial"), 0o600); err != nil {
		t.Fatal(err)
	}

	body, got, err := s.Load("kp")
	if err != nil || string(body) != "body-v1" || !got.FetchedAt.Equal(v1.FetchedAt) || got.ETag != v1.ETag {
		t.Fatalf("Load with leftover temp file: %q %+v %v", body, got, err)
	}

	v2 := Meta{FetchedAt: v1.FetchedAt.Add(time.Hour), ETag: `"v2"`}
	if err := s.Save("kp", []byte("body-v2"), v2); err != nil {
		t.Fatalf("Save with leftover temp file: %v", err)
	}
	body, got, err = s.Load("kp")
	if err != nil || string(body) != "body-v2" || !got.FetchedAt.Equal(v2.FetchedAt) || got.ETag != v2.ETag {
		t.Fatalf("Load after Save: %q %+v %v", body, got, err)
	}
	if _, err := os.Stat(leftover); err != nil {
		t.Errorf("leftover temp file: %v", err)
	}
}
