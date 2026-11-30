package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const k6Sample = `{"type":"Metric","metric":"ebb_reconnects","data":{}}
{"type":"Point","metric":"ebb_reconnects","data":{"time":"2026-01-01T00:00:01.1Z","value":1,"tags":{}}}
{"type":"Point","metric":"ebb_reconnects","data":{"time":"2026-01-01T00:00:01.9Z","value":1,"tags":{}}}
{"type":"Point","metric":"ebb_reconnects","data":{"time":"2026-01-01T00:00:02.0Z","value":1,"tags":{}}}
{"type":"Point","metric":"ebb_closes","data":{"time":"2026-01-01T00:00:01Z","value":1,"tags":{"code":"1001"}}}
{"type":"Point","metric":"ebb_closes","data":{"time":"2026-01-01T00:00:01Z","value":1,"tags":{"code":"1006"}}}
`

func TestSummarizeK6(t *testing.T) {
	s, err := summarizeK6(strings.NewReader(k6Sample), window{})
	if err != nil {
		t.Fatal(err)
	}
	if s.Reconnects != 3 || s.PeakReconnectsPerS != 2 || s.AbruptCloses != 1 || s.ClosesByCode["1001"] != 1 {
		t.Fatalf("summary = %+v", s)
	}
}

func TestSummarizeK6RejectsGarbage(t *testing.T) {
	if _, err := summarizeK6(strings.NewReader("nope\n"), window{}); err == nil {
		t.Fatal("expected decode error")
	}
}

func TestRun(t *testing.T) {
	dir := t.TempDir()
	k6 := filepath.Join(dir, "k6.json")
	pods := filepath.Join(dir, "pods.csv")
	if err := os.WriteFile(k6, []byte(k6Sample), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(pods, []byte("1,a,10\n2,b,40\nbad\n3,a,x\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if err := run(k6, pods, "ebb", window{}, &out); err != nil {
		t.Fatal(err)
	}
	var s Summary
	if err := json.Unmarshal(out.Bytes(), &s); err != nil {
		t.Fatal(err)
	}
	if s.Label != "ebb" || s.MaxPerPod != 40 || s.MaxPerPodName != "b" {
		t.Fatalf("summary = %+v", s)
	}
	if err := run("", "", "x", window{}, &out); err == nil {
		t.Fatal("expected error without -k6")
	}
	if err := run(filepath.Join(dir, "missing"), "", "x", window{}, &out); err == nil {
		t.Fatal("expected error for missing file")
	}
}

func TestWindowFiltersPoints(t *testing.T) {
	// 2026-01-01T00:00:02Z
	s, err := summarizeK6(strings.NewReader(k6Sample), window{from: 1767225602})
	if err != nil {
		t.Fatal(err)
	}
	if s.Reconnects != 1 || s.AbruptCloses != 0 {
		t.Fatalf("summary = %+v", s)
	}
}

func TestDeadlineSplitsCloses(t *testing.T) {
	const sample = `{"type":"Point","metric":"ebb_closes","data":{"time":"2026-01-01T00:00:01Z","value":3,"tags":{"code":"1001"}}}
{"type":"Point","metric":"ebb_closes","data":{"time":"2026-01-01T00:00:01Z","value":1,"tags":{"code":"1006"}}}
{"type":"Point","metric":"ebb_closes","data":{"time":"2026-01-01T00:00:02Z","value":2,"tags":{"code":"1001"}}}
{"type":"Point","metric":"ebb_closes","data":{"time":"2026-01-01T00:00:02Z","value":4,"tags":{"code":"1006"}}}
`
	// Deadline at 2026-01-01T00:00:02Z.
	s, err := summarizeK6(strings.NewReader(sample), window{deadline: 1767225602})
	if err != nil {
		t.Fatal(err)
	}
	if s.CleanBeforeDeadline == nil || *s.CleanBeforeDeadline != 3 || *s.AbruptAtDeadline != 4 || s.AbruptCloses != 5 {
		t.Fatalf("summary = %+v", s)
	}

	plain, err := summarizeK6(strings.NewReader(sample), window{})
	if err != nil {
		t.Fatal(err)
	}
	if plain.CleanBeforeDeadline != nil || plain.AbruptAtDeadline != nil {
		t.Fatal("deadline fields should be unset without -deadline")
	}
}
