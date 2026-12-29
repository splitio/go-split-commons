package lsv2

import (
	"encoding/json"
	"testing"
)

func TestSpecVectorsParse(t *testing.T) {
	t.Run("empty with unknown keys", func(t *testing.T) {
		var entry Entry
		input := `{"n":"segment-a","v":"2.0","t":"LS_EMPTY","cn":42,"i":1500,"future":{"ignored":true}}`
		if err := json.Unmarshal([]byte(input), &entry); err != nil {
			t.Fatal(err)
		}
		if reason := entry.Validate(); reason != "" {
			t.Fatalf("reason=%q", reason)
		}
		if entry.Name != "segment-a" || entry.ChangeNumber != 42 || entry.Interval != 1500 {
			t.Fatalf("unexpected entry: %+v", entry)
		}
	})

	t.Run("pre-rollout and unknown alternate", func(t *testing.T) {
		var entry Entry
		input := `{
			"n":"segment-a","t":"LS_NEW_DEFINITION","v":"2.0","cn":10,"i":250,"future":true,
			"sn":{"u":"https://example.test/snapshot","f":1,"c":0,"s":100,"k":3,"futureFile":true},
			"sa":[
				{"u":"https://example.test/unknown","f":99,"c":1,"s":10,"k":1},
				{"u":"https://example.test/sqlite","f":3,"c":0,"s":80,"k":3}
			],
			"dl":[{"u":"https://example.test/delta","f":2,"c":0,"s":20,"k":1,"sc":5,"tc":10}]
		}`
		if err := json.Unmarshal([]byte(input), &entry); err != nil {
			t.Fatal(err)
		}
		if reason := entry.Validate(); reason != "" {
			t.Fatalf("reason=%q", reason)
		}
		if len(entry.SnapshotAlternates) != 1 || entry.SnapshotAlternates[0].Format != FormatSQLite {
			t.Fatalf("unknown snapshot alternates were not dropped: %+v", entry.SnapshotAlternates)
		}
		if entry.Snapshot.Hash != "" || entry.Deltas[0].Hash != "" {
			t.Fatal("pre-rollout artifact unexpectedly gained a hash")
		}
		if !entry.HasContiguousDeltaChain(5) {
			t.Fatal("valid delta chain was rejected")
		}
	})

	t.Run("version 3", func(t *testing.T) {
		var entry Entry
		if err := json.Unmarshal([]byte(`{"v":"3.0","t":"LS_EMPTY","cn":42}`), &entry); err != nil {
			t.Fatal(err)
		}
		if reason := entry.Validate(); reason != DTOVersion {
			t.Fatalf("reason=%q, want %q", reason, DTOVersion)
		}
	})
}

func TestNotificationJSON(t *testing.T) {
	var notification Notification
	input := `{"n":"segment-a","t":"LS_EMPTY","v":"2.1","cn":9,"i":750,"unknown":"ignored"}`
	if err := json.Unmarshal([]byte(input), &notification); err != nil {
		t.Fatal(err)
	}
	if notification.Name != "segment-a" || notification.Type != TypeEmpty || notification.Version != "2.1" || notification.ChangeNumber != 9 || notification.Interval != 750 {
		t.Fatalf("unexpected notification: %+v", notification)
	}
}

func TestValidateVersion(t *testing.T) {
	for _, version := range []string{"2", "2.0", "2.7", " 2.1 "} {
		entry := validEntry()
		entry.Version = version
		if reason := entry.Validate(); reason != "" {
			t.Fatalf("version %q rejected with %q", version, reason)
		}
	}
	for _, version := range []string{"", "1", "3", "3.0", "1.9", "abc", "v2"} {
		entry := validEntry()
		entry.Version = version
		if reason := entry.Validate(); reason != DTOVersion {
			t.Fatalf("version %q reason=%q", version, reason)
		}
	}
}

func TestValidateType(t *testing.T) {
	for _, definitionType := range []string{"", "LS_OTHER", "ls_empty"} {
		entry := validEntry()
		entry.Type = definitionType
		if reason := entry.Validate(); reason != DTOType {
			t.Fatalf("type %q reason=%q", definitionType, reason)
		}
	}
}

func TestValidateMalformedRules(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*Entry)
	}{
		{
			name: "new definition without snapshot",
			mutate: func(entry *Entry) {
				entry.Snapshot = nil
				entry.SnapshotAlternates = []*File{testFile(FormatSQLite, 1, "hash")}
			},
		},
		{
			name:   "snapshot without hash",
			mutate: func(entry *Entry) { entry.Snapshot = testFile(FormatPlainText, 1, "") },
		},
		{
			name: "alternate without hash",
			mutate: func(entry *Entry) {
				entry.SnapshotAlternates = []*File{testFile(FormatSQLite, 1, "")}
			},
		},
		{
			name: "delta without hash",
			mutate: func(entry *Entry) {
				entry.Deltas = []*File{testFile(FormatDelta, 1, "")}
			},
		},
		{
			name: "nil delta",
			mutate: func(entry *Entry) {
				entry.Deltas = []*File{testFile(FormatDelta, 1, "hash"), nil}
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			entry := validEntry()
			test.mutate(entry)
			if reason := entry.Validate(); reason != DTOMalformed {
				t.Fatalf("reason=%q, want %q", reason, DTOMalformed)
			}
		})
	}
}

func TestValidatePreRolloutAndEmptyDefinitions(t *testing.T) {
	entry := validEntry()
	entry.Snapshot = testFile(FormatPlainText, CompressionNone, "")
	entry.SnapshotAlternates = []*File{testFile(FormatSQLite, CompressionNone, "")}
	entry.Deltas = []*File{testFile(FormatDelta, CompressionNone, "")}
	if reason := entry.Validate(); reason != "" {
		t.Fatalf("pre-rollout entry rejected with %q", reason)
	}

	empty := &Entry{Version: "2", Type: TypeEmpty, ChangeNumber: 12}
	if reason := empty.Validate(); reason != "" {
		t.Fatalf("empty definition rejected with %q", reason)
	}
}

func TestValidateChecksRulesInOrder(t *testing.T) {
	entry := &Entry{}
	if reason := entry.Validate(); reason != DTOVersion {
		t.Fatalf("reason=%q, want version first", reason)
	}
	entry.Version = "2"
	if reason := entry.Validate(); reason != DTOType {
		t.Fatalf("reason=%q, want type second", reason)
	}
	entry.Type = TypeNewDefinition
	if reason := entry.Validate(); reason != DTOMalformed {
		t.Fatalf("reason=%q, want malformed last", reason)
	}
}

func TestHasContiguousDeltaChain(t *testing.T) {
	tests := []struct {
		name     string
		since    int64
		cn       int64
		deltas   []*File
		expected bool
	}{
		{
			name: "single hop", since: 5, cn: 10,
			deltas: []*File{delta(5, 10)}, expected: true,
		},
		{
			name: "multiple hops", since: 5, cn: 10,
			deltas: []*File{delta(5, 7), delta(7, 10)}, expected: true,
		},
		{
			name: "zero since", since: 0, cn: 10,
			deltas: []*File{delta(0, 10)}, expected: true,
		},
		{
			name: "wrong first source", since: 4, cn: 10,
			deltas: []*File{delta(5, 10)}, expected: false,
		},
		{
			name: "gap", since: 5, cn: 10,
			deltas: []*File{delta(5, 7), delta(8, 10)}, expected: false,
		},
		{
			name: "wrong final target", since: 5, cn: 11,
			deltas: []*File{delta(5, 10)}, expected: false,
		},
		{
			name: "empty chain", since: 5, cn: 10,
			deltas: []*File{}, expected: false,
		},
		{
			name: "nil hop", since: 5, cn: 10,
			deltas: []*File{nil}, expected: false,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			entry := &Entry{ChangeNumber: test.cn, Deltas: test.deltas}
			if actual := entry.HasContiguousDeltaChain(test.since); actual != test.expected {
				t.Fatalf("contiguous=%t, want %t", actual, test.expected)
			}
		})
	}
}

func TestExportedReasons(t *testing.T) {
	if DTOVersion != "dto_version" || DTOType != "dto_type" || DTOMalformed != "dto_malformed" {
		t.Fatal("exported validation reasons changed")
	}
	if TypeNewDefinition != "LS_NEW_DEFINITION" || TypeEmpty != "LS_EMPTY" {
		t.Fatal("exported definition types changed")
	}
}

func validEntry() *Entry {
	return &Entry{
		Version:      "2",
		Type:         TypeNewDefinition,
		ChangeNumber: 5,
		Snapshot:     testFile(FormatPlainText, 1, "hash"),
	}
}

func testFile(format int, compression int, hash string) *File {
	return &File{
		URL:         "https://example.test/file",
		Format:      format,
		Compression: compression,
		Size:        10,
		Hash:        hash,
		KeyCount:    3,
	}
}

func delta(source int64, target int64) *File {
	file := testFile(FormatDelta, 1, "hash")
	file.SourceChangeNumber = source
	file.TargetChangeNumber = target
	return file
}
