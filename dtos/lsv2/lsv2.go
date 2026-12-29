// Package lsv2 defines the version 2 Large Segments wire DTOs.
package lsv2

import (
	"strconv"
	"strings"
)

const (
	// TypeNewDefinition identifies a definition containing downloadable artifacts.
	TypeNewDefinition = "LS_NEW_DEFINITION"
	// TypeEmpty identifies an empty Large Segment.
	TypeEmpty = "LS_EMPTY"

	// DTOVersion indicates an unsupported DTO major version.
	DTOVersion = "dto_version"
	// DTOType indicates an unknown definition type.
	DTOType = "dto_type"
	// DTOMalformed indicates missing or inconsistent required fields.
	DTOMalformed = "dto_malformed"

	// FormatPlainText identifies a plain-text snapshot.
	FormatPlainText = 1
	// FormatDelta identifies a delta artifact.
	FormatDelta = 2
	// FormatSQLite identifies a SQLite snapshot alternate.
	FormatSQLite = 3

	// CompressionNone identifies an uncompressed pre-rollout artifact.
	CompressionNone = 0

	supportedMajorVersion = 2
)

// Notification is the Large Segments v2 notification metadata. Interval is the
// upper bound in milliseconds for push-triggered download jitter.
type Notification struct {
	Name         string `json:"n"`
	Type         string `json:"t"`
	Version      string `json:"v"`
	ChangeNumber int64  `json:"cn"`
	Interval     int64  `json:"i"`
}

// File describes a downloadable snapshot or delta artifact.
type File struct {
	URL                string `json:"u"`
	Format             int    `json:"f"`
	Compression        int    `json:"c"`
	Size               int64  `json:"s"`
	Hash               string `json:"h"`
	KeyCount           int64  `json:"k"`
	SourceChangeNumber int64  `json:"sc"`
	TargetChangeNumber int64  `json:"tc"`
}

// Entry is a version 2 Large Segment definition returned by the RFD endpoint.
type Entry struct {
	Name               string  `json:"n"`
	Type               string  `json:"t"`
	Version            string  `json:"v"`
	ChangeNumber       int64   `json:"cn"`
	Interval           int64   `json:"i"`
	Snapshot           *File   `json:"sn"`
	SnapshotAlternates []*File `json:"sa"`
	Deltas             []*File `json:"dl"`
}

// Validate checks the DTO in version, type, and malformed-field order. It
// returns an empty string for a valid entry and removes snapshot alternates
// whose formats are unknown.
func (e *Entry) Validate() string {
	if e == nil {
		return DTOMalformed
	}
	if !hasSupportedMajorVersion(e.Version) {
		return DTOVersion
	}
	if e.Type != TypeNewDefinition && e.Type != TypeEmpty {
		return DTOType
	}
	if e.Type == TypeNewDefinition && e.Snapshot == nil {
		return DTOMalformed
	}
	if isMissingHash(e.Snapshot) {
		return DTOMalformed
	}

	alternates := e.SnapshotAlternates[:0]
	for _, alternate := range e.SnapshotAlternates {
		if alternate == nil || alternate.Format != FormatSQLite {
			continue
		}
		alternates = append(alternates, alternate)
	}
	e.SnapshotAlternates = alternates
	for _, alternate := range e.SnapshotAlternates {
		if isMissingHash(alternate) {
			return DTOMalformed
		}
	}
	for _, delta := range e.Deltas {
		if delta == nil || isMissingHash(delta) {
			return DTOMalformed
		}
	}
	return ""
}

// HasContiguousDeltaChain reports whether the deltas start at since, each hop
// continues the previous target change number, and the chain ends at cn.
func (e *Entry) HasContiguousDeltaChain(since int64) bool {
	if e == nil || len(e.Deltas) == 0 {
		return false
	}

	expected := since
	for _, delta := range e.Deltas {
		if delta == nil || delta.SourceChangeNumber != expected {
			return false
		}
		expected = delta.TargetChangeNumber
	}
	return expected == e.ChangeNumber
}

func hasSupportedMajorVersion(version string) bool {
	major := strings.SplitN(strings.TrimSpace(version), ".", 2)[0]
	parsed, err := strconv.Atoi(major)
	return err == nil && parsed == supportedMajorVersion
}

func isMissingHash(file *File) bool {
	return file != nil && file.Compression != CompressionNone && file.Hash == ""
}
