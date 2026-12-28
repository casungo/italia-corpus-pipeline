package main

import (
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
)

const (
	schemaVersion  = 4
	maxHashWorkers = 4
)

var requiredAssets = []string{"corpus.sqlite", "manifest.json", "urn-index.json"}

type verifyResult struct {
	OK       bool     `json:"ok"`
	Failures []string `json:"failures"`
}

type checksumEntry struct {
	malformed string
	name      string
	digest    string
	path      string
}

type manifestDocument struct {
	SchemaVersion *int            `json:"schema_version"`
	Counts        *manifestCounts `json:"counts"`
}

type manifestCounts struct {
	Acts     *int64 `json:"acts"`
	Articles *int64 `json:"articles"`
}

type urnIndexDocument struct {
	SchemaVersion        *int                        `json:"schema_version"`
	Documents            map[string]indexDocument    `json:"documents"`
	ByCodiceRedazionale  map[string][]indexReference `json:"by_codice_redazionale"`
}

type indexDocument struct {
	Path              *string `json:"path"`
	CodiceRedazionale string  `json:"codice_redazionale"`
}

type indexReference struct {
	Path *string `json:"path"`
	URN  string  `json:"urn"`
}

func runVerify(directory string, stdout io.Writer) (int, error) {
	failures := make([]string, 0)

	sumsPath := filepath.Join(directory, "SHA256SUMS")
	if !isRegularFile(sumsPath) {
		failures = append(failures, "SHA256SUMS missing")
	} else {
		rawSums, err := os.ReadFile(sumsPath)
		if err != nil {
			return 2, err
		}
		checksums := make(map[string]struct{})
		var entries []checksumEntry
		toHashSet := make(map[string]struct{})
		var toHash []string

		for _, line := range splitLines(string(rawSums)) {
			digest, name, ok := strings.Cut(line, "  ")
			if !ok || len(digest) != 64 || !isSafeBasename(name) {
				entries = append(entries, checksumEntry{malformed: "malformed checksum line: " + line})
				continue
			}
			fullPath := filepath.Join(directory, name)
			checksums[name] = struct{}{}
			entries = append(entries, checksumEntry{name: name, digest: digest, path: fullPath})
			if (isRequiredAsset(name) || pathExists(fullPath)) && isRegularFile(fullPath) {
				if _, seen := toHashSet[fullPath]; !seen {
					toHashSet[fullPath] = struct{}{}
					toHash = append(toHash, fullPath)
				}
			}
		}

		digests, err := hashFilesParallel(toHash)
		if err != nil {
			return 2, err
		}

		for _, entry := range entries {
			if entry.malformed != "" {
				failures = append(failures, entry.malformed)
				continue
			}
			if (isRequiredAsset(entry.name) || pathExists(entry.path)) &&
				(!isRegularFile(entry.path) || digests[entry.path] != entry.digest) {
				failures = append(failures, "checksum: "+entry.name)
			}
		}
		for _, name := range requiredAssets {
			if _, ok := checksums[name]; !ok {
				failures = append(failures, "checksum missing: "+name)
			}
		}
	}

	manifestPath := filepath.Join(directory, "manifest.json")
	indexPath := filepath.Join(directory, "urn-index.json")
	databasePath := filepath.Join(directory, "corpus.sqlite")

	var (
		hasManifest = isRegularFile(manifestPath)
		hasIndex    = isRegularFile(indexPath)
		manifest    manifestDocument
		urnIndex    urnIndexDocument
	)

	if !hasManifest {
		failures = append(failures, "manifest schema")
	} else {
		raw, err := os.ReadFile(manifestPath)
		if err != nil {
			return 2, err
		}
		if err := json.Unmarshal(raw, &manifest); err != nil {
			return 2, err
		}
		if manifest.SchemaVersion == nil || *manifest.SchemaVersion != schemaVersion {
			failures = append(failures, "manifest schema")
		}
	}

	if !hasIndex {
		failures = append(failures, "urn-index.json missing")
	} else {
		raw, err := os.ReadFile(indexPath)
		if err != nil {
			return 2, err
		}
		if err := json.Unmarshal(raw, &urnIndex); err != nil {
			return 2, err
		}
		if urnIndex.SchemaVersion == nil || *urnIndex.SchemaVersion != schemaVersion {
			failures = append(failures, "urn index schema")
		}
		urns := make([]string, 0, len(urnIndex.Documents))
		for urn := range urnIndex.Documents {
			urns = append(urns, urn)
		}
		sort.Strings(urns)
		for _, urn := range urns {
			doc := urnIndex.Documents[urn]
			code := doc.CodiceRedazionale
			if code == "" || !hasReference(urnIndex.ByCodiceRedazionale[code], doc.Path, urn) {
				failures = append(failures, "index reference: "+urn)
			}
		}
	}

	if !isRegularFile(databasePath) {
		failures = append(failures, "corpus.sqlite missing")
	} else if hasManifest && hasIndex {
		dbFailures, err := verifyDatabase(databasePath, manifest, urnIndex)
		if err != nil {
			return 2, err
		}
		failures = append(failures, dbFailures...)
	}

	res := verifyResult{
		OK:       len(failures) == 0,
		Failures: failures,
	}
	if err := writeJSON(stdout, res); err != nil {
		return 2, err
	}
	if len(failures) > 0 {
		return 1, nil
	}
	return 0, nil
}

func verifyDatabase(databasePath string, manifest manifestDocument, urnIndex urnIndexDocument) ([]string, error) {
	db, err := sql.Open("sqlite", databasePath)
	if err != nil {
		return nil, err
	}
	defer db.Close()

	var integrity string
	if err := db.QueryRow("PRAGMA integrity_check").Scan(&integrity); err != nil {
		return nil, err
	}

	fkRows, err := db.Query("PRAGMA foreign_key_check")
	if err != nil {
		return nil, err
	}
	hasForeignKeyErrors := fkRows.Next()
	fkErr := fkRows.Err()
	fkRows.Close()
	if fkErr != nil {
		return nil, fkErr
	}

	var docCount int64
	if err := db.QueryRow("SELECT count(*) FROM documents").Scan(&docCount); err != nil {
		return nil, err
	}

	var articleCount int64
	if err := db.QueryRow("SELECT count(*) FROM articles").Scan(&articleCount); err != nil {
		return nil, err
	}

	urnRows, err := db.Query("SELECT urn FROM documents")
	if err != nil {
		return nil, err
	}
	dbURNs := make(map[string]struct{})
	for urnRows.Next() {
		var urn string
		if err := urnRows.Scan(&urn); err != nil {
			urnRows.Close()
			return nil, err
		}
		dbURNs[urn] = struct{}{}
	}
	if err := urnRows.Err(); err != nil {
		urnRows.Close()
		return nil, err
	}
	urnRows.Close()

	var failures []string
	if integrity != "ok" {
		failures = append(failures, "SQLite integrity: "+integrity)
	}
	if hasForeignKeyErrors {
		failures = append(failures, "SQLite foreign keys")
	}

	expectedActsOK := manifest.Counts != nil && manifest.Counts.Acts != nil && docCount == *manifest.Counts.Acts
	if !expectedActsOK || !urnSetsEqual(dbURNs, urnIndex.Documents) {
		failures = append(failures, "SQLite document count/references")
	}

	expectedArticlesOK := manifest.Counts != nil && manifest.Counts.Articles != nil && articleCount == *manifest.Counts.Articles
	if !expectedArticlesOK {
		failures = append(failures, "SQLite article count")
	}

	return failures, nil
}

func urnSetsEqual(dbURNs map[string]struct{}, indexDocs map[string]indexDocument) bool {
	if len(dbURNs) != len(indexDocs) {
		return false
	}
	for urn := range dbURNs {
		if _, ok := indexDocs[urn]; !ok {
			return false
		}
	}
	return true
}

func hasReference(refs []indexReference, path *string, urn string) bool {
	for _, ref := range refs {
		if ref.URN == urn && equalStringPtr(ref.Path, path) {
			return true
		}
	}
	return false
}

func equalStringPtr(a, b *string) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

func isRequiredAsset(name string) bool {
	return slices.Contains(requiredAssets, name)
}

func isSafeBasename(name string) bool {
	if name == "" || name == "." || name == ".." {
		return false
	}
	if strings.ContainsAny(name, `/\`) {
		return false
	}
	return filepath.Base(name) == name
}

func pathExists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

func splitLines(s string) []string {
	if s == "" {
		return nil
	}
	var lines []string
	start := 0
	for i := 0; i < len(s); i++ {
		if s[i] == '\r' {
			lines = append(lines, s[start:i])
			if i+1 < len(s) && s[i+1] == '\n' {
				i++
			}
			start = i + 1
		} else if s[i] == '\n' {
			lines = append(lines, s[start:i])
			start = i + 1
		}
	}
	if start < len(s) {
		lines = append(lines, s[start:])
	}
	return lines
}

func hashFilesParallel(paths []string) (map[string]string, error) {
	digests := make(map[string]string, len(paths))
	if len(paths) == 0 {
		return digests, nil
	}
	if len(paths) == 1 {
		d, err := sha256File(paths[0])
		if err != nil {
			return nil, err
		}
		digests[paths[0]] = d
		return digests, nil
	}

	type hashOutcome struct {
		path   string
		digest string
		err    error
	}

	workers := min(maxHashWorkers, len(paths))
	jobs := make(chan int, len(paths))
	outcomes := make([]hashOutcome, len(paths))

	var wg sync.WaitGroup
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			for idx := range jobs {
				p := paths[idx]
				d, err := sha256File(p)
				outcomes[idx] = hashOutcome{path: p, digest: d, err: err}
			}
		}()
	}

	for i := range paths {
		jobs <- i
	}
	close(jobs)
	wg.Wait()

	for _, out := range outcomes {
		if out.err != nil {
			return nil, out.err
		}
		digests[out.path] = out.digest
	}
	return digests, nil
}

func sha256File(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()

	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}
