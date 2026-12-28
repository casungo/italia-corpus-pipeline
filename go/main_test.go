package main

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	_ "modernc.org/sqlite"
)

const (
	urnPenale = "urn:nir:stato:regio.decreto:1930-10-19;1398"
	urnLegge  = "urn:nir:stato:legge:1990-08-07;241"
)

// createV1Database creates a corpus.sqlite matching snapshot.py (user_version = 1).
func createV1Database(t *testing.T, path string) {
	t.Helper()
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer db.Close()

	schema := `
		PRAGMA user_version = 1;
		CREATE TABLE documents (
			urn TEXT PRIMARY KEY, codice_redazionale TEXT NOT NULL,
			tipo TEXT, data TEXT, titolo TEXT, stato_atto TEXT,
			valid_from TEXT, valid_to TEXT, path TEXT NOT NULL, text TEXT NOT NULL,
			data_pubblicazione TEXT, fonte TEXT
		);
		CREATE VIRTUAL TABLE documents_fts USING fts5(
			urn UNINDEXED, titolo, text, content='documents'
		);
		CREATE TABLE articles (
			document_urn TEXT NOT NULL REFERENCES documents(urn), anchor TEXT NOT NULL,
			version INTEGER NOT NULL, valid_from TEXT, valid_to TEXT, text TEXT NOT NULL,
			PRIMARY KEY (document_urn, anchor, version)
		);
		CREATE VIRTUAL TABLE articles_fts USING fts5(
			document_urn UNINDEXED, anchor UNINDEXED, version UNINDEXED, text, content='articles'
		);
		CREATE INDEX documents_publication
			ON documents(fonte, data_pubblicazione, codice_redazionale, urn)
			WHERE data_pubblicazione IS NOT NULL;
		CREATE INDEX articles_start ON articles(valid_from) WHERE valid_from IS NOT NULL;
		CREATE INDEX documents_filters ON documents(tipo, data, stato_atto, valid_from, valid_to);
		CREATE INDEX articles_validity ON articles(document_urn, valid_from, valid_to);
	`
	if _, err := db.Exec(schema); err != nil {
		t.Fatalf("create v1 schema: %v", err)
	}

	doc1Text := `<a id="art-575" data-akn-name="article"></a>` + "\n## Art. 575 — Omicidio\nChiunque cagiona la morte di un uomo."
	doc2Text := `<a id="art-1" data-akn-name="article"></a>` + "\n## Art. 1 — Principi\nL'attività amministrativa persegue i fini determinati dalla legge."

	docs := []struct {
		rowid int
		args  []any
	}{
		{
			rowid: 1,
			args: []any{
				1, urnPenale, "030U1398", "Regio Decreto", "1930-10-19",
				"Codice penale", "vigente", "1931-07-01", nil,
				"atti/030U1398.md", doc1Text, "1930-10-26", "Normattiva",
			},
		},
		{
			rowid: 2,
			args: []any{
				2, urnLegge, "090G0294", "Legge", "1990-08-07",
				"Nuove norme in materia di procedimento amministrativo", "vigente", "1990-09-02", nil,
				"atti/090G0294.md", doc2Text, "1990-08-18", "Normattiva",
			},
		},
	}

	for _, d := range docs {
		if _, err := db.Exec(
			`INSERT INTO documents(rowid,urn,codice_redazionale,tipo,data,titolo,stato_atto,
				valid_from,valid_to,path,text,data_pubblicazione,fonte)
			VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)`,
			d.args...,
		); err != nil {
			t.Fatalf("insert document %d: %v", d.rowid, err)
		}
		if _, err := db.Exec(
			`INSERT INTO documents_fts(rowid, titolo, text) VALUES (?, ?, ?)`,
			d.rowid, d.args[5], d.args[10],
		); err != nil {
			t.Fatalf("insert documents_fts %d: %v", d.rowid, err)
		}
	}

	articles := []struct {
		rowid int
		args  []any
	}{
		{
			rowid: 1,
			args:  []any{1, urnPenale, "art-575", 1, "1931-07-01", "2000-01-01", "Testo originario omicidio."},
		},
		{
			rowid: 2,
			args:  []any{2, urnPenale, "art-575", 2, "2000-01-01", nil, "Testo vigente omicidio."},
		},
		{
			rowid: 3,
			args:  []any{3, urnLegge, "art-1", 1, "1990-09-02", "2005-03-08", "Principi originali procedimento."},
		},
		{
			rowid: 4,
			args:  []any{4, urnLegge, "art-1", 2, "2005-03-08", nil, "Principi aggiornati procedimento trasparenza."},
		},
	}

	for _, a := range articles {
		if _, err := db.Exec(
			`INSERT INTO articles(rowid,document_urn,anchor,version,valid_from,valid_to,text)
			VALUES (?,?,?,?,?,?,?)`,
			a.args...,
		); err != nil {
			t.Fatalf("insert article %d: %v", a.rowid, err)
		}
		if _, err := db.Exec(
			`INSERT INTO articles_fts(rowid, text) VALUES (?, ?)`,
			a.rowid, a.args[6],
		); err != nil {
			t.Fatalf("insert articles_fts %d: %v", a.rowid, err)
		}
	}
}

// createLegacyDatabase creates a user_version = 0 fallback schema (content-bearing FTS5).
func createLegacyDatabase(t *testing.T, path string) {
	t.Helper()
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatalf("open legacy db: %v", err)
	}
	defer db.Close()

	schema := `
		PRAGMA user_version = 0;
		CREATE TABLE documents (
			urn TEXT PRIMARY KEY, codice_redazionale TEXT NOT NULL,
			tipo TEXT, data TEXT, titolo TEXT, stato_atto TEXT,
			valid_from TEXT, valid_to TEXT, path TEXT NOT NULL, text TEXT NOT NULL,
			extra_col TEXT
		);
		CREATE VIRTUAL TABLE documents_fts USING fts5(urn UNINDEXED, titolo, text);
		CREATE TABLE articles (
			document_urn TEXT NOT NULL REFERENCES documents(urn), anchor TEXT NOT NULL,
			version INTEGER NOT NULL, valid_from TEXT, valid_to TEXT, text TEXT NOT NULL,
			PRIMARY KEY (document_urn, anchor, version)
		);
		CREATE VIRTUAL TABLE articles_fts USING fts5(
			document_urn UNINDEXED, anchor UNINDEXED, version UNINDEXED, text
		);
	`
	if _, err := db.Exec(schema); err != nil {
		t.Fatalf("create legacy schema: %v", err)
	}

	// Insert with mismatched rowids to verify join uses keys rather than rowid.
	if _, err := db.Exec(
		`INSERT INTO documents(rowid,urn,codice_redazionale,tipo,data,titolo,stato_atto,valid_from,valid_to,path,text,extra_col)
		VALUES (10, ?, '090G0294', 'Legge', '1990-08-07', 'Procedimento legacy', 'vigente', '1990-09-02', NULL, 'atti/090G0294.md', 'Testo procedimento legacy.', 'keep')`,
		urnLegge,
	); err != nil {
		t.Fatalf("insert legacy doc: %v", err)
	}
	if _, err := db.Exec(
		`INSERT INTO documents_fts(rowid, urn, titolo, text) VALUES (99, ?, 'Procedimento legacy', 'Testo procedimento legacy.')`,
		urnLegge,
	); err != nil {
		t.Fatalf("insert legacy doc fts: %v", err)
	}
	if _, err := db.Exec(
		`INSERT INTO articles(rowid, document_urn, anchor, version, valid_from, valid_to, text)
		VALUES (20, ?, 'art-1', 1, '1990-09-02', NULL, 'Articolo legacy trasparenza.')`,
		urnLegge,
	); err != nil {
		t.Fatalf("insert legacy article: %v", err)
	}
	if _, err := db.Exec(
		`INSERT INTO articles_fts(rowid, document_urn, anchor, version, text)
		VALUES (77, ?, 'art-1', 1, 'Articolo legacy trasparenza.')`,
		urnLegge,
	); err != nil {
		t.Fatalf("insert legacy article fts: %v", err)
	}
}

func runCLI(args ...string) (int, string, string) {
	var stdout, stderr bytes.Buffer
	code := run(args, &stdout, &stderr)
	return code, stdout.String(), stderr.String()
}

func TestGetCommands(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "corpus.sqlite")
	createV1Database(t, dbPath)

	t.Run("full doc plain", func(t *testing.T) {
		code, out, errOut := runCLI("get", "--urn", urnPenale, "--database", dbPath)
		if code != 0 || errOut != "" {
			t.Fatalf("unexpected result: code=%d stderr=%q", code, errOut)
		}
		if !strings.Contains(out, "Chiunque cagiona la morte") || !strings.Contains(out, `<a id="art-575"`) {
			t.Fatalf("unexpected plain output: %q", out)
		}
	})

	t.Run("full doc JSON stable fields and unescaped HTML", func(t *testing.T) {
		code, out, errOut := runCLI("get", "--urn", urnPenale, "--database", dbPath, "--json")
		if code != 0 || errOut != "" {
			t.Fatalf("unexpected result: code=%d stderr=%q", code, errOut)
		}
		if strings.Contains(out, `\u003c`) {
			t.Fatalf("JSON escaped HTML characters: %s", out)
		}
		var doc map[string]any
		if err := json.Unmarshal([]byte(out), &doc); err != nil {
			t.Fatalf("invalid json: %v", err)
		}
		if doc["urn"] != urnPenale || doc["codice_redazionale"] != "030U1398" {
			t.Fatalf("unexpected doc fields: %#v", doc)
		}
		if _, hasFonte := doc["fonte"]; hasFonte {
			t.Fatalf("user_version=1 JSON should not expose fonte: %#v", doc)
		}
		if _, hasPub := doc["data_pubblicazione"]; hasPub {
			t.Fatalf("user_version=1 JSON should not expose data_pubblicazione: %#v", doc)
		}
		if len(doc) != 10 {
			t.Fatalf("expected 10 document fields, got %d: %#v", len(doc), doc)
		}
	})

	t.Run("top-level --json flag", func(t *testing.T) {
		code, out, errOut := runCLI("--json", "get", "--urn", urnPenale, "--database", dbPath)
		if code != 0 || errOut != "" {
			t.Fatalf("unexpected result: code=%d stderr=%q", code, errOut)
		}
		var doc map[string]any
		if err := json.Unmarshal([]byte(out), &doc); err != nil {
			t.Fatalf("invalid json: %v", err)
		}
		if doc["urn"] != urnPenale {
			t.Fatalf("unexpected urn: %v", doc["urn"])
		}
	})

	t.Run("article latest version", func(t *testing.T) {
		code, out, errOut := runCLI("get", "--urn", urnPenale, "--article", "art-575", "--database", dbPath)
		if code != 0 || errOut != "" {
			t.Fatalf("unexpected result: code=%d stderr=%q", code, errOut)
		}
		if strings.TrimSpace(out) != "Testo vigente omicidio." {
			t.Fatalf("expected latest article text, got %q", out)
		}
	})

	t.Run("article vigente-al date boundaries", func(t *testing.T) {
		cases := []struct {
			date     string
			wantCode int
			wantText string
			wantVer  float64
		}{
			{"1931-06-30", 1, "", 0},
			{"1931-07-01", 0, "Testo originario omicidio.", 1},
			{"1999-12-31", 0, "Testo originario omicidio.", 1},
			{"2000-01-01", 0, "Testo vigente omicidio.", 2},
			{"2026-05-01", 0, "Testo vigente omicidio.", 2},
		}
		for _, tc := range cases {
			code, out, errOut := runCLI(
				"get", "--urn", urnPenale, "--article", "art-575",
				"--vigente-al", tc.date, "--database", dbPath, "--json",
			)
			if code != tc.wantCode || errOut != "" {
				t.Fatalf("date=%s: got code=%d stderr=%q, want code=%d", tc.date, code, errOut, tc.wantCode)
			}
			if tc.wantCode == 0 {
				var row map[string]any
				if err := json.Unmarshal([]byte(out), &row); err != nil {
					t.Fatalf("date=%s: invalid json: %v", tc.date, err)
				}
				if row["text"] != tc.wantText || row["version"] != tc.wantVer {
					t.Fatalf("date=%s: got %#v, want text=%q version=%v", tc.date, row, tc.wantText, tc.wantVer)
				}
			}
		}
	})

	t.Run("vigente-al without article errors", func(t *testing.T) {
		code, _, errOut := runCLI("get", "--urn", urnPenale, "--vigente-al", "2020-01-01", "--database", dbPath)
		if code != 2 || !strings.Contains(errOut, "--vigente-al richiede --article") {
			t.Fatalf("got code=%d stderr=%q", code, errOut)
		}
	})

	t.Run("invalid vigente-al date", func(t *testing.T) {
		for _, bad := range []string{"2023-02-29", "2020-1-01", "not-a-date"} {
			code, _, errOut := runCLI("get", "--urn", urnPenale, "--article", "art-575", "--vigente-al", bad, "--database", dbPath)
			if code != 2 || !strings.Contains(errOut, "vigente-al must be YYYY-MM-DD") {
				t.Fatalf("bad date %q: got code=%d stderr=%q", bad, code, errOut)
			}
		}
	})

	t.Run("not found returns exit 1", func(t *testing.T) {
		code, out, errOut := runCLI("get", "--urn", "urn:nir:stato:legge:1900-01-01;999", "--database", dbPath)
		if code != 1 || out != "" || errOut != "" {
			t.Fatalf("got code=%d stdout=%q stderr=%q", code, out, errOut)
		}
	})

	t.Run("missing database returns exit 2", func(t *testing.T) {
		code, _, errOut := runCLI("get", "--urn", urnPenale, "--database", filepath.Join(t.TempDir(), "missing.sqlite"))
		if code != 2 || !strings.Contains(errOut, "database not found") {
			t.Fatalf("got code=%d stderr=%q", code, errOut)
		}
	})
}

func TestSearchCommands(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "corpus.sqlite")
	createV1Database(t, dbPath)

	t.Run("plain search with positional query before flags", func(t *testing.T) {
		code, out, errOut := runCLI("search", "omicidio", "--database", dbPath)
		if code != 0 || errOut != "" {
			t.Fatalf("code=%d stderr=%q", code, errOut)
		}
		want := urnPenale + "\nCodice penale\n"
		if out != want {
			t.Fatalf("got %q, want %q", out, want)
		}
	})

	t.Run("JSON search and limit", func(t *testing.T) {
		code, out, errOut := runCLI("search", "omicidio OR procedimento", "--limit", "1", "--database", dbPath, "--json")
		if code != 0 || errOut != "" {
			t.Fatalf("code=%d stderr=%q", code, errOut)
		}
		var rows []map[string]any
		if err := json.Unmarshal([]byte(out), &rows); err != nil {
			t.Fatalf("invalid json: %v", err)
		}
		if len(rows) != 1 {
			t.Fatalf("expected 1 result due to --limit 1, got %d", len(rows))
		}
		if len(rows[0]) != 10 {
			t.Fatalf("expected 10 fields on v1 schema, got %d", len(rows[0]))
		}
	})

	t.Run("vigente-al search filters by article validity", func(t *testing.T) {
		// "trasparenza" only appears in art-1 v2 starting 2005-03-08.
		code, _, errOut := runCLI("search", "trasparenza", "--vigente-al", "2000-01-01", "--database", dbPath)
		if code != 1 || errOut != "" {
			t.Fatalf("expected exit 1 before 2005-03-08, got code=%d stderr=%q", code, errOut)
		}
		code, out, errOut := runCLI("search", "trasparenza", "--vigente-al", "2005-03-08", "--database", dbPath)
		if code != 0 || errOut != "" {
			t.Fatalf("expected exit 0 on 2005-03-08, got code=%d stderr=%q", code, errOut)
		}
		if !strings.Contains(out, urnLegge) {
			t.Fatalf("unexpected output: %q", out)
		}
	})

	t.Run("vigente-al before all dated articles still rejects invalid FTS5 syntax", func(t *testing.T) {
		code, _, errOut := runCLI("search", `"unclosed`, "--vigente-al", "1900-01-01", "--database", dbPath)
		if code != 2 || errOut == "" {
			t.Fatalf("expected exit 2 on invalid FTS5 syntax, got code=%d stderr=%q", code, errOut)
		}
		code, _, errOut = runCLI("search", "omicidio", "--vigente-al", "1900-01-01", "--database", dbPath)
		if code != 1 || errOut != "" {
			t.Fatalf("expected exit 1 for valid query before all dated articles, got code=%d stderr=%q", code, errOut)
		}
	})

	t.Run("invalid FTS5 syntax returns exit 2", func(t *testing.T) {
		code, _, errOut := runCLI("search", `"unclosed`, "--database", dbPath)
		if code != 2 || errOut == "" {
			t.Fatalf("expected exit 2, got code=%d stderr=%q", code, errOut)
		}
	})

	t.Run("no matches returns exit 1", func(t *testing.T) {
		code, out, errOut := runCLI("search", "nonexistenttermxyz", "--database", dbPath)
		if code != 1 || out != "" || errOut != "" {
			t.Fatalf("got code=%d stdout=%q stderr=%q", code, out, errOut)
		}
	})

	t.Run("fallback schema user_version 0", func(t *testing.T) {
		legacyPath := filepath.Join(t.TempDir(), "legacy.sqlite")
		createLegacyDatabase(t, legacyPath)

		code, out, errOut := runCLI("search", "procedimento", "--database", legacyPath, "--json")
		if code != 0 || errOut != "" {
			t.Fatalf("legacy search failed: code=%d stderr=%q", code, errOut)
		}
		var rows []map[string]any
		if err := json.Unmarshal([]byte(out), &rows); err != nil {
			t.Fatalf("invalid json: %v", err)
		}
		if len(rows) != 1 || rows[0]["extra_col"] != "keep" {
			t.Fatalf("expected d.* columns on fallback schema, got %#v", rows)
		}

		code, out, errOut = runCLI("search", "trasparenza", "--vigente-al", "2020-01-01", "--database", legacyPath)
		if code != 0 || errOut != "" || !strings.Contains(out, urnLegge) {
			t.Fatalf("legacy vigente-al search failed: code=%d out=%q stderr=%q", code, out, errOut)
		}
	})
}

func writeValidSnapshot(t *testing.T, dir string) {
	t.Helper()
	dbPath := filepath.Join(dir, "corpus.sqlite")
	createV1Database(t, dbPath)

	manifest := map[string]any{
		"schema_version": 4,
		"counts": map[string]any{
			"acts":     2,
			"articles": 4,
		},
	}
	writeJSONFile(t, filepath.Join(dir, "manifest.json"), manifest)

	urnIndex := map[string]any{
		"schema_version": 4,
		"documents": map[string]any{
			urnPenale: map[string]any{"path": "atti/030U1398.md", "codice_redazionale": "030U1398"},
			urnLegge:  map[string]any{"path": "atti/090G0294.md", "codice_redazionale": "090G0294"},
		},
		"by_codice_redazionale": map[string]any{
			"030U1398": []map[string]any{{"path": "atti/030U1398.md", "urn": urnPenale}},
			"090G0294": []map[string]any{{"path": "atti/090G0294.md", "urn": urnLegge}},
		},
	}
	writeJSONFile(t, filepath.Join(dir, "urn-index.json"), urnIndex)

	writeChecksums(t, dir, requiredAssets)
}

func writeJSONFile(t *testing.T, path string, value any) {
	t.Helper()
	data, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		t.Fatalf("marshal %s: %v", path, err)
	}
	if err := os.WriteFile(path, append(data, '\n'), 0o644); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

func writeChecksums(t *testing.T, dir string, names []string) {
	t.Helper()
	var buf strings.Builder
	for _, name := range names {
		d, err := sha256File(filepath.Join(dir, name))
		if err != nil {
			t.Fatalf("hash %s: %v", name, err)
		}
		fmt.Fprintf(&buf, "%s  %s\n", d, name)
	}
	if err := os.WriteFile(filepath.Join(dir, "SHA256SUMS"), []byte(buf.String()), 0o644); err != nil {
		t.Fatalf("write SHA256SUMS: %v", err)
	}
}

func parseVerifyOutput(t *testing.T, out string) verifyResult {
	t.Helper()
	var res verifyResult
	if err := json.Unmarshal([]byte(out), &res); err != nil {
		t.Fatalf("invalid verify json %q: %v", out, err)
	}
	return res
}

func TestVerifyCommands(t *testing.T) {
	t.Run("valid directory", func(t *testing.T) {
		dir := t.TempDir()
		writeValidSnapshot(t, dir)

		code, out, errOut := runCLI("verify", dir)
		if code != 0 || errOut != "" {
			t.Fatalf("code=%d out=%s stderr=%q", code, out, errOut)
		}
		res := parseVerifyOutput(t, out)
		if !res.OK || len(res.Failures) != 0 {
			t.Fatalf("expected ok=true failures=[], got %#v", res)
		}
	})

	t.Run("checksum mismatch", func(t *testing.T) {
		dir := t.TempDir()
		writeValidSnapshot(t, dir)
		// Corrupt SHA256SUMS digest for manifest.json.
		raw, err := os.ReadFile(filepath.Join(dir, "SHA256SUMS"))
		if err != nil {
			t.Fatal(err)
		}
		lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
		for i, l := range lines {
			if strings.HasSuffix(l, "  manifest.json") {
				lines[i] = strings.Repeat("0", 64) + "  manifest.json"
			}
		}
		if err := os.WriteFile(filepath.Join(dir, "SHA256SUMS"), []byte(strings.Join(lines, "\n")+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}

		code, out, _ := runCLI("verify", dir)
		if code != 1 {
			t.Fatalf("expected exit 1, got %d", code)
		}
		res := parseVerifyOutput(t, out)
		if res.OK || !slices.Contains(res.Failures, "checksum: manifest.json") {
			t.Fatalf("expected checksum mismatch failure, got %#v", res)
		}
	})

	t.Run("missing required asset", func(t *testing.T) {
		dir := t.TempDir()
		writeValidSnapshot(t, dir)
		if err := os.Remove(filepath.Join(dir, "corpus.sqlite")); err != nil {
			t.Fatal(err)
		}

		code, out, _ := runCLI("verify", dir)
		if code != 1 {
			t.Fatalf("expected exit 1, got %d", code)
		}
		res := parseVerifyOutput(t, out)
		if !slices.Contains(res.Failures, "checksum: corpus.sqlite") ||
			!slices.Contains(res.Failures, "corpus.sqlite missing") {
			t.Fatalf("expected missing asset failures, got %#v", res)
		}
	})

	t.Run("malformed checksum line and traversal", func(t *testing.T) {
		dir := t.TempDir()
		writeValidSnapshot(t, dir)
		sumsPath := filepath.Join(dir, "SHA256SUMS")
		raw, err := os.ReadFile(sumsPath)
		if err != nil {
			t.Fatal(err)
		}
		badLine := "not-a-valid-line"
		travLine := strings.Repeat("a", 64) + "  ../escape.txt"
		if err := os.WriteFile(sumsPath, append(raw, []byte(badLine+"\n"+travLine+"\n")...), 0o644); err != nil {
			t.Fatal(err)
		}

		code, out, _ := runCLI("verify", dir)
		if code != 1 {
			t.Fatalf("expected exit 1, got %d", code)
		}
		res := parseVerifyOutput(t, out)
		if !slices.Contains(res.Failures, "malformed checksum line: "+badLine) ||
			!slices.Contains(res.Failures, "malformed checksum line: "+travLine) {
			t.Fatalf("expected malformed checksum failures, got %#v", res)
		}
	})

	t.Run("bad manifest and urn-index schema versions", func(t *testing.T) {
		dir := t.TempDir()
		writeValidSnapshot(t, dir)

		writeJSONFile(t, filepath.Join(dir, "manifest.json"), map[string]any{
			"schema_version": 3,
			"counts":         map[string]any{"acts": 2, "articles": 4},
		})
		writeJSONFile(t, filepath.Join(dir, "urn-index.json"), map[string]any{
			"schema_version": 3,
			"documents": map[string]any{
				urnPenale: map[string]any{"path": "atti/030U1398.md", "codice_redazionale": "030U1398"},
				urnLegge:  map[string]any{"path": "atti/090G0294.md", "codice_redazionale": "090G0294"},
			},
			"by_codice_redazionale": map[string]any{
				"030U1398": []map[string]any{{"path": "atti/030U1398.md", "urn": urnPenale}},
				"090G0294": []map[string]any{{"path": "atti/090G0294.md", "urn": urnLegge}},
			},
		})
		writeChecksums(t, dir, requiredAssets)

		code, out, _ := runCLI("verify", dir)
		if code != 1 {
			t.Fatalf("expected exit 1, got %d", code)
		}
		res := parseVerifyOutput(t, out)
		if !slices.Contains(res.Failures, "manifest schema") ||
			!slices.Contains(res.Failures, "urn index schema") {
			t.Fatalf("expected schema failures, got %#v", res)
		}
	})

	t.Run("broken by_codice_redazionale reference", func(t *testing.T) {
		dir := t.TempDir()
		writeValidSnapshot(t, dir)

		writeJSONFile(t, filepath.Join(dir, "urn-index.json"), map[string]any{
			"schema_version": 4,
			"documents": map[string]any{
				urnPenale: map[string]any{"path": "atti/030U1398.md", "codice_redazionale": "030U1398"},
				urnLegge:  map[string]any{"path": "atti/090G0294.md", "codice_redazionale": "090G0294"},
			},
			"by_codice_redazionale": map[string]any{
				"030U1398": []map[string]any{{"path": "atti/030U1398.md", "urn": urnPenale}},
				"090G0294": []map[string]any{},
			},
		})
		writeChecksums(t, dir, requiredAssets)

		code, out, _ := runCLI("verify", dir)
		if code != 1 {
			t.Fatalf("expected exit 1, got %d", code)
		}
		res := parseVerifyOutput(t, out)
		if !slices.Contains(res.Failures, "index reference: "+urnLegge) {
			t.Fatalf("expected index reference failure, got %#v", res)
		}
	})

	t.Run("SQLite doc and article count mismatch", func(t *testing.T) {
		dir := t.TempDir()
		writeValidSnapshot(t, dir)

		writeJSONFile(t, filepath.Join(dir, "manifest.json"), map[string]any{
			"schema_version": 4,
			"counts":         map[string]any{"acts": 99, "articles": 99},
		})
		writeChecksums(t, dir, requiredAssets)

		code, out, _ := runCLI("verify", dir)
		if code != 1 {
			t.Fatalf("expected exit 1, got %d", code)
		}
		res := parseVerifyOutput(t, out)
		if !slices.Contains(res.Failures, "SQLite document count/references") ||
			!slices.Contains(res.Failures, "SQLite article count") {
			t.Fatalf("expected SQLite count failures, got %#v", res)
		}
	})

	t.Run("SQLite URN set mismatch", func(t *testing.T) {
		dir := t.TempDir()
		writeValidSnapshot(t, dir)

		otherURN := "urn:nir:stato:legge:1999-01-01;1"
		writeJSONFile(t, filepath.Join(dir, "urn-index.json"), map[string]any{
			"schema_version": 4,
			"documents": map[string]any{
				urnPenale: map[string]any{"path": "atti/030U1398.md", "codice_redazionale": "030U1398"},
				otherURN:  map[string]any{"path": "atti/099G0001.md", "codice_redazionale": "099G0001"},
			},
			"by_codice_redazionale": map[string]any{
				"030U1398": []map[string]any{{"path": "atti/030U1398.md", "urn": urnPenale}},
				"099G0001": []map[string]any{{"path": "atti/099G0001.md", "urn": otherURN}},
			},
		})
		writeChecksums(t, dir, requiredAssets)

		code, out, _ := runCLI("verify", dir)
		if code != 1 {
			t.Fatalf("expected exit 1, got %d", code)
		}
		res := parseVerifyOutput(t, out)
		if !slices.Contains(res.Failures, "SQLite document count/references") {
			t.Fatalf("expected SQLite URN mismatch failure, got %#v", res)
		}
	})

	t.Run("SQLite foreign key violation", func(t *testing.T) {
		dir := t.TempDir()
		writeValidSnapshot(t, dir)

		db, err := sql.Open("sqlite", filepath.Join(dir, "corpus.sqlite"))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(
			`INSERT INTO articles(document_urn, anchor, version, valid_from, valid_to, text)
			VALUES ('urn:nir:stato:legge:1800-01-01;0', 'art-1', 1, '1800-01-01', NULL, 'Orphan')`,
		); err != nil {
			db.Close()
			t.Fatal(err)
		}
		db.Close()
		writeChecksums(t, dir, requiredAssets)

		code, out, _ := runCLI("verify", dir)
		if code != 1 {
			t.Fatalf("expected exit 1, got %d", code)
		}
		res := parseVerifyOutput(t, out)
		if !slices.Contains(res.Failures, "SQLite foreign keys") {
			t.Fatalf("expected SQLite foreign keys failure, got %#v", res)
		}
	})
}
