package main

import (
	"database/sql"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	_ "modernc.org/sqlite"
)

const documentFields = "d.urn, d.codice_redazionale, d.tipo, d.data, d.titolo, d.stato_atto, " +
	"d.valid_from, d.valid_to, d.path, d.text"

type getOptions struct {
	urn       string
	article   string
	vigenteAl string
	database  string
	asJSON    bool
}

type searchOptions struct {
	query     string
	vigenteAl string
	limit     int
	database  string
	asJSON    bool
}

func isValidISODate(value string) bool {
	if len(value) != 10 {
		return false
	}
	t, err := time.Parse("2006-01-02", value)
	if err != nil {
		return false
	}
	return t.Format("2006-01-02") == value
}

func isRegularFile(path string) bool {
	info, err := os.Stat(path)
	return err == nil && info.Mode().IsRegular()
}

func openDatabase(path string) (*sql.DB, error) {
	if !isRegularFile(path) {
		return nil, fmt.Errorf("database not found: %s; run `italia-corpus download`", path)
	}
	return sql.Open("sqlite", path)
}

func pragmaUserVersion(db *sql.DB) (int, error) {
	var version int
	if err := db.QueryRow("PRAGMA user_version").Scan(&version); err != nil {
		return 0, err
	}
	return version, nil
}

func scanRows(rows *sql.Rows) ([]map[string]any, error) {
	cols, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	results := make([]map[string]any, 0)
	for rows.Next() {
		raw := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range raw {
			ptrs[i] = &raw[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return nil, err
		}
		record := make(map[string]any, len(cols))
		for i, col := range cols {
			if b, ok := raw[i].([]byte); ok {
				record[col] = string(b)
			} else {
				record[col] = raw[i]
			}
		}
		results = append(results, record)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return results, nil
}

func stringValue(v any) string {
	if v == nil {
		return ""
	}
	if s, ok := v.(string); ok {
		return s
	}
	return fmt.Sprint(v)
}

func runGet(opts getOptions, stdout io.Writer) (int, error) {
	if opts.vigenteAl != "" {
		if opts.article == "" {
			return 2, errors.New("--vigente-al richiede --article: il testo completo può contenere versioni diverse")
		}
		if !isValidISODate(opts.vigenteAl) {
			return 2, errors.New("vigente-al must be YYYY-MM-DD")
		}
	}

	db, err := openDatabase(opts.database)
	if err != nil {
		return 2, err
	}
	defer db.Close()

	var (
		query string
		args  []any
	)
	if opts.article != "" {
		query = "SELECT * FROM articles WHERE document_urn = ? AND anchor = ?"
		args = []any{opts.urn, opts.article}
		if opts.vigenteAl != "" {
			query += " AND valid_from <= ? AND (valid_to IS NULL OR valid_to > ?)"
			args = append(args, opts.vigenteAl, opts.vigenteAl)
		}
		query += " ORDER BY COALESCE(valid_from, '') DESC, version DESC LIMIT 1"
	} else {
		userVersion, err := pragmaUserVersion(db)
		if err != nil {
			return 2, err
		}
		fields := "d.*"
		if userVersion == 1 {
			fields = documentFields
		}
		query = fmt.Sprintf("SELECT %s FROM documents d WHERE d.urn = ?", fields)
		args = []any{opts.urn}
	}

	rows, err := db.Query(query, args...)
	if err != nil {
		return 2, err
	}
	defer rows.Close()

	records, err := scanRows(rows)
	if err != nil {
		return 2, err
	}
	if len(records) == 0 {
		return 1, nil
	}

	if opts.asJSON {
		if err := writeJSON(stdout, records[0]); err != nil {
			return 2, err
		}
		return 0, nil
	}
	if _, err := fmt.Fprintln(stdout, stringValue(records[0]["text"])); err != nil {
		return 2, err
	}
	return 0, nil
}

func runSearch(opts searchOptions, stdout io.Writer) (int, error) {
	if opts.vigenteAl != "" && !isValidISODate(opts.vigenteAl) {
		return 2, errors.New("vigente-al must be YYYY-MM-DD")
	}

	db, err := openDatabase(opts.database)
	if err != nil {
		return 2, err
	}
	defer db.Close()

	userVersion, err := pragmaUserVersion(db)
	if err != nil {
		return 2, err
	}
	sharedRowids := userVersion == 1

	fields := "d.urn, d.titolo"
	if opts.asJSON {
		if sharedRowids {
			fields = documentFields
		} else {
			fields = "d.*"
		}
	}

	var (
		query string
		args  []any
	)
	if opts.vigenteAl != "" {
		if sharedRowids {
			var probe int
			err := db.QueryRow(
				"SELECT 1 FROM articles WHERE valid_from<=? LIMIT 1", opts.vigenteAl,
			).Scan(&probe)
			if errors.Is(err, sql.ErrNoRows) {
				// Even snapshots without dated articles must reject invalid FTS syntax.
				ftsRows, ftsErr := db.Query(
					"SELECT rowid FROM articles_fts WHERE articles_fts MATCH ? LIMIT 1", opts.query,
				)
				if ftsErr != nil {
					return 2, ftsErr
				}
				ftsRows.Close()
				return 1, nil
			}
			if err != nil {
				return 2, err
			}
		}
		join := "a.document_urn=f.document_urn AND a.anchor=f.anchor AND a.version=f.version"
		if sharedRowids {
			join = "a.rowid=f.rowid"
		}
		query = fmt.Sprintf(`
			SELECT %s FROM documents d WHERE d.urn IN (
				SELECT a.document_urn FROM articles_fts f JOIN articles a ON %s
				WHERE articles_fts MATCH ?
					AND a.valid_from<=? AND (a.valid_to IS NULL OR a.valid_to>?)
			) ORDER BY d.urn LIMIT ?
		`, fields, join)
		args = []any{opts.query, opts.vigenteAl, opts.vigenteAl, opts.limit}
	} else {
		join := "d.urn=f.urn"
		if sharedRowids {
			join = "d.rowid=f.rowid"
		}
		query = fmt.Sprintf(`
			SELECT %s FROM documents_fts f JOIN documents d ON %s
			WHERE documents_fts MATCH ? ORDER BY rank LIMIT ?
		`, fields, join)
		args = []any{opts.query, opts.limit}
	}

	rows, err := db.Query(query, args...)
	if err != nil {
		return 2, err
	}
	defer rows.Close()

	records, err := scanRows(rows)
	if err != nil {
		return 2, err
	}
	if len(records) == 0 {
		return 1, nil
	}

	if opts.asJSON {
		if err := writeJSON(stdout, records); err != nil {
			return 2, err
		}
		return 0, nil
	}

	parts := make([]string, len(records))
	for i, r := range records {
		parts[i] = fmt.Sprintf("%s\n%s", stringValue(r["urn"]), stringValue(r["titolo"]))
	}
	if _, err := fmt.Fprintln(stdout, strings.Join(parts, "\n\n")); err != nil {
		return 2, err
	}
	return 0, nil
}
