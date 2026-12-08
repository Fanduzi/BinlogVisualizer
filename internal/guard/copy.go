package guard

import (
	"bufio"
	"fmt"
	"io"
	"strings"
)

// CopyApply streams a verified script to w. It checks the no-commit suffix
// before writing and renames the finish procedure with a per-call nonce.
// The caller runs Verify first. n is the byte length of r.
func CopyApply(w io.Writer, r io.ReadSeeker, n int64) error {
	token, dialect, err := readPublishedSuffix(r, n)
	if err != nil {
		return err
	}
	nonce, err := newApplyNonce()
	if err != nil {
		return err
	}
	if _, err := r.Seek(0, io.SeekStart); err != nil {
		return err
	}
	return rewriteApply(w, io.LimitReader(r, n), token, nonce, dialect)
}

func readPublishedSuffix(r io.ReadSeeker, n int64) (string, Dialect, error) {
	for _, dialect := range []Dialect{DialectMySQL, DialectMariaDB} {
		length := int64(len(publishedSuffix(strings.Repeat("0", 16), dialect)))
		if n < length {
			continue
		}
		if _, err := r.Seek(n-length, io.SeekStart); err != nil {
			return "", 0, err
		}
		tail := make([]byte, length)
		if _, err := io.ReadFull(r, tail); err != nil {
			return "", 0, err
		}
		if token, ok := parsePublishedSuffix(string(tail), dialect); ok {
			return token, dialect, nil
		}
	}
	return "", 0, &VerifyError{Reason: "missing_trailer"}
}

// rewriteApply copies a verified script. The finish procedure payload is
// renamed to procedureName(token)_nonce and the trailer hex is recomputed
// from that payload. Every other payload is copied unchanged. The XA id is
// the token and is not renamed.
func rewriteApply(w io.Writer, r io.Reader, token, nonce string, dialect Dialect) error {
	br := bufio.NewReaderSize(r, 64<<10)
	bw := bufio.NewWriter(w)
	digest := sha256hex(dialect.domain())
	initialized := false
	for {
		line, err := readScriptLine(br)
		if err != nil {
			return err
		}
		if line == dialect.initSQL() {
			initialized = true
		}
		if !initialized && (line == markerExec || line == markerRaw || line == markerTrailer) {
			return fmt.Errorf("guard: apply dialect")
		}
		switch line {
		case markerExec:
			if err := writeScriptLine(bw, line); err != nil {
				return err
			}
			payload, err := copyExecPiece(bw, br, token, nonce, dialect)
			if err != nil {
				return err
			}
			digest = chainStep(digest, payload)
		case markerRaw:
			payload, err := rewriteRawPiece(bw, br, token, nonce, dialect)
			if err != nil {
				return err
			}
			digest = chainStep(digest, payload)
		case markerTrailer:
			if err := writeApplyTrailer(bw, digest, token, nonce, dialect); err != nil {
				return err
			}
			return bw.Flush()
		default:
			if err := writeScriptLine(bw, line); err != nil {
				return err
			}
		}
	}
}

func readScriptLine(br *bufio.Reader) (string, error) {
	s, err := br.ReadString('\n')
	if len(s) == 0 && err != nil {
		return "", err
	}
	if err != nil && err != io.EOF {
		return "", err
	}
	if !strings.HasSuffix(s, "\n") {
		return "", io.ErrUnexpectedEOF
	}
	return strings.TrimSuffix(s, "\n"), nil
}

func writeScriptLine(w io.Writer, line string) error {
	_, err := io.WriteString(w, line+"\n")
	return err
}

func unquoteSQLLine(line string) (string, error) {
	const pfx = "SET @binlogviz_sql = "
	if !strings.HasPrefix(line, pfx) || !strings.HasSuffix(line, ";") {
		return "", fmt.Errorf("guard: apply payload")
	}
	return sqlUnquote(strings.TrimSuffix(strings.TrimPrefix(line, pfx), ";"))
}

func copyExecPiece(w io.Writer, br *bufio.Reader, token, nonce string, dialect Dialect) (string, error) {
	sqlLine, err := readScriptLine(br)
	if err != nil {
		return "", err
	}
	if err := writeScriptLine(w, sqlLine); err != nil {
		return "", err
	}
	payload, err := unquoteSQLLine(sqlLine)
	if err != nil {
		return "", err
	}
	step, err := readScriptLine(br)
	if err != nil {
		return "", err
	}
	if step != digestStepSQL {
		return "", fmt.Errorf("guard: apply digest step")
	}
	if err := writeScriptLine(w, step); err != nil {
		return "", err
	}
	mode, err := readScriptLine(br)
	if err != nil {
		return "", err
	}
	if mode != "SET @binlogviz_mode = 0;" {
		return "", fmt.Errorf("guard: apply exec piece")
	}
	if err := writeScriptLine(w, mode); err != nil {
		return "", err
	}
	call, err := readScriptLine(br)
	if err != nil {
		return "", err
	}
	if _, ok := procedureCallToken(call); !ok || call != "CALL "+procedureName(token)+"();" {
		return "", fmt.Errorf("guard: apply exec piece")
	}
	renamed := "CALL " + procedureName(token) + "_" + nonce + "();"
	if err := writeScriptLine(w, renamed); err != nil {
		return "", err
	}
	if err := copyChecks(w, br, dialect.checkLines(false, payload)); err != nil {
		return "", err
	}
	return payload, nil
}

func rewriteRawPiece(w io.Writer, br *bufio.Reader, token, nonce string, dialect Dialect) (string, error) {
	if err := writeScriptLine(w, markerRaw); err != nil {
		return "", err
	}
	sqlLine, err := readScriptLine(br)
	if err != nil {
		return "", err
	}
	payload, err := unquoteSQLLine(sqlLine)
	if err != nil {
		return "", err
	}
	step, err := readScriptLine(br)
	if err != nil {
		return "", err
	}
	if step != digestStepSQL {
		return "", fmt.Errorf("guard: apply digest step")
	}
	name := procedureName(token)
	rewritten := payload
	if strings.Contains(payload, name) {
		rewritten = strings.ReplaceAll(payload, name, name+"_"+nonce)
	}
	if rewritten != payload {
		if err := writeScriptLine(w, "SET @binlogviz_sql = "+payloadQuote(rewritten)+";"); err != nil {
			return "", err
		}
	} else if err := writeScriptLine(w, sqlLine); err != nil {
		return "", err
	}
	if err := writeScriptLine(w, step); err != nil {
		return "", err
	}
	if rewritten != payload {
		if _, err := io.WriteString(w, rewritten); err != nil {
			return "", err
		}
		if !strings.HasSuffix(rewritten, "\n") {
			if _, err := io.WriteString(w, "\n"); err != nil {
				return "", err
			}
		}
		if _, err := io.CopyN(io.Discard, br, int64(len(payload))); err != nil {
			return "", err
		}
		if err := copyRawBreak(io.Discard, br, payload); err != nil {
			return "", err
		}
	} else {
		if _, err := io.CopyN(w, br, int64(len(payload))); err != nil {
			return "", err
		}
		if err := copyRawBreak(w, br, payload); err != nil {
			return "", err
		}
	}
	if err := copyChecks(w, br, dialect.checkLines(true, "")); err != nil {
		return "", err
	}
	return rewritten, nil
}

func copyChecks(w io.Writer, br *bufio.Reader, lines []string) error {
	for _, want := range lines {
		line, err := readScriptLine(br)
		if err != nil || line != want {
			return fmt.Errorf("guard: apply piece")
		}
		if err := writeScriptLine(w, line); err != nil {
			return err
		}
	}
	return nil
}

// copyRawBreak copies the line break that writeRaw adds after a payload
// that does not itself end in a newline. That break is not part of the digest.
func copyRawBreak(w io.Writer, br *bufio.Reader, payload string) error {
	if strings.HasSuffix(payload, "\n") {
		return nil
	}
	b, err := br.ReadByte()
	if err != nil || b != '\n' {
		return fmt.Errorf("guard: apply raw piece")
	}
	_, err = w.Write([]byte{'\n'})
	return err
}

func writeApplyTrailer(w io.Writer, digest, token, nonce string, dialect Dialect) error {
	final := chainStep(digest, trailerMark)
	sealed := "SET @binlogviz_sealed = IF(@binlogviz_digest = '" + final + "' AND NOT (@binlogviz_bad <=> 1), 1, 0);"
	for _, line := range []string{markerTrailer, trailerStepSQL, sealed} {
		if err := writeScriptLine(w, line); err != nil {
			return err
		}
	}
	_, err := io.WriteString(w, finishBody(procedureName(token)+"_"+nonce, 1, dialect))
	return err
}

// payloadQuote is safe for the client to parse before the script has changed
// sql_mode. A value with no backslash, newline, or NUL uses doubled quotes,
// which MySQL accepts with NO_BACKSLASH_ESCAPES on or off. Anything else uses
// backslash escapes and must run after the script has removed that mode.
func payloadQuote(s string) string {
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '\\', '\n', '\r', 0:
			return sqlQuote(s)
		}
	}
	var b strings.Builder
	b.Grow(len(s) + 2)
	b.WriteByte('\'')
	for i := 0; i < len(s); i++ {
		if s[i] == '\'' {
			b.WriteByte('\'')
		}
		b.WriteByte(s[i])
	}
	b.WriteByte('\'')
	return b.String()
}

func sqlUnquote(lit string) (string, error) {
	if len(lit) < 2 || lit[0] != '\'' || lit[len(lit)-1] != '\'' {
		return "", fmt.Errorf("guard: bad string")
	}
	var b strings.Builder
	for i := 1; i < len(lit)-1; i++ {
		if lit[i] == '\'' && i+1 < len(lit)-1 && lit[i+1] == '\'' {
			b.WriteByte('\'')
			i++
			continue
		}
		if lit[i] != '\\' {
			b.WriteByte(lit[i])
			continue
		}
		if i+1 >= len(lit)-1 {
			return "", fmt.Errorf("guard: bad escape")
		}
		i++
		switch lit[i] {
		case '\\', '\'', '"':
			b.WriteByte(lit[i])
		case 'n':
			b.WriteByte('\n')
		case 'r':
			b.WriteByte('\r')
		case '0':
			b.WriteByte(0)
		default:
			b.WriteByte(lit[i])
		}
	}
	return b.String(), nil
}
