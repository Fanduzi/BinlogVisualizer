package guard

import (
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"strings"
)

// Verify recomputes the apply digest from r. It reads the script once
// and does not buffer it. It does not connect to MySQL.
func Verify(r io.Reader) (Result, error) {
	return verifyStream(r)
}

func verifyStream(r io.Reader) (Result, error) {
	p := &scrReader{br: bufio.NewReaderSize(r, 64<<10), armed: true}
	found, err := p.seekInit()
	if err != nil {
		return Result{}, err
	}
	if !found {
		if err := p.drain(); err != nil {
			return Result{}, err
		}
		if p.hint {
			return Result{}, &VerifyError{Reason: "truncated"}
		}
		return Result{}, &VerifyError{Reason: "not_flashback"}
	}
	p.armed = false
	p.carry = ""
	digest := sha256hex(p.dialect.domain())
	n := 0
	for {
		if err := p.skipGaps(); err != nil {
			return Result{}, err
		}
		if !p.lined {
			return Result{}, &VerifyError{Reason: "missing_trailer"}
		}
		ok, err := p.hasLine(markerTrailer)
		if err != nil {
			return Result{}, err
		}
		if ok {
			hexDigest, err := p.trailer()
			if err != nil {
				return Result{}, err
			}
			ok, err = p.hasLine(noCommitSQL)
			if err != nil {
				return Result{}, err
			}
			if !ok {
				return Result{}, &VerifyError{Reason: "missing_trailer"}
			}
			if err := p.fill(); err != nil {
				return Result{}, err
			}
			if p.lined {
				return Result{}, &VerifyError{Reason: "appended"}
			}
			got := chainStep(digest, trailerMark)
			if got != hexDigest {
				return Result{}, &VerifyError{Reason: "digest_mismatch"}
			}
			return Result{Statements: n, Digest: got}, nil
		}
		ok, err = p.hasLine(markerExec)
		if err != nil {
			return Result{}, err
		}
		if ok {
			payload, err := p.execPiece()
			if err != nil {
				return Result{}, err
			}
			digest = chainStep(digest, payload)
			n++
			continue
		}
		ok, err = p.hasLine(markerRaw)
		if err != nil {
			return Result{}, err
		}
		if ok {
			payload, err := p.rawPiece()
			if err != nil {
				return Result{}, err
			}
			digest = chainStep(digest, payload)
			n++
			continue
		}
		return Result{}, &VerifyError{Reason: "appended"}
	}
}

func chainStep(prev, payload string) string {
	h := sha256.New()
	_, _ = io.WriteString(h, prev)
	_, _ = io.WriteString(h, payload)
	return hex.EncodeToString(h.Sum(nil))
}

// scrReader walks a script forward. armed notes a few marker strings until
// the digest init line is found, so a non-script is not buffered to decide
// truncated versus not_flashback.
type scrReader struct {
	br      *bufio.Reader
	line    string
	eol     bool
	lined   bool
	eof     bool
	readErr error
	armed   bool
	hint    bool
	carry   string
	dialect Dialect
	token   string
}

func (p *scrReader) matchToken(tok string) bool {
	if p.token == "" {
		p.token = tok
		return true
	}
	return p.token == tok
}

func (p *scrReader) note(s string) {
	if !p.armed || p.hint || s == "" {
		return
	}
	const keep = 32
	head := s
	if len(head) > keep {
		head = s[:keep]
	}
	buf := p.carry + head
	for _, n := range []string{"binlogviz-digest", markerExec, "-- flashback reverses"} {
		if strings.Contains(s, n) || strings.Contains(buf, n) {
			p.hint = true
			p.carry = ""
			return
		}
	}
	if len(s) >= keep {
		p.carry = s[len(s)-keep:]
		return
	}
	buf = p.carry + s
	if len(buf) > keep {
		p.carry = buf[len(buf)-keep:]
	} else {
		p.carry = buf
	}
}

func (p *scrReader) readRaw() (string, error) {
	if p.readErr != nil {
		return "", p.readErr
	}
	s, err := p.br.ReadString('\n')
	if len(s) > 0 {
		p.note(s)
	}
	if err == io.EOF {
		if len(s) == 0 {
			p.eof = true
			return "", io.EOF
		}
		return s, nil
	}
	if err != nil {
		p.readErr = err
		return "", err
	}
	return s, nil
}

func (p *scrReader) fill() error {
	if p.lined || p.eof {
		return nil
	}
	raw, err := p.readRaw()
	if err == io.EOF {
		return nil
	}
	if err != nil {
		return err
	}
	p.eol = strings.HasSuffix(raw, "\n")
	p.line = strings.TrimSuffix(raw, "\n")
	p.lined = true
	return nil
}

func (p *scrReader) drain() error {
	p.lined = false
	p.line = ""
	for {
		_, err := p.readRaw()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
	}
}

func (p *scrReader) hasLine(want string) (bool, error) {
	if err := p.fill(); err != nil {
		return false, err
	}
	if !p.lined || !p.eol || p.line != want {
		return false, nil
	}
	p.lined = false
	p.line = ""
	p.eol = false
	return true, nil
}

func (p *scrReader) hasChecks(raw bool, stmt string) (bool, error) {
	for _, line := range p.dialect.checkLines(raw, stmt) {
		ok, err := p.hasLine(line)
		if err != nil || !ok {
			return ok, err
		}
	}
	return true, nil
}

func (p *scrReader) skipGaps() error {
	for {
		if err := p.fill(); err != nil {
			return err
		}
		if !p.lined || !p.eol {
			return nil
		}
		if p.line == "" {
			p.lined = false
			p.eol = false
			continue
		}
		if strings.HasPrefix(p.line, "--") && p.line != markerExec && p.line != markerRaw && p.line != markerTrailer {
			p.lined = false
			p.line = ""
			p.eol = false
			continue
		}
		return nil
	}
}

func (p *scrReader) seekInit() (bool, error) {
	if err := p.skipGaps(); err != nil {
		return false, err
	}
	ok, err := p.hasLine(digestInitSQL)
	if err != nil || ok {
		return ok, err
	}
	if ok, err := p.hasLine(mariaDigestInitSQL); ok || err != nil {
		p.dialect = DialectMariaDB
		return ok, err
	}
	if p.lined && strings.TrimRight(p.line, "\r") == digestInitV031 {
		return false, &VerifyError{Reason: "old_format", Version: "v0.31.0 or earlier"}
	}
	return false, nil
}

func (p *scrReader) execPiece() (string, error) {
	payload, err := p.sqlPayload()
	if err != nil {
		return "", err
	}
	ok, err := p.hasLine("SET @binlogviz_mode = 0;")
	if err != nil {
		return "", err
	}
	if !ok {
		if p.lined && strings.TrimRight(p.line, "\r") == stmtPrepare {
			return "", &VerifyError{Reason: "old_format", Version: "v0.32.0"}
		}
		return "", &VerifyError{Reason: "truncated"}
	}
	if err := p.fill(); err != nil {
		return "", err
	}
	if !p.lined || !p.eol {
		return "", &VerifyError{Reason: "truncated"}
	}
	tok, ok := procedureCallToken(p.line)
	if !ok || !p.matchToken(tok) {
		return "", &VerifyError{Reason: "truncated"}
	}
	p.lined = false
	p.line = ""
	p.eol = false
	ok, err = p.hasChecks(false, payload)
	if err != nil {
		return "", err
	}
	if !ok {
		// An intact script from the build that wrote three diagnostics lines
		// after every undo is old, not cut off.
		if p.dialect == DialectMySQL && !strings.Contains(payload, "@binlogviz_next_mode") && p.lined && strings.TrimRight(p.line, "\r") == clientDiagSQL {
			return "", &VerifyError{Reason: "old_format", Version: "an unreleased build"}
		}
		return "", &VerifyError{Reason: "truncated"}
	}
	return payload, nil
}

// procedureCallToken parses CALL binlogviz.binlogviz_fb_end_<16 hex>();.
func procedureCallToken(line string) (string, bool) {
	const prefix = "CALL binlogviz.binlogviz_fb_end_"
	const suffix = "();"
	if !strings.HasPrefix(line, prefix) || !strings.HasSuffix(line, suffix) {
		return "", false
	}
	token := strings.TrimSuffix(strings.TrimPrefix(line, prefix), suffix)
	if len(token) != 16 || strings.Trim(token, "0123456789abcdef") != "" {
		return "", false
	}
	return token, true
}

func (p *scrReader) rawPiece() (string, error) {
	payload, err := p.sqlPayload()
	if err != nil {
		return "", err
	}
	buf := make([]byte, len(payload))
	if _, err := io.ReadFull(p.br, buf); err != nil {
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			return "", &VerifyError{Reason: "truncated"}
		}
		p.readErr = err
		return "", err
	}
	if string(buf) != payload {
		return "", &VerifyError{Reason: "digest_mismatch"}
	}
	if !p.checkRawTokens(payload) {
		return "", &VerifyError{Reason: "truncated"}
	}
	if !strings.HasSuffix(payload, "\n") {
		b, err := p.br.ReadByte()
		if err != nil || b != '\n' {
			return "", &VerifyError{Reason: "truncated"}
		}
	}
	ok, err := p.hasChecks(true, payload)
	if err != nil {
		return "", err
	}
	if !ok {
		// r1 and r2 end every raw piece with the @@error_count line. The file
		// is intact. A cut file does not have that line.
		if p.dialect == DialectMySQL && p.lined && strings.TrimRight(p.line, "\r") == execCheckSQL {
			return "", &VerifyError{Reason: "old_format", Version: "an unreleased build"}
		}
		return "", &VerifyError{Reason: "truncated"}
	}
	return payload, nil
}

func (p *scrReader) checkRawTokens(payload string) bool {
	for _, line := range strings.Split(payload, "\n") {
		if tok, ok := procedureCallToken(line); ok {
			if !p.matchToken(tok) {
				return false
			}
			continue
		}
		const createPfx = "CREATE PROCEDURE binlogviz.binlogviz_fb_end_"
		const createSfx = "()"
		if strings.HasPrefix(line, createPfx) && strings.HasSuffix(line, createSfx) {
			tok := strings.TrimSuffix(strings.TrimPrefix(line, createPfx), createSfx)
			if len(tok) != 16 || strings.Trim(tok, "0123456789abcdef") != "" || !p.matchToken(tok) {
				return false
			}
		}
	}
	return true
}

func (p *scrReader) sqlPayload() (string, error) {
	if err := p.fill(); err != nil {
		return "", err
	}
	if !p.lined || !p.eol || !strings.HasPrefix(p.line, "SET @binlogviz_sql = ") || !strings.HasSuffix(p.line, ";") {
		return "", &VerifyError{Reason: "truncated"}
	}
	lit := strings.TrimSuffix(strings.TrimPrefix(p.line, "SET @binlogviz_sql = "), ";")
	payload, err := sqlUnquote(lit)
	if err != nil {
		return "", &VerifyError{Reason: "truncated"}
	}
	p.lined = false
	p.line = ""
	p.eol = false
	ok, err := p.hasLine(digestStepSQL)
	if err != nil {
		return "", err
	}
	if !ok {
		return "", &VerifyError{Reason: "truncated"}
	}
	return payload, nil
}

func (p *scrReader) trailer() (string, error) {
	ok, err := p.hasLine(trailerStepSQL)
	if err != nil {
		return "", err
	}
	if !ok {
		return "", &VerifyError{Reason: "truncated"}
	}
	if err := p.fill(); err != nil {
		return "", err
	}
	if !p.lined || !p.eol {
		return "", &VerifyError{Reason: "truncated"}
	}
	line := p.line
	const prefix = "SET @binlogviz_sealed = IF(@binlogviz_digest = '"
	const suffix = "' AND NOT (@binlogviz_bad <=> 1), 1, 0);"
	if !strings.HasPrefix(line, prefix) || !strings.HasSuffix(line, suffix) {
		return "", &VerifyError{Reason: "truncated"}
	}
	hexDigest := strings.TrimSuffix(strings.TrimPrefix(line, prefix), suffix)
	if len(hexDigest) != 64 || strings.Trim(hexDigest, "0123456789abcdef") != "" {
		return "", &VerifyError{Reason: "digest_mismatch"}
	}
	p.lined = false
	p.line = ""
	p.eol = false
	if err := p.publishedFinish(); err != nil {
		return "", err
	}
	return hexDigest, nil
}

func (p *scrReader) publishedFinish() error {
	ok, err := p.hasLine("SET @binlogviz_want = 0;")
	if err != nil {
		return err
	}
	if !ok {
		return &VerifyError{Reason: "truncated"}
	}
	ok, err = p.hasLine("SET @binlogviz_mode = 2;")
	if err != nil {
		return err
	}
	if !ok {
		if p.lined {
			if _, call := procedureCallToken(strings.TrimRight(p.line, "\r")); call {
				return &VerifyError{Reason: "old_format", Version: "v0.32.0"}
			}
		}
		return &VerifyError{Reason: "truncated"}
	}
	if err := p.fill(); err != nil {
		return err
	}
	if !p.lined || !p.eol {
		return &VerifyError{Reason: "truncated"}
	}
	token, call := procedureCallToken(p.line)
	if !call || !p.matchToken(token) {
		return &VerifyError{Reason: "truncated"}
	}
	p.lined = false
	p.line = ""
	p.eol = false
	if p.dialect == DialectMariaDB {
		ok, err = p.hasLine(execCheckSQL)
		if err != nil {
			return err
		}
		if !ok {
			return &VerifyError{Reason: "truncated"}
		}
	}
	ok, err = p.hasLine("DROP PROCEDURE IF EXISTS " + procedureName(token) + ";")
	if err != nil {
		return err
	}
	if !ok {
		return &VerifyError{Reason: "truncated"}
	}
	failure := failAssign
	if p.dialect == DialectMariaDB {
		failure = mariaFailAssign
	}
	for i, line := range []string{commitSelect, skipCommitSelect, skipSelect, rollbackSelect, failure, failRestore, failApply} {
		ok, err = p.hasLine(line)
		if err != nil {
			return err
		}
		if !ok {
			if i == 0 && p.lined {
				got := strings.TrimRight(p.line, "\r")
				if got == rollbackSelectUnreleased || got == commitSelectUnreleased {
					return &VerifyError{Reason: "old_format", Version: "an unreleased build"}
				}
			}
			return &VerifyError{Reason: "truncated"}
		}
	}
	return nil
}
