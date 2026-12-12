package flashback

import (
	"bufio"
	"io"
	"os"
)

// Publish writes a script to a temp file and copies it to dst only after
// write returns nil. On any error the temp file is removed and dst receives
// nothing. A failure of the copy itself can still leave a prefix on dst when
// dst is a shell redirect; that prefix has no commit trailer (ADR 0013).
func Publish(dst io.Writer, write func(io.Writer) error) error {
	return PublishWithBudget(dst, nil, write)
}

// PublishWithBudget is Publish with a per-write byte check against the staged
// temp file size. When check returns an error, staging stops immediately, the
// temp file is removed, and dst receives nothing.
func PublishWithBudget(dst io.Writer, check func(written int64) error, write func(io.Writer) error) error {
	f, err := os.CreateTemp("", "binlogviz-flashback-script-*")
	if err != nil {
		return err
	}
	name := f.Name()
	defer func() { _ = os.Remove(name) }()
	bw := bufio.NewWriterSize(f, 1<<16)
	var out io.Writer = bw
	if check != nil {
		out = &budgetWriter{w: bw, check: check}
	}
	if err := write(out); err != nil {
		_ = f.Close()
		return err
	}
	if err := bw.Flush(); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		_ = f.Close()
		return err
	}
	if _, err := io.Copy(dst, f); err != nil {
		_ = f.Close()
		return err
	}
	return f.Close()
}

type budgetWriter struct {
	w       io.Writer
	written int64
	check   func(int64) error
}

func (b *budgetWriter) Write(p []byte) (int, error) {
	if err := b.check(b.written + int64(len(p))); err != nil {
		return 0, err
	}
	n, err := b.w.Write(p)
	b.written += int64(n)
	return n, err
}
