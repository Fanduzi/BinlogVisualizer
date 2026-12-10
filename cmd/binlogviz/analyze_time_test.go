// Package binlogviz validates analyze timestamp parsing and UTC time-range semantics.
package binlogviz

import (
	"strings"
	"testing"
	"time"

	"binlogviz/internal/i18n"
)

func TestAnalyzeHelpDocumentsUTCTimestampSemantics(t *testing.T) {
	t.Cleanup(func() {
		_ = i18n.Init("en")
	})

	for _, tc := range []struct {
		lang  string
		wants []string
	}{
		{lang: "en", wants: []string{"binlog timestamps are utc", "explicit offsets define the instant", "yyyy-mm-dd hh:mm:ss", "local timezone", "server_id", "thread_id", "gtid", "xa xid", "user@host", "omit query text", "top threads", "pass -", "--top-threads", "omit diagnostics"}},
		{lang: "zh-CN", wants: []string{"binlog 时间戳为 utc", "显式偏移量定义该时刻", "yyyy-mm-dd hh:mm:ss", "本地时区", "server_id", "thread_id", "gtid", "xa xid", "user@host", "不输出查询文本", "热点线程", "用 -", "--top-threads", "不输出 diagnostics"}},
	} {
		t.Run(tc.lang, func(t *testing.T) {
			if err := i18n.Init(tc.lang); err != nil {
				t.Fatal(err)
			}

			cmd := newAnalyzeCommand()
			var out strings.Builder
			cmd.SetOut(&out)
			cmd.SetErr(&out)
			cmd.SetArgs([]string{"--help"})
			if err := cmd.Execute(); err != nil {
				t.Fatalf("execute analyze --help: %v", err)
			}
			help := strings.ToLower(out.String())
			for _, want := range tc.wants {
				if !strings.Contains(help, want) {
					t.Fatalf("analyze --help missing %q:\n%s", want, out.String())
				}
			}
		})
	}
}

func TestParseTimeRange(t *testing.T) {
	tests := []struct {
		name      string
		start     string
		end       string
		expectErr bool
	}{
		{
			name:      "valid range",
			start:     "2026-03-09T10:00:00Z",
			end:       "2026-03-09T11:00:00Z",
			expectErr: false,
		},
		{
			name:      "empty strings",
			start:     "",
			end:       "",
			expectErr: false,
		},
		{
			name:      "whitespace only is empty",
			start:     "   ",
			end:       "\t",
			expectErr: false,
		},
		{
			name:      "invalid start time",
			start:     "invalid",
			end:       "2026-03-09T11:00:00Z",
			expectErr: true,
		},
		{
			name:      "invalid end time",
			start:     "2026-03-09T10:00:00Z",
			end:       "not-a-time",
			expectErr: true,
		},
		{
			name:      "end before start",
			start:     "2026-03-09T11:00:00Z",
			end:       "2026-03-09T10:00:00Z",
			expectErr: true,
		},
		{
			name:      "space format range",
			start:     "2026-09-12 00:00:00",
			end:       "2026-09-14 15:00:00",
			expectErr: false,
		},
		{
			name:      "space format with surrounding whitespace",
			start:     "  2026-09-12 00:00:00 ",
			end:       "\t2026-09-14 15:00:00\n",
			expectErr: false,
		},
		{
			name:      "RFC3339 with surrounding whitespace",
			start:     "  2026-03-09T10:00:00Z  ",
			end:       " 2026-03-09T11:00:00Z",
			expectErr: false,
		},
		{
			name:      "illegal space-format month",
			start:     "2026-13-01 00:00:00",
			end:       "",
			expectErr: true,
		},
		{
			name:      "illegal RFC3339 hour",
			start:     "2026-03-09T25:00:00Z",
			end:       "",
			expectErr: true,
		},
		{
			name:      "space format end before start",
			start:     "2026-09-14 15:00:00",
			end:       "2026-09-12 00:00:00",
			expectErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			start, end, err := parseTimeRange(tt.start, tt.end, nil)
			if tt.expectErr {
				if err == nil {
					t.Errorf("expected error, got nil")
				}
			} else {
				if err != nil {
					t.Errorf("unexpected error: %v", err)
				}
				if strings.TrimSpace(tt.start) != "" && start.IsZero() {
					t.Error("expected non-zero start time when input provided")
				}
				if strings.TrimSpace(tt.end) != "" && end.IsZero() {
					t.Error("expected non-zero end time when input provided")
				}
			}
		})
	}
}

func TestParseTimeRangePreservesExplicitOffsetInstant(t *testing.T) {
	start, end, err := parseTimeRange("2026-03-09T18:00:00+08:00", "2026-03-09T19:00:00+08:00", nil)
	if err != nil {
		t.Fatalf("parse explicit-offset range: %v", err)
	}
	if !start.Equal(time.Date(2026, 3, 9, 10, 0, 0, 0, time.UTC)) {
		t.Fatalf("start instant = %s, want 2026-03-09T10:00:00Z", start)
	}
	if !end.Equal(time.Date(2026, 3, 9, 11, 0, 0, 0, time.UTC)) {
		t.Fatalf("end instant = %s, want 2026-03-09T11:00:00Z", end)
	}
}

func TestParseAnalyzeTimeAcceptsPrintedOffsetAndUTC(t *testing.T) {
	want := time.Date(2026, 11, 1, 5, 0, 0, 0, time.UTC)
	shanghai, err := time.LoadLocation("Asia/Shanghai")
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		value string
		loc   *time.Location
	}{
		{"2026-11-01 13:00:00 +08:00", time.Local},
		{"2026-11-01 13:00:00.000000 +08:00", nil},
		{"2026-11-01 05:00:00 UTC", shanghai},
		{"2026-11-01 05:00:00.000000 UTC", time.UTC},
		{"2026-11-01 13:00:00", shanghai},
	}
	for _, tc := range cases {
		got, err := parseAnalyzeTimeInLocation(tc.value, tc.loc)
		if err != nil {
			t.Fatalf("%q: %v", tc.value, err)
		}
		if !got.Equal(want) {
			t.Fatalf("%q = %s, want %s", tc.value, got.UTC().Format(time.RFC3339Nano), want.Format(time.RFC3339Nano))
		}
	}
	// No --tz: a zoneless value stays the machine zone, not Shanghai.
	machine, err := parseAnalyzeTimeInLocation("2026-11-01 13:00:00", nil)
	if err != nil {
		t.Fatal(err)
	}
	if !machine.Equal(time.Date(2026, 11, 1, 13, 0, 0, 0, time.Local)) {
		t.Fatalf("zoneless without a zone = %s", machine)
	}
	if _, err := parseAnalyzeTimeInLocation("2026-11-01 13:00:00 +99:00", nil); err == nil {
		t.Fatal("an impossible offset was accepted")
	}
	utcGot, err := parseAnalyzeTimeInLocation("2026-11-01 05:00:00", time.UTC)
	if err != nil {
		t.Fatal(err)
	}
	if !utcGot.Equal(want) {
		t.Fatalf("--tz UTC zoneless = %s, want %s", utcGot, want)
	}
	etc, err := time.LoadLocation("Etc/UTC")
	if err != nil {
		t.Fatal(err)
	}
	etcGot, err := parseAnalyzeTimeInLocation("2026-11-01 05:00:00", etc)
	if err != nil {
		t.Fatal(err)
	}
	if !etcGot.Equal(utcGot) {
		t.Fatalf("Etc/UTC zoneless = %s, UTC zoneless = %s", etcGot, utcGot)
	}
}

func TestParseAnalyzeTimeRejectsDSTGapOverlapAndBadOffset(t *testing.T) {
	ny, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatal(err)
	}
	gap, err := parseAnalyzeTimeInLocation("2026-03-08 02:30:00", ny)
	if err == nil {
		t.Fatalf("DST gap resolved to %s", gap)
	}
	if !strings.Contains(err.Error(), "2026-03-08 02:30:00") || !strings.Contains(err.Error(), "America/New_York") || !strings.Contains(err.Error(), "local-time gap") || !strings.Contains(err.Error(), "add an explicit offset") {
		t.Fatalf("gap error: %v", err)
	}
	overlap, err := parseAnalyzeTimeInLocation("2026-11-01 01:30:00", ny)
	if err == nil {
		t.Fatalf("DST overlap resolved to %s", overlap)
	}
	if !strings.Contains(err.Error(), "2026-11-01 01:30:00") || !strings.Contains(err.Error(), "America/New_York") || !strings.Contains(err.Error(), "local-time overlap") || !strings.Contains(err.Error(), "add an explicit offset") {
		t.Fatalf("overlap error: %v", err)
	}
	// The spring-forward morning before the gap, and the hour after it, exist.
	for _, value := range []string{"2026-03-08 01:30:00", "2026-03-08 03:30:00"} {
		if _, err := parseAnalyzeTimeInLocation(value, ny); err != nil {
			t.Fatalf("%s: %v", value, err)
		}
	}
	for _, value := range []string{
		"2026-11-01T05:00:00+24:00",
		"2026-11-01T05:00:00+14:30",
		"2026-11-01 05:00:00 +08:15",
		"2026-11-01 05:00:00 -14:30",
	} {
		if _, err := parseAnalyzeTimeInLocation(value, nil); err == nil {
			t.Fatalf("%s was accepted", value)
		}
	}
	for _, value := range []string{
		"2026-11-01T05:00:00+14:00",
		"2026-11-01T05:00:00+05:45",
		"2026-11-01 05:00:00 +05:30",
		"2026-11-01 05:00:00 -12:00",
	} {
		if _, err := parseAnalyzeTimeInLocation(value, nil); err != nil {
			t.Fatalf("%s: %v", value, err)
		}
	}
}

func TestParseAnalyzeTimeSpaceFormatInShanghaiEqualsRFC3339Offset(t *testing.T) {
	loc, err := time.LoadLocation("Asia/Shanghai")
	if err != nil {
		t.Fatalf("load Asia/Shanghai: %v", err)
	}
	got, err := parseAnalyzeTimeInLocation("2026-09-12 00:00:00", loc)
	if err != nil {
		t.Fatalf("parse space format in Shanghai: %v", err)
	}
	want, err := time.Parse(time.RFC3339, "2026-09-12T00:00:00+08:00")
	if err != nil {
		t.Fatalf("parse RFC3339 offset: %v", err)
	}
	if !got.Equal(want) {
		t.Fatalf("Shanghai space instant = %s, want %s", got.UTC(), want.UTC())
	}

	trimmed, err := parseAnalyzeTimeInLocation("  2026-09-12 00:00:00  ", loc)
	if err != nil {
		t.Fatalf("parse trimmed space format: %v", err)
	}
	if !trimmed.Equal(want) {
		t.Fatalf("trimmed Shanghai space instant = %s, want %s", trimmed.UTC(), want.UTC())
	}
}
