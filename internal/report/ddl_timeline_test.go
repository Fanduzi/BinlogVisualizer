package report

import (
	"strings"
	"testing"
	"time"

	"binlogviz/internal/i18n"
	"binlogviz/internal/model"
)

func TestDDLTimelinePrintsGTIDAndStopPositionInEveryFormat(t *testing.T) {
	forceEnglishReportLocale(t)
	event := model.DDLEvent{
		Timestamp:     time.Date(2026, 10, 7, 7, 33, 6, 0, time.UTC),
		Operation:     "DROP TABLE",
		Schema:        "shop",
		Table:         "orders",
		Statement:     "DROP TABLE `shop`.`orders`",
		BinlogPath:    "mysql-bin.000001",
		PositionStart: 600,
		PositionEnd:   734,
		GTID:          "4d8275bc-c221-11f1-a25e-822b383dbcd0:2",
		TxnStartPath:  "mysql-bin.000001",
		TxnStartPos:   523,
		ServerID:      1,
		ThreadID:      8,
		ActorUser:     "root",
		ActorHost:     "localhost",
	}
	result := model.AnalysisResult{
		Diagnostics: model.Diagnostics{DDLEvents: []model.DDLEvent{event}, ServerVersion: "8.0.46"},
	}
	text, err := Render(result, Options{}, "text")
	if err != nil {
		t.Fatal(err)
	}
	md, err := Render(result, Options{}, "markdown")
	if err != nil {
		t.Fatal(err)
	}
	html, err := Render(result, Options{}, "html")
	if err != nil {
		t.Fatal(err)
	}
	js, err := Render(result, Options{}, "json")
	if err != nil {
		t.Fatal(err)
	}
	for _, out := range []string{text, md, html} {
		for _, want := range []string{
			"gtid=4d8275bc-c221-11f1-a25e-822b383dbcd0:2",
			"server_id=1",
			"thread_id=8",
			"user@host=root@localhost",
			"mysql-bin.000001:523",
			"mysqlbinlog --stop-position=523 mysql-bin.000001",
			"BinlogServer stop_gtid=4d8275bc-c221-11f1-a25e-822b383dbcd0:2",
			"stop before this DDL (replays earlier events, excludes this DDL)",
			"mysql-bin.000001:600-734",
		} {
			if !strings.Contains(out, want) {
				t.Fatalf("missing %q\n%s", want, out)
			}
		}
		if strings.Contains(out, "GTID unavailable") {
			t.Fatalf("named GTID printed the unavailable note:\n%s", out)
		}
	}
	for _, want := range []string{
		`"gtid": "4d8275bc-c221-11f1-a25e-822b383dbcd0:2"`,
		`"stop_gtid": "4d8275bc-c221-11f1-a25e-822b383dbcd0:2"`,
		`"txn_start_pos": 523`,
		`"mysqlbinlog_stop": "mysqlbinlog --stop-position=523 mysql-bin.000001"`,
		`"server_id": 1`,
		`"thread_id": 8`,
		`"user": "root"`,
		`"host": "localhost"`,
		"stop before this DDL (replays earlier events, excludes this DDL)",
	} {
		if !strings.Contains(js, want) {
			t.Fatalf("json missing %q\n%s", want, js)
		}
	}
	if strings.Contains(js, "gtid_note") {
		t.Fatalf("json included gtid_note for a named GTID:\n%s", js)
	}
	parsed := parseJSONMap(t, js)
	ddl := parsed["diagnostics"].(map[string]any)["ddl_events"].([]any)[0].(map[string]any)
	if ddl["gtid"] != event.GTID || ddl["stop_gtid"] != event.GTID || ddl["txn_start_pos"].(float64) != 523 {
		t.Fatalf("json ddl = %#v", ddl)
	}
	if _, ok := ddl["gtid_note"]; ok {
		t.Fatalf("gtid_note should be omitted when gtid is present: %#v", ddl)
	}
}

func TestDDLTimelineOmitsEmptyGTIDAndSaysUnavailable(t *testing.T) {
	forceEnglishReportLocale(t)
	result := model.AnalysisResult{
		Diagnostics: model.Diagnostics{DDLEvents: []model.DDLEvent{{
			Timestamp:     time.Date(2026, 10, 7, 7, 0, 0, 0, time.UTC),
			Operation:     "DROP TABLE",
			Schema:        "shop",
			Table:         "orders",
			Statement:     "DROP TABLE shop.orders",
			BinlogPath:    "mysql-bin.000001",
			PositionStart: 219,
			PositionEnd:   300,
			TxnStartPath:  "mysql-bin.000001",
			TxnStartPos:   219,
		}}},
	}
	text, err := Render(result, Options{}, "text")
	if err != nil {
		t.Fatal(err)
	}
	js, err := Render(result, Options{}, "json")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(text, "GTID unavailable") || strings.Contains(text, "gtid=") {
		t.Fatalf("text should name a missing GTID without an empty value:\n%s", text)
	}
	if !strings.Contains(text, "mysqlbinlog --stop-position=219 mysql-bin.000001") {
		t.Fatalf("position hint missing:\n%s", text)
	}
	if strings.Contains(text, "BinlogServer") {
		t.Fatalf("no GTID must not print stop_gtid:\n%s", text)
	}
	ddl := parseJSONMap(t, js)["diagnostics"].(map[string]any)["ddl_events"].([]any)[0].(map[string]any)
	if _, ok := ddl["gtid"]; ok {
		t.Fatalf("gtid field present: %#v", ddl)
	}
	if _, ok := ddl["stop_gtid"]; ok {
		t.Fatalf("stop_gtid field present: %#v", ddl)
	}
	if ddl["gtid_note"] != "GTID unavailable" || ddl["txn_start_pos"].(float64) != 219 {
		t.Fatalf("json ddl = %#v", ddl)
	}
}

func TestDDLTimelineChineseNamesMissingGTID(t *testing.T) {
	if err := i18n.Init("zh-CN"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := i18n.Init("en"); err != nil {
			t.Fatal(err)
		}
	})
	result := model.AnalysisResult{
		Diagnostics: model.Diagnostics{DDLEvents: []model.DDLEvent{{
			Timestamp:    time.Date(2026, 10, 7, 7, 0, 0, 0, time.UTC),
			Operation:    "DROP TABLE",
			Schema:       "shop",
			Table:        "orders",
			BinlogPath:   "mysql-bin.000001",
			TxnStartPath: "mysql-bin.000001",
			TxnStartPos:  40,
		}}},
	}
	text, err := Render(result, Options{}, "text")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(text, "GTID 不可用") || !strings.Contains(text, "事务起点") || !strings.Contains(text, "停在这条 DDL 之前") {
		t.Fatalf("zh-CN timeline:\n%s", text)
	}
}

func TestDDLTimelineRemoteOmitsLocalMysqlbinlogStopAndKeepsCoordinates(t *testing.T) {
	forceEnglishReportLocale(t)
	event := model.DDLEvent{
		Timestamp:     time.Date(2026, 10, 7, 7, 33, 6, 0, time.UTC),
		Operation:     "DROP TABLE",
		Schema:        "shop",
		Table:         "orders",
		Statement:     "DROP TABLE `shop`.`orders`",
		BinlogPath:    "remote://127.0.0.1:3306/mysql-bin.000001",
		PositionStart: 600,
		PositionEnd:   734,
		GTID:          "4d8275bc-c221-11f1-a25e-822b383dbcd0:2",
		TxnStartPath:  "remote://127.0.0.1:3306/mysql-bin.000001",
		TxnStartPos:   523,
	}
	result := model.AnalysisResult{
		Diagnostics: model.Diagnostics{DDLEvents: []model.DDLEvent{event}, ServerVersion: "8.0.46"},
	}
	for _, format := range []string{"text", "markdown", "html", "json"} {
		out, err := Render(result, Options{}, format)
		if err != nil {
			t.Fatalf("%s render: %v", format, err)
		}
		if strings.Contains(out, "mysqlbinlog --stop-position=") || strings.Contains(out, "mariadb-binlog --stop-position=") {
			t.Fatalf("%s report leaked local DDL stop command for remote path:\n%s", format, out)
		}
		if !strings.Contains(out, "4d8275bc-c221-11f1-a25e-822b383dbcd0:2") {
			t.Fatalf("%s report dropped remote DDL GTID:\n%s", format, out)
		}
		if !strings.Contains(out, "remote://127.0.0.1:3306/mysql-bin.000001") {
			t.Fatalf("%s report dropped remote DDL binlog path:\n%s", format, out)
		}
	}
	js, err := Render(result, Options{}, "json")
	if err != nil {
		t.Fatal(err)
	}
	ddl := parseJSONMap(t, js)["diagnostics"].(map[string]any)["ddl_events"].([]any)[0].(map[string]any)
	if _, ok := ddl["mysqlbinlog_stop"]; ok {
		t.Fatalf("remote DDL must omit mysqlbinlog_stop: %#v", ddl)
	}
	if ddl["stop_gtid"] != event.GTID || ddl["txn_start_pos"].(float64) != 523 {
		t.Fatalf("remote DDL lost coordinates: %#v", ddl)
	}
}
