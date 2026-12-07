// Package compare verifies localized compare HTML presentation.
package compare

import (
	"path/filepath"
	"strings"
	"testing"

	"binlogviz/internal/i18n"
)

func TestRenderHTMLLocalizesCompareShellToChinese(t *testing.T) {
	t.Cleanup(func() { _ = i18n.Init("en") })
	if err := i18n.Init("zh-CN"); err != nil {
		t.Fatal(err)
	}

	current, err := LoadReport(filepath.Join("testdata", "current.json"))
	if err != nil {
		t.Fatalf("load current report: %v", err)
	}
	baseline, err := LoadReport(filepath.Join("testdata", "baseline.json"))
	if err != nil {
		t.Fatalf("load baseline report: %v", err)
	}

	out, err := RenderHTMLIn(BuildCompareResult(current, baseline), nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	for _, token := range []string{
		`<html lang="zh-CN">`,
		`<title>BinlogViz 对比报告</title>`,
		"对比概览",
		"模式变化",
		"热点表变化",
		"新增 DDL 事件",
		"消失 DDL 事件",
		"钻取：",
	} {
		if !strings.Contains(out, token) {
			t.Fatalf("expected localized compare HTML to contain %q", token)
		}
	}
	for _, token := range []string{
		"No added DDL events.",
		"No removed DDL events.",
		"drilldown: ",
		"data: ['Baseline', 'Current']",
	} {
		if strings.Contains(out, token) {
			t.Fatalf("expected localized compare HTML not to contain %q", token)
		}
	}
}

func TestRenderHTMLLocalizesFallbackSnapshotLabelsToChinese(t *testing.T) {
	t.Cleanup(func() { _ = i18n.Init("en") })
	if err := i18n.Init("zh-CN"); err != nil {
		t.Fatal(err)
	}

	result := CompareResult{
		CurrentLabel:  "current",
		BaselineLabel: "baseline",
		Summary: SummaryDelta{
			CurrentTotalRows:          10,
			BaselineTotalRows:         5,
			TotalRowsDelta:            5,
			CurrentTotalTransactions:  4,
			BaselineTotalTransactions: 2,
			TotalTransactionsDelta:    2,
		},
	}

	out, err := RenderHTMLIn(result, nil)
	if err != nil {
		t.Fatalf("RenderHTML: %v", err)
	}

	for _, token := range []string{
		"基线 5 -> 当前 10",
		"基线 2 -> 当前 4",
		"新增告警出现在 当前",
		"仅在以下快照出现告警 基线",
	} {
		if !strings.Contains(out, token) {
			t.Fatalf("expected localized fallback label %q", token)
		}
	}
	for _, token := range []string{
		"baseline 5 -> current 10",
		"baseline 2 -> current 4",
		"新增告警出现在 current",
		"仅在以下快照出现告警 baseline",
	} {
		if strings.Contains(out, token) {
			t.Fatalf("expected fallback label not to leak English token %q", token)
		}
	}
}

func TestRenderHTMLLocalizesComparabilityGuardToChinese(t *testing.T) {
	t.Cleanup(func() { _ = i18n.Init("en") })
	if err := i18n.Init("zh-CN"); err != nil {
		t.Fatal(err)
	}

	result := CompareResult{Comparability: Comparability{
		Verdict:     VerdictNotComparable,
		ReasonCodes: []string{ReasonWorkloadIdentityMismatch},
	}}
	out, err := RenderHTMLIn(result, nil)
	if err != nil {
		t.Fatalf("RenderHTML: %v", err)
	}
	for _, token := range []string{"可比性保护", "由于输入不可比较，已抑制因果发现", "原因代码："} {
		if !strings.Contains(out, token) {
			t.Fatalf("expected localized comparability guard %q", token)
		}
	}
	for _, token := range []string{"Comparability Guard", "Causal findings suppressed", "Reason Codes:"} {
		if strings.Contains(out, token) {
			t.Fatalf("comparability guard leaked English token %q", token)
		}
	}
}
