// Package trend verifies localized trend HTML presentation.
package trend

import (
	"strings"
	"testing"

	comparepkg "binlogviz/internal/compare"
	"binlogviz/internal/i18n"
)

func TestRenderHTMLLocalizesTrendShellToChinese(t *testing.T) {
	t.Cleanup(func() { _ = i18n.Init("en") })
	if err := i18n.Init("zh-CN"); err != nil {
		t.Fatal(err)
	}

	result := mustBuildPatternTrendResult(t)

	out, err := RenderHTMLIn(result, nil)
	if err != nil {
		t.Fatalf("render html: %v", err)
	}

	for _, token := range []string{
		`<html lang="zh-CN">`,
		`<title>BinlogViz 趋势报告</title>`,
		"趋势概览",
		"模式趋势",
		"热点表趋势",
		"钻取：",
	} {
		if !strings.Contains(out, token) {
			t.Fatalf("expected localized trend HTML to contain %q", token)
		}
	}
	if strings.Contains(out, "drilldown: ") {
		t.Fatalf("expected localized trend HTML not to contain hardcoded drilldown label")
	}
}

func TestRenderHTMLLocalizesComparabilityGuardToChinese(t *testing.T) {
	t.Cleanup(func() { _ = i18n.Init("en") })
	if err := i18n.Init("zh-CN"); err != nil {
		t.Fatal(err)
	}

	result := Result{Comparability: Comparability{
		Verdict:     comparepkg.VerdictUnknown,
		ReasonCodes: []string{comparepkg.ReasonMissingWorkloadIdentity},
	}}
	out, err := RenderHTMLIn(result, nil)
	if err != nil {
		t.Fatalf("RenderHTML: %v", err)
	}
	for _, token := range []string{"可比性保护", "由于输入可比性未知，已抑制因果发现", "原因代码："} {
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
