// Package compare verifies positive workload comparability and narrative gating.
package compare

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestBuildCompareResultAllowsNarrativesOnlyForPositivelyComparableReports(t *testing.T) {
	current := comparableInputReport("payments-prod", "mysql", 7, "8.4.0", 1200)
	baseline := comparableInputReport("payments-prod", "mysql", 19, "8.0.42", 200)

	result := BuildCompareResult(current, baseline)

	if result.Comparability.Verdict != VerdictComparable || len(result.Comparability.ReasonCodes) != 0 {
		t.Fatalf("comparability=%+v, want comparable without reasons", result.Comparability)
	}
	if len(result.KeyFindings) == 0 || result.KeyFindings[0].Kind == "comparability_guard" {
		t.Fatalf("ordinary findings were not emitted: %+v", result.KeyFindings)
	}
	if len(result.Recommendations) == 0 || len(result.PatternDrilldowns) == 0 {
		t.Fatalf("expected comparable narratives, recommendations=%+v drilldowns=%+v", result.Recommendations, result.PatternDrilldowns)
	}
	if len(result.Comparability.Evidence) != 2 || result.Comparability.Evidence[0].ServerIDs[0] != 7 || result.Comparability.Evidence[1].ServerIDs[0] != 19 {
		t.Fatalf("server IDs must remain visible evidence without gating sameness: %+v", result.Comparability.Evidence)
	}
}

func TestBuildCompareResultGatesDifferentWorkloadsButKeepsRawDeltas(t *testing.T) {
	current := comparableInputReport("payments-prod", "mysql", 7, "8.4.0", 1200)
	baseline := comparableInputReport("payments-stage", "mysql", 19, "8.0.42", 200)

	result := BuildCompareResult(current, baseline)

	if result.Comparability.Verdict != VerdictNotComparable {
		t.Fatalf("verdict=%q, want %q", result.Comparability.Verdict, VerdictNotComparable)
	}
	if !containsReason(result.Comparability.ReasonCodes, ReasonWorkloadIdentityMismatch) {
		t.Fatalf("reasons=%v, want %q", result.Comparability.ReasonCodes, ReasonWorkloadIdentityMismatch)
	}
	if result.Summary.TotalRowsDelta != 1000 || len(result.TableChanges) == 0 || result.TableChanges[0].DeltaRows != 1000 {
		t.Fatalf("raw deltas were not preserved: %+v %+v", result.Summary, result.TableChanges)
	}
	if len(result.KeyFindings) != 1 || result.KeyFindings[0].Kind != "comparability_guard" {
		t.Fatalf("guard findings=%+v, want exactly one comparability guard", result.KeyFindings)
	}
	if len(result.Recommendations) != 0 || len(result.PatternDrilldowns) != 0 {
		t.Fatalf("ordinary narratives escaped gate: recommendations=%+v drilldowns=%+v", result.Recommendations, result.PatternDrilldowns)
	}
}

func TestBuildCompareResultGatesIncompatiblePersistedSelections(t *testing.T) {
	const sid = "24bc7850-2c16-11e6-a073-0242ac110002"
	tests := []struct {
		name     string
		current  *InputSelection
		baseline *InputSelection
	}{
		{
			name:     "position",
			current:  positionSelection(100, 200),
			baseline: positionSelection(300, 400),
		},
		{
			name: "gtid",
			current: &InputSelection{
				IncludeGTIDs:       []string{sid + ":1"},
				ResolvedGTIDFlavor: "mysql",
				MatchedGTIDs:       []string{sid + ":1"},
			},
			baseline: &InputSelection{
				IncludeGTIDs:       []string{sid + ":2"},
				ResolvedGTIDFlavor: "mysql",
				MatchedGTIDs:       []string{sid + ":2"},
			},
		},
		{
			name:     "unselected full scope versus explicit selector",
			current:  nil,
			baseline: positionSelection(100, 200),
		},
		{
			// ADR 0027: --thread-id is requested scope, like a position or
			// GTID window — different requested id sets do not compare.
			name:     "thread ids",
			current:  &InputSelection{ThreadIDs: []uint32{7}},
			baseline: &InputSelection{ThreadIDs: []uint32{9}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			current := comparableInputReport("payments-prod", "mysql", 7, "8.4.0", 1200)
			baseline := comparableInputReport("payments-prod", "mysql", 19, "8.0.42", 200)
			current.Selection = tt.current
			baseline.Selection = tt.baseline

			result := BuildCompareResult(current, baseline)
			if result.Comparability.Verdict != VerdictNotComparable || !containsReason(result.Comparability.ReasonCodes, ReasonIncompatibleScope) {
				t.Fatalf("comparability=%+v, want not_comparable with %q", result.Comparability, ReasonIncompatibleScope)
			}
			if result.Summary.TotalRowsDelta != 1000 {
				t.Fatalf("raw delta=%d, want 1000", result.Summary.TotalRowsDelta)
			}
			if len(result.KeyFindings) != 1 || result.KeyFindings[0].Kind != "comparability_guard" || len(result.Recommendations) != 0 || len(result.PatternDrilldowns) != 0 {
				t.Fatalf("ordinary narratives escaped selection gate: findings=%+v recommendations=%+v drilldowns=%+v", result.KeyFindings, result.Recommendations, result.PatternDrilldowns)
			}
		})
	}
}

func TestBuildCompareResultKeepsSamePersistedSelectorsComparable(t *testing.T) {
	const sid = "24bc7850-2c16-11e6-a073-0242ac110002"
	current := comparableInputReport("payments-prod", "mysql", 7, "8.4.0", 1200)
	baseline := comparableInputReport("payments-prod", "mysql", 19, "8.0.42", 200)
	current.Selection = &InputSelection{
		IncludeGTIDs:       []string{sid + ":2", sid + ":1"},
		ResolvedGTIDFlavor: "MYSQL",
		MatchedGTIDs:       []string{sid + ":1"},
	}
	baseline.Selection = &InputSelection{
		IncludeGTIDs:       []string{sid + ":1", sid + ":2"},
		ResolvedGTIDFlavor: "mysql",
		MatchedGTIDs:       []string{sid + ":2"},
	}

	result := BuildCompareResult(current, baseline)
	if result.Comparability.Verdict != VerdictComparable || len(result.Comparability.ReasonCodes) != 0 {
		t.Fatalf("comparability=%+v, want comparable without reasons", result.Comparability)
	}
	if len(result.KeyFindings) == 0 || result.KeyFindings[0].Kind == "comparability_guard" {
		t.Fatalf("ordinary findings were not emitted: %+v", result.KeyFindings)
	}
	if len(result.Comparability.Evidence) != 2 || result.Comparability.Evidence[0].Selection == nil || result.Comparability.Evidence[1].Selection == nil || len(result.Comparability.Evidence[0].Selection.MatchedGTIDs) != 1 || result.Comparability.Evidence[0].Selection.MatchedGTIDs[0] != sid+":1" || len(result.Comparability.Evidence[1].Selection.MatchedGTIDs) != 1 || result.Comparability.Evidence[1].Selection.MatchedGTIDs[0] != sid+":2" {
		t.Fatalf("matched GTID evidence was not retained: %+v", result.Comparability.Evidence)
	}
}

// ADR 0027: the same --thread-id set spelled differently (order, repeats)
// is the same requested scope, so it stays comparable.
func TestBuildCompareResultCanonicalizesThreadIDs(t *testing.T) {
	current := comparableInputReport("payments-prod", "mysql", 7, "8.4.0", 1200)
	baseline := comparableInputReport("payments-prod", "mysql", 19, "8.0.42", 200)
	current.Selection = &InputSelection{ThreadIDs: []uint32{9, 7, 7}}
	baseline.Selection = &InputSelection{ThreadIDs: []uint32{7, 9}}

	result := BuildCompareResult(current, baseline)
	if result.Comparability.Verdict != VerdictComparable || len(result.Comparability.ReasonCodes) != 0 {
		t.Fatalf("comparability=%+v, want comparable without reasons", result.Comparability)
	}
}

func TestAssessComparabilityTreatsLegacySelectionAbsenceAsUnknown(t *testing.T) {
	legacy := comparableInputReport("payments-prod", "mysql", 7, "8.0.42", 1200)
	baseline := comparableInputReport("payments-prod", "mysql", 19, "8.4.0", 200)
	legacyVersion := 2
	legacy.ReportVersion = &legacyVersion
	legacy.WorkloadID = ""
	legacy.Provenance = nil
	legacy.Summary.PartialTransactions = nil
	legacy.Summary.UnknownTransactions = nil
	baseline.Selection = positionSelection(100, 200)

	got := AssessComparability([]ComparabilityInput{
		{Role: "current", Report: legacy},
		{Role: "baseline", Report: baseline},
	})
	if got.Verdict != VerdictUnknown || !containsReason(got.ReasonCodes, ReasonLegacyReportMetadata) || containsReason(got.ReasonCodes, ReasonIncompatibleScope) {
		t.Fatalf("comparability=%+v, want unknown without selector scope conflict", got)
	}
}

func TestAssessComparabilityClassifiesSafetyEvidence(t *testing.T) {
	tests := []struct {
		name    string
		mutate  func(current, baseline *InputReport)
		verdict ComparabilityVerdict
		reason  string
	}{
		{
			name: "missing workload identity",
			mutate: func(current, _ *InputReport) {
				current.WorkloadID = ""
			},
			verdict: VerdictUnknown,
			reason:  ReasonMissingWorkloadIdentity,
		},
		{
			name: "known producer flavor conflict",
			mutate: func(current, _ *InputReport) {
				current.Provenance.ServerFlavors = []string{"mariadb"}
			},
			verdict: VerdictNotComparable,
			reason:  ReasonProducerFlavorConflict,
		},
		{
			name: "mixed producers",
			mutate: func(current, _ *InputReport) {
				current.Provenance.MixedProducers = true
			},
			verdict: VerdictNotComparable,
			reason:  ReasonMixedProducers,
		},
		{
			name: "incompatible canonical scope",
			mutate: func(current, _ *InputReport) {
				current.Scope.IncludeSchemas = []string{"billing"}
			},
			verdict: VerdictNotComparable,
			reason:  ReasonIncompatibleScope,
		},
		{
			name: "legacy report",
			mutate: func(current, _ *InputReport) {
				legacyVersion := 2
				current.ReportVersion = &legacyVersion
				current.WorkloadID = ""
				current.Scope = nil
				current.Provenance = nil
				current.Summary.PartialTransactions = nil
				current.Summary.UnknownTransactions = nil
			},
			verdict: VerdictUnknown,
			reason:  ReasonLegacyReportMetadata,
		},
		{
			name: "partial transaction evidence",
			mutate: func(current, _ *InputReport) {
				partial := 1
				current.Summary.PartialTransactions = &partial
			},
			verdict: VerdictUnknown,
			reason:  ReasonPartialOrUnknownTransactions,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			current := comparableInputReport("payments-prod", "mysql", 7, "8.4.0", 1200)
			baseline := comparableInputReport("payments-prod", "mysql", 19, "8.0.42", 200)
			tt.mutate(&current, &baseline)

			got := AssessComparability([]ComparabilityInput{{Role: "current", Report: current}, {Role: "baseline", Report: baseline}})
			if got.Verdict != tt.verdict || !containsReason(got.ReasonCodes, tt.reason) {
				t.Fatalf("comparability=%+v, want verdict=%q reason=%q", got, tt.verdict, tt.reason)
			}
		})
	}
}

func TestGuardedCompareRenderersLeadWithEvidenceAndSuppressOrdinaryNarratives(t *testing.T) {
	current := comparableInputReport("payments-prod", "mariadb", 7, "11.8.3-MariaDB", 1200)
	baseline := comparableInputReport("payments-stage", "mysql", 19, "8.0.42", 200)
	current.Selection = positionSelection(100, 200)
	baseline.Selection = positionSelection(300, 400)
	result := BuildCompareResult(current, baseline)

	jsonOutput, err := RenderJSON(result)
	if err != nil {
		t.Fatalf("render json: %v", err)
	}
	var payload CompareResult
	if err := json.Unmarshal([]byte(jsonOutput), &payload); err != nil {
		t.Fatalf("decode json: %v", err)
	}
	if payload.Comparability.Verdict != VerdictNotComparable || len(payload.KeyFindings) != 1 || payload.KeyFindings[0].Kind != "comparability_guard" {
		t.Fatalf("JSON guard contract missing: %+v", payload)
	}
	if len(payload.Comparability.Evidence) != 2 || payload.Comparability.Evidence[0].Selection == nil || payload.Comparability.Evidence[1].Selection == nil ||
		payload.Comparability.Evidence[0].Selection.RequestedStartPosition == nil || *payload.Comparability.Evidence[0].Selection.RequestedStartPosition != 100 ||
		payload.Comparability.Evidence[1].Selection.RequestedStartPosition == nil || *payload.Comparability.Evidence[1].Selection.RequestedStartPosition != 300 {
		t.Fatalf("JSON selector evidence missing: %+v", payload.Comparability.Evidence)
	}
	if len(payload.Recommendations) != 0 || len(payload.PatternDrilldowns) != 0 || payload.Summary.TotalRowsDelta != 1000 {
		t.Fatalf("JSON narrative suppression/raw deltas wrong: %+v", payload)
	}

	for name, render := range map[string]func(CompareResult) (string, error){
		"text": func(r CompareResult) (string, error) { return RenderTextIn(r, nil) },
		"html": func(r CompareResult) (string, error) { return RenderHTMLIn(r, nil) },
	} {
		t.Run(name, func(t *testing.T) {
			output, err := render(result)
			if err != nil {
				t.Fatalf("render: %v", err)
			}
			guardAt := strings.Index(output, "Causal findings suppressed")
			deltaAt := strings.Index(output, "Top Table Changes")
			if guardAt < 0 || deltaAt < 0 || guardAt > deltaAt {
				t.Fatalf("guard must be prominent before raw deltas: %s", output)
			}
			for _, forbidden := range []string{"dominant disappeared", "new write pattern", "Check table hotspot"} {
				if strings.Contains(output, forbidden) {
					t.Fatalf("ordinary narrative %q escaped gate: %s", forbidden, output)
				}
			}
			if name == "html" && !strings.Contains(output, "window.comparePatternDrilldowns = [];") {
				t.Fatalf("HTML drilldown data was not suppressed: %s", output)
			}
			for _, evidence := range []string{"payments-prod", "payments-stage", "mariadb", "mysql", "shop", "requested_start_position=100", "requested_start_position=300", "partial_transactions=0", "unknown_transactions=0"} {
				if !strings.Contains(strings.ToLower(output), evidence) {
					t.Fatalf("visible evidence %q missing: %s", evidence, output)
				}
			}
		})
	}
}

func TestGuardedCompareShowsDMLAndThreadIDs(t *testing.T) {
	current := comparableInputReport("shop", "mysql", 7, "8.4.0", 1200)
	baseline := comparableInputReport("shop", "mysql", 7, "8.4.0", 200)
	current.Scope.DML = []string{"insert"}
	baseline.Scope.DML = []string{"update"}
	current.Selection = &InputSelection{ThreadIDs: []uint32{7, 9}}
	baseline.Selection = &InputSelection{ThreadIDs: []uint32{11}}
	out, err := RenderTextIn(BuildCompareResult(current, baseline), nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{ReasonIncompatibleScope, "dml=insert", "dml=update", "thread_ids=[7 9]", "thread_ids=[11]"} {
		if !strings.Contains(out, want) {
			t.Errorf("missing comparability guard evidence %q", want)
		}
	}
}

func TestGuardedCompareRenderersDoNotRequirePrebuiltFinding(t *testing.T) {
	result := CompareResult{Comparability: Comparability{
		Verdict:     VerdictUnknown,
		ReasonCodes: []string{ReasonMissingWorkloadIdentity},
	}}
	for name, render := range map[string]func(CompareResult) (string, error){"text": func(r CompareResult) (string, error) { return RenderTextIn(r, nil) }, "html": func(r CompareResult) (string, error) { return RenderHTMLIn(r, nil) }} {
		t.Run(name, func(t *testing.T) {
			output, err := render(result)
			if err != nil {
				t.Fatalf("render guarded result: %v", err)
			}
			if !strings.Contains(output, "Causal findings suppressed") {
				t.Fatalf("guard summary missing: %s", output)
			}
		})
	}
}

func comparableInputReport(workloadID, flavor string, serverID uint32, version string, rows int) InputReport {
	reportVersion := 3
	complete := 0
	return InputReport{
		ReportVersion: &reportVersion,
		WorkloadID:    workloadID,
		Scope: &InputSnapshotFilters{
			IncludeSchemas: []string{"shop"},
		},
		Provenance: &InputProvenance{
			ServerIDs:      []uint32{serverID},
			ServerVersions: []string{version},
			ServerFlavors:  []string{flavor},
		},
		Summary: InputSummary{
			TotalTransactions:   10,
			PartialTransactions: &complete,
			UnknownTransactions: &complete,
			TotalRows:           rows,
		},
		Tables: []InputTable{{Schema: "shop", Table: "orders", TotalRows: rows, InsertRows: rows, TxnCount: 10}},
		Patterns: []InputPattern{{
			PatternKey:  "shop.orders|INSERT|small",
			Label:       "orders.create",
			TotalRows:   rows,
			TxnCount:    10,
			ShareOfRows: 1,
		}},
	}
}

func positionSelection(start, stop int64) *InputSelection {
	return &InputSelection{
		RequestedStartPosition: &start,
		RequestedStopPosition:  &stop,
		EffectiveStartPosition: &start,
		EffectiveStopPosition:  &stop,
	}
}

func withComparableMetadata(report InputReport) InputReport {
	metadata := comparableInputReport("test-workload", "mysql", 7, "8.4.0", 0)
	report.ReportVersion = metadata.ReportVersion
	report.WorkloadID = metadata.WorkloadID
	report.Scope = metadata.Scope
	report.Provenance = metadata.Provenance
	report.Summary.PartialTransactions = metadata.Summary.PartialTransactions
	report.Summary.UnknownTransactions = metadata.Summary.UnknownTransactions
	return report
}

func containsReason(reasons []string, want string) bool {
	for _, reason := range reasons {
		if reason == want {
			return true
		}
	}
	return false
}

// MariaDB selectors are merged before the scope check: a v3 report records
// matched identities one by one, a newer one as ranges (#383 QA).
func TestComparabilityMergesMariaDBSelectors(t *testing.T) {
	scope := func(include, exclude []string) string {
		return canonicalScopeKey(InputSnapshotFilters{}, &InputSelection{
			ResolvedGTIDFlavor: "mariadb",
			IncludeGTIDs:       include,
			ExcludeGTIDs:       exclude,
		})
	}
	base := scope([]string{"0-7-1..3", "0-8-5"}, []string{"0-7-2"})
	for _, same := range [][2][]string{
		{{"0-7-1", "0-7-2", "0-7-3", "0-8-5"}, {"0-7-2"}},
		{{"0-8-5", "0-7-2..3", "0-7-1..2"}, {" 0-7-2 "}},
		{{"0-7-1..3,0-8-5"}, {"0-7-2..2"}},
		{{"0-7-1..3", "0-7-2..2", "0-8-5"}, {"0-7-2"}}, // a range inside another
	} {
		if got := scope(same[0], same[1]); got != base {
			t.Fatalf("%v: scope %s, want %s", same, got, base)
		}
	}
	for _, other := range [][2][]string{
		{{"0-7-1..4", "0-8-5"}, {"0-7-2"}},
		{{"0-7-1..3", "0-9-5"}, {"0-7-2"}},
		{{"0-7-1..3", "0-8-5"}, nil},
		{{"0-7-1 ..3", "0-8-5"}, {"0-7-2"}},
	} {
		if got := scope(other[0], other[1]); got == base {
			t.Fatalf("%v: same scope as base", other)
		}
	}
	// #384 QA F1: a contained range keeps the outer end, so 1..10 with 3..4
	// inside is not the narrower 1..4.
	if scope([]string{"0-7-1..10", "0-7-3..4"}, nil) == scope([]string{"0-7-1..4"}, nil) {
		t.Fatal("0-7-1..10,0-7-3..4 has the scope of 0-7-1..4")
	}
}
