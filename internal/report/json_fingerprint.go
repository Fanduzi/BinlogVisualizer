// Package report renders the statement fingerprint ranking for JSON reports.
package report

import "binlogviz/internal/model"

type jsonFingerprint struct {
	Fingerprint string         `json:"fingerprint"`
	Sample      string         `json:"sample,omitempty"`
	Statements  int            `json:"statements"`
	Rows        int            `json:"rows"`
	ShareOfRows float64        `json:"share_of_rows"`
	Tables      map[string]int `json:"tables,omitempty"`
}

func convertFingerprints(fps []model.StatementFingerprint, mode SQLContextMode) []jsonFingerprint {
	if fps == nil {
		return []jsonFingerprint{}
	}
	result := make([]jsonFingerprint, len(fps))
	for i, f := range fps {
		result[i] = jsonFingerprint{
			Fingerprint: f.Fingerprint,
			Statements:  f.Statements,
			Rows:        f.Rows,
			ShareOfRows: f.ShareOfRows,
			Tables:      copyStringIntMap(f.Tables),
		}
		if mode != SQLContextOff {
			result[i].Sample = f.Sample
		}
	}
	return result
}
