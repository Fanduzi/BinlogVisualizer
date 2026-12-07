package analyzer

import "binlogviz/internal/model"

// EventSink receives the scan and selection events for one analyzer run.
type EventSink interface {
	// Observe sees every scanned event before the selection, because schema
	// changes must be learned even for filtered-out tables.
	Observe(ev model.NormalizedEvent, txnKey, gtid string)
	// NoteSkipped records a row event the selection dropped while its group
	// was open, so the planner can warn that the group was partly kept.
	NoteSkipped(txnKey, gtid string)
	// Note records one event the selection kept.
	Note(ev model.NormalizedEvent)
}

// FilteredDDLSink optionally receives in-range DDL that the object filter leaves out.
type FilteredDDLSink interface {
	NoteFilteredDDL(ev model.NormalizedEvent)
}

func (a *Analyzer) observeSink(ev model.NormalizedEvent) {
	sink := a.opts.EventSink
	if sink == nil {
		return
	}
	gtid, _, _ := a.txnBuilder.touchLocation()
	sink.Observe(ev, a.txnBuilder.CurrentTxnKey(), gtid)
}

func (a *Analyzer) noteSinkSkipped(ev model.NormalizedEvent) {
	sink := a.opts.EventSink
	if sink == nil || ev.EventType != "ROWS" {
		return
	}
	gtid, _, _ := a.txnBuilder.touchLocation()
	sink.NoteSkipped(a.txnBuilder.CurrentTxnKey(), gtid)
}

func (a *Analyzer) noteSinkRetained(ev model.NormalizedEvent) {
	if a.opts.EventSink != nil {
		a.opts.EventSink.Note(ev)
	}
}
