package analyzer

import (
	"binlogviz/internal/binlog"
	"binlogviz/internal/model"
)

func testNormalizeRawEvent(raw binlog.RawEvent) (*model.NormalizedEvent, error) {
	var ev model.NormalizedEvent
	ok, err := binlog.NormalizeRawEventPtrInto(&raw, &ev)
	if err != nil || !ok {
		return nil, err
	}
	return &ev, nil
}

func testNormalizeRawEventInto(raw binlog.RawEvent, dst *model.NormalizedEvent) (bool, error) {
	return binlog.NormalizeRawEventPtrInto(&raw, dst)
}
