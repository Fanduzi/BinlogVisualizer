package binlog

import "binlogviz/internal/model"

func testNormalizeRawEvent(raw RawEvent) (*model.NormalizedEvent, error) {
	var ev model.NormalizedEvent
	ok, err := NormalizeRawEventPtrInto(&raw, &ev)
	if err != nil || !ok {
		return nil, err
	}
	return &ev, nil
}

func testNormalizeRawEventInto(raw RawEvent, dst *model.NormalizedEvent) (bool, error) {
	return NormalizeRawEventPtrInto(&raw, dst)
}
