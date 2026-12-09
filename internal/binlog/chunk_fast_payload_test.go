package binlog

import (
	"slices"
	"testing"

	"github.com/go-mysql-org/go-mysql/replication"
)

func TestPayloadIndexCutsAtWrapperEnd(t *testing.T) {
	fixture := readFixture(t, "mysql80_transaction_payload.binlog")
	fdeEnd := binlogMagicSize + int(eventSizeAt(fixture, binlogMagicSize))
	gtid := chunkTestBody(t, fixture, replication.GTID_EVENT)
	payload := chunkTestBody(t, fixture, replication.TRANSACTION_PAYLOAD_EVENT)
	outer := readFixture(t, "mysql-8.0.46-hot-rows-full.binlog")
	table := chunkTestBody(t, outer, replication.TABLE_MAP_EVENT)
	for _, tc := range []struct {
		name string
		gtid replication.EventType
	}{
		{"gtid", replication.GTID_EVENT},
		{"anonymous", replication.ANONYMOUS_GTID_EVENT},
		{"no-gtid", replication.UNKNOWN_EVENT},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data := append([]byte(nil), fixture[:fdeEnd]...)
			data = appendTestChunkEvent(data, replication.TABLE_MAP_EVENT, table)
			var ends []int64
			for range 12 {
				if tc.gtid != replication.UNKNOWN_EVENT {
					data = appendTestChunkEvent(data, tc.gtid, gtid)
				}
				data = appendTestChunkEvent(data, replication.TRANSACTION_PAYLOAD_EVENT, payload)
				ends = append(ends, int64(len(data)))
			}
			mf := mapChunkFixture(t, writeTempBinlog(t, data))
			chunks := IndexMappedChunks(mf, 4, 1)
			if len(chunks) != 4 {
				t.Fatalf("got %d chunks, want 4", len(chunks))
			}
			for _, chunk := range chunks {
				if !slices.Contains(ends, chunk.End) {
					t.Fatalf("chunk end %d is not at a payload boundary", chunk.End)
				}
				if !chunk.IsFirst && !slices.Equal(chunk.TableMapOffsets, []int64{int64(fdeEnd)}) {
					t.Fatalf("table map offsets %v, want only the outer map at %d", chunk.TableMapOffsets, fdeEnd)
				}
			}
		})
	}
}

func TestPayloadIndexKeepsOuterXAUntilResolved(t *testing.T) {
	fixture := readFixture(t, "mysql80_transaction_payload.binlog")
	fdeEnd := binlogMagicSize + int(eventSizeAt(fixture, binlogMagicSize))
	payload := chunkTestBody(t, fixture, replication.TRANSACTION_PAYLOAD_EVENT)
	data := appendChunkQuery(append([]byte(nil), fixture[:fdeEnd]...), "XA START 'chunk'")
	for range 8 {
		data = appendTestChunkEvent(data, replication.TRANSACTION_PAYLOAD_EVENT, payload)
	}
	data = appendChunkQuery(data, "XA COMMIT 'chunk'")
	resolved := int64(len(data))
	for range 4 {
		data = appendTestChunkEvent(data, replication.TRANSACTION_PAYLOAD_EVENT, payload)
	}
	mf := mapChunkFixture(t, writeTempBinlog(t, data))
	chunks := IndexMappedChunks(mf, 4, 1)
	if len(chunks) < 2 || chunks[0].End <= resolved {
		t.Fatalf("expected first cut after the XA resolution and a payload, got %+v", chunks)
	}
}
