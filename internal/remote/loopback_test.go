package remote

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
)

type stubMySQLBehavior struct {
	stallProbe      bool
	dumpDelay       time.Duration
	dumpErrCode     uint16
	dumpErrMsg      string
	dumpEventFrames [][]byte
	manifest        []LogFile
}

func startStubMySQLServer(t *testing.T, behavior stubMySQLBehavior) (string, uint16) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	stop := make(chan struct{})
	done := make(chan struct{})
	t.Cleanup(func() {
		close(stop)
		_ = ln.Close()
		<-done
	})

	go func() {
		defer close(done)
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go handleStubMySQLConn(conn, behavior, stop)
		}
	}()

	addr := ln.Addr().(*net.TCPAddr)
	return addr.IP.String(), uint16(addr.Port)
}

func handleStubMySQLConn(conn net.Conn, behavior stubMySQLBehavior, stop <-chan struct{}) {
	defer func() { _ = conn.Close() }()
	if err := writeMySQLPacket(conn, 0, stubHandshakePayload()); err != nil {
		return
	}
	if _, _, err := readMySQLPacket(conn); err != nil {
		return
	}
	if err := writeMySQLPacket(conn, 2, stubOKPayload()); err != nil {
		return
	}

	for {
		payload, seq, err := readMySQLPacket(conn)
		if err != nil || len(payload) == 0 {
			return
		}
		cmd := payload[0]
		switch cmd {
		case mysql.COM_QUERY:
			query := strings.TrimSpace(string(payload[1:]))
			if strings.EqualFold(query, "SHOW BINARY LOGS") {
				if behavior.stallProbe {
					select {
					case <-stop:
					case <-time.After(5 * time.Second):
					}
					return
				}
				if err := writeShowBinaryLogs(conn, seq+1, behavior.manifest); err != nil {
					return
				}
				continue
			}
			if strings.Contains(strings.ToUpper(query), "BINLOG_CHECKSUM") && strings.HasPrefix(strings.ToUpper(query), "SHOW") {
				if err := writeTwoColResult(conn, seq+1, "Variable_name", "Value", [][2]string{{"binlog_checksum", "NONE"}}); err != nil {
					return
				}
				continue
			}
			if err := writeMySQLPacket(conn, seq+1, stubOKPayload()); err != nil {
				return
			}
		case mysql.COM_REGISTER_SLAVE:
			if err := writeMySQLPacket(conn, seq+1, stubOKPayload()); err != nil {
				return
			}
		case mysql.COM_BINLOG_DUMP, mysql.COM_BINLOG_DUMP_GTID:
			if behavior.dumpDelay > 0 {
				select {
				case <-stop:
					return
				case <-time.After(behavior.dumpDelay):
				}
			}
			nextSeq := seq + 1
			if behavior.dumpErrCode != 0 {
				_ = writeMySQLPacket(conn, nextSeq, stubErrPayload(behavior.dumpErrCode, "HY000", behavior.dumpErrMsg))
				return
			}
			for _, frame := range behavior.dumpEventFrames {
				pkt := make([]byte, 1+len(frame))
				pkt[0] = mysql.OK_HEADER
				copy(pkt[1:], frame)
				if err := writeMySQLPacket(conn, nextSeq, pkt); err != nil {
					return
				}
				nextSeq++
			}
			<-stop
			return
		case mysql.COM_QUIT:
			return
		default:
			if err := writeMySQLPacket(conn, seq+1, stubOKPayload()); err != nil {
				return
			}
		}
	}
}

func stubHandshakePayload() []byte {
	var b []byte
	b = append(b, 10)
	b = append(b, []byte("8.0.46\x00")...)
	b = binary.LittleEndian.AppendUint32(b, 1)
	b = append(b, []byte("12345678")...)
	b = append(b, 0)
	caps := uint32(mysql.CLIENT_PROTOCOL_41 | mysql.CLIENT_SECURE_CONNECTION | mysql.CLIENT_PLUGIN_AUTH)
	b = binary.LittleEndian.AppendUint16(b, uint16(caps&0xffff))
	b = append(b, 0x21)
	b = binary.LittleEndian.AppendUint16(b, 0x0002)
	b = binary.LittleEndian.AppendUint16(b, uint16((caps>>16)&0xffff))
	b = append(b, 21)
	b = append(b, make([]byte, 10)...)
	b = append(b, []byte("123456789012\x00")...)
	b = append(b, []byte("mysql_native_password\x00")...)
	return b
}

func stubOKPayload() []byte {
	return []byte{mysql.OK_HEADER, 0, 0, 2, 0, 0, 0}
}

func stubErrPayload(code uint16, state, msg string) []byte {
	b := []byte{mysql.ERR_HEADER}
	b = binary.LittleEndian.AppendUint16(b, code)
	b = append(b, '#')
	b = append(b, []byte(state)...)
	b = append(b, []byte(msg)...)
	return b
}

func writeShowBinaryLogs(conn net.Conn, seq byte, manifest []LogFile) error {
	rows := make([][2]string, len(manifest))
	for i, entry := range manifest {
		rows[i] = [2]string{entry.Name, formatInt64(entry.Size)}
	}
	return writeTwoColResult(conn, seq, "Log_name", "File_size", rows)
}

func formatInt64(v int64) string {
	if v == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for v > 0 {
		i--
		buf[i] = byte('0' + v%10)
		v /= 10
	}
	return string(buf[i:])
}

func writeTwoColResult(conn net.Conn, seq byte, col1, col2 string, rows [][2]string) error {
	if err := writeMySQLPacket(conn, seq, []byte{2}); err != nil {
		return err
	}
	seq++
	for _, name := range []string{col1, col2} {
		if err := writeMySQLPacket(conn, seq, stubColDefPayload(name)); err != nil {
			return err
		}
		seq++
	}
	if err := writeMySQLPacket(conn, seq, []byte{mysql.EOF_HEADER, 0, 0, 2, 0}); err != nil {
		return err
	}
	seq++
	for _, row := range rows {
		var pkt []byte
		pkt = appendLenEncString(pkt, row[0])
		pkt = appendLenEncString(pkt, row[1])
		if err := writeMySQLPacket(conn, seq, pkt); err != nil {
			return err
		}
		seq++
	}
	return writeMySQLPacket(conn, seq, []byte{mysql.EOF_HEADER, 0, 0, 2, 0})
}

func stubColDefPayload(name string) []byte {
	var b []byte
	for _, s := range []string{"def", "", "", "", name, name} {
		b = appendLenEncString(b, s)
	}
	b = append(b, 0x0c)
	b = binary.LittleEndian.AppendUint16(b, 33)
	b = binary.LittleEndian.AppendUint32(b, 255)
	b = append(b, mysql.MYSQL_TYPE_VAR_STRING)
	b = binary.LittleEndian.AppendUint16(b, 0)
	b = append(b, 0, 0, 0)
	return b
}

func appendLenEncString(dst []byte, s string) []byte {
	dst = append(dst, byte(len(s)))
	return append(dst, s...)
}

func readMySQLPacket(conn net.Conn) ([]byte, byte, error) {
	var hdr [4]byte
	if _, err := io.ReadFull(conn, hdr[:]); err != nil {
		return nil, 0, err
	}
	n := int(hdr[0]) | int(hdr[1])<<8 | int(hdr[2])<<16
	payload := make([]byte, n)
	if _, err := io.ReadFull(conn, payload); err != nil {
		return nil, 0, err
	}
	return payload, hdr[3], nil
}

func writeMySQLPacket(conn net.Conn, seq byte, payload []byte) error {
	var hdr [4]byte
	n := len(payload)
	hdr[0] = byte(n)
	hdr[1] = byte(n >> 8)
	hdr[2] = byte(n >> 16)
	hdr[3] = seq
	if _, err := conn.Write(hdr[:]); err != nil {
		return err
	}
	_, err := conn.Write(payload)
	return err
}

func stubRotateEventFrame(name string, pos uint64) []byte {
	body := make([]byte, 8+len(name))
	binary.LittleEndian.PutUint64(body, pos)
	copy(body[8:], name)
	size := replication.EventHeaderSize + len(body)
	raw := make([]byte, size)
	raw[4] = byte(replication.ROTATE_EVENT)
	binary.LittleEndian.PutUint32(raw[5:], 1)
	binary.LittleEndian.PutUint32(raw[9:], uint32(size))
	copy(raw[replication.EventHeaderSize:], body)
	return raw
}

func TestOpenProbeTimeoutHonoredAndClearedBeforeDump(t *testing.T) {
	prev := probeTimeout
	probeTimeout = 120 * time.Millisecond
	t.Cleanup(func() { probeTimeout = prev })

	t.Run("stalled probe times out promptly", func(t *testing.T) {
		host, port := startStubMySQLServer(t, stubMySQLBehavior{stallProbe: true})
		start := time.Now()
		_, err := Open(t.Context(), Config{
			Host:    host,
			Port:    port,
			User:    "replica",
			SSLMode: SSLDisabled,
		})
		elapsed := time.Since(start)
		if err == nil {
			t.Fatal("expected stalled probe to fail with timeout")
		}
		if elapsed > 2*time.Second {
			t.Fatalf("stalled probe took %v, want prompt timeout near %v", elapsed, probeTimeout)
		}
		var rerr *Error
		if !errors.As(err, &rerr) {
			t.Fatalf("expected *remote.Error, got %T: %v", err, err)
		}
		if !strings.Contains(err.Error(), "timeout") && !strings.Contains(err.Error(), "deadline") {
			t.Fatalf("expected timeout error, got %v", err)
		}
	})

	t.Run("deadline cleared before idle dump stream", func(t *testing.T) {
		frame := stubRotateEventFrame("mysql-bin.000001", 4)
		host, port := startStubMySQLServer(t, stubMySQLBehavior{
			manifest:        []LogFile{{Name: "mysql-bin.000001", Size: 1000}},
			dumpDelay:       300 * time.Millisecond,
			dumpEventFrames: [][]byte{frame},
		})
		src, err := Open(t.Context(), Config{
			Host:    host,
			Port:    port,
			User:    "replica",
			SSLMode: SSLDisabled,
		})
		if err != nil {
			t.Fatalf("Open failed: %v", err)
		}
		defer src.Close()

		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancel()
		got, err := src.Next(ctx)
		if err != nil {
			t.Fatalf("Next after idle dump delay failed (probe deadline leaked?): %v", err)
		}
		if len(got) != len(frame) {
			t.Fatalf("frame length = %d, want %d", len(got), len(frame))
		}
	})
}

func TestOpenPurgedGTIDError1236MapsToReasonStartFile(t *testing.T) {
	host, port := startStubMySQLServer(t, stubMySQLBehavior{
		manifest:    []LogFile{{Name: "mysql-bin.000001", Size: 1000}},
		dumpErrCode: 1236,
		dumpErrMsg:  "Cannot replicate because the source purged required binary logs",
	})
	set, flavor, err := ParseStartGTID("3E11FA47-71CA-11E1-9E33-C80AA9429562:1-5")
	if err != nil {
		t.Fatal(err)
	}
	src, err := Open(t.Context(), Config{
		Host:    host,
		Port:    port,
		User:    "replica",
		SSLMode: SSLDisabled,
		GTIDSet: set,
		Flavor:  flavor,
	})
	if err != nil {
		var rerr *Error
		if errors.As(err, &rerr) && rerr.Reason == ReasonStartFile {
			return
		}
		t.Fatalf("Open error = %v, want nil or ReasonStartFile", err)
	}
	defer src.Close()

	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	_, err = src.Next(ctx)
	var rerr *Error
	if !errors.As(err, &rerr) || rerr.Reason != ReasonStartFile {
		t.Fatalf("Next error = %v, want *remote.Error with ReasonStartFile", err)
	}
}
