package benchmark

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"github.com/GreptimeTeam/greptime-proto/go/prometheus/remote"
	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/ipc"
	"github.com/klauspost/compress/snappy"
	collector "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	"google.golang.org/protobuf/proto"
)

// Inspect the wire payload, not just its row count. A matching COPY tag would
// not catch unit errors or writing one field's value into another column.
func TestCopyPayloads(t *testing.T) {
	pts := GenerateData(2, 1, 42)
	pts[0] = DataPoint{
		Host: "h", Region: "r", Datacenter: "dc", Service: "svc",
		CPU: 1.5, Memory: 2, DiskUtil: 3, NetIn: 4, NetOut: 5,
		Timestamp: time.UnixMilli(1704067200123).UTC(),
	}
	pts[1].Host = "host with space,comma"
	const table = "benchmark_test"
	encode := func(t *testing.T, format copyFormat) *bytes.Buffer {
		t.Helper()
		var buf bytes.Buffer
		if err := copyFormats[format].encode(&buf, table, pts); err != nil {
			t.Fatal(err)
		}
		return &buf
	}
	t.Run("jsonl", func(t *testing.T) {
		lines := strings.Split(strings.TrimSuffix(encode(t, copyJSONL).String(), "\n"), "\n")
		if len(lines) != len(pts) {
			t.Fatal(lines)
		}
		const want = `{"host":"h","region":"r","datacenter":"dc","service":"svc","cpu":1.5,"memory":2,"disk_util":3,"net_in":4,"net_out":5,"ts":"2024-01-01T00:00:00.123Z"}`
		if lines[0] != want {
			t.Fatalf("first JSONL record:\ngot  %s\nwant %s", lines[0], want)
		}
	})
	t.Run("influxdb", func(t *testing.T) {
		lines := strings.Split(strings.TrimSuffix(encode(t, copyInflux).String(), "\n"), "\n")
		if len(lines) != 2 || !strings.HasPrefix(lines[1], table+",") || !strings.Contains(lines[1], `host=host\ with\ space\,comma`) || !strings.HasSuffix(lines[1], " 1704067200001") {
			t.Fatal(lines)
		}
	})
	t.Run("arrow", func(t *testing.T) {
		stream, err := ipc.NewReader(encode(t, copyArrow))
		if err != nil {
			t.Fatal(err)
		}
		defer stream.Release()
		if !stream.Next() {
			t.Fatalf("missing IPC batch: %v", stream.Err())
		}
		r := stream.Record()
		if r.NumRows() != 2 || r.NumCols() != 10 ||
			r.Column(0).(*array.String).Value(1) != pts[1].Host ||
			r.Column(8).(*array.Float64).Value(1) != pts[1].NetOut ||
			r.Column(9).(*array.Timestamp).Value(1) != arrow.Timestamp(pts[1].Timestamp.UnixMilli()) {
			t.Fatal(r)
		}
		if stream.Next() || stream.Err() != nil {
			t.Fatalf("unexpected IPC tail: %v", stream.Err())
		}
	})
	t.Run("otlp", func(t *testing.T) {
		var request collector.ExportLogsServiceRequest
		if err := proto.Unmarshal(encode(t, copyOTLP).Bytes(), &request); err != nil {
			t.Fatal(err)
		}
		records := request.ResourceLogs[0].ScopeLogs[0].LogRecords
		if len(records) != 2 {
			t.Fatalf("got %d records, want 2", len(records))
		}
		r := records[1]
		if r.TimeUnixNano != uint64(pts[1].Timestamp.UnixNano()) || r.Body.GetStringValue() != "benchmark" ||
			len(r.Attributes) != 9 || r.Attributes[0].Value.GetStringValue() != pts[1].Host ||
			r.Attributes[8].Value.GetDoubleValue() != pts[1].NetOut {
			t.Fatal(r)
		}
	})
	t.Run("promwrite", func(t *testing.T) {
		raw, err := snappy.Decode(nil, encode(t, copyPromWrite).Bytes())
		if err != nil {
			t.Fatal(err)
		}
		var req remote.WriteRequest
		if err := proto.Unmarshal(raw, &req); err != nil {
			t.Fatal(err)
		}
		if len(req.Timeseries) != 10 {
			t.Fatalf("got %d series", len(req.Timeseries))
		}
		for i, s := range req.Timeseries {
			p := pts[i/5]
			field := i % 5
			if s.Labels[0].Value != table || s.Labels[2].Value != fieldNames[field] || s.Labels[3].Value != p.Host || s.Samples[0].Timestamp != p.Timestamp.UnixMilli() || s.Samples[0].Value != p.fields()[field] {
				t.Fatal(s)
			}
		}
	})
}
