package benchmark

import (
	"bytes"
	"encoding/json"
	"time"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/ipc"
	"github.com/apache/arrow/go/v17/arrow/memory"
	lp "github.com/influxdata/line-protocol"
)

// CSV is zero to preserve the original postgres_copy writer and table.
type copyFormat int

const (
	copyCSV copyFormat = iota
	copyInflux
	copyArrow
	copyOTLP
	copyJSONL
	copyPromWrite
)

var copyFormats = [...]struct {
	name, options string
	tableTarget   bool // false when the payload names its measurement or metric
	encode        func(*bytes.Buffer, string, []DataPoint) error
}{
	copyCSV:       {"COPY CSV", "csv", true, encodeCSV},
	copyInflux:    {"COPY InfluxDB LP", "influxdb, precision 'ms'", false, encodeInflux},
	copyArrow:     {"COPY Arrow IPC", "arrow", true, encodeArrow},
	copyOTLP:      {"COPY OTLP Logs", "otlp, signal 'logs', pipeline_name 'greptime_identity'", true, encodeOTLP},
	copyJSONL:     {"COPY JSONL", "jsonl", true, encodeJSONL},
	copyPromWrite: {"COPY Prometheus RW", "promwrite", false, encodePromWrite},
}

var tagNames = [...]string{"host", "region", "datacenter", "service"}
var fieldNames = [...]string{"cpu", "memory", "disk_util", "net_in", "net_out"}

func (p DataPoint) tags() [len(tagNames)]string {
	return [...]string{p.Host, p.Region, p.Datacenter, p.Service}
}
func (p DataPoint) fields() [len(fieldNames)]float64 {
	return [...]float64{p.CPU, p.Memory, p.DiskUtil, p.NetIn, p.NetOut}
}

func encodeJSONL(buf *bytes.Buffer, _ string, points []DataPoint) error {
	enc := json.NewEncoder(buf)
	for i := range points {
		if err := enc.Encode(&points[i]); err != nil {
			return err
		}
	}
	return nil
}

func encodeInflux(buf *bytes.Buffer, table string, points []DataPoint) error {
	enc := lp.NewEncoder(buf)
	enc.SetPrecision(time.Millisecond)
	enc.FailOnFieldErr(true)
	for _, p := range points {
		if _, err := enc.Encode(influxPoint(table, p)); err != nil {
			return err
		}
	}
	return nil
}

var ipcSchema = func() *arrow.Schema {
	var cols []arrow.Field
	for _, name := range tagNames {
		cols = append(cols, arrow.Field{Name: name, Type: arrow.BinaryTypes.String, Nullable: true})
	}
	for _, name := range fieldNames {
		cols = append(cols, arrow.Field{Name: name, Type: arrow.PrimitiveTypes.Float64, Nullable: true})
	}
	cols = append(cols, arrow.Field{Name: "ts", Type: &arrow.TimestampType{Unit: arrow.Millisecond}})
	return arrow.NewSchema(cols, nil)
}()

func encodeArrow(buf *bytes.Buffer, _ string, points []DataPoint) error {
	b := array.NewRecordBuilder(memory.DefaultAllocator, ipcSchema)
	defer b.Release()
	b.Reserve(len(points))
	for _, p := range points {
		for i, v := range p.tags() {
			b.Field(i).(*array.StringBuilder).Append(v)
		}
		for i, v := range p.fields() {
			b.Field(len(tagNames) + i).(*array.Float64Builder).Append(v)
		}
		b.Field(len(tagNames) + len(fieldNames)).(*array.TimestampBuilder).Append(arrow.Timestamp(p.Timestamp.UnixMilli()))
	}
	rec := b.NewRecord()
	defer rec.Release()
	stream := ipc.NewWriter(buf, ipc.WithSchema(ipcSchema))
	if err := stream.Write(rec); err != nil {
		_ = stream.Close()
		return err
	}
	return stream.Close()
}
