package benchmark

import (
	"bytes"

	"github.com/GreptimeTeam/greptime-proto/go/prometheus/remote"
	"github.com/klauspost/compress/snappy"
	collector "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	common "go.opentelemetry.io/proto/otlp/common/v1"
	logs "go.opentelemetry.io/proto/otlp/logs/v1"
	"google.golang.org/protobuf/proto"
)

// Both formats take one protobuf request per COPY (not length-delimited records).
func encodeOTLP(buf *bytes.Buffer, _ string, points []DataPoint) error {
	str := func(s string) *common.AnyValue {
		return &common.AnyValue{Value: &common.AnyValue_StringValue{StringValue: s}}
	}
	scope := &logs.ScopeLogs{LogRecords: make([]*logs.LogRecord, 0, len(points))}
	for _, p := range points {
		r := &logs.LogRecord{
			TimeUnixNano:   uint64(p.Timestamp.UnixNano()),
			Body:           str("benchmark"),
			SeverityNumber: logs.SeverityNumber_SEVERITY_NUMBER_INFO,
		}
		for i, v := range p.tags() {
			r.Attributes = append(r.Attributes, &common.KeyValue{Key: tagNames[i], Value: str(v)})
		}
		for i, v := range p.fields() {
			r.Attributes = append(r.Attributes, &common.KeyValue{Key: fieldNames[i], Value: &common.AnyValue{Value: &common.AnyValue_DoubleValue{DoubleValue: v}}})
		}
		scope.LogRecords = append(scope.LogRecords, r)
	}
	body, err := proto.Marshal(&collector.ExportLogsServiceRequest{ResourceLogs: []*logs.ResourceLogs{{ScopeLogs: []*logs.ScopeLogs{scope}}}})
	if err != nil {
		return err
	}
	_, err = buf.Write(body)
	return err
}

// A remote-write sample is scalar. Keep all five fields by giving each its
// own series (field label), within one metric named after the benchmark table.
func encodePromWrite(buf *bytes.Buffer, table string, points []DataPoint) error {
	req := &remote.WriteRequest{Timeseries: make([]*remote.TimeSeries, 0, len(points)*len(fieldNames))}
	for _, p := range points {
		for i, v := range p.fields() {
			req.Timeseries = append(req.Timeseries, &remote.TimeSeries{
				Labels: []*remote.Label{
					{Name: "__name__", Value: table},
					{Name: "datacenter", Value: p.Datacenter},
					{Name: "field", Value: fieldNames[i]},
					{Name: "host", Value: p.Host},
					{Name: "region", Value: p.Region},
					{Name: "service", Value: p.Service},
				},
				Samples: []*remote.Sample{{Timestamp: p.Timestamp.UnixMilli(), Value: v}},
			})
		}
	}
	body, err := proto.Marshal(req)
	if err != nil {
		return err
	}
	_, err = buf.Write(snappy.Encode(nil, body))
	return err
}
