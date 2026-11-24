package benchmark

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"time"

	influxdb2 "github.com/influxdata/influxdb-client-go/v2"
	"github.com/influxdata/influxdb-client-go/v2/api/write"
)

type InfluxDBWriter struct {
	client   influxdb2.Client
	writeAPI interface {
		WritePoint(ctx context.Context, point ...*write.Point) error
	}
	tableName string
}

func (w *InfluxDBWriter) Name() string { return "InfluxDB LP" }

func (w *InfluxDBWriter) Setup(cfg *Config) error {
	w.tableName = cfg.TableName

	// GreptimeDB serves InfluxDB v2 API under /v1/influxdb prefix.
	// The influxdb2 Go client appends /api/v2/write internally.
	serverURL := fmt.Sprintf("http://%s:4000/v1/influxdb", cfg.Host)
	// The token format is "username:password" for GreptimeDB.
	token := ""
	if cfg.User != "" || cfg.Password != "" {
		token = cfg.User + ":" + cfg.Password
	}

	httpClient := &http.Client{
		Transport: &http.Transport{
			DialContext:         (&net.Dialer{Timeout: 10 * time.Second}).DialContext,
			MaxIdleConns:        cfg.Concurrency + 2,
			MaxIdleConnsPerHost: cfg.Concurrency + 2,
			IdleConnTimeout:     90 * time.Second,
		},
	}
	opts := influxdb2.DefaultOptions().SetHTTPClient(httpClient)
	w.client = influxdb2.NewClientWithOptions(serverURL, token, opts)
	w.writeAPI = w.client.WriteAPIBlocking("", cfg.Database)
	return nil
}

func (w *InfluxDBWriter) WriteBatch(ctx context.Context, points []DataPoint) error {
	influxPoints := make([]*write.Point, len(points))
	for i, p := range points {
		influxPoints[i] = influxPoint(w.tableName, p)
	}
	return w.writeAPI.WritePoint(ctx, influxPoints...)
}

func influxPoint(table string, p DataPoint) *write.Point {
	return influxdb2.NewPoint(
		table,
		map[string]string{
			"host":       p.Host,
			"region":     p.Region,
			"datacenter": p.Datacenter,
			"service":    p.Service,
		},
		map[string]interface{}{
			"cpu":       p.CPU,
			"memory":    p.Memory,
			"disk_util": p.DiskUtil,
			"net_in":    p.NetIn,
			"net_out":   p.NetOut,
		},
		p.Timestamp,
	)
}

func (w *InfluxDBWriter) Close() error {
	if w.client != nil {
		w.client.Close()
	}
	return nil
}
