package benchmark

import (
	"bytes"
	"context"
	"encoding/csv"
	"fmt"
	"strconv"

	"github.com/jackc/pgx/v5"
)

// pgCopyTimestampLayout renders timestamps the way GreptimeDB's CSV decoder
// (arrow-csv) accepts them: space-separated date and time with a fractional
// part matching the TIMESTAMP(3) column precision.
const pgCopyTimestampLayout = "2006-01-02 15:04:05.000"

// PostgresCopyWriter sends one format-specific payload per COPY statement.
// pgx's high-level CopyFrom would send PostgreSQL binary tuples instead.
//
// A COPY stream owns its connection for the duration of the copy, so each
// worker goroutine gets a dedicated connection via NewWorker — one connection
// per worker, the same sizing as the pgxpool-based PostgreSQL INSERT writer.
type PostgresCopyWriter struct {
	format  copyFormat
	cfg     *Config
	copySQL string

	// Per-worker fields, only set on instances returned by NewWorker.
	conn *pgx.Conn
	buf  bytes.Buffer
}

func (w *PostgresCopyWriter) Name() string { return copyFormats[w.format].name }

func (w *PostgresCopyWriter) StoredRows(points int) int {
	if w.format == copyPromWrite {
		return points * len(fieldNames)
	}
	return points
}

func (w *PostgresCopyWriter) Setup(cfg *Config) error {
	w.cfg = cfg
	spec := copyFormats[w.format]
	target := ""
	if spec.tableTarget {
		target = " " + pgx.Identifier{cfg.TableName}.Sanitize()
	}
	w.copySQL = "COPY" + target + " FROM STDIN WITH (FORMAT " + spec.options + ")"
	var ddl string
	switch w.format {
	case copyInflux, copyOTLP:
		return nil // match the auto-created schemas of the HTTP writers
	case copyPromWrite:
		// Pre-create a normal (truncatable) table instead of a logical metric
		// table so consecutive benchmark rounds always start empty.
		ddl = fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (greptime_timestamp TIMESTAMP(3) TIME INDEX,
			greptime_value DOUBLE, host STRING, "region" STRING, datacenter STRING, "service" STRING,
			"field" STRING, PRIMARY KEY (host, "region", datacenter, "service", "field")) ENGINE=mito`, pgx.Identifier{cfg.TableName}.Sanitize())
	default:
		ddl = createTableDDL(cfg.TableName, `"`)
	}
	conn, err := connectPostgres(cfg)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close(context.Background()) }()

	_, err = conn.Exec(context.Background(), ddl)
	return err
}

// NewWorker creates an independent writer with its own connection and
// encoding buffer.
func (w *PostgresCopyWriter) NewWorker() (Writer, error) {
	conn, err := connectPostgres(w.cfg)
	if err != nil {
		return nil, err
	}
	return &PostgresCopyWriter{
		format:  w.format,
		cfg:     w.cfg,
		copySQL: w.copySQL,
		conn:    conn,
	}, nil
}

func (w *PostgresCopyWriter) WriteBatch(ctx context.Context, points []DataPoint) error {
	if len(points) == 0 {
		return nil
	}

	w.buf.Reset()
	if err := copyFormats[w.format].encode(&w.buf, w.cfg.TableName, points); err != nil {
		return err
	}
	tag, err := w.conn.PgConn().CopyFrom(ctx, &w.buf, w.copySQL)
	if err != nil {
		return err
	}
	if want := w.StoredRows(len(points)); tag.RowsAffected() != int64(want) {
		return fmt.Errorf("%s: server acknowledged %d rows, expected %d", w.Name(), tag.RowsAffected(), want)
	}
	return nil
}

func encodeCSV(buf *bytes.Buffer, _ string, points []DataPoint) error {
	cw := csv.NewWriter(buf)
	record := make([]string, 0, numCols)
	for _, p := range points {
		record = record[:0]
		record = append(record,
			p.Host, p.Region, p.Datacenter, p.Service,
			strconv.FormatFloat(p.CPU, 'g', -1, 64),
			strconv.FormatFloat(p.Memory, 'g', -1, 64),
			strconv.FormatFloat(p.DiskUtil, 'g', -1, 64),
			strconv.FormatFloat(p.NetIn, 'g', -1, 64),
			strconv.FormatFloat(p.NetOut, 'g', -1, 64),
			p.Timestamp.Format(pgCopyTimestampLayout),
		)
		if err := cw.Write(record); err != nil {
			return err
		}
	}
	cw.Flush()
	return cw.Error()
}

func (w *PostgresCopyWriter) Close() error {
	if w.conn != nil {
		return w.conn.Close(context.Background())
	}
	return nil
}

// connectPostgres opens a single PostgreSQL protocol connection on port 4003.
func connectPostgres(cfg *Config) (*pgx.Conn, error) {
	dsn := fmt.Sprintf("postgres://%s:%s@%s:4003/%s?sslmode=disable",
		cfg.User, cfg.Password, cfg.Host, cfg.Database)
	return pgx.Connect(context.Background(), dsn)
}
