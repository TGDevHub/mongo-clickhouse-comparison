package main

import (
	"context"
	"fmt"
	"log"
	"math/rand"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	ch "github.com/ClickHouse/clickhouse-go/v2"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
	"go.mongodb.org/mongo-driver/mongo/readconcern"
	"go.mongodb.org/mongo-driver/mongo/writeconcern"
)

var (
	opCounter = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "benchmark_ops_total",
			Help: "Total operations by db and op",
		}, []string{"db", "op"},
	)
	lastDuration = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "benchmark_last_seconds",
			Help: "Last operation duration seconds (per op)",
		}, []string{"db", "op"},
	)
	dataSize = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "benchmark_data_bytes",
			Help: "Approx data size by DB (bytes)",
		}, []string{"db"},
	)
	durationHist = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "benchmark_op_seconds",
			Help:    "Operation duration seconds (per op)",
			Buckets: prometheus.ExponentialBuckets(0.0005, 2, 20),
		}, []string{"db", "op"},
	)
	phaseGauge = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "benchmark_phase",
			Help: "Warmup/Measure/Cooldown phase marker",
		}, []string{"phase"},
	)
)

type LogRecord struct {
	Timestamp time.Time `bson:"timestamp"`
	Level     string    `bson:"level"`
	Message   string    `bson:"message"`
	UserID    uint32    `bson:"user_id"`
}

func init() {
	prometheus.MustRegister(opCounter)
	prometheus.MustRegister(lastDuration)
	prometheus.MustRegister(dataSize)
	prometheus.MustRegister(durationHist)
	prometheus.MustRegister(phaseGauge)

	durationHist.WithLabelValues("mongo", "insert")
	durationHist.WithLabelValues("mongo", "query")
	durationHist.WithLabelValues("clickhouse", "insert")
	durationHist.WithLabelValues("clickhouse", "query")
}

func randString(n int) string {
	const letters = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ"
	sb := strings.Builder{}
	for i := 0; i < n; i++ {
		sb.WriteByte(letters[rand.Intn(len(letters))])
	}
	return sb.String()
}

func randomLog() interface{} {
	return LogRecord{
		Timestamp: time.Now().UTC(),
		Level:     []string{"INFO", "WARN", "ERROR"}[rand.Intn(3)],
		Message:   randString(40),
		UserID:    uint32(rand.Intn(10000)),
	}
}

func getIntEnv(key string, def int) int {
	if v := os.Getenv(key); v != "" {
		if parsed, err := strconv.Atoi(v); err == nil {
			return parsed
		}
	}
	return def
}

func insertMongo(ctx context.Context, uri string, n int, useIndex bool, wc *writeconcern.WriteConcern) {
	client, err := mongo.Connect(ctx, options.Client().ApplyURI(uri).SetWriteConcern(wc).SetReadConcern(readconcern.Local()))
	if err != nil {
		log.Fatalf("mongo connect: %v", err)
	}
	defer client.Disconnect(ctx)
	coll := client.Database("logs_test").Collection("logs")

	if useIndex {
		_, _ = coll.Indexes().CreateOne(ctx, mongo.IndexModel{Keys: bson.D{{Key: "level", Value: 1}}})
	}

	if n == 0 {
		var stats bson.M
		if err := client.Database("logs_test").RunCommand(ctx, bson.M{"dbStats": 1}).Decode(&stats); err == nil {
			var total float64
			if v, ok := stats["storageSize"]; ok {
				switch t := v.(type) {
				case int32:
					total += float64(t)
				case int64:
					total += float64(t)
				case float64:
					total += t
				}
			}
			if v, ok := stats["indexSize"]; ok {
				switch t := v.(type) {
				case int32:
					total += float64(t)
				case int64:
					total += float64(t)
				case float64:
					total += t
				}
			}
			if total > 0 {
				dataSize.WithLabelValues("mongo").Set(total)
			}
		}
		return
	}
}

func insertClickHouse(ctx context.Context, dsn string, n int) {
	conn, err := ch.Open(&ch.Options{
		Addr: []string{dsn},
		Auth: ch.Auth{
			Database: "default",
			Username: "default",
			Password: "",
		},
	})
	if err != nil {
		log.Fatalf("clickhouse connect: %v", err)
	}
	defer conn.Close()

	_ = conn.Exec(ctx, `
CREATE TABLE IF NOT EXISTS logs (
    timestamp DateTime,
    level String,
    message String,
    user_id UInt32
) ENGINE = MergeTree()
PARTITION BY toYYYYMM(timestamp)
ORDER BY (timestamp)
SETTINGS index_granularity = 8192
`)

	if n == 0 {
		var sizeUint uint64
		if err := conn.QueryRow(ctx, "SELECT COALESCE(sum(bytes_on_disk),0) FROM system.parts WHERE database=currentDatabase() AND table='logs' AND active").Scan(&sizeUint); err == nil {
			dataSize.WithLabelValues("clickhouse").Set(float64(sizeUint))
		}
		return
	}
}

func ensureClickHouseSchema(ctx context.Context, dsn string) {
	conn, err := ch.Open(&ch.Options{
		Addr: []string{dsn},
		Auth: ch.Auth{Database: "default", Username: "default", Password: ""},
	})
	if err != nil {
		log.Fatalf("clickhouse connect (ensure): %v", err)
	}
	defer conn.Close()

	_ = conn.Exec(ctx, `
CREATE TABLE IF NOT EXISTS logs (
    timestamp DateTime,
    level String,
    message String,
    user_id UInt32
) ENGINE = MergeTree()
PARTITION BY toYYYYMM(timestamp)
ORDER BY (timestamp)
SETTINGS index_granularity = 8192
`)

	deadline := time.Now().Add(30 * time.Second)
	for {
		var cnt uint64
		err := conn.QueryRow(ctx, "SELECT count() FROM system.tables WHERE database=currentDatabase() AND name='logs'").Scan(&cnt)
		if err == nil && cnt > 0 {
			break
		}
		if time.Now().After(deadline) {
			log.Printf("clickhouse ensure schema timeout: %v", err)
			break
		}
		time.Sleep(500 * time.Millisecond)
	}
}

func optionsFindLimit(l int64) *options.FindOptions {
	o := options.Find()
	o.SetLimit(l)
	return o
}

func main() {
	rand.Seed(time.Now().UnixNano())
	ctx := context.Background()

	n := getIntEnv("BENCH_N", 10000000)
	mongoBatch := getIntEnv("MONGO_BATCH", 1000)
	chBatch := getIntEnv("CH_BATCH", 5000)

	mongoURL := os.Getenv("MONGO_URI")
	if mongoURL == "" {
		mongoURL = os.Getenv("MONGO_URL")
	}
	if mongoURL == "" {
		mongoURL = "mongodb://mongo:27017"
	}
	clickHost := os.Getenv("CLICKHOUSE_HOST")
	if clickHost == "" {
		clickHost = "clickhouse:9000"
	}

	writeConcurrency := getIntEnv("WRITE_CONCURRENCY", 3)
	readConcurrency := getIntEnv("READ_CONCURRENCY", 3)
	readLimit := int64(getIntEnv("READ_LIMIT", 10000))
	metricsOnly := os.Getenv("METRICS_ONLY") == "1"
	warmupSec := time.Duration(getIntEnv("WARMUP_SEC", 60)) * time.Second
	measureSecVal := getIntEnv("MEASURE_SEC", 300)
	measureSec := time.Duration(measureSecVal) * time.Second

	useMongoIndex := os.Getenv("MONGO_USE_INDEX") == "1"

	wc := writeconcern.New(writeconcern.W(1), writeconcern.J(true))

	http.Handle("/metrics", promhttp.Handler())
	go func() {
		log.Println("metrics listening :2112/metrics")
		http.ListenAndServe(":2112", nil)
	}()

	time.Sleep(5 * time.Second)
	if metricsOnly {
		select {}
	}

	insertMongo(ctx, mongoURL, 0, useMongoIndex, wc)
	ensureClickHouseSchema(ctx, clickHost)
	insertClickHouse(ctx, clickHost, 0)

	var measuring int32 = 0
	var enableMeasure = func() {
		atomic.StoreInt32(&measuring, 1)
		phaseGauge.WithLabelValues("measure").Set(1)
		log.Println("MEASURING PHASE STARTED")
	}
	var disableMeasure = func() {
		atomic.StoreInt32(&measuring, 0)
		phaseGauge.WithLabelValues("measure").Set(0)
		log.Println("MEASURING PHASE STOPPED")
	}

	phaseGauge.WithLabelValues("warmup").Set(1)
	time.Sleep(warmupSec)
	phaseGauge.WithLabelValues("warmup").Set(0)

	enableMeasure()
	log.Println("Warming up Mongo and ClickHouse with 10 records each...")
	runMongoInserter(ctx, mongoURL, 10, 10, &measuring, wc, useMongoIndex)
	runCHInserter(ctx, clickHost, 10, 10, &measuring)
	log.Println("Warmup complete.")

	for i := 0; i < writeConcurrency; i++ {
		go func() { runMongoInserter(ctx, mongoURL, mongoBatch, n, &measuring, wc, useMongoIndex) }()
		go func() { runCHInserter(ctx, clickHost, chBatch, n, &measuring) }()
	}
	for i := 0; i < readConcurrency; i++ {
		go func() { runMongoReader(ctx, mongoURL, readLimit, &measuring) }()
		go func() { runCHReader(ctx, clickHost, readLimit, &measuring) }()
	}

	go func() {
		insertMongo(ctx, mongoURL, 0, useMongoIndex, wc)
		insertClickHouse(ctx, clickHost, 0)
		ticker := time.NewTicker(30 * time.Second)
		defer ticker.Stop()
		for range ticker.C {
			insertMongo(ctx, mongoURL, 0, useMongoIndex, wc)
			insertClickHouse(ctx, clickHost, 0)
		}
	}()

	if measureSecVal > 0 {
		time.Sleep(measureSec)
		disableMeasure()
	}

	select {}
}

func runMongoInserter(ctx context.Context, uri string, batchSize int, n int, measuring *int32, wc *writeconcern.WriteConcern, useIndex bool) {
	client, err := mongo.Connect(ctx, options.Client().ApplyURI(uri).SetWriteConcern(wc).SetReadConcern(readconcern.Local()))
	if err != nil {
		log.Fatalf("mongo connect (writer): %v", err)
	}
	defer client.Disconnect(ctx)
	coll := client.Database("logs_test").Collection("logs")

	if useIndex {
		_, _ = coll.Indexes().CreateOne(ctx, mongo.IndexModel{Keys: bson.D{{Key: "level", Value: 1}}})
	}

	inserted := 0
	for n == 0 || inserted < n {
		limit := batchSize
		if n > 0 && inserted+limit > n {
			limit = n - inserted
		}
		batch := make([]interface{}, 0, limit)
		for j := 0; j < limit; j++ {
			batch = append(batch, randomLog())
		}
		if len(batch) == 0 {
			return
		}
		t0 := time.Now()
		unordered := true
		res, err := coll.InsertMany(ctx, batch, &options.InsertManyOptions{Ordered: &unordered})
		if err != nil {
			log.Printf("mongo insert error: %v", err)
			time.Sleep(500 * time.Millisecond)
			continue
		}
		count := len(res.InsertedIDs)
		inserted += count

		d := time.Since(t0).Seconds()
		perOp := d / float64(count)

		lastDuration.WithLabelValues("mongo", "insert").Set(perOp)
		if atomic.LoadInt32(measuring) == 1 {
			opCounter.WithLabelValues("mongo", "insert").Add(float64(count))
			durationHist.WithLabelValues("mongo", "insert").Observe(perOp)
		}
	}
}

func runCHInserter(ctx context.Context, dsn string, batchSize int, n int, measuring *int32) {
	conn, err := ch.Open(&ch.Options{
		Addr: []string{dsn},
		Auth: ch.Auth{Database: "default", Username: "default", Password: ""},
	})
	if err != nil {
		log.Fatalf("clickhouse connect (writer): %v", err)
	}
	defer conn.Close()
	_ = conn.Exec(ctx, `CREATE TABLE IF NOT EXISTS logs (
		timestamp DateTime,
		level String,
		message String,
		user_id UInt32
	) ENGINE = MergeTree() ORDER BY (timestamp)`)

	inserted := 0
	for n == 0 || inserted < n {
		limit := batchSize
		if n > 0 && inserted+limit > n {
			limit = n - inserted
		}
		if limit <= 0 {
			break
		}
		t0 := time.Now()
		batch, err := conn.PrepareBatch(ctx, "INSERT INTO logs")
		if err != nil {
			log.Printf("prepare batch: %v", err)
			time.Sleep(500 * time.Millisecond)
			continue
		}
		for j := 0; j < limit; j++ {
			l := randomLog().(LogRecord)
			if err := batch.Append(l.Timestamp, l.Level, l.Message, l.UserID); err != nil {
				log.Printf("append: %v", err)
			}
		}
		if err := batch.Send(); err != nil {
			log.Printf("batch send: %v", err)
			time.Sleep(500 * time.Millisecond)
			continue
		}
		inserted += limit
		d := time.Since(t0).Seconds()
		perOp := d / float64(limit)

		lastDuration.WithLabelValues("clickhouse", "insert").Set(perOp)
		if atomic.LoadInt32(measuring) == 1 {
			opCounter.WithLabelValues("clickhouse", "insert").Add(float64(limit))
			durationHist.WithLabelValues("clickhouse", "insert").Observe(perOp)
		}
	}
}

func runMongoReader(ctx context.Context, uri string, limit int64, measuring *int32) {
	client, err := mongo.Connect(ctx, options.Client().ApplyURI(uri))
	if err != nil {
		log.Fatalf("mongo connect (reader): %v", err)
	}
	defer client.Disconnect(ctx)
	coll := client.Database("logs_test").Collection("logs")
	for {
		start := time.Now()
		cur, err := coll.Find(ctx, bson.M{"level": "ERROR"}, optionsFindLimit(limit))
		if err != nil {
			log.Printf("mongo find: %v", err)
			time.Sleep(300 * time.Millisecond)
			continue
		}
		count := 0
		for cur.Next(ctx) {
			count++
		}
		d := time.Since(start).Seconds()
		if count > 0 {
			perOp := d / float64(count)
			lastDuration.WithLabelValues("mongo", "query").Set(perOp)
			if atomic.LoadInt32(measuring) == 1 {
				opCounter.WithLabelValues("mongo", "query").Add(float64(count))
				durationHist.WithLabelValues("mongo", "query").Observe(perOp)
			}
		}
		time.Sleep(200 * time.Millisecond)
	}
}

func runCHReader(ctx context.Context, dsn string, limit int64, measuring *int32) {
	conn, err := ch.Open(&ch.Options{
		Addr: []string{dsn},
		Auth: ch.Auth{Database: "default", Username: "default", Password: ""},
	})
	if err != nil {
		log.Fatalf("clickhouse connect (reader): %v", err)
	}
	defer conn.Close()
	for {
		start := time.Now()
		rows, err := conn.Query(ctx, fmt.Sprintf("SELECT timestamp, level, message, user_id FROM logs WHERE level='ERROR' LIMIT %d", limit))
		if err != nil {
			log.Printf("clickhouse query: %v", err)
			ensureClickHouseSchema(ctx, dsn)
			time.Sleep(300 * time.Millisecond)
			continue
		}
		count := 0
		for rows.Next() {
			count++
		}
		d := time.Since(start).Seconds()
		if count > 0 {
			perOp := d / float64(count)
			lastDuration.WithLabelValues("clickhouse", "query").Set(perOp)
			if atomic.LoadInt32(measuring) == 1 {
				opCounter.WithLabelValues("clickhouse", "query").Add(float64(count))
				durationHist.WithLabelValues("clickhouse", "query").Observe(perOp)
			}
		}
		time.Sleep(200 * time.Millisecond)
	}
}
