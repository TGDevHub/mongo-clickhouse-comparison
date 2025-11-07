# mongo-vs-ch benchmark

Запуск (базовый):
1. docker compose up -d --build
2. docker compose logs -f bench (или смотреть в консоли)
3. Grafana: http://localhost:3000 (admin/admin)

Параметры окружения (bench):
- BENCH_N: общее число записей на БД (0 = бесконечно, по умолчанию 1000000)
- MONGO_BATCH (1000), CH_BATCH (5000)
- WRITE_CONCURRENCY (1), READ_CONCURRENCY (1)
- READ_LIMIT (1000)
- MONGO_URI/MONGO_URL (mongodb://mongo:27017), CLICKHOUSE_HOST (clickhouse:9000)