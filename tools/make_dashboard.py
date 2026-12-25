"""Генерирует JSON-дашборд Grafana для практической работы 5.

Запуск:
    py tools/make_dashboard.py
"""

import json
from pathlib import Path

DS = {"type": "prometheus", "uid": "prometheus"}
ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "monitoring" / "grafana" / "dashboards" / "kafka-connect-debezium.json"

panels = []
next_id = 1


def row(title, y):
    global next_id
    panel = {
        "id": next_id,
        "type": "row",
        "title": title,
        "collapsed": False,
        "gridPos": {"h": 1, "w": 24, "x": 0, "y": y},
        "panels": [],
    }
    next_id += 1
    panels.append(panel)


def stat(title, expr, x, y, unit="short", description="", thresholds=None):
    global next_id
    if thresholds is None:
        thresholds = [{"color": "green", "value": None}]
    panel = {
        "id": next_id,
        "type": "stat",
        "title": title,
        "description": description,
        "datasource": DS,
        "gridPos": {"h": 4, "w": 6, "x": x, "y": y},
        "targets": [
            {
                "datasource": DS,
                "editorMode": "code",
                "expr": expr,
                "instant": True,
                "range": False,
                "legendFormat": "__auto",
                "refId": "A",
            }
        ],
        "fieldConfig": {
            "defaults": {
                "unit": unit,
                "decimals": 0,
                "thresholds": {
                    "mode": "absolute",
                    "steps": thresholds,
                },
            },
            "overrides": [],
        },
        "options": {
            "reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False},
            "orientation": "auto",
            "textMode": "auto",
            "colorMode": "value",
            "graphMode": "area",
            "justifyMode": "auto",
        },
    }
    next_id += 1
    panels.append(panel)


def timeseries(title, targets, x, y, w=12, h=8, unit="short", description=""):
    """targets: список кортежей (expr, legend)."""
    global next_id
    ref_ids = "ABCDEFGH"
    panel = {
        "id": next_id,
        "type": "timeseries",
        "title": title,
        "description": description,
        "datasource": DS,
        "gridPos": {"h": h, "w": w, "x": x, "y": y},
        "targets": [
            {
                "datasource": DS,
                "editorMode": "code",
                "expr": expr,
                "legendFormat": legend,
                "range": True,
                "instant": False,
                "refId": ref_ids[i],
            }
            for i, (expr, legend) in enumerate(targets)
        ],
        "fieldConfig": {
            "defaults": {
                "unit": unit,
                "custom": {
                    "drawStyle": "line",
                    "lineInterpolation": "linear",
                    "lineWidth": 1,
                    "fillOpacity": 8,
                    "showPoints": "never",
                    "spanNulls": True,
                },
            },
            "overrides": [],
        },
        "options": {
            "legend": {"displayMode": "list", "placement": "bottom", "showLegend": True},
            "tooltip": {"mode": "multi", "sort": "none"},
        },
    }
    next_id += 1
    panels.append(panel)


row("1. Состояние Kafka Connect и Debezium", 0)
POSITIVE = [{"color": "red", "value": None}, {"color": "green", "value": 1}]
FAILED = [{"color": "green", "value": None}, {"color": "red", "value": 1}]

stat(
    "Задач выполняется",
    'sum(kafka_connect_worker_connector_running_task_count{connector="pg-connector"}) or vector(0)',
    0,
    1,
    description="Сколько задач коннектора pg-connector сейчас находится в состоянии RUNNING.",
    thresholds=POSITIVE,
)
stat(
    "Задач с ошибкой",
    'sum(kafka_connect_worker_connector_failed_task_count{connector="pg-connector"}) or vector(0)',
    6,
    1,
    description="Сколько задач коннектора pg-connector находится в состоянии FAILED. Норма для демонстрации — 0.",
    thresholds=FAILED,
)
stat(
    "Всего задач коннектора",
    'sum(kafka_connect_worker_connector_total_task_count{connector="pg-connector"}) or vector(0)',
    12,
    1,
    description="Общее количество задач, выделенных коннектору pg-connector.",
    thresholds=POSITIVE,
)
stat(
    "Коннекторов в воркере",
    "sum(kafka_connect_worker_connector_count) or vector(0)",
    18,
    1,
    description="Сколько коннекторов зарегистрировано в кластере Kafka Connect.",
    thresholds=POSITIVE,
)

row("2. Пропускная способность Source Connector", 5)
timeseries(
    "Source Record Poll Rate (записей/с)",
    [
        (
            'sum(rate(kafka_connect_source_task_source_record_poll_total{connector="pg-connector"}[1m]))',
            "Poll rate",
        )
    ],
    0,
    6,
    description="Сколько записей в секунду задача коннектора опрашивает/получает из источника (Debezium читает WAL).",
    unit="ops",
)
timeseries(
    "Source Record Write Rate (записей/с)",
    [
        (
            'sum(rate(kafka_connect_source_task_source_record_write_total{connector="pg-connector"}[1m]))',
            "Write rate",
        )
    ],
    12,
    6,
    description="Ключевая метрика пропускной способности: сколько записей в секунду коннектор записывает в Kafka.",
    unit="ops",
)
timeseries(
    "Poll Batch Average Time (мс)",
    [
        (
            'avg(kafka_connect_source_task_poll_batch_avg_time_ms{connector="pg-connector"})',
            "avg",
        )
    ],
    0,
    14,
    w=8,
    h=7,
    description="Среднее время обработки одной порции записей, прочитанной из источника.",
    unit="ms",
)
timeseries(
    "Poll Batch Max Time (мс)",
    [
        (
            'max(kafka_connect_source_task_poll_batch_max_time_ms{connector="pg-connector"})',
            "max",
        )
    ],
    8,
    14,
    w=8,
    h=7,
    description="Максимальное время обработки порции записей. Помогает заметить всплески задержки.",
    unit="ms",
)
timeseries(
    "Активные записи (среднее)",
    [
        (
            'avg(kafka_connect_source_task_source_record_active_count_avg{connector="pg-connector"})',
            "active records avg",
        )
    ],
    16,
    14,
    w=8,
    h=7,
    description="Среднее количество записей, которые задача уже прочитала, но ещё не передала дальше.",
)

row("3. Kafka Producer: размеры записей, пачки и сжатие", 21)

# Берём только продюсер коннектора pg-connector. Внутренние продюсеры Kafka Connect
# (configs/statuses/offsets) на графиках CDC не нужны и могут отдавать NaN.
PRODUCER = '{client_id=~"connector-producer-pg-connector-.*"}'

timeseries(
    "Record Size Average (байт)",
    [(f"avg(kafka_producer_record_size_avg{PRODUCER})", "record size avg")],
    0,
    22,
    w=8,
    description="Средний размер одной записи, которую отправляет продюсер pg-connector. По нему рассчитывают batch.size.",
)
timeseries(
    "Batch Size Average (байт)",
    [(f"avg(kafka_producer_batch_size_avg{PRODUCER})", "batch size avg")],
    8,
    22,
    w=8,
    description="Средний размер пачки, которую продюсер pg-connector отправляет за один запрос.",
)
timeseries(
    "Records per Request Average",
    [(f"avg(kafka_producer_records_per_request_avg{PRODUCER})", "records / request")],
    16,
    22,
    w=8,
    description="Среднее количество записей в одном запросе продюсера pg-connector к брокеру.",
)
timeseries(
    "Producer Record Send Rate (записей/с)",
    [(f"sum(kafka_producer_record_send_rate{PRODUCER})", "send rate")],
    0,
    30,
    w=8,
    description="Скорость отправки записей продюсером pg-connector.",
    unit="ops",
)
timeseries(
    "Request Latency Average (мс)",
    [(f"avg(kafka_producer_request_latency_avg{PRODUCER})", "request latency avg")],
    8,
    30,
    w=8,
    description="Средняя задержка запроса продюсера pg-connector к брокеру.",
    unit="ms",
)
timeseries(
    "Compression Rate Average",
    [(f"avg(kafka_producer_compression_rate_avg{PRODUCER})", "compression rate avg")],
    16,
    30,
    w=8,
    description="Средняя степень сжатия: 1 — без сжатия, меньше 1 — данные занимают меньше места.",
    unit="percentunit",
)

row("4. Debezium CDC", 38)
timeseries(
    "События Debezium по контекстам (всего)",
    [("sum by (context) (debezium_metrics_TotalNumberOfEventsSeen)", "{{context}}")],
    0,
    39,
    description="Сколько событий увидел Debezium. Контексты snapshot и streaming показываются отдельно.",
)
timeseries(
    "Скорость потока событий Debezium (событий/с)",
    [
        (
            'sum(rate(debezium_metrics_TotalNumberOfEventsSeen{context="streaming"}[1m]))',
            "stream events/sec",
        )
    ],
    12,
    39,
    description="Интенсивность потока изменений, которые Debezium читает из WAL после завершения снимка.",
    unit="ops",
)
timeseries(
    "MilliSecondsBehindSource (мс)",
    [("max(debezium_metrics_MilliSecondsBehindSource)", "MilliSecondsBehindSource")],
    0,
    47,
    description="Насколько Debezium отстаёт от последнего события в журнале транзакций.",
    unit="ms",
)
timeseries(
    "MilliSecondsSinceLastEvent (мс)",
    [("max(debezium_metrics_MilliSecondsSinceLastEvent)", "MilliSecondsSinceLastEvent")],
    12,
    47,
    description="Сколько миллисекунд прошло с момента последнего обработанного события.",
    unit="ms",
)

dashboard = {
    "id": None,
    "uid": "kafka-connect-debezium-pr5",
    "title": "Kafka Connect + Debezium: PostgreSQL CDC",
    "description": "Мониторинг Debezium PostgreSQL Connector: состояние задач, пропускная способность, параметры продюсера и события CDC.",
    "tags": ["kafka", "kafka-connect", "debezium", "postgresql", "cdc"],
    "timezone": "",
    "schemaVersion": 39,
    "version": 1,
    "refresh": "5s",
    "editable": True,
    "graphTooltip": 1,
    "time": {"from": "now-15m", "to": "now"},
    "templating": {"list": []},
    "annotations": {"list": []},
    "links": [],
    "panels": panels,
}

OUT.write_text(json.dumps(dashboard, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
print(f"Дашборд записан: {OUT}")
