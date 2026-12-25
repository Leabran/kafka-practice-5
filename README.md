# Практическая работа №5

Учебный проект, в котором изменения таблиц `users` и `orders` в PostgreSQL автоматически
попадают в Kafka через **Debezium PostgreSQL Connector**, читаются простым Python-потребителем,
а состояние Kafka Connect и поток CDC отображаются в **Prometheus + Grafana**.

Реализовано и проверено 25.12.2026 на Windows 11 + Docker Desktop (Docker Compose v2).
Стек полностью поднимается одной командой `docker compose up -d --build`, коннектор
регистрируется скриптом, начальный снимок (snapshot) и потоковые изменения
(`INSERT` / `UPDATE` / `DELETE`) приходят в топики `customers.public.users` и
`customers.public.orders`.


## 1 Состав проекта

kafka-connect-practice-5/
├── docker-compose.yaml                 # весь стек: Kafka, PostgreSQL, Kafka Connect, Kafka UI, Prometheus, Grafana
├── connectors/
│   └── pg-connector-config.json        # конфигурация Debezium PostgreSQL Connector
├── kafka-connect/
│   ├── Dockerfile                      # образ Kafka Connect + Debezium 2.5.4.Final + JMX Exporter 0.15.0
│   └── kafka-connect.yml               # правила JMX Exporter (JMX -> метрики Prometheus)
├── postgres/
│   ├── custom-config.conf              # wal_level=logical и параметры логической репликации
│   └── init/
│       ├── 01_schema.sql               # таблицы users и orders
│       └── 02_seed.sql                 # тестовые данные из задания
├── scripts/
│   ├── register-connector.ps1          # регистрация коннектора (Windows PowerShell)
│   ├── register-connector.sh           # регистрация коннектора (Linux/macOS)
│   ├── save-logs.ps1 / save-logs.sh    # сохранение лога Kafka Connect
│   └── live-changes.sql                # дополнительные INSERT/UPDATE/DELETE для live-демонстрации
├── consumer/
│   ├── consume.py                      # Python-потребитель: печатает CDC-события в терминал
│   └── requirements.txt                # kafka-python==3.0.13
├── monitoring/
│   ├── prometheus/prometheus.yml       # scrape-конфигурация Prometheus
│   └── grafana/
│       ├── provisioning/datasources/datasource.yml     # автоматическое подключение Prometheus
│       ├── provisioning/dashboards/dashboards.yml      # автоматическая загрузка дашборда
│       └── dashboards/kafka-connect-debezium.json      # готовый дашборд (19 панелей и 4 строки)
├── tools/
│   └── make_dashboard.py               # генератор JSON-дашборда Grafana
├── docs/
│   ├── debezium-connector.log          # сохранённый лог запуска Kafka Connect и Debezium
│   └── Практическая_работа_5_отчёт.docx # отчёт: теория, задание, решение, проверка
├── .gitignore
└── README.md



### 2 Связь компонентов

1. При первом запуске PostgreSQL выполняет скрипты из `postgres/init/`: создаёт таблицы и
   вставляет тестовые строки (4 пользователя и 5 заказов).
2. Debezium Connector `pg-connector` подключается к PostgreSQL, создаёт логический слот
   `debezium_customers` и публикацию `dbz_customers_publication`.
3. При режиме `snapshot.mode=initial` Debezium делает начальный снимок таблиц
   `public.users` и `public.orders` и отправляет каждую строку в Kafka как событие `op=r` (READ).
4. После снимка Debezium непрерывно читает WAL через `pgoutput`. Каждое изменение превращается
   в JSON-событие Debezium и отправляется в топик:
   * `customers.public.users` — изменения таблицы `users`;
   * `customers.public.orders` — изменения таблицы `orders`.
5. Другие таблицы (если появятся) не попадают в поток, потому что в конфиге задан
   `table.include.list=public.users,public.orders`.
6. Python-потребитель читает оба топика с начала и печатает операцию, старое и новое состояние строки.
7. JMX Exporter внутри контейнера `kafka-connect` отдаёт метрики Kafka Connect, Kafka Producer и
   Debezium на `http://127.0.0.1:9876/metrics`.
8. Prometheus собирает эти метрики, а Grafana строит по ним дашборд.
9. Kafka UI — необязательный, но удобный способ увидеть топики и сообщения глазами.


## 3 Как запускать

```powershell
docker compose up -d --build
```

При первой сборке создаётся образ `kafka-connect-practice-5-kafka-connect` с Debezium и
JMX Exporter, затем запускаются 6 контейнеров. Дождитесь состояния `healthy` у `kafka-0`,
`postgres`, `kafka-connect` (обычно 30–60 секунд):

```powershell
docker compose ps
```

Посмотреть логи запуска:

```powershell
docker compose logs -f kafka-connect
```

### Регистрация Debezium Connector

Коннектор регистрируется отдельным шагом через REST API Kafka Connect (`PUT /connectors/pg-connector/config`).

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\register-connector.ps1
```


Скрипт отправляет `connectors/pg-connector-config.json` и печатает статус. 

Успешный результат:
```json
{
  "name": "pg-connector",
  "connector": { "state": "RUNNING", "worker_id": "kafka-connect:8083" },
  "tasks": [ { "id": 0, "state": "RUNNING", "worker_id": "kafka-connect:8083" } ],
  "type": "source"
}
```


### Запуск Python-потребителя

Потребитель запускается на хосте и подключается к Kafka по адресу `127.0.0.1:9094`.

```powershell
py -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r .\consumer\requirements.txt
.\.venv\Scripts\python.exe .\consumer\consume.py
```

Адрес Kafka при необходимости переопределяется переменной окружения:

```powershell
$env:KAFKA_BOOTSTRAP_SERVERS = "127.0.0.1:9094"
.\.venv\Scripts\python.exe .\consumer\consume.py
```

---





##  Проверка работы


1. Контейнеры запущены и здоровы

```powershell
docker compose ps
```

Все 6 сервисов в состоянии `Up`; у `kafka-0`, `postgres`, `kafka-connect` — `(healthy)`

2. Коннектор и его задача в состоянии RUNNING

```powershell
curl.exe -s http://127.0.0.1:8083/connectors/pg-connector/status
```

Ожидается `"state":"RUNNING"` и для коннектора, и для задачи `0`.


3. Топики созданы

```powershell
docker compose exec -T kafka-0 /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
```

В списке должны быть:

```text
__consumer_offsets
__debezium-heartbeat.customers
connect-config-storage
connect-offset-storage
connect-status-storage
customers.public.orders
customers.public.users
```

4. Начальный снимок пришёл в Kafka

Запустите потребитель, в терминале появятся 9 событий `READ` (`op=r`):
4 строки `users` и 5 строк `orders`. Это значит, что снимок Debezium отработал.

Альтернативно можно посмотреть сообщения через Kafka UI: `http://127.0.0.1:8080` →
кластер `local-kraft` → Topics → `customers.public.users` / `customers.public.orders`.

5. Потоковые изменения INSERT / UPDATE / DELETE

Оставьте потребитель запущенным во втором терминале и примените `scripts/live-changes.sql`:


```powershell
Get-Content .\scripts\live-changes.sql -Raw -Encoding UTF8 |
    docker compose exec -T postgres psql -U postgres-user -d customers
```

6. Prometheus видит Kafka Connect

* `http://127.0.0.1:9090/targets` 
`kafka-connect` (`http://kafka-connect:9876/metrics`)  должна быть в состоянии UP

проверка через API:

```powershell
curl.exe -s "http://127.0.0.1:9090/api/v1/query?query=up"
```

7. Grafana показывает дашборд

1. `http://127.0.0.1:3000`.
2. логин `admin`, пароль `admin` 
3. Меню **Dashboards** → папка **Kafka** → **Kafka Connect + Debezium: PostgreSQL CDC**.
4. Дашборд обновляется каждые 5 секунд. Верхние панели состояния должны показывать:
   * **Задач выполняется** — `1`;
   * **Задач с ошибкой** — `0`;
   * **Всего задач коннектора** — `1`;
   * **Коннекторов в воркере** — `1`.
5. Графики пропускной способности и событий Debezium дадут всплеск в момент выполнения
   `live-changes.sql`; после паузы скорость вернётся к нулю, а график «События Debezium по
   контекстам» сохранит суммарные значения `snapshot` и `streaming`.

8. Сохранение лога Kafka Connect

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\save-logs.ps1
```

Лог перезапишется в `docs/debezium-connector.log`

---

## Настройки Debezium и Kafka Connect

### Конфигурация коннектора `connectors/pg-connector-config.json`

| Параметр | Значение | Зачем нужен |
|---|---|---|
| `connector.class` | `io.debezium.connector.postgresql.PostgresConnector` | Класс Debezium-коннектора для PostgreSQL. |
| `tasks.max` | `1` | Один task; для одного логического слота PostgreSQL этого достаточно. |
| `database.hostname` / `database.port` | `postgres` / `5432` | Адрес PostgreSQL внутри Docker-сети. |
| `database.user` / `database.password` | `postgres-user` / `postgres-pw` | Учётные данные учебной БД. |
| `database.dbname` | `customers` | База-источник. |
| `plugin.name` | `pgoutput` | Встроенный плагин логического декодирования PostgreSQL (не требует установки расширений на сервере). |
| `slot.name` | `debezium_customers` | Имя логического слота репликации; создаётся автоматически. |
| `publication.name` | `dbz_customers_publication` | Имя публикации PostgreSQL для отфильтрованных таблиц. |
| `publication.autocreate.mode` | `filtered` | Автоматически создаёт публикацию только для таблиц из `table.include.list`. |
| `topic.prefix` | `customers` | Префикс топиков; итоговые имена: `customers.public.users`, `customers.public.orders`. |
| `table.include.list` | `public.users,public.orders` | Захватываются изменения **только** этих таблиц. Современный аналог устаревшего `table.whitelist`. |
| `include.schema.changes` | `false` | Отключает отдельный топик с DDL-изменениями схемы. |
| `topic.creation.enable` | `true` | Автоматическое создание топиков под данные Debezium. |
| `topic.creation.default.replication.factor` | `1` | Один брокер — одна реплика. |
| `topic.creation.default.partitions` | `1` | Одна партиция на топик (учебный стенд). |
| `snapshot.mode` | `initial` | При первом запуске (нет сохранённого offset) снимает начальные данные как `op=r`, затем читает WAL. При рестарте снимок не повторяется. |
| `heartbeat.interval.ms` | `10000` | Heartbeat раз в 10 секунд, чтобы метрики отставания были осмысленными даже без изменений. |
| `tombstones.on.delete` | `false` | Не отправлять пустые (tombstone) сообщения после `DELETE`; в потоке только обычные JSON-события. |
| `key.converter`, `value.converter` | `org.apache.kafka.connect.json.JsonConverter` | JSON-сериализация ключа и значения. |
| `key.converter.schemas.enable`, `value.converter.schemas.enable` | `false` | Без обёртки `schema`/`payload`: в сообщении сразу плоский JSON с полями Debezium. |


### Настройки воркера Kafka Connect (`docker-compose.yaml`)

* `CONNECT_BOOTSTRAP_SERVERS=kafka-0:9092` — брокер Kafka внутри сети.
* `CONNECT_GROUP_ID=kafka-connect-practice-5` — имя кластера воркеров.
* `CONNECT_CONFIG_STORAGE_TOPIC`, `CONNECT_OFFSET_STORAGE_TOPIC`, `CONNECT_STATUS_STORAGE_TOPIC` —
  отдельные внутренние топики для конфигурации, смещений и статусов.
* `CONNECT_KEY_CONVERTER` / `CONNECT_VALUE_CONVERTER` = `JsonConverter` с `SCHEMAS_ENABLE=false` —
  данные в топиках в обычном JSON без схем.
* `CONNECT_PLUGIN_PATH=/usr/share/java,/etc/kafka-connect/jars` — в `/etc/kafka-connect/jars`
  `Dockerfile` распаковывает Debezium.
* `CONNECT_PLUGIN_DISCOVERY=only_scan` — предсказуемый поиск плагинов сканированием jar-файлов.
* `KAFKA_OPTS=-javaagent:/opt/jmx_prometheus_javaagent-0.15.0.jar=9876:/opt/kafka-connect.yml` —
  запускает JMX Exporter на порту `9876` с правилами из `kafka-connect/kafka-connect.yml`.

Порты Kafka Connect опубликованы только на `127.0.0.1` (`8083`, `9876`), как и остальные
сервисы — стенд не открыт во внешнюю сеть.





### 6Настройки PostgreSQL (`postgres/custom-config.conf`)

```conf
listen_addresses = '*'
wal_level = logical
max_wal_senders = 10
max_replication_slots = 10
```

`wal_level=logical` обязателен для `pgoutput`; остальные параметры задают запас подключений
репликации. Эти настройки применяются контейнером `postgres` при каждом старте.




### Kafka в режиме KRaft (`docker-compose.yaml`)

Один узел `kafka-0` одновременно broker и controller. Внутренний listener — `kafka-0:9092`,
внешний для хоста — `127.0.0.1:9094`. `KAFKA_AUTO_CREATE_TOPICS_ENABLE=true` и
`replication.factor=1` выбраны для учебного однонодового стенда.

---











## Тестовые данные и live-изменения

Схема таблиц 

```sql
CREATE TABLE users (
    id SERIAL PRIMARY KEY,
    name VARCHAR(100),
    email VARCHAR(100),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE orders (
    id SERIAL PRIMARY KEY,
    user_id INT REFERENCES users(id),
    product_name VARCHAR(100),
    quantity INT,
    order_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
```

### Начальные данные

**users**

| id | name | email |
|---|---|---|
| 1 | John Doe | john@example.com |
| 2 | Jane Smith | jane@example.com |
| 3 | Alice Johnson | alice@example.com |
| 4 | Bob Brown | bob@example.com |

**orders**

| id | user_id | product_name | quantity |
|---|---|---|---|
| 1 | 1 | Product A | 2 |
| 2 | 1 | Product B | 1 |
| 3 | 2 | Product C | 5 |
| 4 | 3 | Product D | 3 |
| 5 | 4 | Product E | 4 |

Скрипты из `postgres/init/` выполняются **только при первом старте** контейнера с пустым
томом `postgres_data`. Так как seed-данные уже лежат в таблицах к моменту регистрации
коннектора, Debezium забирает их начальным снимком.

### Дополнительные изменения 

```sql
-- INSERT: новый пользователь и его заказ
INSERT INTO users (name, email) VALUES ('Eva Green', 'eva@example.com');
INSERT INTO orders (user_id, product_name, quantity)
SELECT id, 'Product F', 2 FROM users WHERE email = 'eva@example.com';

-- UPDATE: email пользователя и количество товара
UPDATE users SET email = 'john.new@example.com' WHERE id = 1;
UPDATE orders SET quantity = 3 WHERE product_name = 'Product A';

-- DELETE: сначала заказ, затем пользователь (внешний ключ)
DELETE FROM orders WHERE product_name = 'Product F';
DELETE FROM users WHERE email = 'eva@example.com';
```

Порядок удаления важен из-за внешнего ключа `orders.user_id → users.id`: сначала удаляется
заказ, затем пользователь.













## Python-потребитель CDC-событий

Файл `consumer/consume.py` — простой скрипт без фреймворков:

* подключается к `127.0.0.1:9094` (или `KAFKA_BOOTSTRAP_SERVERS`);
* читает топики `customers.public.users` и `customers.public.orders`;
* `auto_offset_reset="earliest"`, `group_id=None`, `enable_auto_commit=False` — читает с начала
  и не сохраняет позицию, поэтому каждый запуск показывает всю историю событий;
* байты JSON декодируются вручную (`load_json`), чтобы не зависеть от устаревшего интерфейса
  `value_deserializer` в kafka-python 3.x;
* `sys.stdout.reconfigure(line_buffering=True)` — строки сразу появляются в терминале, в том
  числе при перенаправлении вывода в файл.

Формат события Debezium (упрощённо):

| Поле | Смысл |
|---|---|
| `op` | `r` — чтение при снимке, `c` — INSERT, `u` — UPDATE, `d` — DELETE, `t` — TRUNCATE. |
| `before` | Состояние строки до изменения (для `UPDATE`/`DELETE`). |
| `after` | Состояние строки после изменения (для `INSERT`/`UPDATE`/`READ`). |
| `source` | Метаданные источника: `schema`, `table`, `lsn`, `txId` и др. |
| `ts_ms` | Время события в миллисекундах Unix. |

Примеры реального вывода (фрагменты):

Топик:     customers.public.users
Partition: 0, offset: 0
Таблица:   public.users
Операция:  READ — строка из начального снимка (op=r)
Стало:     {"id": 1, "name": "John Doe", "email": "john@example.com", "created_at": 1798208265870468}

Топик:     customers.public.users
Partition: 0, offset: 4
Таблица:   public.users
Операция:  INSERT — создание записи (op=c)
Стало:     {"id": 5, "name": "Eva Green", "email": "eva@example.com", "created_at": 1798208345528836}

Топик:     customers.public.users
Partition: 0, offset: 5
Таблица:   public.users
Операция:  UPDATE — изменение записи (op=u)
Стало:     {"id": 1, "name": "John Doe", "email": "john.new@example.com", "created_at": 1798208265870468}

Топик:     customers.public.orders
Partition: 0, offset: 7
Таблица:   public.orders
Операция:  DELETE — удаление записи (op=d)
Было:      {"id": 6, "user_id": null, "product_name": null, "quantity": null, "order_date": 0}






### 9.2. Дашборд Grafana

Дашборд **Kafka Connect + Debezium: PostgreSQL CDC** (`uid: kafka-connect-debezium-pr5`, папка
`Kafka`) содержит 23 элемента: 4 строки-разделителя и 19 панелей:

| Секция | Панели |
|---|---|
| **1. Состояние Kafka Connect и Debezium** | Задач выполняется, Задач с ошибкой, Всего задач коннектора, Коннекторов в воркере. |
| **2. Пропускная способность Source Connector** | Source Record Poll Rate, Source Record Write Rate, Poll Batch Average/Max Time, Активные записи (среднее). |
| **3. Kafka Producer** | Record Size Average, Batch Size Average, Records per Request Average, Producer Record Send Rate, Request Latency Average, Compression Rate Average — только для продюсера коннектора `pg-connector`. |
| **4. Debezium CDC** | События по контекстам (`snapshot` / `streaming`), Скорость потока событий Debezium, MilliSecondsBehindSource, MilliSecondsSinceLastEvent. |

Особенности реализации дашборда:

* пороги панелей: «Задач выполняется» и «Коннекторов в воркере» зелёные при значении ≥ 1 и
  красные при 0; «Задач с ошибкой» — зелёная при 0 и красная при ≥ 1;
* метрики продюсера фильтруются по `client_id=~"connector-producer-pg-connector-.*"`, чтобы
  не смешивать поток CDC с внутренними продюсерами Kafka Connect и не получать `NaN`;
* дашборд генерируется скриптом `tools/make_dashboard.py`:

```powershell
py .\tools\make_dashboard.py
```

После изменения генератора подождите 10–15 секунд — Grafana сама перечитает JSON из
provisioning-папки.






### Проверка результата

| Проверка | Результат |
|---|---|
| `up{job="kafka-connect"}` | `1` |
| `kafka_connect_worker_connector_running_task_count{connector="pg-connector"}` | `1` |
| `kafka_connect_worker_connector_failed_task_count{connector="pg-connector"}` | `0` |
| `sum(kafka_connect_worker_connector_count)` | `1` |
| `debezium_metrics_TotalNumberOfEventsSeen` | `snapshot=9`, `streaming=6` (после одного запуска live-changes.sql) |
| Grafana `/api/health` | `database: ok`, версия `10.4.3` |
| Все PromQL-запросы панелей дашборда | возвращают данные, `NaN` и пустых панелей нет |




## Лог запуска Debezium PostgresConnector

Полный лог запуска Kafka Connect и Debezium сохранён в отдельном файле:

**`docs/debezium-connector.log`** (~233 КБ, 1986 строк, 0 ошибок и 0 предупреждений на момент
сохранения; лог снят с чистого стенда после `docker compose down -v` и повторной регистрации
коннектора).

Как обновить лог:

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\save-logs.ps1
```


Ключевые строки из `docs/debezium-connector.log` (номера строк соответствуют сохранённому файлу;
для компактности убраны префикс контейнера `kafka-connect |` и длинные имена классов, сокращённые
места обозначены `...`; полный текст — в файле):

```text
781:  [2026-12-25 14:18:22,656] INFO Kafka Connect started (org.apache.kafka.connect.runtime.Connect)
1317: [2026-12-25 14:18:35,988] INFO [Worker ...] Connector pg-connector config updated (DistributedHerder)
1325: [2026-12-25 14:18:36,004] INFO Creating connector pg-connector of type io.debezium.connector.postgresql.PostgresConnector (Worker)
1418: [2026-12-25 14:18:36,016] INFO Instantiated connector pg-connector with version 2.5.4.Final of type class io.debezium.connector.postgresql.PostgresConnector (Worker)
1903: [2026-12-25 14:18:36,366] INFO WorkerSourceTask{id=pg-connector-0} Source task finished initialization and start (AbstractWorkerSourceTask)
1916: [2026-12-25 14:18:36,468] INFO Snapshot step 3 - Locking captured tables [public.users, public.orders] (RelationalSnapshotChangeEventSource)
1929: [2026-12-25 14:18:36,550] INFO Finished exporting 4 records for table 'public.users' (1 of 2 tables); total duration '00:00:00.021'
1931: [2026-12-25 14:18:36,558] INFO Finished exporting 5 records for table 'public.orders' (2 of 2 tables); total duration '00:00:00.007'
1934: [2026-12-25 14:18:36,572] INFO Snapshot ended with SnapshotResult [status=COMPLETED, ...]
1954: [2026-12-25 14:18:36,915] INFO Created topic (name=customers.public.users, numPartitions=1, replicationFactor=1, ...) on brokers at kafka-0:9092
1958: [2026-12-25 14:18:36,959] INFO Created topic (name=customers.public.orders, numPartitions=1, replicationFactor=1, ...) on brokers at kafka-0:9092
```

Что подтверждает лог:

* Kafka Connect запустился и зарегистрировал коннектор `pg-connector` версии Debezium `2.5.4.Final`;
* задача `pg-connector-0` перешла в рабочее состояние;
* снимок захватил ровно две таблицы: `public.users` (4 записи) и `public.orders` (5 записей);
* снимок завершён со статусом `COMPLETED`;
* автоматически созданы топики `customers.public.users` и `customers.public.orders` с одной
  партицией и одной репликой.

Повторная регистрация коннектора без удаления томов в логе даст `SnapshotResult [status=SKIPPED]`:
смещения уже сохранены во внутреннем топике `connect-offset-storage`, поэтому Debezium
продолжает поток с прежнего места, а не повторяет снимок.

---







## Остановка, сброс и диагностика

### Остановка и запуск

```powershell
docker compose stop          # остановить контейнеры, данные сохранить
docker compose start         # запустить снова (коннектор и его offset сохранятся)
docker compose down          # удалить контейнеры и сеть, тома с данными сохранить
docker compose up -d         # снова поднять стек без пересборки
```



### Полный сброс стенда к начальному состоянию

Удаляет все данные PostgreSQL, Kafka, Grafana и Prometheus, после чего нужна повторная
регистрация коннектора:

```powershell
docker compose down -v --remove-orphans
docker compose up -d --build
# дождаться healthy у kafka-connect
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\register-connector.ps1
```

