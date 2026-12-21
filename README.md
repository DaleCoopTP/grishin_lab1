# Trip Service

Сервис создаёт поездки, возвращает их по ID и завершает, принимает координаты
и отдаёт маршрут. Если от поездки давно не было координат, сервис сам просит
устройство водителя прислать координату через Push Service. HTTP API задан в
[`contracts/openapi/trip-service.openapi.yaml`](contracts/openapi/trip-service.openapi.yaml),
данные хранятся в PostgreSQL. Архитектура описана в
[`docs/architecture.md`](docs/architecture.md), материалы курса лежат в
[`docs/course/homework/`](docs/course/homework/) и
[`docs/course/lectures-and-practice/`](docs/course/lectures-and-practice/).

В ЛР5 за [устойчивость вызовов Push](#устойчивость) отвечают повторы,
лимитер и Circuit Breaker. [Transactional Outbox](#transactional-outbox)
сохраняет события до подтверждения Kafka. [Результаты проверок](docs/lab5/pull-request.md).

## Структура репозитория

```text
cmd/                  точка входа сервиса
internal/             реализация сервиса и тесты
migrations/           SQL-миграции goose
api/                  конфигурация генерации HTTP API
contracts/            контракты, используемые сервисом
docs/
  architecture.md     описание текущей архитектуры
  course/
    homework/         задания, требования и справочные материалы курса
    lectures-and-practice/  лекции и практические задания
go.mod, go.sum        модуль Go и зависимости
Makefile              запуск, миграции, генерация и тесты
Dockerfile            сборка контейнера сервиса
environment.toml      состав локального окружения
.env.example          пример конфигурации
README.md             описание и инструкция запуска
```

Все лабораторные по очереди развивают один и тот же сервис. Копия контрактов в
`docs/course/homework/contracts/` относится к материалам курса, а код сервиса
генерируется из корневого `contracts/`.

## Архитектура

```text
HTTP / gRPC → usecase → домен
                  │
                  └─ контракт репозитория ← PostgreSQL-репозиторий

worker/positions (сканер → очередь → воркеры) → gateway/push → Push Service
FinishTrip → PostgreSQL (поездка + история + outbox)
worker/outbox → Kafka (trip.events.v1)
```

Создание, чтение и завершение поездки, сохранение координаты и получение
маршрута разнесены по своим пакетам на слоях HTTP и usecase. HTTP разбирает
запросы и превращает ошибки в ответы через `http/domainerror`. Usecase управляет
транзакциями и вызывает доменные правила, домен проверяет поездку и переход
статуса. Репозиторий выполняет SQL через пул или через транзакцию из контекста.

Интерфейсы лежат в `contract.go` у потребителя: хендлер описывает нужный ему
usecase, usecase описывает нужные ему операции репозитория и менеджера
транзакций. Поэтому каждый пакет зависит только от того, что вызывает, и в
тестах эти зависимости легко подменить. Фоновый опрос находится в
`internal/worker/positions`, клиент Push Service в `internal/gateway/push`.
`internal/container` вручную связывает реализации, а `main` загружает
конфигурацию, запускает и останавливает сервис.

## Запуск

Нужны Go 1.25.7+ и установленный [`tripgoctl`](https://github.com/course-go-autumn-2026/course-infra).
Окружение ЛР5 поднимает PostgreSQL, стек наблюдаемости, заглушку Push Service и Redpanda.
Команды выполняются из корня репозитория.

```bash
tripgoctl cluster start          # один раз на машине
tripgoctl environment start
tripgoctl connect                # проверить адреса окружения
make migrate
make run
```

`tripgoctl environment start` записывает в `.env` адреса БД, коллектора и Push
Service (`PUSH_GRPC_ADDR`) и брокера (`BROKER_BROKERS`). `make run` загружает безопасные значения из
`.env.example`, потом значения из `.env`. Пароли и локальные файлы `.env` и
`.tripgo/` в Git не попадают. Если обязательной переменной нет, сервис
завершается с ошибкой. Остановить его можно через `SIGINT` (`Ctrl+C`) или
`SIGTERM`.

После запуска проверьте:

```bash
curl -i localhost:8080/health
curl -i localhost:8080/ready
grpcurl -plaintext localhost:9091 list
grpcurl -plaintext -d '{"service":"tripgo.trip.v1.TripService"}' localhost:9091 grpc.health.v1.Health/Check
```

Если `HTTP_ADDR` или `GRPC_ADDR` переопределены, берите адреса из `.env` или
`.env.example`. Оба транспорта работают с одними usecase. gRPC включает
reflection и health check, который переключается на `NOT_SERVING` при остановке.
`/health` отвечает `200`, пока процесс работает, и в БД не ходит. `/ready`
проверяет PostgreSQL и отвечает `503`, если соединиться не удалось.

## gRPC API

Сервис `tripgo.trip.v1.TripService` описан в [proto-контракте](contracts/proto/trip/v1/trip_service.proto).

| Метод | Действие |
|---|---|
| `CreateTrip` | Создать поездку |
| `GetTrip` | Получить поездку по ID |
| `FinishTrip` | Завершить поездку |
| `AddPosition` | Сохранить координату |
| `ListPositions` | Получить маршрут с необязательным интервалом и лимитом |
| `WatchTripPositions` | Подписаться на новые координаты активной поездки |

| Ошибка | Код gRPC | HTTP |
|---|---|---|
| Ошибка валидации | `INVALID_ARGUMENT` | `400` |
| Поездка не найдена | `NOT_FOUND` | `404` |
| Поездка завершена | `FAILED_PRECONDITION` | `409` |
| У водителя есть активная поездка | `ALREADY_EXISTS` | `409` |
| Внутренняя ошибка | `INTERNAL` | `500` |

```bash
grpcurl -plaintext -d "{\"trip_id\":\"$TRIP_ID\"}" localhost:9091 \
  tripgo.trip.v1.TripService/GetTrip
```

`WatchTripPositions` отправляет точки после сохранения через HTTP или gRPC.
У каждой подписки свой буфер, по умолчанию на 32 точки. При переполнении
подписка завершается с `RESOURCE_EXHAUSTED`. После завершения поездки сервер
даёт до 1 с на отправку оставшихся точек и закрывает поток. Отмена запроса и
остановка сервиса также завершают подписку.

## Переменные окружения

Примеры значений взяты из [`.env.example`](.env.example). Адрес БД берите из
`.env`, который создал `tripgoctl`. Настройки повторов, лимитера и Circuit Breaker
собраны в разделе [«Устойчивость»](#устойчивость).

| Переменная | Назначение | Пример |
|---|---|---|
| `HTTP_ADDR` | адрес HTTP-сервера | `:8080` |
| `HTTP_READ_TIMEOUT` | чтение запроса | `15s` |
| `HTTP_READ_HEADER_TIMEOUT` | чтение заголовков | `5s` |
| `HTTP_WRITE_TIMEOUT` | запись ответа | `15s` |
| `HTTP_IDLE_TIMEOUT` | простой соединения | `60s` |
| `GRPC_ADDR` | адрес gRPC-сервера | `:9091` |
| `LOG_LEVEL` | уровень JSON-логов | `info` |
| `SHUTDOWN_TIMEOUT` | общий бюджет остановки | `10s` |
| `DATABASE_URL` | адрес и учётные данные PostgreSQL | из `.env` |
| `DATABASE_MAX_CONNS` | максимум соединений пула | `10` |
| `DATABASE_MIN_CONNS` | минимум соединений пула | `2` |
| `DATABASE_MAX_CONN_LIFETIME` | срок жизни соединения | `30m` |
| `DATABASE_CONNECT_TIMEOUT` | подключение и стартовый `Ping` | `5s` |
| `DATABASE_QUERY_TIMEOUT` | запросы и транзакции | `3s` |
| `POSITION_CHECK_INTERVAL` | период проверки устаревших поездок | `30s` |
| `POSITION_STALE_AFTER` | через сколько без координат поездка считается устаревшей | `60s` |
| `POSITION_WORKERS` | число воркеров опроса | `4` |
| `POSITION_QUEUE_SIZE` | ёмкость очереди опроса | `100` |
| `POSITION_SCAN_BATCH_SIZE` | сколько поездок сканер читает одним запросом | `100` |
| `WATCH_POSITIONS_BUFFER` | ёмкость очереди координат на подписчика | `32` |
| `WATCH_POSITIONS_DRAIN_TIMEOUT` | время отправки оставшихся координат после завершения поездки | `1s` |
| `PUSH_GRPC_ADDR` | gRPC-адрес Push Service в формате `host:port` | `localhost:9095` |
| `PUSH_REQUEST_TIMEOUT` | общий дедлайн задачи, включая ожидание токена и повторы | `1s` |
| `PUSH_ATTEMPT_TIMEOUT` | таймаут одного вызова Push по gRPC | `500ms` |
| `BROKER_BROKERS` | адреса Kafka в формате `host:port` через запятую | `localhost:19092` |
| `BROKER_REQUEST_TIMEOUT` | таймаут публикации, коммита оффсетов и замера лага | `3s` |
| `TRIP_EVENTS_TOPIC` | топик событий поездок | `trip.events.v1` |
| `OUTBOX_POLL_INTERVAL` | период проверки outbox | `1s` |
| `OUTBOX_BATCH_SIZE` | максимум событий за одну выборку | `100` |
| `TRIP_COMMANDS_TOPIC` | входящий топик команд | `trip.commands.v1` |
| `TRIP_COMMANDS_DLQ_TOPIC` | топик необработанных команд | `trip.commands.v1.dlq` |
| `CONSUMER_GROUP` | группа consumer | `trip-service` |
| `CONSUMER_WORKERS` | максимальное число записей за poll и параллельных обработчиков партиций | `3` |
| `CONSUMER_RECONNECT_DELAY` | пауза перед новой сессией consumer | `1s` |
| `OTEL_SERVICE_NAME` | имя сервиса в телеметрии | `trip-service` |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | адрес коллектора | из `.env` |
| `OTEL_EXPORTER_OTLP_PROTOCOL` | протокол экспорта | `http/protobuf` или `grpc` |
| `OTEL_TRACES_SAMPLER` | правило сэмплирования | `parentbased_always_on` |
| `OTEL_METRIC_EXPORT_INTERVAL` | интервал экспорта метрик в миллисекундах | `60000` |

С пустым `OTEL_EXPORTER_OTLP_ENDPOINT` сервис работает и пишет только локальные
логи.

## Команды и проверка

```bash
go build ./...
make generate
make migrate
make lint
make test TEST_FLAGS=-count=2
```

`make test` запускает unit-тесты с `-race` и печатает покрытие по пакетам и по
всему проекту. По требованию ЛР2 у каждого пакета домена и usecase покрытие
должно быть не ниже 50%. `make generate` обновляет OpenAPI-код, `gomock`-моки и protobuf-код для Trip Service
и Push Service. Для protobuf-генерации нужен `protoc` в `PATH` (например,
`brew install protobuf`). Версии плагинов зафиксированы в `go.mod`. `make lint` берёт [golangci-lint v2.15.0](https://github.com/golangci/golangci-lint/releases/tag/v2.15.0)
из `PATH` и проверяет границы слоёв, форматирование и код с тегом `integration`.

Для интеграционных тестов создайте отдельную тестовую БД на PostgreSQL из
окружения `tripgoctl`, экспортируйте её адрес в `TEST_DATABASE_URL`, накатите
миграции и запустите проверки:

```bash
go tool goose -dir migrations postgres "$TEST_DATABASE_URL" up
make test-integration TEST_FLAGS=-count=2
```

`make test-integration` требует `TEST_DATABASE_URL` и запускает тесты с
`-race -tags=integration`. Они сами создают и удаляют свои данные, в том числе
временные триггеры для проверки отката. Проверка плана запроса опроса вставляет
20 000 поездок внутри транзакции и потом откатывает её.
Тест consumer поднимает Redpanda через Testcontainers, для него нужен доступ
к Docker.

Для ручной проверки отправьте `POST /api/v1/trips` с телом из
[условия ЛР1](docs/course/homework/tasks/01-http-and-postgres/README.md), затем
запросите `GET /api/v1/trips/{tripId}` и `POST /api/v1/trips/{tripId}/finish`.
Повторное создание поездки для занятого водителя вернёт `409 driver_busy`,
повторное завершение вернёт `409 trip_completed`.

Координату сохраняет `POST /api/v1/trips/{tripId}/positions`, маршрут отдаёт
`GET /api/v1/trips/{tripId}/positions`:

```bash
curl -i -X POST localhost:8080/api/v1/trips/$TRIP_ID/positions \
  -H 'content-type: application/json' \
  -d "{\"coordinates\":{\"latitude\":59.935,\"longitude\":30.335},\"recorded_at\":\"$(date -u +%FT%TZ)\"}"
curl -i localhost:8080/api/v1/trips/$TRIP_ID/positions
```

Сохранение отвечает `201`. `400 invalid_request` приходит, если координаты вне
диапазона, `recorded_at` не разобрался или опережает текущее время больше чем на
минуту. Ещё возможны `404 trip_not_found` и `409 trip_completed`. Маршрут
отсортирован по `recorded_at`, затем по `id`, а пустой маршрут выглядит как
`{"positions":[]}`.

### Проверка телеметрии

1. Откройте Jaeger и Grafana по адресам из `tripgoctl connect`. Создайте поездку
   и скопируйте `trace_id` из строки `request handled` для ответа `201`. В Jaeger
   откройте `/trace/<trace_id>`: под `POST /api/v1/trips` видны спаны PostgreSQL,
   включая вставки в `trips` и `trip_status_history`.
2. В Grafana откройте Explore и выберите Prometheus. Гистограмма HTTP называется
   `http_server_request_duration_seconds_bucket`, счётчик созданных поездок
   `tripgo_trips_created_total`. По умолчанию SDK отправляет метрики раз в минуту.
3. Чтобы проверить отказ коллектора, временно масштабируйте только его
   deployment до нуля в namespace текущего окружения в контексте
   `kind-tripgo-local`. Проверьте `/ready` и запрос к поездкам, потом верните
   прежнее число реплик.
4. Метрики опроса перечислены в разделе «Опрос устаревших поездок». В Jaeger у
   каждого обхода сканера свой трейс `positions.scan`. Каждая обработка задачи
   идёт отдельным трейсом `positions.request` со ссылкой (span link) на обход, а
   вызов Push Service виден в нём как дочерний клиентский спан.

## Идемпотентное создание

Необязательный заголовок `Idempotency-Key` должен содержать UUID, который
сгенерировал клиент. Первый `POST /api/v1/trips` с ключом возвращает `201`.
Повтор с теми же данными возвращает `200`, исходное тело ответа и тот же
`Location`, повтор с другим содержимым возвращает `409 idempotency_conflict`. Без
ключа создание работает как обычно.

Ключ действует 24 часа после успешного создания. Сравниваются уже проверенные
значения полей запроса, так что порядок полей и пробелы в JSON на результат не
влияют. Просроченный ключ можно использовать снова, а его старая запись
удаляется при следующем обращении. Остальные просроченные записи можно
периодически чистить так:

```sql
DELETE FROM trip_idempotency_keys WHERE expires_at <= now();
```

Запросы с одним ключом выполняются по очереди под транзакционной блокировкой
PostgreSQL. Поездка, история статуса и снимок первого ответа сохраняются в одной
транзакции. Таблицу ключей создаёт миграция `00003`; `make migrate-down`
откатывает по одной миграции за вызов.

## Опрос устаревших поездок

Пока поездка активна, устройство водителя присылает координаты. Если от поездки
давно ничего не было, сервис отправляет в Push Service команду
`kind = REQUEST_POSITION`. Получатель команды — водитель поездки, в `data`
передаётся `trip_id`. Горутина на каждую поездку не заводится: опросом
занимаются один сканер, ограниченная очередь и пул воркеров фиксированного
размера.

```text
                  каждые POSITION_CHECK_INTERVAL
PostgreSQL ──────────────────────────────► сканер (1 горутина, time.Ticker)
  активные поездки, молчащие               │ батчи по POSITION_SCAN_BATCH_SIZE,
  дольше POSITION_STALE_AFTER              │ самые давние первыми
                                           ▼
                        очередь: POSITION_QUEUE_SIZE мест, дедупликация,
                        приоритет «дольше молчит — раньше опросим»
                             ▲                   │
   POST .../positions ───────┘ снимает поездку   │ забирают
   (после коммита)               из очереди      ▼
                                 воркеры: POSITION_WORKERS горутин
                                           │ общий дедлайн PUSH_REQUEST_TIMEOUT
                                           ▼
                                 Push Service (gRPC SendPush)
```

### Выборка

Сканер берёт поездки прямо из БД и не хранит их состояние в памяти. Условие по
времени считается в SQL:

```sql
SELECT id, driver_id, COALESCE(last_position_at, started_at) AS last_seen_at
FROM trips
WHERE status = 'active'
  AND COALESCE(last_position_at, started_at) < now() - $1::interval
  AND (COALESCE(last_position_at, started_at), id) > ($2, $3)  -- со второго батча
ORDER BY COALESCE(last_position_at, started_at), id
LIMIT $4
```

Если координат по поездке ещё не было, время отсчитывается от `started_at`. Для
этого запроса миграция `00005` создаёт частичный индекс
`trips_active_last_seen_idx ON trips ((COALESCE(last_position_at, started_at)), id) WHERE status = 'active'`
(через `CONCURRENTLY`, вне транзакции). На 200 000 поездок, из которых 10 000
активных, план получается такой:

```text
Limit (actual rows=100 loops=1)
  ->  Index Scan using trips_active_last_seen_idx on trips (actual rows=100 loops=1)
        Index Cond: ((COALESCE(last_position_at, started_at) < (now() - '00:01:00'::interval))
                     AND (ROW(COALESCE(last_position_at, started_at), id) > ROW(...)))
Execution Time: 0.090 ms
```

Курсор следующего батча входит в условие индекса, поэтому `OFFSET` и отдельная
сортировка не нужны. Интеграционный тест `TestListStaleUsesIndex` проверяет, что
и первый батч, и продолжение читают этот индекс.

### Сканер

Сканер работает в одной горутине с тикером, и обход идёт в ней же. Поэтому тики
не накладываются: если обход не уложился до следующего тика, `time.Ticker`
просто пропустит этот тик. За один тик сканер читает батчи до конца или до
батча, на котором переполнилась очередь. Строки после него только свежее и в
очередь тоже не попали бы, а следующий тик всё равно начнёт сначала. Постановка
в очередь не блокируется, так что медленный Push Service не мешает проверять
остальные поездки.

### Очередь

Очередь ограничена и упорядочена по приоритету: это куча по времени последней
координаты плюс множество поездок «сейчас в очереди», и то и другое под одним
мьютексом.

- Проверка дубля и вставка идут под одной блокировкой, поэтому поездка не
  попадёт в очередь дважды, даже если новый тик пришёл раньше, чем воркеры
  разобрали предыдущий.
- Поездка остаётся в множестве, пока воркер её не обработает. Пока запрос по ней
  идёт, повторная постановка даёт `duplicate`.
- Если по ждущей поездке сохранилась координата, поездка удаляется из очереди и
  запрос не уходит. Уже отправленный запрос не отменяется, но второго по той же
  поездке до его завершения не будет.
- Первой из очереди берётся поездка, которая молчит дольше всех.

### Что происходит, когда очередь заполнена

Новая поездка сравнивается с самой свежей из стоящих в очереди. Если новая
молчит дольше, она занимает её место, иначе отбрасывается сама. Каждая
отброшенная или вытесненная поездка увеличивает
`tripgo.position_requests{result="dropped"}`, отброшенные ещё и
`tripgo.stale_checks{result="dropped"}`. За тик в лог пишется одна строка `Warn`
`position request queue is full` с числом отброшенных и вытесненных поездок.

Такие поездки не теряются. Отметка об отправке нигде не хранится, поэтому на
следующем тике они снова попадут в выборку. Память при этом не растёт: в очереди
не больше `POSITION_QUEUE_SIZE` задач, а сканер держит в памяти один батч.

### Воркеры

Все воркеры используют одно gRPC-соединение с Push Service. Задача включает
все попытки `SendPush` с одним `request_id`. Если задача завершилась ошибкой
или клиент вызвал панику, воркер пишет `Warn` и продолжает работу. Если
координаты так и не пришли, на следующем тике сканер может снова поставить
поездку в очередь. Это уже новая задача.

### Остановка

По сигналу сервис закрывает подписки и ждёт завершения текущих HTTP- и
gRPC-запросов. Затем он параллельно останавливает опрос поездок, обработку
команд Kafka и публикацию outbox. Воркеры разбирают очередь в пределах
`SHUTDOWN_TIMEOUT`. После остановки фоновых компонентов сервис закрывает
клиенты Kafka и Push, телеметрию и пул БД.

### Метрики

| Метрика | Тип | Что показывает |
|---|---|---|
| `tripgo.positions.saved` | counter | сохранённые координаты |
| `tripgo.stale_checks{result}` | counter | `queued`, `duplicate`, `dropped` для каждой поездки из выборки |
| `tripgo.stale_checks.rows` | histogram | сколько строк сканер прочитал за тик |
| `tripgo.position_requests.queue.size` | gauge | сколько задач ждёт в очереди |
| `tripgo.position_requests.workers.active` | gauge | сколько воркеров заняты |
| `tripgo.position_requests{result}` | counter | `success`, `error`, `dropped` |
| `tripgo.position_requests.duration{result}` | histogram, с | время всей задачи с ожиданием и повторами |
| `rpc.client.duration` | histogram, с | время каждой попытки с кодом `rpc.grpc.status_code` |

В Prometheus метрики попадают через OTel Collector (`job="otel-collector"`,
`exported_job="tripgo/trip-service"`) под такими именами:
`tripgo_positions_saved_total`, `tripgo_stale_checks_total{result}`,
`tripgo_stale_checks_rows_bucket|_sum|_count`,
`tripgo_position_requests_queue_size`, `tripgo_position_requests_workers_active`,
`tripgo_position_requests_total{result}`,
`tripgo_position_requests_duration_seconds_bucket|_sum|_count`. Примеры запросов:

```promql
max(tripgo_position_requests_queue_size)
max(tripgo_position_requests_workers_active)
sum by (result) (rate(tripgo_position_requests_total[1m]))
histogram_quantile(0.95, sum by (le) (rate(tripgo_position_requests_duration_seconds_bucket[1m])))
sum(rate(tripgo_stale_checks_rows_sum[1m])) / sum(rate(tripgo_stale_checks_rows_count[1m]))
```

Если `workers.active` упёрся в `POSITION_WORKERS`, а `queue.size` растёт, значит
Push Service отвечает медленнее, чем воркеры успевают разбирать задачи. Дашборд с
этими графиками лежит в [`docs/lab3/grafana-dashboard.json`](docs/lab3/grafana-dashboard.json)
(Grafana → Dashboards → New → Import), снимок под нагрузкой в
[`docs/lab3/grafana-pool.png`](docs/lab3/grafana-pool.png). Гейджи очереди и
воркеров снимаются в момент экспорта метрик. Если `OTEL_METRIC_EXPORT_INTERVAL`
кратен `POSITION_CHECK_INTERVAL`, экспорт каждый раз попадает в одну и ту же
фазу тика и может постоянно показывать пустую очередь.

### Проверка вручную

1. Создайте поездку и не отправляйте координаты. После `POSITION_STALE_AFTER`
   на очередном тике в `tripgoctl environment logs push-service` появится
   `REQUEST_POSITION`.
2. Присылайте координаты каждые 5 секунд. При стандартных настройках новые
   запросы координат для этой поездки прекратятся.
3. Создайте 200 поездок при `POSITION_QUEUE_SIZE=10`. При переполнении растёт
   счётчик `dropped`, сервис продолжает отвечать.
4. Перезапустите сервис с активными поездками. Опрос возобновится автоматически.

### Тесты

Unit-тесты `internal/worker/positions` проходят по всем сценариям из условия.
Повторный тик не ставит поездку в очередь второй раз, а координата, пришедшая
между постановкой и обработкой, отменяет отправку. Переполнение даёт `dropped`
и не блокирует сканер. N задач обрабатываются ровно `POSITION_WORKERS`
воркерами. Отмена контекста завершает сканер и воркеров, ошибка Push Service не
роняет воркер.

Тикер спрятан за интерфейсом, и в тестах его дёргают вручную. `time.Sleep` не
используется, а в пакетах воркера и гейтвея подключён `goleak.VerifyTestMain`.
Интеграционные тесты проверяют выборку, батчи, план запроса и то, что
координата сохраняется атомарно и откатывается при ошибке.

## Устойчивость

На запрос координат отводится `PUSH_REQUEST_TIMEOUT` (1 с). В это время
входят ожидание токена, вызовы Push и паузы между ними. Одна попытка длится
до `PUSH_ATTEMPT_TIMEOUT` (500 мс) в пределах оставшегося времени. При отмене
задачи ожидание прекращается.

### Повторы

Push и Kafka используют [общую политику повторов](internal/infra/retry/retry.go).

| Параметр | Пример | Что задаёт |
|---|---|---|
| `PUSH_RETRY_MAX_ATTEMPTS` | `3` | число попыток для Push и записи в DLQ, включая первую |
| `PUSH_BACKOFF_INITIAL` | `100ms` | начальную задержку |
| `PUSH_BACKOFF_MULTIPLIER` | `2.0` | во сколько раз растёт задержка |
| `PUSH_BACKOFF_MAX` | `2s` | верхнюю границу задержки |
| `PUSH_BACKOFF_JITTER` | `0.2` | случайное отклонение до 20% в обе стороны |

Базовая пауза растёт по формуле `initial × multiplierⁿ`, где `n` начинается с нуля.
Задержка ограничена `max`. С учётом jitter первые две паузы составляют 80–120 мс
и 160–240 мс. Разброс помогает воркерам избежать одновременных повторов.

- **Push** повторяет вызов при `UNAVAILABLE`, `DEADLINE_EXCEEDED` и `RESOURCE_EXHAUSTED`.
  В последнем случае значение `retry-after` из метаданных gRPC заменяет
  расчётную паузу. При `INVALID_ARGUMENT` повтор того же запроса бесполезен.
- Для **HTTP** общая политика допускает повторы при `5xx` и `429`. Для `429`
  учитывается `Retry-After` в секундах или в формате HTTP-даты. Остальные
  `4xx` завершают вызов.
- При записи в **Kafka DLQ** сервис повторяет попытку при временных ошибках
  брокера, сетевых сбоях и таймаутах в рамках `BROKER_REQUEST_TIMEOUT`.
  При ошибке авторизации или `CorruptMessage` повторы прекращаются.
  Для событий поездки следующую попытку планирует [воркер outbox](#transactional-outbox).

### Лимитер и Circuit Breaker

Воркеры одного процесса делят [token bucket](internal/infra/ratelimit/bucket.go).
Он вмещает `PUSH_RATE_LIMIT_BURST=40` токенов и пополняется со скоростью
`PUSH_RATE_LIMIT_RPS=20` токенов в секунду. Каждая попытка тратит один токен.
**Если токенов нет, воркер ждёт до дедлайна задачи.** Так короткий всплеск
можно переждать, а при длительной перегрузке воркер освободится по таймауту.

Общий [Circuit Breaker](internal/infra/circuitbreaker/breaker.go) проверяет
состояние Push до ожидания токена.

1. В `closed` после `PUSH_BREAKER_FAILURE_THRESHOLD=5` сбоев подряд брейкер
   открывается. Учитываются три повторяемых кода gRPC и `INTERNAL`.
2. В `open` задачи сразу завершаются ошибкой без обращения к Push.
   Открытие также прерывает ожидание токенов и паузы перед повторами.
3. Через `PUSH_BREAKER_OPEN_TIMEOUT=10s` следующий запрос переводит брейкер
   в `half-open`. После `PUSH_BREAKER_SUCCESS_THRESHOLD=2` успешных проб
   обычный режим восстанавливается. Сбой пробы снова открывает брейкер.

Повторы видны в `tripgo.retry.attempts{operation,outcome}` (`retry`, `success`,
`exhausted`). В `tripgo.ratelimit.decisions{operation,result}` значение `allowed`
означает немедленный допуск, `throttled` — ожидание токена. Состояние и переходы
показывают `tripgo.push.circuit_breaker.state{state}` и
`tripgo.push.circuit_breaker.transitions{from,to}`.

### Проверка сбоя Push

Оставьте несколько активных поездок без координат. В другом терминале задайте
задержку и долю ошибок. Полный адрес обработчика показывает `tripgoctl connect`
в строке `Push admin`.

```bash
. ./.env
admin="${PUSH_HTTP_URL}/admin/behaviour"
curl -fsS -X POST "$admin" -H 'content-type: application/json' \
  -d '{"fail_rate":0.5,"latency_ms":2000}'
```

Сравните число вызовов по гистограмме `rpc.client.duration`, размер очереди и число занятых
воркеров до и после открытия брейкера. Для проверки восстановления задайте
`{"fail_rate":1,"latency_ms":0}` и дождитесь перехода в `open`.
После каждого прогона сбрасывайте оба поля и дождитесь успешных проб.

```bash
curl -fsS -X POST "$admin" -H 'content-type: application/json' \
  -d '{"fail_rate":0,"latency_ms":0}'
```

## Transactional Outbox

В одной транзакции PostgreSQL `FinishTrip` обновляет статус поездки,
добавляет запись в историю и сохраняет событие `trip.completed` в
[`outbox_events`](migrations/00007_create_outbox_events.sql). При ошибке
откатываются все три изменения. После коммита клиент получает ответ,
даже если Kafka недоступна.

[Фоновый воркер](internal/worker/outbox/worker.go) раз в `OUTBOX_POLL_INTERVAL`
(1 с) выбирает до `OUTBOX_BATCH_SIZE` (100) готовых событий. С помощью
`FOR UPDATE SKIP LOCKED` реплики пропускают занятые строки. Для каждой
поездки доступно только самое раннее неопубликованное событие. Ключ Kafka
равен `trip_id`, формат сообщения задан [контрактом](contracts/events/README.md).

После подтверждения Kafka воркер заполняет `published_at`. При ошибке он
увеличивает `attempts`, записывает `last_error` и рассчитывает `next_attempt_at`
по общей формуле задержки. За один проход воркер пробует отправить событие
один раз. Оно остаётся в БД до подтверждения, даже если брокер недоступен долго.

Доставка допускает дубли. Если процесс остановится после подтверждения Kafka,
но до коммита в PostgreSQL, воркер снова отправит событие с тем же `event_id`.
По этому полю потребитель может распознать повтор.

### Проверка доставки

Остановите тестовый брокер, завершите поездку и подставьте её UUID в запрос.

```sql
SELECT id, attempts, last_error, next_attempt_at, published_at
FROM outbox_events
WHERE aggregate_type = 'trip' AND aggregate_id = '<UUID поездки>';
```

При недоступном брокере `published_at` остаётся пустым. После запуска брокера
проверьте время публикации и найдите событие с тем же `event_id` в
`TRIP_EVENTS_TOPIC` (по умолчанию `trip.events.v1`).

`tripgo.outbox.pending` показывает число ожидающих событий, `tripgo.outbox.age` —
возраст самого старого из них в секундах, `tripgo.outbox.published{result}` —
число успешных (`ok`) и неудачных (`error`) публикаций.

## Команды Kafka и DLQ

Отправьте JSON по [контракту команд](contracts/events/README.md) в
`trip.commands.v1` через Redpanda Console. Ключ — `driver_id` в каноническом
виде UUID, заголовок — `content-type: application/json`. В одной партиции
команды обрабатываются последовательно, разные партиции могут идти параллельно.
Поездка и `command_id` сохраняются в одной транзакции. Повтор того же
`command_id` считается дублем.

Consumer вручную коммитит последний обработанный оффсет каждой партиции после
создания поездки, распознавания дубля или подтверждения записи в DLQ. В
`trip.commands.v1.dlq` сохраняются исходные ключ, тело и заголовки. Добавляются
`dlq.reason`, `dlq.error`, `dlq.original_topic`, `dlq.original_partition`,
`dlq.original_offset` и `dlq.occurred_at`. Причины включают
`invalid_json`, `invalid_command`, `driver_busy` и `processing_error`.

При ошибке DLQ или коммита consumer открывает новую сессию и читает с
подтверждённых оффсетов. Поэтому DLQ может получить дубль, если запись
подтвердилась, а коммит оффсета потерялся. При остановке consumer прекращает poll
и завершает уже начатые команды в пределах `SHUTDOWN_TIMEOUT`.
`tripgo.commands.consumed` различает `ok`, `duplicate` и `dlq`, а
`tripgo.consumer.lag` показывает отставание группы по топику команд.

Для ручной проверки отправьте валидную команду, её повтор и битый JSON.
Проверьте, что появилась одна поездка, битая запись попала в DLQ, а
`rpk group describe trip-service` показывает нулевой лаг.

### Трассировка gRPC и Kafka

Сервис продолжает W3C TraceContext из gRPC metadata и Kafka-заголовков.
Фоновая публикация из outbox начинает отдельный трейс после завершения поездки.
Спан `publish` указывает топик в `messaging.destination.name` и передаёт
`traceparent` и, при наличии, `tracestate`. Спан `consume` использует этот
контекст, поэтому запросы PostgreSQL видны в той же трассе.

Для ручной проверки возьмите `traceparent` из записи `trip.completed`, отправьте
тестовую команду с этим заголовком и найдите её trace ID в Jaeger. В трассе
появятся `publish`, `consume` и запросы создания поездки в PostgreSQL.

## Запуск в Docker

`Dockerfile` собирает бинарь в образе Go и переносит его в
`distroless/static-debian12:nonroot`. В итоговом образе нет исходников, тестов и
Go toolchain, а процесс работает с UID/GID `65532:65532`. Образ для
`linux/arm64` при проверке весил 4 267 012 байт, около 4,1 МиБ.

Отдельно запустить сервис рядом с PostgreSQL в Docker можно так:

```bash
docker build -t trip-service:lab1 .
docker network create trip-lab
docker run -d --name trip-postgres --network trip-lab -p 55432:5432 \
  -e POSTGRES_USER=tripgo -e POSTGRES_PASSWORD=tripgo -e POSTGRES_DB=tripgo \
  postgres:17-alpine
until docker exec trip-postgres pg_isready -U tripgo -d tripgo; do sleep 1; done

docker_db_url='postgres://tripgo:tripgo@127.0.0.1:55432/tripgo?sslmode=disable'
go tool goose -dir migrations postgres "$docker_db_url" up
docker run --rm --name trip-service --network trip-lab -p 8080:8080 \
  --env-file .env.example \
  -e DATABASE_URL='postgres://tripgo:tripgo@trip-postgres:5432/tripgo?sslmode=disable' \
  trip-service:lab1
```

Во втором терминале выполните `curl -i localhost:8080/ready`, ответ должен быть
`200`. Когда сервис остановлен, удалите проверочное окружение командами
`docker rm -f trip-postgres` и `docker network rm trip-lab`.

## Решения

- Транзакции открывает `TxManager.Do`. Он кладёт `pgx.Tx` в контекст и при
  успехе делает `COMMIT`, а при ошибке или панике `ROLLBACK`. Репозиторий берёт
  транзакцию из контекста, а вне `Do` работает через пул. Вложенный `Do`
  использует текущую транзакцию. Создание поездки с записью истории статуса идёт
  в одном `Do`. При завершении в ту же транзакцию входит запись в outbox.
- Уровень изоляции Read Committed. Для этих операций его хватает: частичный
  уникальный индекс по `driver_id` не даст создать две активные поездки даже при
  одновременных вставках, а завершение обновляет только строку со статусом
  `active`, так что второй конкурентный вызов увидит уже завершённую поездку.
- Нарушение уникального индекса определяется по коду PostgreSQL `23505` и
  превращается в `driver_busy`. SQL в репозитории собирается через `squirrel`
  с плейсхолдерами `$N`.
- HTTP-типы и серверный интерфейс генерируются из неизменённого OpenAPI. Выбраны
  семь операций: `createTrip`, `getTrip`, `finishTrip`, `createTripPosition`,
  `listTripPositions`, `health`, `ready`. Ошибки отдаются в формате
  `application/problem+json`.
- Сохранение координаты в одной транзакции через `TxManager.Do` блокирует строку
  поездки (`SELECT … FOR UPDATE`), проверяет, что поездка активна, вставляет
  точку и обновляет `last_position_at = GREATEST(last_position_at, $1)`.
  Сравнение происходит в самом запросе, поэтому координата из офлайна, пришедшая
  позже свежей, не «состарит» поездку. Блокировка строки исключает гонку с
  завершением поездки.
- Поездка снимается с опроса только после коммита, так что откатившаяся
  координата запрос не отменяет.

Результаты [мутационного тестирования ЛР2](docs/lab2/mutation-testing/README.md)
хранятся в `docs/lab2/`.
