# Архитектура Trip Service

Требования к HTTP, gRPC и Kafka описаны в [ЛР4](course/homework/tasks/04-grpc-and-events/README.md),
к устойчивости и outbox — в [ЛР5](course/homework/tasks/05-resilience-and-choice/README.md).
Инструкции по запуску и проверке есть в [README сервиса](../README.md).

## Назначение и границы

Сервис создаёт поездки, возвращает их по ID и завершает. Жизненный цикл:
`active → completed`. Идентификаторы пассажира и водителя приходят от клиента;
отдельных сущностей пользователей и водителей в БД нет. Стоимость также приходит
от клиента, в целых рублях.

Пять операций с поездками и координатами доступны по HTTP и gRPC. Сервис ведёт
историю статусов, поддерживает идемпотентное создание по HTTP и запрашивает
координаты для устаревших поездок через gRPC-гейтвей Push Service.
Через Kafka сервис принимает команды на создание поездки и публикует события
о завершении.

## Компоненты и зависимости

```text
cmd/trip-service/main.go
  ├── config.Load
  ├── container.New(ctx, cfg)
  │     ├── telemetry.NewLogger + telemetry.NewSDK
  │     ├── postgres.Open → pgxpool
  │     ├── transaction.NewTxManager
  │     ├── triprepository.NewRepository + outboxrepo.New
  │     ├── retry.New + ratelimit.New + circuitbreaker.New
  │     ├── kafka.NewProducer + kafka.NewConsumer + outboxworker.New
  │     ├── push.New (одно gRPC-соединение) + positions.New (сканер, очередь, воркеры)
  │     ├── create.New / get.New / finish.New / positionsave.New / positionlist.New
  │     ├── HTTP-хендлеры + response.Writer → роутер → middleware → HTTP-сервер
  │     └── gRPC-хендлеры → TripService → gRPC-сервер
  └── запуск серверов и фоновых задач, ожидание сигнала, остановка и Container.Close

HTTP → сгенерированный роутер → http/trip/{create,get,finish}, http/position/{create,list}
  → usecase/trip/{create,get,finish}, usecase/position/{save,list}
  → repository/trip.Repository → transaction.Manager.Executor → PostgreSQL

worker/positions: тикер → Repository.ListStale (батчи) → приоритетная очередь
  → POSITION_WORKERS воркеров → gateway/push.Client → Push Service

Kafka → consumer/tripcommands → create.CreateFromCommand → PostgreSQL
finish.Finish → PostgreSQL (trips + trip_status_history + outbox_events)
worker/outbox → Kafka (trip.completed)
```

| Компонент | Ответственность |
|---|---|
| [main.go](../cmd/trip-service/main.go) | Конфигурация, запуск, сигналы, graceful shutdown |
| [container](../internal/container/container.go) | Создание и связывание зависимостей, владение ресурсами и их закрытие |
| [config](../internal/config/config.go) | Чтение и проверка env |
| [httptransport](../internal/http/router.go) | Адаптер ServerInterface, делегирование отдельных операций и сборка роутера |
| [http/trip/create](../internal/http/trip/create/handler.go) | Разбор и валидация создания, вызов usecase, Location и HTTP-статус |
| [http/trip/get](../internal/http/trip/get/handler.go) | Получение поездки через свой usecase |
| [http/trip/finish](../internal/http/trip/finish/handler.go) | Завершение поездки через свой usecase |
| [http/domainerror](../internal/http/domainerror/domainerror.go) | Единый маппинг ошибок в статус и Problem |
| [http/response](../internal/http/response/writer.go) | Запись JSON и Problem с instance |
| [http/middleware](../internal/http/middleware/middleware.go) | Восстановление после паники, трассировка, итоговые логи и метрики HTTP |
| [create.Usecase](../internal/usecase/trip/create/usecase.go) | Создание поездки и идемпотентность в одной транзакции |
| [get.Usecase](../internal/usecase/trip/get/usecase.go) | Получение поездки |
| [finish.Usecase](../internal/usecase/trip/finish/usecase.go) | Завершение поездки, запись истории и события в одной транзакции |
| [repository/outbox](../internal/repository/outbox/repo.go) | Сохранение и блокировка событий, учёт попыток доставки |
| [worker/outbox](../internal/worker/outbox/worker.go) | Публикация в Kafka, подтверждение и перенос неудачных попыток |
| [http/position/create](../internal/http/position/create/handler.go), [list](../internal/http/position/list/handler.go) | Разбор координаты и выдача маршрута |
| [http/request](../internal/http/request/decode.go) | Строгий разбор JSON-тела с обязательными полями, общий для хендлеров создания |
| [positionsave.Usecase](../internal/usecase/position/save/usecase.go) | Сохранение координаты и `last_position_at` в одной транзакции, снятие поездки с опроса после коммита |
| [positionlist.Usecase](../internal/usecase/position/list/usecase.go) | Маршрут поездки, `404` для неизвестной поездки |
| [worker/positions](../internal/worker/positions/service.go) | Сканер по тикеру, приоритетная очередь с дедупликацией, пул воркеров, остановка |
| [gateway/push](../internal/gateway/push/client.go) | gRPC-клиент с повторами, лимитером и Circuit Breaker |
| [domain/trip](../internal/domain/trip/trip.go) | Поездка, координаты, точка маршрута ([position.go](../internal/domain/trip/position.go)) и доменные конструкторы |
| [model](../internal/model/trip.go) | Входные данные создания; рядом лежит модель записи идемпотентности |
| [domain/trip/errors](../internal/domain/trip/errors.go) | Ошибки предметной области |
| [repository/trip.Repository](../internal/repository/trip/repo.go) | SQL через squirrel и обработка ошибок PostgreSQL |
| [repository/trip/convert](../internal/repository/trip/convert.go) | Преобразование строки PostgreSQL в доменную поездку |
| [transaction.Manager](../internal/infra/postgres/transaction/transaction.go) | Транзакции и выбор исполнителя SQL |
| [postgres.Open](../internal/infra/postgres/pool.go) | Пул подключений и стартовый Ping |
| [infra/telemetry](../internal/infra/telemetry/sdk.go) | JSON slog, провайдеры OpenTelemetry, экспорт OTLP, бизнес-метрики поездок и опроса ([positions.go](../internal/infra/telemetry/positions.go)) |

Каждый usecase объявляет неэкспортируемые интерфейсы зависимостей в своём
`contract.go`. Создание использует операции записи и идемпотентности,
получение — только `Get`. Завершение вызывает `GetForUpdate`, `SaveCompletion`,
`InsertHistory` и `outboxWriter.Insert`.
Создание и завершение также получают интерфейс менеджера транзакций.
Usecase не импортируют реализацию репозитория и не зависят друг от друга.

Каждый HTTP-хендлер принимает только свой usecase через интерфейс из локального
`contract.go`. Преобразование поездки в API-ответ общее для трёх операций и лежит
в [http/trip/convert.go](../internal/http/trip/convert.go); преобразование запроса
создания в DTO — в пакете хендлера создания.

`/health` и `/ready` имеют отдельные хендлеры. [Readiness](../internal/http/ready/handler.go)
получает узкий интерфейс `Ping(context.Context) error` и таймаут, не импортируя
драйвер БД. HTTP-пакеты не зависят от репозиториев и инфраструктуры.
Репозиторий принимает интерфейс `executorProvider` из своего
[contract.go](../internal/repository/trip/contract.go), предоставляющий
`Executor(ctx) transaction.Executor`. Ему удовлетворяет `*transaction.Manager`.
SQL-методы оставлены вместе в `repo.go`: при текущем объёме отдельные файлы на
каждую операцию не нужны; преобразование строк вынесено в `convert.go`.
Зависимости собираются вручную в `container.New(ctx, cfg)`. `Container`
предоставляет HTTP- и gRPC-серверы, логгер и `Close(ctx)`. Запуск, сигналы
и остановка обрабатываются в `main`.

## HTTP-контракт и генерация

Источник контракта — [корневой OpenAPI](../contracts/openapi/trip-service.openapi.yaml).
[Конфигурация генерации](../api/oapi-codegen.yaml) выбирает операции `createTrip`,
`getTrip`, `finishTrip`, `createTripPosition`, `listTripPositions`, `health`, `ready`. Команда `make generate` создаёт
[api.gen.go](../internal/generated/api.gen.go); вручную этот файл не редактируют.

HTTP проверяет тип и размер тела, форму JSON, типы и наличие полей. Домен
проверяет ненулевые UUID, диапазоны координат и неотрицательную цену. Usecase
проверяет эти значения до поиска ключа идемпотентности и вызывает
`trip.NewTrip` при создании новой поездки.

Ошибки бизнес-ручек возвращаются как `application/problem+json`.
`domainerror.Problem` распознаёт доменные ошибки, включая `ValidationError`,
и формирует статус и ответ. `response.Writer` добавляет `instance` и записывает
ответ. Неизвестная ошибка превращается в `500 internal_error`, а middleware
записывает итоговый статус и идентификаторы трейса в лог запроса. Ошибки разбора параметров
сгенерированным роутером также возвращаются как `400 invalid_request`. Роутер
возвращает `Problem` для неизвестных маршрутов и неподдерживаемых методов.
`/health` не обращается к БД; `/ready` делает Ping.

## Хранение и гарантии

Сервис хранит данные в шести таблицах PostgreSQL. Схему задают [миграции](../migrations/).

| Таблица | Данные |
|---|---|
| `trips` | Состояние поездки и время последней координаты |
| `trip_status_history` | История переходов статуса |
| `trip_idempotency_keys` | Хеш запроса, снимок ответа и срок действия ключа |
| `trip_positions` | Точки маршрута с индексом `(trip_id, recorded_at, id)` |
| `processed_commands` | Идентификаторы обработанных команд Kafka |
| `outbox_events` | События поездок и состояние их доставки |

Миграция `00005` отдельно создаёт `CONCURRENTLY` частичный индекс
`trips_active_last_seen_idx` по `(COALESCE(last_position_at, started_at), id)`
для активных поездок — под выборку опроса.

Создание поездки и запись истории выполняются атомарно. Для команды из Kafka
в ту же транзакцию входит запись `command_id`.

Частичный уникальный индекс `trips_one_active_per_driver_idx` запрещает две
активные поездки одного водителя. Репозиторий переводит нарушение именно этого
индекса с PostgreSQL-кодом `23505` в `ErrDriverBusy`.

Завершение загружает поездку через `SELECT … FOR UPDATE`, вызывает
`Trip.Finish` и сохраняет статус, историю и событие в одной транзакции. Второй
вызов ждёт блокировку, видит завершённую поездку и не создаёт второе событие.

Воркер [outbox](../README.md#transactional-outbox) блокирует готовые события
до фиксации результата публикации. На отправку всей пачки в Kafka отводится
меньшее из двух значений — `BROKER_REQUEST_TIMEOUT` и половина оставшегося
времени транзакции. Остаток нужен для записи результатов и коммита.

Сохранение координаты берёт ту же блокировку строки, проверяет, что поездка
активна, вставляет точку и обновляет `last_position_at = GREATEST(last_position_at, $1)`.
Сравнение в самом запросе защищает от координат, пришедших не по порядку, а
блокировка — от гонки с завершением. Ошибка любого шага откатывает и точку, и
`last_position_at`.

## Опрос устаревших поездок

`positions.Service` — один компонент из сканера, очереди и воркеров; подробное
описание, параметры и метрики — в [README](../README.md#опрос-устаревших-поездок).

- **Сканер** — одна горутина с тикером за интерфейсом `Ticker`. На тике он читает
  `Repository.ListStale` батчами с продолжением по ключу `(last_seen_at, id)` и
  ставит поездки в очередь неблокирующим `offer`. Обход синхронный, поэтому тики
  не накладываются. Тик заканчивается на батче, где очередь переполнилась.
- **Очередь** — куча по `last_seen_at` ёмкостью `POSITION_QUEUE_SIZE` и множество
  «сейчас в очереди» под одним мьютексом. Множество держит поездку от постановки
  до конца обработки, поэтому одна поездка не стоит в очереди дважды и не
  обрабатывается двумя воркерами сразу. `Cancel` из сохранения координаты
  удаляет ждущую поездку; уже отправленный запрос не трогает. При заполненной
  очереди более давняя поездка вытесняет самую свежую.
- **Воркеры** — `POSITION_WORKERS` горутин на всё время жизни. Каждая задача —
  отдельный корневой спан `positions.request` со span link на спан обхода
  `positions.scan` и общим дедлайном `PUSH_REQUEST_TIMEOUT` на все попытки.
  Паника клиента перехватывается и считается ошибкой.
- **Гейтвей** реализует интерфейс `pusher`, объявленный в пакете воркера.
  Перед каждой попыткой гейтвей проверяет [Circuit Breaker и лимитер](../README.md#устойчивость).
  Вызов `SendPush` создаёт клиентский спан. Его `traceparent` уходит в gRPC
  metadata, а время вызова и итоговый код попадают в `rpc.client.duration`.

`Container.StartBackground` запускает опрос с контекстом, отвязанным от отмены
сигналом: сигнал не должен бросать очередь. `Container.StopBackground`
останавливает сканер, закрывает очередь и ждёт, пока воркеры её разберут; если
контекст остановки истёк, отменяет текущие запросы и сообщает, сколько задач
осталось.

## Транзакции

`Manager.Do` открывает транзакцию с изоляцией Read Committed и передаёт её через
контекст callback. Успех приводит к commit, ошибка или паника — к rollback.
Паника продолжает распространяться. Вложенный `Do` того же менеджера использует
текущую транзакцию. `Executor` выбирает её из контекста либо использует пул.

Внутри callback необходимо передавать дальше полученный `txCtx`, чтобы запрос
остался в транзакции. Для rollback используется отдельный контекст, не
наследующий отмену исходного запроса. Таймаут ограничивает всю транзакцию;
репозиторий дополнительно ограничивает время каждого обращения к БД.

## Идемпотентность

`Idempotency-Key` — необязательный UUID со сроком действия 24 часа. Хеш SHA-256
вычисляется по проверенной внутренней модели запроса. Транзакционная advisory-
блокировка PostgreSQL последовательно обрабатывает запросы с одинаковым ключом.
Поездка, история и снимок результата записываются в одной транзакции.

Повтор с теми же данными возвращает `200` и сохранённый снимок первого результата,
даже если поездка после этого уже завершена. Другие данные с действующим ключом
дают `409 idempotency_conflict`. Просроченный ключ удаляется при следующем
обращении к нему; фоновой очистки нет.

## Эксплуатация и тесты

Конфигурация читается из env; `make run` загружает `.env.example`, затем `.env`.
Сам бинарник env-файлы не читает. При недоступной БД стартовый Ping завершает
запуск с ошибкой. Миграции запускаются отдельно. По SIGINT/SIGTERM сервис в
пределах общего `SHUTDOWN_TIMEOUT` дожидается HTTP- и gRPC-запросов,
останавливает сканер, даёт воркерам разобрать очередь, останавливает
обработку команд и публикацию outbox. Затем `Container.Close` закрывает
клиент Kafka, gRPC-соединение с Push Service,
телеметрию и пул. Ошибка запуска любого сервера тоже запускает освобождение
ресурсов. Повторные или конкурентные вызовы `Close` не запускают
закрытие ресурсов повторно. Если контекст закрытия истёк, ожидание завершается
с ошибкой, а уже начатое закрытие ресурсов продолжает выполняться.

Доменные тесты конструктора и тесты закрытия контейнера не требуют БД.
Тесты контейнера проверяют ожидание закрытия ресурсов, отмену контекста,
однократное закрытие при конкурентных вызовах и отказ при неверном конфиге БД.
Интеграционные тесты проверяют
HTTP-контракт, конкурентные операции, историю, откат, идемпотентность и жизненный
цикл транзакций. Они помечены тегом `integration` и запускаются отдельно через
`make test-integration` с `TEST_DATABASE_URL`. Миграции применяются к тестовой
БД перед прогоном. Сквозные тесты HTTP и usecase находятся в
[internal/integration](../internal/integration/).
Unit-тесты HTTP-хендлеров и readiness используют `httptest` и `gomock` без БД;
отдельно проверяются маппинг ошибок и делегирование операций роутером.
Моки генерируются `go tool mockgen` через `go:generate` в `mocks_test.go` рядом
с контрактами; `make generate` запускает OpenAPI-генерацию и `go generate`.
Unit-тесты usecase подменяют репозиторий и менеджер транзакций через `gomock`.
Тесты `worker/positions` управляют тикером вручную и синхронизируются каналами,
без `time.Sleep`; в пакетах воркера и гейтвея подключён `goleak.VerifyTestMain`.
Интеграционные тесты координат проверяют `last_position_at`, откат через
временный триггер, выборку опроса, батчи и план запроса.

HTTP проходит через `Recover → Tracing → Logging → Metrics → роутер`.
Контейнер передаёт провайдеры OTel в middleware и трассировщик пула. HTTP-логи,
спаны и метрики используют шаблон маршрута. Итоговые лог и метрика получают
статус после обработки паники. `slog` добавляет `trace_id` и `span_id` из контекста.

На уровне пула `otelpgx` создаёт дочерние спаны запросов, а обёртка записывает
длительность с атрибутами операции, таблицы и типа ошибки. SQL и параметры
запросов исключены из экспорта. При сбое БД итоговый JSON-лог запроса содержит
причину и шаблон SQL с плейсхолдерами. После коммита usecase обновляет
бизнес-метрики и пишет лог создания или завершения поездки. Событие для Kafka
к этому моменту уже сохранено в outbox. Gauge активных поездок читает текущее
число строк в БД с таймаутом.

Ошибки экспорта OTLP логируются как предупреждения. API и readiness продолжают
работать при отказе коллектора. При остановке контейнер закрывает провайдеры
телеметрии в пределах бюджета shutdown, пока пул ещё доступен для сбора gauge.

## Материалы курса

[Задания](course/homework/) и [лекции с практиками](course/lectures-and-practice/)
хранятся отдельно от реализации. Практики имеют собственные Go-модули и не
входят в корневой `go test ./...`. Сервис использует `contracts/` из корня;
копия контрактов внутри материалов курса сохраняет ссылки исходных заданий.
