# Parker

Фреймворк-каркас Go-сервисов Overmindv: берёт на себя 
инфраструктурную часть сервиса — конфигурацию, логирование, HTTP-сервер, health/readiness,
PostgreSQL + миграции, Kafka + outbox, метрики, жизненный цикл/graceful shutdown — чтобы
в прикладном сервисе оставалась **только бизнес-логика**.

Состоит из:
- **библиотеки** `github.com/overmindv/parker` — сервис вызывает `parker.Main(run, ...)`;
- **CLI** `parker init` — генерирует каркас нового сервиса (*Фаза 6, в разработке*).

Корневой пакет — стабильный публичный фасад, а реализация постепенно группируется
по ответственности в `internal/`. Parker встраивается в процесс сервиса и не
создаёт центральную сетевую точку отказа. Подробные границы и защита от lockstep-
обновлений описаны в [`docs/architecture.md`](docs/architecture.md).

## Статус (итерация реализации)

- ✅ **Фазы 0–1** — каркас репозитория и ядро рантайма: `Main`/`App`, конфиг из env
  (+хелперы `Env*`), структурный JSON-логгер, `Runner` (сигналы, graceful shutdown,
  фоновые воркеры, fatal-остановка), HTTP с `/health` и `/ready`, CLI `serve|migrate|init|version`.
- ✅ **Фаза 2** — HTTP-транспорт: middleware `recover → request-id → access-log` (+метрики),
  `/metrics` (prometheus), `/debug/pprof` за флагом `PPROF_ENABLED`.
- ✅ **Фаза 3** — PostgreSQL и миграции: `App.Postgres()` (pgxpool + health-чек), подкоманда
  `parker migrate up|down|status` (goose-библиотека, флаги `--dir`/`--dsn`).
- ✅ **Фаза 4** — Kafka + outbox: `Producer`/`Subscriber` (franz-go, at-least-once по commit после
  успешной обработки), `OutboxDispatcher` + `PgOutbox` (атомарная публикация «БД + событие»).
- ✅ **Фаза 5** — наблюдаемость: W3C `traceparent` → лог-поля `request_id/trace_id/span_id`,
  `App.LoggerFor(ctx)`, метрика `parker_ready`, ассеты `docs/dashboard.json` + `docs/alerts.example.yml`.
- ✅ **Фаза 6** — CLI `parker init`: генерация каркаса сервиса (go.mod с опубликованным тегом, main.go, Makefile,
  Dockerfile, CI, migrations/, internal/), печать compose-блока и чек-листа. Проверено end-to-end:
  `parker init demo && go build && serve` → `/ping`, `/health`, `/ready`, `/metrics`.
- ⏳ Фазы 7–8 — примерный сервис + интеграция в `infra`; полировка. См. план в [`docs/plan/`](docs/plan/).

## Быстрый старт `parker init`

```bash
# в пустом git-репозитории нового сервиса:
parker init myservice --pg [--kafka]
go mod tidy
cp .env.example .env
make dev
# дальше — Части 2–5 (см. parker/docs/plan/08_service_bootstrap.md)
```

План разработки и целевой workflow создания сервиса — в [`docs/plan/`](docs/plan/README.md)
(README — индекс; 00–09 — фазы; `TASKS.md` — чек-лист).

## Локальная разработка

```bash
make build      # go build ./...
make test       # go test -race ./...
make lint       # golangci-lint run
make tidy       # go mod tidy

go build -o bin/parker ./cmd/parker
./bin/parker version        # parker 0.1.0
./bin/parker serve          # поднять HTTP-заглушку с /health и /ready
```

### Минимальный сервис на parker (target API)

```go
package main

import "github.com/overmindv/parker"

func main() { parker.Main(run, parker.WithAppName("mysvc")) }

func run(app *parker.App) error {
	app.HTTP().HandleFunc("GET /ping", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("pong"))
	})
	app.AddRunnable("worker", func(ctx context.Context) error { return worker.Run(ctx) })
	return nil
}
```

## Конвенции

Только открытые библиотеки; ядро — std `net/http` (Go 1.22 method-паттерны) и `log/slog`.
Единый бинарник `parker` (`serve` по умолчанию, `migrate`, `init`, `version`).
Сервисы подключают parker как `require github.com/overmindv/parker` по тегу (сейчас
`v0.1.0`); `replace => ../parker` — только временный локальный dev-приём, в репозиториях
не используется. Подробнее — в `CLAUDE.md` и `AGENTS.md`.

## Гарантии consumer (OVM-181)

Subscriber обрабатывает одну запись за poll, блокируя rebalance до обработки и
коммита. Handler получает контекст с бюджетом 15 секунд и обязан учитывать отмену.
Текущая запись повторяется максимум трижды с паузами 100/200 мс. Исчерпание бюджета,
ошибка fetch или commit останавливает Runnable; supervisor перезапускает сервис,
а неподтверждённая запись доставляется снова. Следующий offset не подтверждается
через ошибку предыдущего. Payload и key не включаются в сообщения об ошибках.

Kafka component: `PARKER_TEST_KAFKA=localhost:19092 go test -race -tags=component . -run TestKafka`.
Порядок обновления потребителей: [release v0.2.0](docs/releases/v0.2.0.md).

## Генерация моделей PostgreSQL для PgOutbox

Jet v2.15.0 строит Go-модели и типизированные таблицы по каталогу работающей PostgreSQL.
Для воспроизводимой генерации используйте выделенную PostgreSQL 17 из `compose.jet.yaml`.
Команда `make jet-db` поднимает её на loopback-порту 55436, применяет опубликованную
`OutboxSchema` и затем goose-миграции из `docs/migrations`. База хранится в tmpfs.
Фикстура использует локальную trust-аутентификацию.

```sh
make jet-db
export JET_DATABASE_DSN='postgres://parker_jet@127.0.0.1:55436/parker_jet?sslmode=disable'
export JET_SCHEMA=public
make jet-generate
make jet-check
docker compose -f compose.jet.yaml down
```

`JET_SCHEMA` по умолчанию равна `public`. Генератор читает только описание схемы,
отбирает `outbox` и `outbox_replay_audit` и записывает результат во временный каталог.
После успешной генерации `jet-generate` обновляет файлы в
`internal/adapter/postgres/generated/{model,table}`. Этот путь одинаков для всех имён баз.
`jet-check` повторяет генерацию и показывает diff с рабочей копией, в том числе лишние файлы.
После изменения миграции коммитьте сгенерированные файлы вместе с ней.
В CI сборка запускает ту же проверку на выделенной базе.

`internal/outbox/queries.go` использует сгенерированные колонки и передаёт параметры
в pgx. Таблицы выбираются по `search_path` пула сервиса. DDL входит в миграции и
публичные константы схемы. В запросах используются имя PostgreSQL-функции
`gen_random_uuid`, вычитание двух `timestamptz`, тип приведения `uuid[]` и фиксированный литерал `'sent'`.
Литерал совпадает с предикатами частичных индексов retention и возраста очереди.

## Lease стандартного PgOutbox (OVM-182)

Перед обновлением worker владелец применяет новую append-only миграцию из
`docs/migrations/202611160001_outbox_leases.sql` (также `OutboxLeaseMigration`).
Сначала остановить старые workers, затем включить новые: смешанный rollout со старым
алгоритмом без claim недопустим. `OutboxSchema` предназначена для новых таблиц.
Специализированная execution outbox Tasks не меняется.

`FetchPending` атомарно выдаёт lease на 30 секунд с уникальным `ClaimToken`.
Dispatcher публикует вне транзакции, с deadline lease, и вызывает `MarkClaimSent`.
После crash lease истекает: возможен безопасный дубль (at-least-once), но старый
worker уже не может подтвердить новый claim. Прямые пользователи `PgOutbox.MarkSent`
должны перейти на `MarkClaimSent`; tokenless ack leased-записей отвергается.
Существующий интерфейс `Outbox` и собственные адаптеры сервисов совместимы по коду;
им требуется отдельное внедрение leases. Миграция и rollout описаны в [release v0.2.0](docs/releases/v0.2.0.md).

Rollback: остановить все новые workers и дождаться завершения публикаций. Затем
в транзакции выполнить `UPDATE outbox SET status='pending', claim_token=NULL,
lease_until=NULL WHERE status='publishing'`. Только после этого запускать старую
версию. Столбцы миграции сохраняются; replay после ack может дать безопасный дубль.

## Retry, replay и retention (OVM-183)

После migration `202611160002_outbox_retries.sql` publish failure сохраняет attempts
и `next_attempt_at`: exponential backoff 1–150 секунд плюс jitter 0–100%, максимум
300 секунд; после 8 ошибок статус `exhausted` больше не планируется. Ошибка broker
и payload не записываются в логи. Crash до сохранения ошибки восстанавливается по
истечении lease и может дать дубль. Бюджет публикации оставляет время для записи retry.

Владелец вызывает `ReplayExhausted(ctx, id, expectedGeneration, actorID, isAdmin)`
только после авторизации оператора. Replay атомарно пишет audit без payload, увеличивает
поколение, обнуляет attempts и сохраняет исходное событие. Повтор старого generation
возвращает конфликт даже после следующего exhaustion. Endpoint публично не создаётся.

Передайте `app.Metrics()` последним необязательным аргументом `NewOutboxDispatcher`,
чтобы `/metrics` включал актуальный `parker_outbox_oldest_age_seconds` (в том числе
exhausted). Каждый цикл очищает до 100 sent старше 7 дней; pending/exhausted и audit
не удаляются. Метод `CleanupSent` ограничен 1000 строк и retention не менее суток.
При rollback exhausted сохраняются и требуют явного решения оператора; не переводить
их автоматически в pending. Обновление закреплённых service dependencies — по процедуре release v0.2.0.


## Изолированный шаблон (OVM-186)

`init` закрепляет опубликованный v0.1.0 без replace. Новый сервис собирается без
соседнего Parker; локальная совместная разработка включается отдельным временным
`go.work` (см. сгенерированный README). Migration получает дату UTC и номер 0001;
последующие файлы append-only. `--no-pg` не создаёт миграций и не требует PostgreSQL
в Makefile, Dockerfile и Compose-примере. Go-файлы форматируются перед записью.

Проверка standalone: `go test -tags=component . -run TestGeneratedServiceBuildsWithoutSibling`.
Тест создаёт оба варианта в temp directory и выполняет tidy/build/test с GOWORK=off.

## TLS и SASL Kafka (OVM-184)

`NewProducer` и `NewSubscriber` принимают необязательный последний `KafkaSecurity`;
прежние вызовы сохраняют local plaintext. Методы App используют одинаковые настройки
Options/env и среду приложения. В production TLS обязателен; SASL без TLS запрещён
во всех средах. InsecureSkipVerify не предоставляется: hostname и CA проверяются,
минимальная версия TLS — 1.2. Системные CA используются по умолчанию, явный CA-файл
заменяет trust roots. Для mTLS укажите парные client certificate/key.

| Переменная | Значение |
| --- | --- |
| KAFKA_TLS_ENABLED | true/false, некорректное значение отвергается |
| KAFKA_TLS_CA_FILE | PEM trust roots, необязательно |
| KAFKA_TLS_CERT_FILE / KAFKA_TLS_KEY_FILE | Client certificate/key, только вместе |
| KAFKA_TLS_SERVER_NAME | Ожидаемое DNS-имя сертификата; по умолчанию имя broker |
| KAFKA_SASL_MECHANISM | PLAIN, SCRAM-SHA-256 или SCRAM-SHA-512 |
| KAFKA_SASL_USERNAME / KAFKA_SASL_PASSWORD | Credentials, обязательны при SASL |

Пароль читается без trim и не попадает в сообщения конфигурационных ошибок,
String/slog-представление или JSON. Не логируйте Options/переменные окружения целиком.
Credentials передаются через secret store окружения, сертификаты — mounted files.
ACL задаются оператором на нужные topic/group; изменение ACL production не выполняется.

`SDKROOT=... scripts/test-kafka-security.sh` (SDKROOT нужен только при локальном
macOS SDK workaround) поднимает выделенный TLS/SCRAM broker с временными сертификатами,
проверяет ограниченный topic/group и отказы password/trust/hostname, затем удаляет его.
Для Linux/CI достаточно `scripts/test-kafka-security.sh`.
Обновление сервисов выполняется по процедуре release v0.2.0.

## Reliability release v0.2.0

Версия CLI — 0.2.0. [Changelog, совместимость, owner migrations и rollback](docs/releases/v0.2.0.md).
Потребитель обновляется через `go get github.com/overmindv/parker@v0.2.0`, без replace.
Bootstrap template сохраняет v0.1.0; явный go get подключает release и проверяется
`make release-check RELEASE_VERSION=v0.2.0`. Сервисы не обновляются автоматически:
сначала owner migrations и TLS/ACL, затем согласованное переключение workers.

При сбое только release automation разрешён `workflow_dispatch` с существующим
immutable tag: workflow получает исходный tag object из origin, сверяет его commit
с checkout и зелёным main CI, повторяет все gates. Тег и module contents не меняются.
Изменение самой библиотеки после tag требует новой версии.

## Структура репозитория (OVM-350)

В корне остаётся публичный фасад: `app.go`, `options.go`, `config.go` и файлы
делегирования (`kafka.go`, `outbox.go`, `metrics.go`, `tracing.go`, ...). Публичные
типы (`App`, `Options`, `KafkaSecurity`, `Producer`, `Outbox`, `Metrics`, ...)
обязаны оставаться в корневом пакете — это проверяет `architecture_test.go`.

Реализация разложена по доменам:

- `internal/app` — запуск процесса (`serve.go`), HTTP (`http.go`) и ресурсы (`app.go`, `kafka.go`, `postgres.go`);
- `internal/config` — значения по умолчанию, загрузка env и валидация настроек;
- `internal/convert` — преобразование коллекций между публичными и внутренними типами;
- `internal/observability` — метрики, трейсинг, OTLP, propagation;
- `internal/httpkit` — HTTP-сервер и middleware;
- `internal/requestid` — request_id в контексте;
- `internal/kafka` — producer/subscriber, TLS/SASL;
- `internal/postgres`, `internal/migrate` — пул и goose-миграции;
- `internal/outbox` — transactional outbox, retry и адаптация хранилищ сервисов;
- `internal/lifecycle` — Runner и graceful shutdown;
- `internal/servicegen` + `template/` — генерация каркаса сервиса;
- `internal/cli` — подкоманды `migrate`/`init`;
- `internal/health`, `internal/env`, `internal/logging` — базовые пакеты.

## Infrastructure boundaries и release v0.3.0

Реализация инфраструктуры вынесена в `internal/`, публичный фасад корневого
пакета сохранён (OVM-300, расширено в OVM-350). В production TLS обязателен
только для сервиса, создающего Kafka-клиент: сервис без Kafka (например, users)
стартует без `KAFKA_TLS_ENABLED`. Для собственных Kafka-клиентов используйте
`KafkaClientOptions`: он возвращает те же TLS/SASL-опции и проверки, что
`NewProducer`/`NewSubscriber`, без копирования разбора `KAFKA_*` в сервисе.

Сервис обновляется независимо через `go get github.com/overmindv/parker@v0.3.0`,
без replace и pseudo-version. [Changelog и порядок обновления](docs/releases/v0.3.0.md).


### Служебные команды

Используйте `parker.SignalContext(parent)`, если команда работает до завершения
процесса и должна реагировать на SIGINT и SIGTERM. Вызовите возвращённый `stop`
через `defer`. Сервис сам задаёт время выполнения и выполняет прикладную
операцию. Для пула PostgreSQL с проверкой готовности используйте
`parker.OpenPool(ctx, dsn)`, а внутри `parker.Main` — `app.Postgres()`.
