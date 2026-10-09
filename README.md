# ledger

Сервис учёта денег на двойной записи.

Баланс считается из проводок, деньги — `int64` в минорных единицах, инварианты
держит Postgres, а не вежливость прикладного кода.

Рабочие заметки по состоянию и открытым долгам — [NOTES.md](NOTES.md).

## Статус

Сервис работает: переводы, идемпотентность, запрет овердрафта под конкурентностью.
Нет outbox, метрик и трейсов.

- [x] схема и инварианты
- [x] доменная модель
- [x] gRPC + grpc-gateway
- [x] конкурентные переводы без овердрафта
- [ ] transactional outbox
- [x] интеграционные тесты на testcontainers
- [ ] нагрузочный тест

## Запуск

```sh
make up            # postgres на localhost:5433
make migrate-up
make run           # gRPC :9090, REST :8080
```

`make down` сносит контейнер вместе с данными. Конфиг — через переменные
`LEDGER_*`, см. [internal/config/config.go](internal/config/config.go).

```sh
make test-short        # без докера
make test              # плюс интеграционные на testcontainers
make smoke             # инварианты схемы силами БД
```

## API

Контракт в [api/proto/ledger/v1/ledger.proto](api/proto/ledger/v1/ledger.proto),
сгенерированный код лежит в репозитории (`make generate` его пересобирает).

| RPC | REST |
|---|---|
| `CreateTransfer` | `POST /v1/transfers` |
| `GetTransaction` | `GET /v1/transactions/{transaction_id}` |
| `GetBalance` | `GET /v1/accounts/{account_id}/balances/{currency}` |
| `ListEntries` | `GET /v1/accounts/{account_id}/entries` |

`Idempotency-Key` обязателен на `POST` и едет заголовком (в gRPC — метаданными
с тем же именем). Без него запрос отклоняется.

Сумма на проводе — минорные единицы; `int64` в JSON сериализуется строкой.
`exponent` и `formatted` сервер заполняет сам, а на входе отвергает: клиент,
прислaвший `formatted`, скорее всего имел в виду мажорные единицы, и угадывать
тут нельзя.

```json
{
  "amount": { "units": "1000", "currency": "RUB", "exponent": 2, "formatted": "10.00" }
}
```

Неизвестное поле в JSON — ошибка, а не молчаливое игнорирование. Доменные
ошибки маппятся в коды в [internal/grpcapi/errors.go](internal/grpcapi/errors.go);
всё, чего нет в таблице, уходит клиенту как `Internal` без деталей и пишется в лог.

`ListEntries` отдаёт страницы по убыванию `id` с непрозрачным курсором. Годится
для истории, но **не как change feed**: `entries.id` выдаётся до `COMMIT`, так
что строка с меньшим id может появиться позже уже прочитанной страницы.

## Конкурентность

Основная стратегия — `SELECT ... FOR UPDATE` на READ COMMITTED с
детерминированным порядком захвата (`ORDER BY account_id, currency COLLATE "C"`).
Реализованы ещё две, переключаются через `LEDGER_STRATEGY`: `serializable` и
`optimistic` — они нужны для сравнения, а не для продакшена.

Замеры из [internal/postgres/transfer_test.go](internal/postgres/transfer_test.go),
25 воркеров против одного счёта и встречные переводы A↔B по 25 раундов:

| Стратегия | Горячий счёт: ретраи / сдались | Встречные: выполнено / ретраи |
|---|---|---|
| `locking` | 0 / 0 | 50 из 50 / 0 |
| `serializable` | 18 / 2 | 48 из 50 / 5 |
| `optimistic` | 10 / 0 | 50 из 50 / 16 |

Во всех трёх инварианты держатся и овердрафта нет — отличается цена. Цифры
гуляют между прогонами, порядок величин стабилен.

Retry живёт в postgres-слое: 5 попыток, full jitter, только на `40001` и
`40P01`. Исчерпание отдаётся наружу как `Aborted`/409.

## Схема

| Таблица | Что в ней |
|---|---|
| `accounts` | счёт, тип, флаг `allow_negative` |
| `account_balances` | баланс и `version` в разрезе `(account_id, currency)` |
| `transactions` | шапка операции |
| `entries` | проводки, `amount > 0`, `direction` = debit/credit |
| `idempotency_keys` | ключ, хэш запроса, сохранённый ответ |
| `currencies` | ISO-4217 и экспонента минорной единицы |

Знак: `debit = +`, `credit = −`. `entries.signed_amount` — generated stored,
поэтому сумма по транзакции и по всей таблице считается одним `SUM`.

Что гарантирует БД:

- транзакция сбалансирована в каждой валюте и содержит минимум две проводки
  (отложенный constraint trigger, проверка на `COMMIT`);
- `entries` и `transactions` append-only, исправление — компенсирующей
  транзакцией;
- нет овердрафта там, где `allow_negative = false` (`CHECK`, флаг
  денормализован в `account_balances` и прибит композитным FK);
- проводка возможна только в валюте, открытой на счёте.

Views `balance_drift` и `ledger_imbalance` должны быть пустыми — на них
смотрят сверка и тесты.

Кросс-валютные транзакции запрещены: обмен не балансируется ни в одной из
валют. Под FX нужны счета позиции и транзакция из четырёх проводок.

## Чего ещё нет

Cleanup `idempotency_keys` по `expires_at` и таймаут на залипший
`in_progress`. `entries.id` не отражает порядок коммитов — как курсор не
годится.
