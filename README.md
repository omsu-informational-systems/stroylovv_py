# breakout-strategy

Сервис торговой стратегии (пробой каналов Дончяна, парный арбитраж и гибридный ансамбль) для учебной практики «Проектирование информационных систем» (платформа `omsu.7bits.it`).

* **Задание 1:** каркас серверного приложения на Python (FastAPI, DDD / Clean Architecture) и эндпоинт проверки состояния `GET /health`.
* **Задание 2:** Kafka-интеграция — регистрация сервиса на платформе, heartbeat, приём рыночных свечей `market.candle.closed` и результатов рекомендаций `strategy.recommendation.result`.
* **Задание 3:** сценарии использования, требования, базовая рекомендация `HOLD` на каждую свежую свечу, дедупликация по `eventId` и устойчивость к некорректным сообщениям.
* **Задание 4:** торговые стратегии в памяти (`donchian`, `pairs`, `hybrid`) — сигналы `BUY`/`SELL`/`HOLD` с `confidence`, `reason` и `metadata`, прогрев окна, изоляция состояний по `runId` и инструменту, закрытие открытой позиции в конце торгового дня (EOD).

**Автор:** Стройлов Виталий (учебная группа `МИБ-401`)

* **Проектный документ:** [docs/project-description.md](docs/project-description.md)
* **Требования:** [docs/requirements.md](docs/requirements.md)
* **Сценарии использования:** [docs/use-cases.md](docs/use-cases.md)
* **План работ:** [docs/project-tasks.md](docs/project-tasks.md)
* **Схемы архитектуры:** [Контекстная схема](docs/context-diagram.md) · [Компонентная схема](docs/component-diagram.md)
* **Трекер задач:** [GitHub Issues](https://github.com/omsu-informational-systems/stroylovv_py/issues)

---

## Требования к окружению

* **Python 3.12+** и **Poetry 2.0+** — для локального запуска и прогона тестов `pytest` без Docker.
* **Docker** и **Docker Compose** — для сборки и запуска контейнера.
* Внешние зависимости Python — `fastapi`, `uvicorn`, `pydantic`, `pydantic-settings`, `confluent-kafka` (указаны в [pyproject.toml](pyproject.toml)).
* Для подключения к защищённой Kafka требуются реальные учётные данные, выданные преподавателем.

---

## Переменные окружения

| Переменная | Назначение | Дефолт |
| :--- | :--- | :--- |
| `APP__NAME` | Имя приложения | `breakout-strategy` |
| `APP__VERSION` | Версия сервиса в `/health` и `metadata.appVersion` (строгий SemVer 2.0.0 без префикса `v`) | `1.0.0` |
| `APP__HOST` | Хост HTTP-сервера | `0.0.0.0` |
| `APP__PORT` | TCP-порт HTTP-сервера | `8000` |
| `LOG_LEVEL` | Уровень логирования (`DEBUG`, `INFO`, `WARNING`, `ERROR`) | `INFO` |
| `KAFKA_BOOTSTRAP_SERVERS` | Адрес(а) брокера Kafka | `omsu.7bits.it:9094` |
| `KAFKA_SECURITY_PROTOCOL` | Протокол безопасности брокера | `SASL_SSL` |
| `KAFKA_SASL_MECHANISM` | Механизм аутентификации SASL | `SCRAM-SHA-256` |
| `KAFKA_USERNAME` | Логин `SASL_SSL / SCRAM-SHA-256` | — (обязательна) |
| `KAFKA_PASSWORD` | Пароль `SASL_SSL / SCRAM-SHA-256` | — (обязательна) |
| `KAFKA_CA_LOCATION` | Путь к CA-сертификатам (если пусто — используется `certifi`) | `""` |
| `KAFKA_GROUP_ID` | Базовый `group.id` студента (создаёт `.answers` и `.candles`) | `strategy-breakout-v1` |
| `CANDLE_TOPIC` | Топик со свечами `market.candle.closed` | `market.candle.default` |
| `TOPIC_REGISTRATION_REQUEST` | Топик запроса регистрации | `account.registration.request` |
| `TOPIC_REGISTRATION_RESULT` | Топик результата регистрации | `account.registration.result` |
| `TOPIC_HEARTBEAT` | Топик heartbeat | `account.service.heartbeat` |
| `TOPIC_RECOMMENDATION_CREATED` | Топик созданных рекомендаций | `strategy.recommendation.created` |
| `TOPIC_RECOMMENDATION_RESULT` | Топик результатов рекомендаций (сервис только читает) | `strategy.recommendation.result` |
| `HEARTBEAT_INTERVAL_SECONDS` | Интервал отправки heartbeat в секундах | `5` |
| `ACCOUNT_SECRET_KEY` | Ключ аккаунта для поля `secretKey` в JSON (совпадает с `KAFKA_USERNAME`) | — (обязательна) |
| `ACCOUNT_ID` | Идентификатор аккаунта | `stroylov-v` |
| `ACCOUNT_NAME` | Имя аккаунта студента | `Виталий Стройлов` |
| `GROUP_ID` | Учебная группа (не путать с `KAFKA_GROUP_ID`) | `МИБ-401` |
| `STRATEGY_ID` | Идентификатор стратегии | `hybrid-breakout-stroylov` |
| `STRATEGY_NAME` | Отображаемое имя стратегии | `Hybrid Breakout & Pairs Strategy` |
| `SERVICE_NAME` | Имя сервиса (`producer` в событиях) | `breakout-strategy` |
| `STRATEGY_TYPE` | Режим стратегии: `donchian`, `pairs` или `hybrid` | `hybrid` |
| `STRATEGY_WINDOW` | Размер скользящего окна `donchian` (целое `>= 2`) | `20` |
| `DEFAULT_ORDER_QUANTITY` | Размер входа в лотах (`suggestedQuantity` для `BUY`/`SELL`, целое `>= 1`) | `1` |
| `DONCHIAN_ALLOW_SHORT` | Разрешить `SELL` как открытие короткой позиции; при `false` `SELL` только закрывает длинную | `true` |
| `EOD_CLOSE_TIME` | Время закрытия позиций в конце торгового дня по МСК (`HH:MM`) | `23:40` |
| `PAIRS_PRIMARY_TICKER` | Первичный тикер для `pairs` | `T` |
| `PAIRS_BENCHMARK_TICKER` | Бенчмарк-тикер для `pairs` | `SBER` |
| `PAIRS_WINDOW` | Окно расчёта спреда `pairs` (`>= 3`) | `30` |
| `PAIRS_Z_ENTRY` | Порог Z-score входа для `pairs` (`> 0`) | `1.8` |
| `PAIRS_Z_EXIT` | Порог Z-score выхода для `pairs` (`[0, PAIRS_Z_ENTRY)`) | `0.5` |
| `HYBRID_PRIMARY_TICKER` | Первичный тикер для `hybrid` | `T` |
| `HYBRID_BENCHMARK_TICKER` | Бенчмарк-тикер для `hybrid` | `SBER` |
| `HYBRID_MOMENTUM_TICKER` | Моментум-тикер для `hybrid` | `OZON` |
| `HYBRID_DONCHIAN_WINDOW` | Окно Дончяна в `hybrid` (`>= 2`) | `20` |
| `HYBRID_PAIRS_WINDOW` | Окно спреда в `hybrid` (`>= 3`) | `30` |
| `HYBRID_Z_ENTRY` | Порог Z-score входа в `hybrid` (`> 0`) | `1.8` |
| `HYBRID_Z_EXIT` | Порог Z-score выхода в `hybrid` (`[0, HYBRID_Z_ENTRY)`) | `0.5` |
| `HYBRID_VOLUME_MULTIPLIER` | Множитель объёма для подтверждения пробоя в `hybrid` | `1.25` |

Недопустимое значение параметра (например, `APP__VERSION=v1.0.0`, неизвестный `STRATEGY_TYPE`, неверный формат `EOD_CLOSE_TIME`, `PAIRS_Z_EXIT >= PAIRS_Z_ENTRY`) останавливает запуск сервиса с ошибкой валидации, называющей проблемный параметр.

Пример без секретных значений — в [.env.example](.env.example). Файл `.env` исключён из Git (`.gitignore`).

---

## Версия сервиса

`APP__VERSION` — строгий SemVer 2.0.0 (`MAJOR.MINOR.PATCH` и необязательные `-prerelease` / `+build`, без ведущего `v`). Допустимы `1.0.0`, `1.2.3-rc.1`, `1.2.3+build.5`; недопустимы `v1.0.0`, `1.2`, `latest`. Версия попадает в поле `version` ответа `/health` и в `metadata.appVersion` событий heartbeat.

---

## Сборка и запуск без IDE

1. Скопируйте шаблон переменных окружения и заполните учётные данные Kafka:
   ```bash
   cp .env.example .env
   ```
2. Сборка и запуск через Docker Compose:
   ```bash
   docker compose up -d --build
   ```
3. Просмотр логов и остановка:
   ```bash
   docker compose logs -f app
   docker compose down
   ```

**Локальный запуск через Poetry:**
```bash
poetry install
poetry run python -m src.main
```

**Быстрая диагностика подключения к Kafka:**
```bash
poetry run python -m scripts.check_connection
```

---

## Проверка состояния (`GET /health`)

```bash
curl -i http://localhost:8000/health
```

```json
{
  "status": "UP",
  "service": "breakout-strategy",
  "version": "1.0.0",
  "components": {
    "kafka": {
      "status": "UP",
      "details": "Connected to secured Kafka broker"
    },
    "registration": {
      "status": "UP",
      "details": "Registered on platform"
    }
  }
}
```

* Компонент `registration` принимает статусы `UNKNOWN` (до ответа платформы), `UP` (после `REGISTERED`) и `DOWN` (после `REJECTED`).
* Компонент `kafka` отражает активное подключение к защищённому брокеру. При сбое брокера или отказе регистрации общий `status` переходит в `DEGRADED`, но эндпоинт остаётся доступным без авторизации.

---

## Топики Kafka и контракт рекомендаций

| Топик | Действие | Назначение |
| :--- | :---: | :--- |
| `account.registration.request` | Публикация | Регистрация сервиса при запуске |
| `account.registration.result` | Чтение | Ответ на регистрацию (`REGISTERED` / `REJECTED`), сопоставляется по `causationId` / идентификаторам |
| `account.service.heartbeat` | Публикация | Периодический сигнал активности сервиса и счётчики обработки |
| `CANDLE_TOPIC` (`market.candle.default` / `market.candle.internal`) | Чтение | Входящий поток свечей `market.candle.closed` с ручным синхронным коммитом (At-Least-Once) |
| `strategy.recommendation.created` | Публикация | Рекомендации `BUY`, `SELL` или `HOLD` с `secretKey`, `sourceEventId`, `correlationId`, `confidence`, `reason` и `metadata` |
| `strategy.recommendation.result` | Чтение | Результаты исполнения рекомендаций платформой (фильтруются по `accountId` и `strategyId`) |

---

## Стратегия в памяти (Задание 4)

* **Режимы:**
  * `donchian` — каналы Дончяна по окну `STRATEGY_WINDOW` индивидуально для каждого тикера (`Close > Upper` → `BUY`, `Close < Lower` → `SELL`).
  * `pairs` — парный арбитраж по Z-score отношения цен пары (`PAIRS_PRIMARY_TICKER` / `PAIRS_BENCHMARK_TICKER`).
  * `hybrid` — связка парного арбитража (`T` + `SBER`) и трендового пробоя с фильтром объёма (`OZON`).
* **Изоляция и воспроизводимость:** состояние окон и открытых позиций хранится строго отдельно по `(runId, ticker)` / `runId`; на одинаковой последовательности свечей стратегия детерминированно даёт одинаковый результат без обращения к будущим свечам.
* **Прогрев и фильтры:** свечи с `isWarmup = true`, нулевым объёмом, `high == low` или во время накопления окна дают `HOLD` (`confidence = 0.0`).
* **Закрытие торгового дня (EOD):** при наступлении `EOD_CLOSE_TIME` (МСК) или фазы закрытия сессии внутридневные позиции закрываются правилом самой стратегии (`confidence = 1.0`), а при переходе на новую `tradingDate` незакрытые позиции не переносятся.

---

## Тесты и CI

Запуск полного набора тестов (без обращения к реальному брокеру Kafka):

```bash
poetry run pytest -v
```

Тесты сгруппированы по слоям архитектуры:
* [tests/test_domain.py](tests/test_domain.py) — value-объекты, инварианты `Candle`, жизненный цикл `ServiceRegistration` и негативные проверки.
* [tests/test_strategies.py](tests/test_strategies.py) — алгоритмы `DonchianChannel`, `PairsTradingModel`, `HybridTrioModel`, изоляция `runId`, правило EOD, воспроизводимость и негативные конфигурации.
* [tests/test_application.py](tests/test_application.py) — сценарии использования (`ProcessCandleUseCase`, регистрация, heartbeat, healthcheck, блокировка при отказе).
* [tests/test_mappers.py](tests/test_mappers.py) — преобразование входящих свечей, исходящих рекомендаций и ответов платформы (включая битый JSON и невалидные поля).
* [tests/test_kafka.py](tests/test_kafka.py) — настройки безопасности `SASL_SSL`, валидация конфигурации, гарантия At-Least-Once и устойчивость консьюмера к некорректным сообщениям.
* [tests/test_api.py](tests/test_api.py) — интеграционные тесты HTTP-эндпоинтов `/health` и `/market/candles` (включая негативные payload с HTTP 422).

**CI (GitHub Actions):** workflow в [.github/workflows/ci.yml](.github/workflows/ci.yml) автоматически запускается на каждый `push` и `pull_request` и проверяет синтаксис (`python -m compileall`) и весь набор тестов (`poetry run pytest -v`).
