# План работ и задачи проекта (Project Task Board)

* **Система управления задачами (GitHub Issues):** [omsu-informational-systems/stroylovv_py/issues](https://github.com/omsu-informational-systems/stroylovv_py/issues)
* **Связанные документы:** [docs/use-cases.md](use-cases.md) | [docs/requirements.md](requirements.md) | [docs/project-description.md](project-description.md)

---

## 1. Доска задач (Задания 1–4)

| Статус | ID | Задача | Требования | Сценарии | Этап |
| :---: | :---: | :--- | :---: | :---: | :---: |
| ✅ **DONE** | **TASK-01** | Каркас сервиса на FastAPI (DDD) и эндпоинт `GET /health` | FR-1, NFR-1, NFR-5 | UC-2 | Задание 1 |
| ✅ **DONE** | **TASK-02** | Подключение к защищённой Kafka (`SASL_SSL`), регистрация и heartbeat | FR-2, FR-3, NFR-1 | UC-1 | Задание 2 |
| ✅ **DONE** | **TASK-03** | Чтение потока `market.candle.closed`, валидация и устойчивость к сбоям | FR-4, FR-6, NFR-2, NFR-3 | UC-3 | Задание 2–3 |
| ✅ **DONE** | **TASK-04** | Сценарии использования, требования и базовая рекомендация `HOLD` | FR-5, FR-6, NFR-3 | UC-3 | Задание 3 |
| ✅ **DONE** | **TASK-05** | Стратегии в памяти (`donchian`, `pairs`, `hybrid`), `confidence`, `reason` и `metadata` | FR-7 | UC-4 | Задание 4 |
| ✅ **DONE** | **TASK-06** | Чтение `strategy.recommendation.result` и авто-реконнект к брокеру Kafka | FR-9, NFR-4 | UC-6 | Задание 2–3 |
| ✅ **DONE** | **TASK-07** | Изоляция состояний по `runId`, закрытие позиции в конце дня (EOD) и воспроизводимость | FR-7, FR-8 | UC-4, UC-5 | Задание 4 |
| ✅ **DONE** | **TASK-08** | Группировка тестов, негативные тесты и базовый GitHub Actions CI | NFR-2, NFR-5 | UC-1..UC-6 | Задание 3–4 |
| ⏳ **PLANNED** | **TASK-09** | Персистентность в PostgreSQL, миграции и восстановление состояния *(следующий этап)* | — | — | Задание 5 |

---

## 2. Готовые задачи для переноса в GitHub Issues

> Чтобы в [GitHub Issues](https://github.com/omsu-informational-systems/stroylovv_py/issues) отображался актуальный план работ (критерий задания 2), создайте там перечисленные ниже Issue:

### TASK-01: Каркас сервиса и эндпоинт проверки состояния GET /health
* **Связь:** FR-1, NFR-1, NFR-5 | UC-2
* **Критерии готовности:**
  1. Слои DDD (`domain`, `application`, `infrastructure`, `adapters`) разделены; доменный слой без сторонних зависимостей.
  2. `GET /health` доступен без авторизации, возвращает `status` (`UP` / `DEGRADED`), `service`, `version` (SemVer 2.0.0) и компоненты `kafka`, `registration`.
  3. Секреты не попадают в ответ `/health` и логи.

### TASK-02: Kafka-интеграция — регистрация сервиса и heartbeat
* **Связь:** FR-2, FR-3, NFR-1 | UC-1
* **Критерии готовности:**
  1. Подключение к `omsu.7bits.it:9094` по `SASL_SSL / SCRAM-SHA-256` с проверкой TLS.
  2. Отправка `account.registration.request` и фильтрация своего ответа в `account.registration.result` по `causationId` / идентификаторам.
  3. Блокировка отправки рекомендаций при `REJECTED`; периодический `account.service.heartbeat` после `REGISTERED`.

### TASK-03: Потребление свечей market.candle.closed и устойчивость к некорректным сообщениям
* **Связь:** FR-4, FR-6, NFR-2, NFR-3 | UC-3
* **Критерии готовности:**
  1. Подписка на `CANDLE_TOPIC` отдельной группой `<KAFKA_GROUP_ID>.candles` с ручным синхронным коммитом после подтверждённой публикации.
  2. Битый JSON, невалидные цены и события с другим `eventType` не останавливают получатель сообщений.
  3. Маппинг входного события `market.candle.closed` и его ошибочных вариантов покрыты тестами.

### TASK-04: Сценарии использования, требования и рекомендация HOLD
* **Связь:** FR-5, FR-6, NFR-3 | UC-3
* **Критерии готовности:**
  1. Оформлены `docs/use-cases.md` (нормальный ход, альтернативы, наблюдаемый результат) и `docs/requirements.md`.
  2. На каждую корректную свечу отправляется ровно одна рекомендация (`HOLD` при прогреве/флэте) с `secretKey`, `sourceEventId`, `correlationId`, `runId`, `sequenceNumber`.
  3. Повторно доставленный `eventId` не порождает дубликат рекомендации.

### TASK-05: Торговая стратегия в памяти и закрытие торгового дня (EOD)
* **Связь:** FR-7, FR-8 | UC-4, UC-5
* **Критерии готовности:**
  1. Реализованы стратегии `donchian`, `pairs`, `hybrid` с параметрами из `.env` и валидацией конфигурации при старте.
  2. Состояния изолированы по `(runId, ticker)`, результат детерминирован, алгоритм не заглядывает в будущие свечи.
  3. Реализовано явное правило стратегии для закрытия позиции в конце торгового дня (`EOD_CLOSE_TIME` / смена `tradingDate`), все ветви и негативные случаи покрыты тестами и проверяются в CI.
