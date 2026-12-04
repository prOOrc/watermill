# Proposal: fix-cqrs-silent-ack

> Change в форке watermill (module github.com/ThreeDotsLabs/watermill, remote github.com/prOOrc/watermill). Консьюмер agio-platform использует replace на этот модуль (v1.3.6-rc.16 → v1.3.6-rc.17). Компаньон платформенного change `fix-outbox-command-loss`.

## Why

Единственный бесследный путь ACK в consumer-коде форка — name-mismatch в command processor: сообщение с `name` metadata, не совпавшим ни с одним хендлером топика, ACK-ается с логом на Trace (`components/cqrs/command_processor.go:305-316`) — невидим даже при LOG_LEVEL=DEBUG, счётчика нет, при расследовании потери CQRS-команд на agio-platform (T10, 04.12) этот путь невозможно было исключить по логам. Аналогично: event processor при `AckOnUnknownEvent=true` ACK-ает неизвестные события на Trace (`components/cqrs/event_processor.go:313-316`). Кроме того, unwrap envelope форвардера не экспортирован для повторного использования — платформа не может переиздать строку outbox, не продублировав логику разбора envelope.

## What Changes

- Command processor: при `name` metadata, не совпавшим НИ с одним хендлером, зарегистрированным на этом топике — лог уровня Info (высший уровень LoggerAdapter без Warn; topic, handler name, metadata name, message uuid) вместо Trace + вызов опционального nil-safe хука `OnUnknownCommand` из `CommandProcessorConfig`; совпадение с соседним хендлером (нормальная fan-out фильтрация) остаётся на Trace и хук не вызывает. ACK-семантика не меняется.
- Event processor: при `AckOnUnknownEvent=true` и неизвестном имени события — лог уровня Info + опциональный хук `OnUnknownEvent`; ACK-семантика не меняется.
- Forwarder: экспорт `UnwrapEnvelope(payload []byte) (topic string, msg *message.Message, err error)` — переиспользуемый разбор envelope вне курсора форвардера (для платформенного re-forward: тот же destination topic / message uuid / payload / metadata, что публикует форвардер).
- Фикс pre-existing data race в `CaptureLoggerAdapter.With` (`log.go`): производные логгеры шарили `captured` map с родителем под разными нулевыми мьютексами; `lock` теперь shared `*sync.Mutex` (инициализируется в `NewCaptureLogger`, прокидывается в `With`). Гонка вскрылась новым fan-out тестом процессора при `-race`; публичный API не меняется.

## Capabilities

### New Capabilities
- `cqrs-command-processor`: контракт обработки команд — silent-ACK сироты становится WARN + хук.
- `cqrs-event-processor`: контракт обработки событий — unknown-event ACK при `AckOnUnknownEvent` получает WARN + хук.
- `forwarder`: контракт envelope — экспорт unwrap для reuse вне курсора.

### Modified Capabilities
(нет — у форка пока нет SoT-спек; при archive эти три становятся первыми.)

## Impact

- Код: `components/cqrs/command_processor.go`, `components/cqrs/event_processor.go`, `components/forwarder/` (export unwrap), `log.go` (фикс data race в CaptureLoggerAdapter).
- Обратная совместимость: хуки опциональны (nil по умолчанию), поведение без хука отличается только уровнем лога Trace→WARN для сирот; ACK-семантика и публичный API без мажорных изменений → semver `v1.3.6-rc.17`.
- Потребители: agio-platform (bump replace + биндинг хуков на счётчик — там change fix-outbox-command-loss).
