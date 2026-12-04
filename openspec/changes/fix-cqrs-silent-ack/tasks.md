# Tasks: fix-cqrs-silent-ack

- [ ] 1. Command processor (`components/cqrs/command_processor.go:298-321`): WARN + `OnUnknownCommand func(topic, msgUUID, metadataName string)` (nil-safe) в `CommandProcessorConfig`; WARN/хук только для сирот (name не совпал ни с одним хендлером топика; fan-out — Trace). Unit-тесты: сирота (WARN+hook), fan-out (Trace, hook не звался), nil hook.
- [ ] 2. Event processor (`components/cqrs/event_processor.go:44-45,313-316`): WARN + `OnUnknownEvent` при `AckOnUnknownEvent=true`. Unit-тесты.
- [ ] 3. Forwarder (`components/forwarder/`): экспорт `UnwrapEnvelope(payload []byte) (topic string, msg *message.Message, err error)` (или подтверждение, что эквивалент уже экспортирован). Unit-тесты: round trip, битый envelope.
- [ ] 4. `go build ./...`, `go test ./components/cqrs/... ./components/forwarder/...`; коммит; тег `v1.3.6-rc.17`; push. Затем платформа bump'ает replace (change fix-outbox-command-loss).
- [ ] 5. Фикс pre-existing data race в `log.go` (`CaptureLoggerAdapter`): поле `lock` — shared `*sync.Mutex` (инициализация в `NewCaptureLogger`, `With` прокидывает тот же лок вместо нового нулевого мьютекса при общем `captured` map). Гонка вскрылась fan-out тестом пункта 1 при `go test -race -count=2 ./components/cqrs/`.
