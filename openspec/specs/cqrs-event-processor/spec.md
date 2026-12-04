# cqrs-event-processor Specification

## Purpose
TBD - created by archiving change fix-cqrs-silent-ack. Update Purpose after archive.

## Requirements

### Requirement: Unknown event acknowledged by configuration SHALL be reported through a hook
WHEN `AckOnUnknownEvent` is true and an event arrives whose `name` metadata has no handler on the topic, the event processor SHALL log a record visible at default logger settings (Info level or above; previously Trace) with topic, event name and message uuid and SHALL invoke the optional `OnUnknownEvent` hook from `EventProcessorConfig` when it is set; acknowledgement behaviour is unchanged. WHEN `AckOnUnknownEvent` is false, behaviour is unchanged.

#### Scenario: Unknown event with acknowledgement enabled
- **WHEN** an unknown event name arrives and `AckOnUnknownEvent` is true
- **THEN** the processor logs a default-visible (Info) record with topic, event name and message uuid, invokes `OnUnknownEvent`, and acknowledges the event

#### Scenario: Acknowledgement disabled
- **WHEN** `AckOnUnknownEvent` is false and an unknown event name arrives
- **THEN** behaviour is unchanged (nack path as before, no hook)
