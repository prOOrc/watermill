# cqrs-command-processor Specification

## Purpose
TBD - created by archiving change fix-cqrs-silent-ack. Update Purpose after archive.

## Requirements

### Requirement: Unmatched message name SHALL be logged at WARN and reported through a hook
WHEN a command handler receives a message whose `name` metadata matches no command handler registered on the same topic, the command processor SHALL log a record visible at default logger settings (Info level or above; previously Trace) with topic, handler name, metadata name and message uuid, and SHALL invoke the optional `OnUnknownCommand` hook from `CommandProcessorConfig` when it is set; the message is acknowledged as before. WHEN the name matches another handler registered on the same topic, the processor SHALL keep Trace logging and SHALL NOT invoke the hook. A processor constructed without the hook SHALL behave as before except for the log level.

#### Scenario: Orphan message
- **WHEN** a message on a command topic carries `name` "X" and no handler for "X" is registered on that topic
- **THEN** the processor logs a default-visible (Info) record with topic, handler name, metadata name and message uuid, invokes `OnUnknownCommand` with topic and message uuid, and acknowledges the message

#### Scenario: Fan-out filtering
- **WHEN** a message name matches a sibling handler registered on the same topic
- **THEN** the non-matching handler logs at Trace and does not invoke the hook

#### Scenario: No hook configured
- **WHEN** `OnUnknownCommand` is nil
- **THEN** only the default-visible log record is produced and processing proceeds unchanged
