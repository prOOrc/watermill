# forwarder Specification

## Purpose
TBD - created by archiving change fix-cqrs-silent-ack. Update Purpose after archive.

## Requirements

### Requirement: Envelope decoding SHALL be reusable outside the forwarder
The forwarder package SHALL export a function that decodes an outbox row payload (forwarder envelope) into the destination topic and the message without consuming through the forwarder cursor. The result SHALL preserve the envelope's message uuid, payload and metadata exactly as the forwarder publishes them.

#### Scenario: Round trip
- **WHEN** a message is wrapped by the insert publisher and decoded by the exported function
- **THEN** destination topic, message uuid, payload and metadata equal the original message's

#### Scenario: Corrupt envelope
- **WHEN** the payload is not a valid envelope
- **THEN** the function returns an error and no message
