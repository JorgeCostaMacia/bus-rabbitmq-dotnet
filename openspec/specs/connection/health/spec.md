# connection/health Specification

## Purpose

Defines what the RabbitMQ health check reports and what the connection logs, so an operator sees a connection that is down or that the broker blocks.

## Requirements

### Requirement: The health check reports a failed first open

The health check SHALL report the failure status with the description `The RabbitMQ connection is down.` when the connection is closed, and also when its first open failed. Before the first open, it SHALL report Healthy.

#### Scenario: The first open fails

- GIVEN a broker that refuses the connection, WHEN the first open fails and the health check runs, THEN it reports the failure status

### Requirement: The health check reports a blocked connection

While the broker blocks the connection, the health check SHALL report Degraded with the data `reason` set to the broker's reason. When the connection is down, the failure status SHALL win over the block.

#### Scenario: A memory alarm

- GIVEN an open connection, WHEN the broker blocks it with the reason `low on memory`, THEN the health check reports Degraded with `reason` = `low on memory`

### Requirement: The connection logs its block

The connection SHALL log the warning `ConnectionBlocked` with the broker's reason when the broker blocks it, and the information `ConnectionUnblocked` when the broker unblocks it.

#### Scenario: A block and an unblock

- GIVEN an open connection, WHEN the broker blocks it with `low on memory` and then unblocks it, THEN `ConnectionBlocked` with `Reason` = `low on memory` and then `ConnectionUnblocked` are logged
