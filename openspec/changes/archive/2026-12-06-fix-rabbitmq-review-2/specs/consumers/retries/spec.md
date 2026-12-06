## ADDED Requirements

### Requirement: A Quartz retry is produced once per schedule

Only its own trigger SHALL produce a scheduled retry again: a misfired trigger SHALL fire once at once with its existing count, and Quartz SHALL not retry a failed run. After the produce, the job SHALL be deleted even when the run is cancelled. When the delete fails, the run SHALL fail and unschedule all the triggers of the job.

#### Scenario: The delete fails after the produce

- GIVEN a retry job whose produce succeeds, WHEN the delete of the job fails, THEN the run fails with `UnscheduleAllTriggers` set

#### Scenario: The run is cancelled after the produce

- GIVEN a retry job whose produce succeeds, WHEN the run's token is cancelled, THEN the job is still deleted

### Requirement: A Quartz retry produce is bounded

The produce of a scheduled retry SHALL be cancelled after 30 seconds, so a broker that blocks publishes cannot hold a scheduler thread.

#### Scenario: A blocked broker

- GIVEN a retry job, WHEN its produce runs, THEN the token that the produce receives is cancelled after 30 seconds

### Requirement: The Quartz retry needs Quartz

The host SHALL fail to start when `AddRetryContext` is registered without a Quartz scheduler factory, with an `InvalidOperationException` whose message names `AddQuartz`.

#### Scenario: A service without Quartz

- GIVEN a service that calls `AddRetryContext` and not `AddQuartz`, WHEN the host starts, THEN it throws an `InvalidOperationException` whose message contains `AddQuartz`
