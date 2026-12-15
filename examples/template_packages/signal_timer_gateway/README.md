# Signal versus timer: event-based gateway template

Import this ZIP directly using Templates > Import. It is a flat template archive,
matching the existing M8Flow sample packages; no manifest is required.

Suggested template name: Signal versus 60-second timer
Suggested template key: signal-timer-event-gateway
Visibility: Tenant

## Before testing

Use the core and host fixes from branch M8F-748. The old host/core package can
reject the model or fail to schedule its gateway timer. The host scheduler must
be running for the timer case. No connector, external signal endpoint, extra
tenant group, or secret is needed. Human tasks default to the process initiator.
Use a user allowed to import templates, publish models, and start processes.

## Import and start

1. Import the ZIP in Templates and enter the name/key above.
2. Publish the template if the gallery requires publication before use.
3. Create a process model from it in a group you can edit.
4. Publish that process model and start a new instance.
5. Open My Tasks for the user who started the instance. Optional note fields may
   be left blank. Claim each task before completing it if your UI requires it.

## Test A: signal wins

1. Start a fresh instance and complete Publish signal (publish_notice) before
   60 seconds have elapsed.
2. Confirm SIGNAL won (signal_won) must appear; Confirm TIMER won must not.
3. Leave the winning task open beyond 60 seconds and one scheduler poll interval.
   The timer outcome must still be absent.
4. Complete Confirm SIGNAL won. The instance should finish.

## Test B: timer wins, late signal is ignored

1. Start another instance and leave Publish signal open.
2. Wait at least 60 seconds plus the scheduler poll interval.
3. Confirm TIMER won (timer_won) must appear alongside Publish signal.
4. Complete Publish signal now, sending Notice after the gateway has resolved.
5. Confirm SIGNAL won must not appear. Complete Confirm TIMER won; the instance
   should finish.

The first event consumed by the runtime wins. A signal's publication timestamp
is not used to override a timer already consumed. In the timer case the separate
publisher task intentionally stays open so you can test a late signal; it is
outside the gateway race. Run one test instance at a time: SignalTimerGatewayDemoNotice is a broadcast
signal within the tenant, so another instance already listening can receive it.

## Files

- signal-timer-race.bpmn: executable BPMN with diagram layout
- publish-signal-schema.json and publish-signal-uischema.json: publisher form
- signal-result-schema.json and signal-result-uischema.json: signal outcome form
- timer-result-schema.json and timer-result-uischema.json: timer outcome form
- README.md: this guide

The BPMN timer uses the existing Spiff timer expression 'PT1M' (one minute).

## Verification

Verified using the real M8Flow template import, template publication, process
model creation/publication, and instance start routes against the fixed core
wheel. Both event orders reach only the expected outcome and then finish. The
automated timer scenario advances the persisted timer to due without a real
one-minute wait. JSON schemas and archive integrity were checked as well.
