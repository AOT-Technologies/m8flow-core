# Signal and modeled collaboration message gateway

Import `signal-collaboration-gateway-template.zip` through **Templates → Import**.
Publish the template, create a process model from it, and publish the model.
Use a host and core with the gateway fixes and a running scheduler. The
Sender and Receiver pools are both startable. Tasks are assigned to the
process initiator by default, and the test note is optional.

## Run the race

1. Start **Receiver** and enter a unique collaboration key, such as
   `gateway-test-b`. Start **Sender** in the same tenant and published model,
   using the same key.
2. In **My Tasks**, claim and complete exactly one of these tasks. The
   message tasks belong to Sender. The signal publisher belongs to Receiver.
   Allow the scheduler to process a modeled message.

   | Complete first | Only Receiver task expected |
   | --- | --- |
   | Send message A | Confirm message A won |
   | Send message B | Confirm message B won |
   | Publish signal | Confirm signal won |

3. Leave the winning task open and complete the other two tasks from step 2.
   After the scheduler polls again, Receiver still has only the original
   outcome task.
4. Complete the outcome task and verify that the Receiver finishes. Repeat
   with fresh instances and a different collaboration key for each winner.

Start with **Send message B** to check exact routing. Messages A and B have
the same BPMN display name, **Gateway notice**, and use distinct message
definitions and flows. The signal is tenant-wide, so run one test pair at a
time in the tenant.

For a timer race, import the separate
[signal/timer gateway template](https://raw.githubusercontent.com/abilpraju-aot/m8flow-bpmn-core/7f5542faa99bb7b5adb9c44f3b8d91ca884215ad/examples/template_packages/signal-timer-event-gateway-template.zip).
