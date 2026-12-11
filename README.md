# NanoActor — Zero-Dependency Node.js Actor Model Concurrency Runtime

An Erlang/OTP-inspired Actor Model runtime in pure Node.js featuring isolated state encapsulation, sequential FIFO mailboxes, `tell`/`ask` messaging, and fault-tolerant supervisor restart policies.

## Architecture & Modules
- **Actor System & Supervisor (`actor.js`)**: `ActorSystem` and `ActorRef` providing asynchronous `tell` fire-and-forget dispatch, timeout-guarded `ask` request-reply promises, and `RESTART`/`STOP` supervision.
- **Automated Regression Suite (`actor.test.js`)**: `node:test` verification covering sequential mailbox draining, clean state recovery after crashes, and permanent termination under `STOP` policies.
