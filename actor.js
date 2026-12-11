class ActorRef {
  constructor(system, name) {
    this.system = system;
    this.name = name;
  }

  tell(message) {
    this.system._enqueue(this.name, { payload: message, replyTo: null });
  }

  ask(message, timeoutMs = 1000) {
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        reject(new Error(`Ask timeout (${timeoutMs}ms) waiting for actor "${this.name}"`));
      }, timeoutMs);

      this.system._enqueue(this.name, {
        payload: message,
        replyTo: (err, res) => {
          clearTimeout(timer);
          if (err) reject(err);
          else resolve(res);
        },
      });
    });
  }
}

class ActorSystem {
  constructor() {
    this.actors = new Map(); // name -> { factory, state, mailbox, processing, restarts, strategy, alive }
  }

  spawn(name, factory, { strategy = "RESTART", maxRestarts = 3 } = {}) {
    if (this.actors.has(name)) throw new Error(`Actor "${name}" already exists`);
    const record = {
      name,
      factory,
      state: factory(),
      mailbox: [],
      processing: false,
      restarts: 0,
      maxRestarts,
      strategy,
      alive: true,
    };
    this.actors.set(name, record);
    return new ActorRef(this, name);
  }

  _enqueue(name, envelope) {
    const record = this.actors.get(name);
    if (!record || !record.alive) {
      if (envelope.replyTo) envelope.replyTo(new Error(`Actor "${name}" is dead or unknown`));
      return;
    }
    record.mailbox.push(envelope);
    if (!record.processing) {
      this._drain(record);
    }
  }

  async _drain(record) {
    record.processing = true;
    while (record.mailbox.length > 0 && record.alive) {
      const { payload, replyTo } = record.mailbox.shift();
      try {
        const result = await record.state.receive(payload);
        if (replyTo) replyTo(null, result);
      } catch (err) {
        if (replyTo) replyTo(err);
        this._supervise(record, err);
      }
    }
    record.processing = false;
  }

  _supervise(record) {
    if (record.strategy === "RESTART" && record.restarts < record.maxRestarts) {
      record.restarts += 1;
      record.state = record.factory(); // Reset clean actor state
    } else {
      record.alive = false;
      while (record.mailbox.length > 0) {
        const pending = record.mailbox.shift();
        if (pending.replyTo) pending.replyTo(new Error(`Actor "${record.name}" terminated`));
      }
    }
  }
}

if (require.main === module) {
  (async () => {
    const system = new ActorSystem();

    const worker = system.spawn("ledger-worker", () => {
      let total = 0;
      return {
        receive(msg) {
          if (msg.type === "ADD") {
            total += msg.amount;
            return total;
          }
          if (msg.type === "CRASH") {
            throw new Error("Simulated transient panic");
          }
          if (msg.type === "GET") return total;
        },
      };
    });

    console.log("After ADD 100:", await worker.ask({ type: "ADD", amount: 100 }));
    try {
      await worker.ask({ type: "CRASH" });
    } catch (e) {
      console.log("Supervisor caught failure:", e.message);
    }
    console.log("State after Supervisor RESTART:", await worker.ask({ type: "GET" }));
    console.log("After ADD 50 on fresh state:", await worker.ask({ type: "ADD", amount: 50 }));
  })();
}

module.exports = { ActorSystem, ActorRef };
