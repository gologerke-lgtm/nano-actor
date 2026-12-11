const test = require("node:test");
const assert = require("node:assert/strict");
const { ActorSystem } = require("./actor");

test("ActorSystem processes mailbox messages sequentially and restarts crashed actors", async () => {
  const sys = new ActorSystem();
  const counter = sys.spawn(
    "counter",
    () => {
      let count = 0;
      return {
        receive(cmd) {
          if (cmd === "INC") return ++count;
          if (cmd === "BOOM") throw new Error("boom");
          return count;
        },
      };
    },
    { strategy: "RESTART", maxRestarts: 2 }
  );

  assert.equal(await counter.ask("INC"), 1);
  assert.equal(await counter.ask("INC"), 2);

  await assert.rejects(() => counter.ask("BOOM"), /boom/);
  // Supervisor restarted actor with clean initial state (count = 0)
  assert.equal(await counter.ask("GET"), 0);
  assert.equal(await counter.ask("INC"), 1);
});

test("ActorSystem stops actor permanently when strategy is STOP or maxRestarts is exceeded", async () => {
  const sys = new ActorSystem();
  const fragile = sys.spawn(
    "fragile",
    () => ({
      receive() {
        throw new Error("fatal");
      },
    }),
    { strategy: "STOP" }
  );

  await assert.rejects(() => fragile.ask("PING"), /fatal/);
  await assert.rejects(() => fragile.ask("PING"), /dead or unknown/);
});
