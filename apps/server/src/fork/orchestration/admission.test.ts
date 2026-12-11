import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";
import * as Path from "effect/Path";
import * as TestClock from "effect/testing/TestClock";
import * as SqlClient from "effect/sql/SqlClient";

import {
  checkFence,
  delegateRequestKey,
  isDispatching,
  lowerBarrier,
  barrierOver,
  raiseBarrier,
  reconcile,
  releaseRefusedSlot,
  releaseSlot,
  reserveSlot,
  resourceHeldText,
  scriptRequestKey,
  sweep,
  whileDispatching,
  admissionLayer,
} from "./admission.ts";
import * as Bus from "./bus.ts";
import { putMember } from "./membershipCache.ts";
import { layerFile, OrchStore, OrchStoreError } from "./store.ts";
import { FakeRouting, FakeWorld, fakeProvider, layerWithRoots } from "./testkit.ts";
import { loadRoles, resetRolesSnapshotForTests, saveRole } from "./roles/store.ts";
import { resolveWorkerTerminalState } from "./workerTerminal.ts";
import {
  WorkflowInputError,
  WorkflowRunNotFoundError,
  Workflows,
} from "../../workflows/Workflows.ts";
import { layerMemory as workflowsLayer, WorkflowsJobStore } from "../workflows/store.ts";
import { publishJobChange } from "../workflows/changes.ts";
import { installScriptHooks, registerHeldRun, scriptHooks } from "../workflows/scriptHooks.ts";

const request = (key: string) => ({
  rootThreadId: "root",
  parentThreadId: "root",
  kind: "local_delegate" as const,
  requestKey: key,
  requestNamespace: "ns",
  clientRequestId: key,
});

const world = () => {
  const fake = new FakeWorld();
  fake.add("root");
  return fake;
};

const env = (fake = world()) => Layer.mergeAll(layerWithRoots(["root"]), fake.layer);

it("encodes every part of the command ids the way upstream does", () => {
  expect(delegateRequestKey("a b", "x/y:z", false)).toBe(
    "command:mcp:a%20b:delegate-task:x%2Fy%3Az",
  );
  expect(delegateRequestKey("a b", "x/y:z", true)).toBe(
    "command:mcp:a%20b:remote-delegate:x%2Fy%3Az",
  );
  expect(scriptRequestKey("run-1", "call~a1")).toBe("run-1/call~a1");
});

it.effect("never lets concurrent reservations exceed the limit", () =>
  Effect.gen(function* () {
    const store = yield* OrchStore;
    const first = yield* store.putMode("root", { enabled: true, maxActive: 5, source: "owner" }, 1);
    expect(first.maxActive).toBe(5);
    const { applyMode } = yield* Effect.promise(() => import("./membership.ts"));
    applyMode(first);
    const slots = yield* Effect.forEach(
      Array.from({ length: 40 }, (_, index) => `key-${index}`),
      (key) => reserveSlot(request(key)),
      { concurrency: 40 },
    );
    expect(slots.filter((slot) => slot._tag === "Reserved")).toHaveLength(5);
    expect(slots.filter((slot) => slot._tag === "Full")).toHaveLength(35);
    expect(yield* store.activeCount("root")).toBe(5);
  }).pipe(Effect.provide(env())),
);

it.effect("answers a replayed key with the same reservation, and counts it once", () =>
  Effect.gen(function* () {
    const store = yield* OrchStore;
    const a = yield* reserveSlot(request("same"));
    const b = yield* reserveSlot(request("same"));
    expect(a._tag === "Reserved" && b._tag === "Reserved" && a.row.id === b.row.id).toBe(true);
    expect(b._tag === "Reserved" && b.replay).toBe(true);
    expect(yield* store.activeCount("root")).toBe(1);
  }).pipe(Effect.provide(env())),
);

it.effect("refuses a held exclusive resource and admits it again once released", () =>
  Effect.gen(function* () {
    const gpu = { exclusiveResource: "gpu-0" };
    const first = yield* reserveSlot({ ...request("first"), ...gpu });
    if (first._tag !== "Reserved") return expect.unreachable("expected a reserved slot");
    expect(first.row.exclusiveResource).toBe("gpu-0");
    expect(yield* reserveSlot({ ...request("first"), ...gpu })).toMatchObject({
      _tag: "Reserved",
      replay: true,
    });
    expect(yield* reserveSlot({ ...request("second"), ...gpu })).toEqual({
      _tag: "ResourceHeld",
      resource: "gpu-0",
      holder: { kind: "delegate", threadId: null },
    });
    expect(yield* reserveSlot({ ...request("other"), exclusiveResource: "gpu-1" })).toMatchObject({
      _tag: "Reserved",
    });
    yield* releaseSlot(first.row, "terminal");
    expect(yield* reserveSlot({ ...request("second"), ...gpu })).toMatchObject({
      _tag: "Reserved",
      replay: false,
    });
  }).pipe(Effect.provide(env())),
);

it.effect("lets a routed failover attempt re-reserve the resource its refused attempt held", () =>
  Effect.gen(function* () {
    const store = yield* OrchStore;
    const origin = "command:mcp:ns:delegate-task:routed-gpu";
    const retry = `${origin}~1`;
    const gpu = { exclusiveResource: "gpu-0" };
    const attempt0 = yield* reserveSlot({ ...request(origin), ...gpu });
    if (attempt0._tag !== "Reserved") return expect.unreachable("expected a reserved slot");
    yield* store.claimRoute(
      {
        originCommandId: origin,
        rootThreadId: "root",
        activeAttempt: 0,
        activeClientRequestId: origin,
        activeCommandId: origin,
        activeReservationId: attempt0.row.id,
        targetJson: "null",
        routeJson: "{}",
      },
      null,
    );
    expect(yield* reserveSlot({ ...request(retry), ...gpu })).toMatchObject({
      _tag: "ResourceHeld",
    });
    expect(yield* store.refuseRoute(origin, 0, "[]")).toBe(true);
    yield* releaseRefusedSlot(origin);
    expect(yield* store.getReservation(attempt0.row.id)).toMatchObject({
      state: "released",
      releaseReason: "refused",
    });
    expect(yield* reserveSlot({ ...request(retry), ...gpu })).toMatchObject({
      _tag: "Reserved",
      row: { exclusiveResource: "gpu-0" },
    });
  }).pipe(Effect.provide(env())),
);

it("names the holding delegation or plan node in the resource refusal", () => {
  const link = (threadId: string) => `[t](${threadId})`;
  expect(resourceHeldText("gpu-0", { kind: "delegate", threadId: "child-1" }, link)).toBe(
    'The resource "gpu-0" is held by delegation [t](child-1); wait until it finishes, then delegate again.',
  );
  expect(resourceHeldText("gpu-0", { kind: "delegate", threadId: null }, link)).toBe(
    'The resource "gpu-0" is held by another delegation that is still starting; wait until it finishes, then delegate again.',
  );
  expect(
    resourceHeldText("db.main", { kind: "node", nodeId: "bench", threadId: "node-t" }, link),
  ).toBe(
    'The resource "db.main" is held by running plan node "bench" ([t](node-t)); wait until it finishes, then delegate again.',
  );
  expect(resourceHeldText("db.main", { kind: "node", nodeId: "bench", threadId: null }, link)).toBe(
    'The resource "db.main" is held by running plan node "bench"; wait until it finishes, then delegate again.',
  );
});

it.effect("holds a linked reservation under a two hour lease", () =>
  Effect.gen(function* () {
    const slot = yield* reserveSlot({
      ...request("remote"),
      kind: "remote_delegate",
      environmentId: "environment:peer",
    });
    if (slot._tag !== "Reserved") throw new Error("expected a reservation");
    const lease = Date.parse(slot.row.leaseUntil!) - Date.parse(slot.row.createdAt);
    expect(lease).toBe(2 * 60 * 60 * 1000);
  }).pipe(Effect.provide(env())),
);

it.effect(
  "binds a stranded reservation that has a receipt and releases an unconfirmed one by its kind",
  () => {
    const fake = world();
    fake.receipts.add("command:mcp:ns:delegate-task:has-receipt");
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* reserveSlot(request("command:mcp:ns:delegate-task:has-receipt"));
      yield* reserveSlot({
        ...request("command:mcp:ns:remote-delegate:peer"),
        kind: "remote_delegate",
        environmentId: "environment:peer",
      });
      yield* reserveSlot(request("command:mcp:ns:delegate-task:fresh"));
      yield* reconcile();
      const state = (kind: "local_delegate" | "remote_delegate", key: string) =>
        store.reservationByKey(kind, key).pipe(Effect.map((row) => row?.state));
      expect(yield* state("local_delegate", "command:mcp:ns:delegate-task:has-receipt")).toBe(
        "bound",
      );
      expect(yield* state("remote_delegate", "command:mcp:ns:remote-delegate:peer")).toBe(
        "reserved",
      );
      expect(yield* state("local_delegate", "command:mcp:ns:delegate-task:fresh")).toBe("reserved");
    }).pipe(Effect.provide(env(fake)));
  },
);

it.live("abandons a local reservation without a receipt after two minutes", () => {
  const fake = world();
  return Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const directory = yield* fileSystem.makeTempDirectoryScoped({ prefix: "fork-orch-adm-" });
    const filename = path.join(directory, "orchestration.sqlite");
    yield* Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.putMode("root", { enabled: true, source: "owner" }, null);
      yield* reserveSlot(request("command:mcp:ns:delegate-task:old"));
    }).pipe(Effect.provide(Layer.mergeAll(layerFile(filename), fake.layer)));
    yield* Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      yield* sql.unsafe(
        "UPDATE fork_orch_reservations SET created_at = '2020-01-01T00:00:00.000Z'",
      );
    }).pipe(Effect.provide(NodeSqliteClient.layer({ filename })));
    yield* Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* reconcile();
      expect(
        (yield* store.reservationByKey("local_delegate", "command:mcp:ns:delegate-task:old"))
          ?.releaseReason,
      ).toBe("abandoned");
    }).pipe(Effect.provide(Layer.mergeAll(layerFile(filename), fake.layer)));
  }).pipe(Effect.provide(NodeServices.layer), Effect.scoped);
});

it.effect("raises and lowers the cancel barrier by token, over a thread and its descendants", () =>
  Effect.sync(() => {
    putMember("kid", {
      rootThreadId: "root",
      depth: 1,
      kind: "subagent",
      parentThreadId: "lead",
      roleSlug: null,
    });
    putMember("lead", {
      rootThreadId: "root",
      depth: 1,
      kind: "subagent",
      parentThreadId: "root",
      roleSlug: null,
    });
    raiseBarrier(["lead"], "one");
    expect(barrierOver("kid")).toBe("lead");
    expect(barrierOver("root")).toBeUndefined();
    lowerBarrier(["lead"], "other");
    expect(barrierOver("kid")).toBe("lead");
    lowerBarrier(["lead"], "one");
    expect(barrierOver("kid")).toBeUndefined();
  }),
);

it.effect("admits script attempts of a member against the same ledger and releases them", () =>
  Effect.gen(function* () {
    const store = yield* OrchStore;
    const { applyMode } = yield* Effect.promise(() => import("./membership.ts"));
    applyMode(yield* store.putMode("root", { enabled: true, maxActive: 1, source: "owner" }, 1));
    yield* Layer.build(admissionLayer);
    const attempt = (name: string) => ({
      callerThreadId: "root",
      scriptRunId: "run",
      attemptKey: name,
    });
    expect(yield* scriptHooks.admit(attempt("a"))).toMatchObject({ ok: true });
    const refused = yield* scriptHooks.admit(attempt("b"));
    expect(refused.ok).toBe(false);
    yield* scriptHooks.bind(attempt("a"), "child-run");
    expect((yield* store.reservationByKey("script_attempt", "run/a"))?.childRunId).toBe(
      "child-run",
    );
    yield* scriptHooks.release(attempt("a"), "terminal");
    expect(yield* scriptHooks.admit(attempt("b"))).toMatchObject({ ok: true });
    expect(
      yield* scriptHooks.admit({ callerThreadId: "stranger", scriptRunId: "run", attemptKey: "z" }),
    ).toEqual({ ok: true });
    installScriptHooks(undefined);
  }).pipe(Effect.scoped, Effect.provide(env())),
);

it.effect("refuses a chainless script role whose inherited target excludeModels rules out", () =>
  Effect.gen(function* () {
    resetRolesSnapshotForTests();
    yield* Layer.build(admissionLayer);
    const route = (
      excludeModels: ReadonlyArray<string>,
      inherited: { readonly instanceId: string; readonly model: string } | null,
    ) =>
      scriptHooks.route({
        callerThreadId: "root",
        projectId: "p",
        runtimeMode: "full-access",
        roleSlug: "reviewer",
        excludeModels,
        inherited,
      });
    const gpt = { instanceId: "codex", model: "gpt-5" };
    expect(yield* route(["gpt-5"], gpt)).toMatchObject({
      kind: "refused",
      message: expect.stringContaining("would inherit codex/gpt-5"),
    });
    expect(yield* route(["codex/gpt-5"], gpt)).toMatchObject({ kind: "refused" });
    expect(yield* route(["gpt-5"], null)).toMatchObject({
      kind: "refused",
      message: expect.stringContaining("is unknown"),
    });
    expect(yield* route(["claude-opus"], gpt)).toMatchObject({ kind: "routed", target: null });
    installScriptHooks(undefined);
  }).pipe(
    Effect.scoped,
    Effect.provide(
      Layer.mergeAll(
        env(),
        new FakeRouting([
          fakeProvider({ instanceId: "codex", driver: "codex", models: ["gpt-5"] }),
        ]).layer(),
      ),
    ),
  ),
);

it.effect("refuses a script attempt while its subtree is being cancelled", () =>
  Effect.gen(function* () {
    yield* Layer.build(admissionLayer);
    raiseBarrier(["root"], "t");
    const verdict = yield* scriptHooks.admit({
      callerThreadId: "root",
      scriptRunId: "run",
      attemptKey: "a",
    });
    lowerBarrier(["root"], "t");
    expect(verdict).toMatchObject({ ok: false });
    installScriptHooks(undefined);
  }).pipe(Effect.scoped, Effect.provide(env())),
);

const attemptOf = (name: string) => ({
  callerThreadId: "root",
  scriptRunId: "run",
  attemptKey: name,
});

const workerRow = (name: string, runId: string) => ({
  threadId: `worker-${name}`,
  rootThreadId: "root",
  parentThreadId: "root",
  depth: 1,
  kind: "script_worker" as const,
  scriptRunId: "run",
  callName: name,
  attempt: 0,
  childRunId: runId,
  source: "follower" as const,
});

it.effect("frees the slot of a settled script worker for the next attempt at the limit", () =>
  Effect.gen(function* () {
    const store = yield* OrchStore;
    const { applyMode } = yield* Effect.promise(() => import("./membership.ts"));
    applyMode(yield* store.putMode("root", { enabled: true, maxActive: 1, source: "owner" }, 1));
    yield* Layer.build(admissionLayer);
    expect(yield* scriptHooks.admit(attemptOf("a"))).toMatchObject({ ok: true });
    yield* scriptHooks.bind(attemptOf("a"), "child-a");
    yield* store.upsertMember(workerRow("a", "child-a"));
    yield* store.questions.ask({
      questionId: "q-worker",
      rootThreadId: "root",
      askerThreadId: "worker-a",
      askerTaskId: null,
      askerRunId: null,
      askerDepth: 1,
      targetThreadId: "root",
      question: "which branch?",
      context: null,
      options: [],
      blocking: false,
      requestNamespace: "provider:worker-a",
      clientRequestId: undefined,
      noteText: "note",
    });
    expect(yield* store.activeCount("root")).toBe(1);
    expect((yield* scriptHooks.admit(attemptOf("b"))).ok).toBe(false);
    yield* scriptHooks.release(attemptOf("a"), "terminal");
    expect((yield* store.getMember("worker-a"))?.endedAt).not.toBeNull();
    expect(yield* store.questions.get("q-worker")).toMatchObject({
      status: "cancelled",
      closeReason: "asker settled",
    });
    expect(yield* store.activeCount("root")).toBe(0);
    expect(yield* scriptHooks.admit(attemptOf("b"))).toMatchObject({ ok: true });
    installScriptHooks(undefined);
  }).pipe(Effect.scoped, Effect.provide(env())),
);

it.effect("releases a reservation at the fence when the barrier rose after admission", () =>
  Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* Layer.build(admissionLayer);
    expect(yield* scriptHooks.admit(attemptOf("a"))).toMatchObject({ ok: true });
    expect(yield* scriptHooks.fence(attemptOf("a"))).toEqual({ ok: true });
    raiseBarrier(["root"], "t");
    const fenced = yield* scriptHooks.fence(attemptOf("a"));
    lowerBarrier(["root"], "t");
    expect(fenced).toMatchObject({ ok: false, cancelling: true });
    expect((yield* store.reservationByKey("script_attempt", "run/a"))?.releaseReason).toBe(
      "cancelling",
    );
    expect(yield* store.activeCount("root")).toBe(0);
    installScriptHooks(undefined);
  }).pipe(Effect.scoped, Effect.provide(env())),
);

it.effect("releases the reservation it just took when the barrier is already up", () =>
  Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* Layer.build(admissionLayer);
    raiseBarrier(["root"], "t");
    const verdict = yield* scriptHooks.admit(attemptOf("a"));
    lowerBarrier(["root"], "t");
    expect(verdict.ok).toBe(false);
    expect(yield* store.activeCount("root")).toBe(0);
    installScriptHooks(undefined);
  }).pipe(Effect.scoped, Effect.provide(env())),
);

it.live("abandons a receipt-less local reservation on a later sweep, not only at boot", () => {
  const fake = world();
  return Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const directory = yield* fileSystem.makeTempDirectoryScoped({ prefix: "fork-orch-sweep-" });
    const filename = path.join(directory, "orchestration.sqlite");
    const state = (kind: "local_delegate", key: string) =>
      Effect.gen(function* () {
        const store = yield* OrchStore;
        return (yield* store.reservationByKey(kind, key))?.releaseReason ?? null;
      }).pipe(Effect.provide(Layer.mergeAll(layerFile(filename), fake.layer)));
    yield* Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.putMode("root", { enabled: true, source: "owner" }, null);
      yield* reserveSlot(request("command:mcp:ns:delegate-task:young"));
      yield* reconcile();
      yield* sweep();
    }).pipe(Effect.provide(Layer.mergeAll(layerFile(filename), fake.layer)));
    expect(yield* state("local_delegate", "command:mcp:ns:delegate-task:young")).toBeNull();
    yield* Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      yield* sql.unsafe(
        "UPDATE fork_orch_reservations SET created_at = '2020-01-01T00:00:00.000Z'",
      );
    }).pipe(Effect.provide(NodeSqliteClient.layer({ filename })));
    yield* sweep().pipe(Effect.provide(Layer.mergeAll(layerFile(filename), fake.layer)));
    expect(yield* state("local_delegate", "command:mcp:ns:delegate-task:young")).toBe("abandoned");
  }).pipe(Effect.provide(NodeServices.layer), Effect.scoped);
});

const scriptEnv = (ended: ReadonlySet<string> = new Set()) =>
  Layer.mergeAll(
    env(),
    workflowsLayer,
    Layer.mock(Workflows)({
      get: (runId: string) =>
        Effect.succeed({
          run: { endedAt: ended.has(runId) ? "2026-01-01T00:00:00.000Z" : null },
        } as never),
    }),
  );

const reserveAttempt = (name: string) =>
  Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* store.reserve(
      {
        id: `res-${name}`,
        rootThreadId: "root",
        parentThreadId: "root",
        kind: "script_attempt",
        requestKey: scriptRequestKey("run", name),
      },
      5,
    );
    return store;
  });

it.effect("reconciles a script attempt from its journal and its child run", () =>
  Effect.gen(function* () {
    const store = yield* reserveAttempt("settled");
    yield* reserveAttempt("ended");
    yield* reserveAttempt("live");
    yield* reserveAttempt("never");
    yield* reserveAttempt("pending");
    const jobs = yield* WorkflowsJobStore;
    yield* jobs.admit({
      startKey: "key",
      hostVersion: 1,
      callerThreadId: "root",
      projectId: "p",
      payloadJson: "{}",
    });
    yield* jobs.started("key", "run");
    for (const name of ["settled", "ended", "live", "pending"]) {
      yield* jobs.appendCall("run", name, { callHash: name, call: {} });
    }
    const journal = (name: string, child: string | null) =>
      jobs
        .journalAttempt({
          runId: "run",
          callName: name,
          payloadJson: "{}",
          payloadHash: name,
          reservationId: `res-${name}`,
        })
        .pipe(
          Effect.andThen(child === null ? Effect.void : jobs.bindAttemptChild("run", name, child)),
        );
    yield* journal("settled", "child-settled");
    yield* jobs.closeAttempt("run", "settled", "settled");
    yield* journal("ended", "child-ended");
    yield* journal("live", "child-live");
    yield* journal("pending", null);
    yield* reconcile();
    const read = (name: string) => store.reservationByKey("script_attempt", `run/${name}`);
    expect(yield* read("settled")).toMatchObject({ state: "released", releaseReason: "terminal" });
    expect(yield* read("ended")).toMatchObject({ state: "released", releaseReason: "terminal" });
    expect(yield* read("live")).toMatchObject({ state: "bound", childRunId: "child-live" });
    expect(yield* read("never")).toMatchObject({ state: "released", releaseReason: "interrupted" });
    expect(yield* read("pending")).toMatchObject({ state: "reserved" });
  }).pipe(Effect.provide(scriptEnv(new Set(["child-ended"])))),
);

it.effect("bridges a script job change to summary and tree events for the caller's root", () =>
  Effect.gen(function* () {
    yield* Layer.build(admissionLayer);
    putMember("lead", {
      rootThreadId: "root",
      depth: 1,
      kind: "subagent",
      parentThreadId: "root",
      roleSlug: null,
    });
    const feed = yield* Bus.subscribe;
    publishJobChange("stranger");
    publishJobChange("lead");
    const events = yield* Stream.runCollect(feed.pipe(Stream.take(3)));
    expect([...events]).toEqual([
      { type: "summary", rootThreadId: "root" },
      { type: "ops", rootThreadId: "root", sections: ["summary"] },
      { type: "ops", rootThreadId: "root", sections: ["tree", "holds"] },
    ]);
    installScriptHooks(undefined);
  }).pipe(Effect.scoped, Effect.provide(env())),
);

it.effect(
  "refuses the launch fence once a cancel released the reservation and lowered its barrier",
  () =>
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* Layer.build(admissionLayer);
      const verdict = yield* scriptHooks.admit(attemptOf("a"));
      if (!verdict.ok || verdict.reservationId === undefined) throw new Error("expected a slot");
      expect(yield* scriptHooks.fence(attemptOf("a"), verdict.reservationId)).toEqual({ ok: true });
      raiseBarrier(["root"], "t");
      yield* store.releaseReservation(verdict.reservationId, "cancelling");
      lowerBarrier(["root"], "t");
      expect(barrierOver("root")).toBeUndefined();
      const fenced = yield* scriptHooks.fence(attemptOf("a"), verdict.reservationId);
      expect(fenced).toMatchObject({ ok: false, cancelling: true });
      expect(yield* checkFence(attemptOf("a"), verdict.reservationId)).toMatchObject({ ok: false });
      expect(yield* checkFence(attemptOf("a"), null)).toEqual({ ok: true });
      installScriptHooks(undefined);
    }).pipe(Effect.scoped, Effect.provide(env())),
);

it.effect(
  "keeps a script reservation only while its attempt is admitted or its child is live",
  () =>
    Effect.gen(function* () {
      const store = yield* reserveAttempt("callonly");
      yield* reserveAttempt("admitted");
      yield* reserveAttempt("journaled");
      const jobs = yield* WorkflowsJobStore;
      yield* jobs.admit({
        startKey: "key",
        hostVersion: 1,
        callerThreadId: "root",
        projectId: "p",
        payloadJson: "{}",
      });
      yield* jobs.started("key", "run");
      for (const name of ["callonly", "admitted", "journaled"]) {
        yield* jobs.appendCall("run", name, { callHash: name, call: {} });
      }
      const journal = (name: string, reservationId: string | null) =>
        jobs.journalAttempt({
          runId: "run",
          callName: name,
          payloadJson: "{}",
          payloadHash: name,
          reservationId,
        });
      yield* journal("admitted", "res-admitted");
      yield* journal("journaled", null);
      yield* reconcile();
      const read = (name: string) => store.reservationByKey("script_attempt", `run/${name}`);
      expect(yield* read("callonly")).toMatchObject({
        state: "released",
        releaseReason: "interrupted",
      });
      expect(yield* read("journaled")).toMatchObject({
        state: "released",
        releaseReason: "interrupted",
      });
      expect(yield* read("admitted")).toMatchObject({ state: "reserved" });
    }).pipe(Effect.provide(scriptEnv())),
);

it.effect("releases a script reservation whose attempt stopped without a settle event", () =>
  Effect.gen(function* () {
    const store = yield* reserveAttempt("drained");
    const jobs = yield* WorkflowsJobStore;
    yield* jobs.admit({
      startKey: "key",
      hostVersion: 1,
      callerThreadId: "root",
      projectId: "p",
      payloadJson: "{}",
    });
    yield* jobs.started("key", "run");
    yield* jobs.appendCall("run", "drained", { callHash: "d", call: {} });
    yield* jobs.journalAttempt({
      runId: "run",
      callName: "drained",
      payloadJson: "{}",
      payloadHash: "d",
      reservationId: "res-drained",
    });
    yield* jobs.bindAttemptChild("run", "drained", "child-drained");
    yield* jobs.closeAttempt("run", "drained", "stopped");
    yield* reconcile();
    expect(yield* store.reservationByKey("script_attempt", "run/drained")).toMatchObject({
      state: "released",
      releaseReason: "terminal",
    });
  }).pipe(Effect.provide(scriptEnv())),
);

it.effect("replays a terminal delegate without needing a free slot", () =>
  Effect.gen(function* () {
    const store = yield* OrchStore;
    const { applyMode } = yield* Effect.promise(() => import("./membership.ts"));
    applyMode(yield* store.putMode("root", { enabled: true, maxActive: 1, source: "owner" }, 1));
    const remote = {
      ...request("command:mcp:ns:remote-delegate:done"),
      kind: "remote_delegate" as const,
      environmentId: "environment:peer",
    };
    const first = yield* reserveSlot(remote);
    if (first._tag !== "Reserved") throw new Error("expected a reservation");
    yield* releaseSlot(first.row, "terminal");
    const filler = yield* reserveSlot(request("other"));
    if (filler._tag !== "Reserved") throw new Error("expected a reservation");
    expect(yield* store.activeCount("root")).toBe(1);
    expect(yield* reserveSlot(remote)).toMatchObject({ _tag: "Terminal" });
    expect(yield* store.activeCount("root")).toBe(1);
    yield* releaseSlot(filler.row, "refused");
    const failed = yield* reserveSlot(request("failed-one"));
    if (failed._tag !== "Reserved") throw new Error("expected a reservation");
    yield* releaseSlot(failed.row, "failed");
    yield* reserveSlot(request("holds-the-slot"));
    expect(yield* reserveSlot(request("failed-one"))).toMatchObject({ _tag: "Full" });
  }).pipe(Effect.provide(env())),
);

const summariesDuring = <A, E, R>(body: Effect.Effect<A, E, R>) =>
  Effect.gen(function* () {
    const feed = yield* Bus.subscribe;
    yield* body;
    return [...(yield* Stream.runCollect(feed.pipe(Stream.take(2))))];
  }).pipe(Effect.scoped);

it.effect("tells the dock when a lease expires on a sweep", () =>
  Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* store.reserve(
      {
        id: "lease",
        rootThreadId: "root",
        parentThreadId: "root",
        kind: "remote_delegate",
        requestKey: "command:mcp:ns:remote-delegate:lease",
        requestNamespace: "ns",
        clientRequestId: "lease",
        environmentId: "environment:peer",
        leaseUntil: "2020-01-01T00:00:00.000Z",
      },
      5,
    );
    yield* TestClock.adjust("20000 days");
    const events = yield* summariesDuring(sweep());
    expect(events).toEqual([
      { type: "summary", rootThreadId: "root" },
      { type: "ops", rootThreadId: "root", sections: ["summary"] },
    ]);
    expect(yield* store.activeCount("root")).toBe(0);
  }).pipe(Effect.provide(env())),
);

it.effect("sweeps a route away only once its released reservation is pruned", () =>
  Effect.gen(function* () {
    const store = yield* OrchStore;
    const key = "command:mcp:ns:delegate-task:routed";
    const slot = yield* reserveSlot(request(key));
    if (slot._tag !== "Reserved") return expect.unreachable("expected a reserved slot");
    yield* store.claimRoute(
      {
        originCommandId: key,
        rootThreadId: "root",
        activeAttempt: 0,
        activeClientRequestId: key,
        activeCommandId: key,
        activeReservationId: slot.row.id,
        targetJson: "null",
        routeJson: "{}",
      },
      null,
    );
    yield* releaseSlot(slot.row, "terminal");
    yield* TestClock.adjust("1 day");
    yield* sweep();
    expect(yield* store.getRoute(key)).not.toBeNull();
    yield* TestClock.adjust("7 days");
    yield* sweep();
    expect(yield* store.getReservation(slot.row.id)).toBeNull();
    expect(yield* store.getRoute(key)).toBeNull();
  }).pipe(Effect.provide(env())),
);

it.effect("tells the dock when a sweep abandons a receipt-less local reservation", () =>
  Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* reserveSlot(request("command:mcp:ns:delegate-task:stale"));
    yield* TestClock.adjust("3 minutes");
    const events = yield* summariesDuring(sweep());
    expect(events).toEqual([
      { type: "summary", rootThreadId: "root" },
      { type: "ops", rootThreadId: "root", sections: ["summary"] },
    ]);
    expect(
      (yield* store.reservationByKey("local_delegate", "command:mcp:ns:delegate-task:stale"))
        ?.releaseReason,
    ).toBe("abandoned");
  }).pipe(Effect.provide(env())),
);

it.effect(
  "refuses a bound reservation at the fence and checks a supplied one on a cache miss",
  () =>
    Effect.gen(function* () {
      const store = yield* reserveAttempt("bound");
      yield* store.bindReservation("res-bound", { childRunId: "child-bound" });
      expect(yield* checkFence(attemptOf("bound"), "res-bound")).toMatchObject({ ok: false });
      const stranger = { callerThreadId: "stranger", scriptRunId: "run", attemptKey: "s" };
      yield* reserveAttempt("s");
      expect(yield* checkFence(stranger, "res-s")).toEqual({ ok: true });
      yield* store.releaseReservation("res-s", "interrupted");
      expect(yield* checkFence(stranger, "res-s")).toMatchObject({ ok: false });
      expect(yield* checkFence(stranger, "res-missing")).toMatchObject({ ok: false });
      expect(yield* checkFence(stranger, null)).toEqual({ ok: true });
    }).pipe(Effect.provide(env())),
);

const probingEnv = Layer.mergeAll(
  env(),
  workflowsLayer,
  Layer.mock(Workflows)({
    get: (runId: string) =>
      runId === "child-flaky"
        ? Effect.fail(new WorkflowInputError({ problem: "the workflow store is busy" }))
        : runId === "child-gone"
          ? Effect.fail(new WorkflowRunNotFoundError({ runId }))
          : Effect.succeed({ run: { endedAt: null } } as never),
  }),
);

it.effect("leaves a script reservation untouched when its child run cannot be probed", () =>
  Effect.gen(function* () {
    const store = yield* reserveAttempt("flaky");
    yield* reserveAttempt("gone");
    const jobs = yield* WorkflowsJobStore;
    yield* jobs.admit({
      startKey: "key",
      hostVersion: 1,
      callerThreadId: "root",
      projectId: "p",
      payloadJson: "{}",
    });
    yield* jobs.started("key", "run");
    for (const name of ["flaky", "gone"]) {
      yield* jobs.appendCall("run", name, { callHash: name, call: {} });
      yield* jobs.journalAttempt({
        runId: "run",
        callName: name,
        payloadJson: "{}",
        payloadHash: name,
        reservationId: `res-${name}`,
      });
      yield* jobs.bindAttemptChild("run", name, `child-${name}`);
    }
    const failure = yield* reconcile().pipe(Effect.flip);
    expect(failure.message).toContain("busy");
    const read = (name: string) => store.reservationByKey("script_attempt", `run/${name}`);
    expect(yield* read("flaky")).toMatchObject({ state: "reserved", childRunId: null });
    expect(yield* read("gone")).toMatchObject({ state: "released", releaseReason: "terminal" });
  }).pipe(Effect.provide(probingEnv)),
);

const busyEnv = (die: (runId: string) => boolean) =>
  Layer.mergeAll(
    env(),
    workflowsLayer,
    Layer.mock(Workflows)({
      get: (runId: string) =>
        die(runId)
          ? Effect.die(new Error("SQLITE_BUSY: database is locked"))
          : Effect.succeed({ run: { endedAt: null } } as never),
    }),
  );

const journalBusy = Effect.gen(function* () {
  const store = yield* reserveAttempt("busy");
  const jobs = yield* WorkflowsJobStore;
  yield* jobs.admit({
    startKey: "key",
    hostVersion: 1,
    callerThreadId: "root",
    projectId: "p",
    payloadJson: "{}",
  });
  yield* jobs.started("key", "run");
  yield* jobs.appendCall("run", "busy", { callHash: "busy", call: {} });
  yield* jobs.journalAttempt({
    runId: "run",
    callName: "busy",
    payloadJson: "{}",
    payloadHash: "busy",
    reservationId: "res-busy",
  });
  yield* jobs.bindAttemptChild("run", "busy", "child-busy");
  return { store, jobs };
});

it.effect("classifies a SQLITE_BUSY defect from the child run probe as failed, not a crash", () =>
  Effect.gen(function* () {
    const { store, jobs } = yield* journalBusy;
    const state = yield* resolveWorkerTerminalState(
      { jobs, workflows: yield* Workflows },
      { scriptRunId: "run", callName: "busy" },
    );
    expect(state).toMatchObject({ probe: "failed", childRunId: "child-busy" });
    expect(state.failure).toContain("SQLITE_BUSY");
    const failure = yield* reconcile().pipe(Effect.flip);
    expect(failure.message).toContain("SQLITE_BUSY");
    expect(yield* store.reservationByKey("script_attempt", "run/busy")).toMatchObject({
      state: "reserved",
      childRunId: null,
    });
  }).pipe(Effect.provide(busyEnv((runId) => runId === "child-busy"))),
);

it.effect("classifies a defect from the attempt journal read as a failed probe", () =>
  Effect.gen(function* () {
    const { store, jobs } = yield* journalBusy;
    const dying = WorkflowsJobStore.of({
      ...jobs,
      attempt: () => Effect.die(new Error("SQLITE_BUSY: database is locked")),
    });
    const state = yield* resolveWorkerTerminalState(
      { jobs: dying, workflows: yield* Workflows },
      { scriptRunId: "run", callName: "busy" },
    );
    expect(state.probe).toBe("failed");
    expect(state.failure).toContain("SQLITE_BUSY");
    expect(yield* store.reservationByKey("script_attempt", "run/busy")).toMatchObject({
      state: "reserved",
    });
  }).pipe(Effect.provide(busyEnv(() => false))),
);

it.effect("repairs every script crash point of the admission table on boot", () =>
  Effect.gen(function* () {
    const store = yield* reserveAttempt("missing");
    for (const name of ["journaled", "held", "admitted", "started"]) yield* reserveAttempt(name);
    const jobs = yield* WorkflowsJobStore;
    yield* jobs.admit({
      startKey: "key",
      hostVersion: 1,
      callerThreadId: "root",
      projectId: "p",
      payloadJson: "{}",
    });
    yield* jobs.started("key", "run");
    yield* jobs.pauseJob("run", "owner");
    const decide = (name: string, reservationId: string | null) =>
      jobs.decideAttempt({
        runId: "run",
        callName: name,
        payloadJson: "{}",
        payloadHash: name,
        capacity:
          reservationId === null ? { _tag: "Untracked" } : { _tag: "Reserved", reservationId },
      });
    for (const name of ["missing", "journaled", "held", "admitted", "started"]) {
      yield* jobs.appendCall("run", name, { callHash: name, call: {} });
    }
    yield* jobs.journalAttempt({
      runId: "run",
      callName: "journaled",
      payloadJson: "{}",
      payloadHash: "journaled",
      reservationId: null,
    });
    expect((yield* decide("held", "res-held"))._tag).toBe("Held");
    yield* jobs.resumeJob("run");
    expect((yield* decide("admitted", "res-admitted"))._tag).toBe("Admitted");
    expect((yield* decide("started", "res-started"))._tag).toBe("Admitted");
    yield* jobs.bindAttemptChild("run", "started", "child-started");
    yield* jobs.pauseJob("run", "owner");
    yield* reconcile();
    const read = (name: string) => store.reservationByKey("script_attempt", `run/${name}`);
    expect(yield* read("missing")).toMatchObject({
      state: "released",
      releaseReason: "interrupted",
    });
    expect(yield* read("journaled")).toMatchObject({
      state: "released",
      releaseReason: "interrupted",
    });
    expect(yield* read("held")).toMatchObject({ state: "released", releaseReason: "held" });
    expect(yield* read("admitted")).toMatchObject({ state: "reserved" });
    expect(yield* read("started")).toMatchObject({ state: "bound", childRunId: "child-started" });
    expect((yield* jobs.jobByRun("run"))?.pausedAt).not.toBeNull();
  }).pipe(Effect.provide(scriptEnv())),
);

it.effect("delivers a capacity wake even when a burst of other bus events follows it", () =>
  Effect.gen(function* () {
    yield* Layer.build(admissionLayer);
    const offered = yield* Deferred.make<void>();
    const stop = registerHeldRun("run-held", {
      callerThreadId: "root",
      offer: () => Deferred.doneUnsafe(offered, Effect.void),
    });
    yield* Effect.sync(() => {
      Bus.publish({ type: "summary", rootThreadId: "root" });
      for (let index = 0; index < 300; index++) {
        if (index % 3 === 0) Bus.publish({ type: "ops", rootThreadId: "root", sections: ["tree"] });
        else if (index % 3 === 1) Bus.publish({ type: "roles", rootThreadId: "root" });
        else Bus.publish({ type: "members", rootThreadId: "root", threadIds: ["root"] });
      }
    });
    yield* Deferred.await(offered);
    stop();
    installScriptHooks(undefined);
  }).pipe(Effect.scoped, Effect.provide(env())),
);

it.effect("wakes a run held in another tree when a slot under a shared role limit frees", () => {
  const fake = new FakeWorld();
  fake.add("root-a");
  fake.add("root-b");
  return Effect.gen(function* () {
    yield* Layer.build(admissionLayer);
    yield* saveRole("reviewer", { chain: [], maxConcurrent: 1, expectedRevision: 1 });
    const attempt = (tree: string) => ({
      callerThreadId: `root-${tree}`,
      scriptRunId: `run-${tree}`,
      attemptKey: "a",
      roleSlug: "reviewer",
    });
    expect(yield* scriptHooks.admit(attempt("a"))).toMatchObject({ ok: true });
    expect(yield* scriptHooks.admit(attempt("b"))).toMatchObject({ ok: false, hold: "capacity" });
    const offered = yield* Deferred.make<void>();
    const stop = registerHeldRun("run-b", {
      callerThreadId: "root-b",
      offer: () => Deferred.doneUnsafe(offered, Effect.void),
    });
    yield* scriptHooks.release(attempt("a"), "terminal");
    yield* Deferred.await(offered);
    expect(yield* scriptHooks.admit(attempt("b"))).toMatchObject({ ok: true });
    stop();
    installScriptHooks(undefined);
  }).pipe(
    Effect.ensuring(Effect.sync(resetRolesSnapshotForTests)),
    Effect.scoped,
    Effect.provide(Layer.mergeAll(layerWithRoots(["root-a", "root-b"]), fake.layer)),
  );
});

it.effect("preserves OrchStoreError with its tag and cause through scriptHooks.releaseStrict", () =>
  Effect.gen(function* () {
    const store = yield* OrchStore;
    const cause = new Error("disk locked");
    const broken: OrchStore["Service"] = {
      ...store,
      reservationByKey: () => Effect.fail(new OrchStoreError({ message: "sqlite busy", cause })),
    };
    yield* Layer.build(admissionLayer.pipe(Layer.provide(Layer.succeed(OrchStore, broken))));
    const error = yield* scriptHooks
      .releaseStrict({ scriptRunId: "run-1", attemptKey: "a" }, "cancelling")
      .pipe(Effect.flip);
    expect(error).toBeInstanceOf(OrchStoreError);
    expect((error as OrchStoreError)._tag).toBe("OrchStoreError");
    expect((error as OrchStoreError).cause).toBe(cause);
    installScriptHooks(undefined);
  }).pipe(Effect.scoped, Effect.provide(env())),
);

it.effect("endWorkerOf publishes ops ['plan'] only when the root has an active plan", () =>
  Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* Layer.build(admissionLayer);
    const events: Array<Bus.BusEvent> = [];
    const stream = yield* Bus.subscribe;
    const collector = yield* Stream.runForEach(stream, (event) =>
      Effect.sync(() => void events.push(event)),
    ).pipe(Effect.forkScoped);

    // Script worker 1 finishes with NO active plan -> no ops ['plan'].
    yield* store.upsertMember({
      threadId: "worker-1",
      rootThreadId: "root",
      parentThreadId: "root",
      depth: 1,
      kind: "script_worker",
      childRunId: "run-w1",
      scriptRunId: "s1",
      callName: "k1",
      attempt: 0,
      source: "follower",
    });
    const a1 = { callerThreadId: "root", scriptRunId: "s1", attemptKey: "k1" };
    yield* scriptHooks.admit(a1);
    yield* scriptHooks.bind(a1, "run-w1");
    events.length = 0;
    yield* scriptHooks.release(a1, "terminal");
    yield* Effect.yieldNow;
    expect(events.some((e) => e.type === "ops" && e.sections.includes("plan"))).toBe(false);

    // Create an active plan; script worker 2 finishes -> publishes ops ['plan']!
    yield* store.plans.init({
      planId: "plan_adm1",
      rootThreadId: "root",
      title: "Active Plan",
      createdBy: "root",
    });
    yield* store.upsertMember({
      threadId: "worker-2",
      rootThreadId: "root",
      parentThreadId: "root",
      depth: 1,
      kind: "script_worker",
      childRunId: "run-w2",
      scriptRunId: "s1",
      callName: "k2",
      attempt: 0,
      source: "follower",
    });
    const a2 = { callerThreadId: "root", scriptRunId: "s1", attemptKey: "k2" };
    yield* scriptHooks.admit(a2);
    yield* scriptHooks.bind(a2, "run-w2");
    events.length = 0;
    yield* scriptHooks.release(a2, "terminal");
    yield* Effect.yieldNow;
    expect(events.some((e) => e.type === "ops" && e.sections.includes("plan"))).toBe(true);

    // isDispatching tracks whileDispatching accurately.
    const slot = yield* reserveSlot(request("dispatch-check"));
    if (slot._tag !== "Reserved") throw new Error("expected slot");
    expect(isDispatching(slot.row.id)).toBe(false);
    yield* whileDispatching(
      slot.row,
      Effect.sync(() => {
        expect(isDispatching(slot.row.id)).toBe(true);
      }),
    );
    expect(isDispatching(slot.row.id)).toBe(false);

    yield* Fiber.interrupt(collector);
    installScriptHooks(undefined);
  }).pipe(Effect.scoped, Effect.provide(env())),
);

const workerRequest = (key: string) => ({
  ...request(key),
  roleSlug: "mechanical-implementer",
  roleSource: "delegate_role",
});

const normalRequest = (key: string, roleSlug: string) => ({
  ...request(key),
  roleSlug,
  roleSource: "delegate_role",
});

const limitTree = Effect.gen(function* () {
  const store = yield* OrchStore;
  yield* Layer.build(admissionLayer);
  yield* loadRoles();
  const mode = yield* store.putMode("root", { enabled: true, maxActive: 2, source: "owner" }, 1);
  const { applyMode } = yield* Effect.promise(() => import("./membership.ts"));
  applyMode(mode);
  return store;
});

it.effect("admits owned worker parts past a full tree and keeps their slots off the cap", () =>
  Effect.gen(function* () {
    const store = yield* limitTree;
    expect(yield* reserveSlot(normalRequest("lead", "lead"))).toMatchObject({ _tag: "Reserved" });
    expect(yield* reserveSlot(normalRequest("impl", "implementer"))).toMatchObject({
      _tag: "Reserved",
    });
    expect(yield* reserveSlot(normalRequest("more", "reviewer"))).toMatchObject({ _tag: "Full" });
    const workers = yield* Effect.forEach(
      Array.from({ length: 10 }, (_, index) => `w${index}`),
      (key) => reserveSlot(workerRequest(key)),
    );
    expect(workers.every((slot) => slot._tag === "Reserved")).toBe(true);
    expect(yield* store.activeCount("root")).toBe(12);
    yield* releaseSlot((yield* store.reservationByKey("local_delegate", "impl"))!, "terminal");
    expect(yield* reserveSlot(normalRequest("again", "implementer"))).toMatchObject({
      _tag: "Reserved",
    });
    resetRolesSnapshotForTests();
  }).pipe(Effect.scoped, Effect.provide(env())),
);

it.effect("reports the tree-capped count, without owned workers, when a role is full", () =>
  Effect.gen(function* () {
    yield* limitTree;
    for (let index = 0; index < 5; index++) yield* reserveSlot(workerRequest(`w${index}`));
    yield* reserveSlot(normalRequest("lead", "lead"));
    yield* reserveSlot(normalRequest("impl", "implementer"));
    expect(yield* reserveSlot(normalRequest("more", "reviewer"))).toEqual({
      _tag: "Full",
      active: 2,
      limit: 2,
    });
    resetRolesSnapshotForTests();
  }).pipe(Effect.scoped, Effect.provide(env())),
);

it.effect("still holds an owned worker part to its own maxConcurrent", () =>
  Effect.gen(function* () {
    const store = yield* limitTree;
    const worker = (yield* store.listRoles()).find(
      (role) => role.slug === "mechanical-implementer",
    )!;
    yield* saveRole("mechanical-implementer", {
      chain: [],
      maxConcurrent: 3,
      expectedRevision: worker.revision,
    });
    const slots = yield* Effect.forEach(
      Array.from({ length: 5 }, (_, index) => `w${index}`),
      (key) => reserveSlot(workerRequest(key)),
    );
    expect(slots.map((slot) => slot._tag)).toEqual([
      "Reserved",
      "Reserved",
      "Reserved",
      "RoleFull",
      "RoleFull",
    ]);
    expect(yield* reserveSlot(normalRequest("lead", "lead"))).toMatchObject({ _tag: "Reserved" });
    resetRolesSnapshotForTests();
  }).pipe(Effect.scoped, Effect.provide(env())),
);

it.effect(
  "enforces part launch gates and visibility on workflow script route and admit hooks",
  () =>
    Effect.gen(function* () {
      resetRolesSnapshotForTests();
      yield* Layer.build(admissionLayer);
      const { putMember } = yield* Effect.promise(() => import("./membershipCache.ts"));
      putMember("fanout", {
        rootThreadId: "root",
        parentThreadId: "root",
        kind: "subagent",
        depth: 1,
        roleSlug: "fanout-orchestrator",
      });
      const route = (callerThreadId: string, roleSlug: string) =>
        scriptHooks.route({
          callerThreadId,
          projectId: "p",
          runtimeMode: "full-access",
          roleSlug,
          excludeModels: [],
          inherited: null,
        });

      expect(yield* route("root", "mechanical-implementer")).toMatchObject({
        kind: "refused",
        message: expect.stringContaining("is the worker part of `fanout-orchestrator`"),
      });
      expect(yield* route("root", "fanout-orchestrator")).toMatchObject({
        kind: "refused",
        message: expect.stringContaining("cannot delegate"),
      });
      const unknownRoot = yield* route("root", "nonexistent-role");
      expect(unknownRoot).toMatchObject({ kind: "refused" });
      if (unknownRoot.kind === "refused") {
        expect(unknownRoot.message).not.toContain("mechanical-implementer");
      }
      const unknownFanout = yield* route("fanout", "nonexistent-role");
      expect(unknownFanout).toMatchObject({ kind: "refused" });
      if (unknownFanout.kind === "refused") {
        expect(unknownFanout.message).toContain("mechanical-implementer");
      }
      expect(yield* route("fanout", "mechanical-implementer")).toMatchObject({
        kind: "routed",
      });

      expect(
        yield* scriptHooks.admit({
          callerThreadId: "root",
          scriptRunId: "run",
          attemptKey: "worker-from-root",
          roleSlug: "mechanical-implementer",
        }),
      ).toMatchObject({
        ok: false,
        reason: expect.stringContaining("is the worker part of `fanout-orchestrator`"),
      });
      expect(
        yield* scriptHooks.admit({
          callerThreadId: "root",
          scriptRunId: "run",
          attemptKey: "owner-from-root",
          roleSlug: "fanout-orchestrator",
        }),
      ).toMatchObject({
        ok: false,
        reason: expect.stringContaining("cannot delegate"),
      });
      expect(
        yield* scriptHooks.admit({
          callerThreadId: "fanout",
          scriptRunId: "run",
          attemptKey: "worker-from-fanout",
          roleSlug: "mechanical-implementer",
        }),
      ).toMatchObject({ ok: true });

      installScriptHooks(undefined);
      resetRolesSnapshotForTests();
    }).pipe(
      Effect.scoped,
      Effect.provide(
        Layer.mergeAll(
          env(),
          new FakeRouting([
            fakeProvider({ instanceId: "codex", driver: "codex", models: ["gpt-5"] }),
          ]).layer(),
        ),
      ),
    ),
);
