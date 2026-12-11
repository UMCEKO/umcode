import * as NodeSqlite from "node:sqlite";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import {
  WorkflowInputError,
  WorkflowRunNotFoundError,
  Workflows,
} from "../../workflows/Workflows.ts";
import {
  CommandReceiptStoreReadError,
  CommandReceiptStoreV2,
} from "../../orchestration-v2/CommandReceiptStore.ts";
import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import { reconcileSteersOnBoot } from "../workflows/steer.ts";
import {
  layerMemory as workflowsLayer,
  WorkflowsJobStore,
  WorkflowsStoreError,
} from "../workflows/store.ts";
import { reserveSlot } from "./admission.ts";
import { agentPolicyOf, effectiveCanDelegate } from "./agentPolicy.ts";
import { awaitCancelRunner, rememberCancelRunner } from "./cancel.ts";
import * as Bus from "./bus.ts";
import {
  applyMode,
  bootScan,
  cascadeTuning,
  drainPendingCascades,
  flushFallbackUpserts,
  flushTreePings,
  follow,
  grandfather,
  handleStoredEvent,
  pumpCascades,
  runCascade,
  recordCascadeIntent,
  refreshCache,
  resolveMembership,
  revokeDeletedRootAChat,
  setPlanMetadataListener,
  type PlanMetadataUpdate,
} from "./membership.ts";
import {
  activeBindingOf,
  MAX_WALK_HOPS,
  membershipOf,
  negativeSize,
  putRoot,
  resetForTests,
  setMemberRole,
  walkToRoot,
  type ThreadFacts,
} from "./membershipCache.ts";
import { resetRolesSnapshotForTests, roleRow } from "./roles/store.ts";
import { FakeWorld, layerWithRoots, withProjection } from "./testkit.ts";
import { layerFile, OrchStore, OrchStoreError } from "./store.ts";
import {
  nativeProgressCache,
  resetTreeCacheForTests,
  shellFactsCache,
  treeCacheRetainedForTests,
  type NodeShellFacts,
} from "./treeCache.ts";

const rootMode = {
  enabledAt: "2026-01-01T00:00:00.000Z",
  maxDepth: 3,
  maxActive: 24,
  scriptsForLeads: true,
  unassignedCanDelegate: false,
  quietAfterMs: 540_000,
};

const facts = (over: Partial<ThreadFacts> = {}): ThreadFacts => ({
  deleted: false,
  parent: null,
  relationship: null,
  sideChat: false,
  workflowStep: false,
  runId: null,
  nodeId: null,
  rootThreadId: null,
  ...over,
});

const chainFacts =
  (parents: Record<string, string | null>) =>
  (id: string): ThreadFacts | undefined =>
    id in parents
      ? facts({ parent: parents[id]!, relationship: parents[id] === null ? null : "subagent" })
      : undefined;

it("walks a subagent chain to an enabled root", () => {
  resetForTests();
  putRoot("root", rootMode);
  const walked = walkToRoot(
    "c2",
    chainFacts({ root: null, c1: "root", c2: "c1" }),
    () => undefined,
  );
  expect(walked?.chain.map((node) => node.id)).toEqual(["c2", "c1"]);
  expect(walked?.base).toMatchObject({ rootThreadId: "root", depth: 0 });
});

it("stops on a cycle and on a chain longer than 64 hops", () => {
  resetForTests();
  putRoot("root", rootMode);
  expect(walkToRoot("a", chainFacts({ a: "b", b: "a" }), () => undefined)).toBeUndefined();
  const deep: Record<string, string | null> = { root: null };
  let previous = "root";
  for (let index = 1; index <= MAX_WALK_HOPS + 6; index++) {
    deep[`n${index}`] = previous;
    previous = `n${index}`;
  }
  expect(walkToRoot(previous, chainFacts(deep), () => undefined)).toBeUndefined();
  expect(walkToRoot("n5", chainFacts(deep), () => undefined)?.chain).toHaveLength(5);
});

it("does not walk to a deleted or disabled root", () => {
  resetForTests();
  putRoot("root", rootMode);
  const deletedRoot = (id: string) =>
    id === "root" ? facts({ deleted: true }) : chainFacts({ c1: "root" })(id);
  expect(walkToRoot("c1", deletedRoot, () => undefined)).toBeUndefined();
  resetForTests();
  expect(walkToRoot("c1", chainFacts({ root: null, c1: "root" }), () => undefined)).toBeUndefined();
});

it("resolves a script worker through its caller", () => {
  resetForTests();
  putRoot("root", rootMode);
  const origin = { callerThreadId: "root", scriptRunId: "run", callName: "a", attempt: 0 };
  const lookup = (id: string) =>
    id === "w1"
      ? facts({ workflowStep: true, runId: "child-run" })
      : id === "root"
        ? facts()
        : undefined;
  const walked = walkToRoot("w1", lookup, (runId) => (runId === "child-run" ? origin : undefined));
  expect(walked?.chain[0]).toMatchObject({ kind: "script_worker", childRunId: "child-run" });
});

const sub = (parent: string, nodeId = "node") => ({
  lineage: { parentThreadId: parent, relationshipToParent: "subagent" },
  forkedFrom: { type: "node", nodeId },
});

it.effect("answers from the projection on a cache miss, and remembers a miss", () =>
  withProjection(
    [
      { id: "root", payload: { lineage: { parentThreadId: null, relationshipToParent: null } } },
      { id: "c1", payload: sub("root") },
      {
        id: "stranger",
        payload: { lineage: { parentThreadId: null, relationshipToParent: null } },
      },
    ],
    () =>
      Effect.sync(() => {
        resetForTests();
        putRoot("root", rootMode);
        expect(membershipOf("c1")).toMatchObject({
          rootThreadId: "root",
          depth: 1,
          kind: "subagent",
        });
        expect(membershipOf("stranger")).toBeUndefined();
        expect(negativeSize()).toBe(1);
        putRoot("stranger", rootMode);
        expect(negativeSize()).toBe(0);
        expect(membershipOf("stranger")).toMatchObject({ kind: "root" });
      }),
  ),
);

it.effect("does not grant membership under a deleted root", () =>
  withProjection(
    [
      { id: "root", payload: { lineage: { parentThreadId: null } }, deleted: true },
      { id: "c1", payload: sub("root") },
    ],
    () =>
      Effect.sync(() => {
        resetForTests();
        putRoot("root", rootMode);
        expect(membershipOf("c1")).toBeUndefined();
      }),
  ),
);

it.effect("resolves membership authoritatively and refuses deleted threads", () => {
  const world = new FakeWorld();
  world.add("root");
  world.child("root", "c1", "task-1");
  world.child("c1", "c2", "task-2");
  world.add("outsider");
  return Effect.gen(function* () {
    expect(yield* resolveMembership("root")).toMatchObject({ kind: "root", depth: 0 });
    expect(yield* resolveMembership("c2")).toMatchObject({ rootThreadId: "root", depth: 2 });
    expect(yield* resolveMembership("outsider")).toBeNull();
    world.threads.get("c1")!.deleted = true;
    expect(yield* resolveMembership("c2")).toBeNull();
  }).pipe(Effect.provide(Layer.mergeAll(layerWithRoots(["root"]), world.layer)));
});

const created = (id: string, parent: string, commandId: string | null = null) =>
  ({
    sequence: 1,
    commandId,
    event: {
      type: "thread.created",
      occurredAt: DateTime.makeUnsafe("2026-01-01T00:00:00.000Z"),
      payload: { id, ...sub(parent, `task-${id}`) },
    },
  }) as never;

it.effect("records a created subagent and binds its reservation by command id", () => {
  const world = new FakeWorld();
  world.add("root");
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* store.reserve(
      {
        id: "res",
        rootThreadId: "root",
        parentThreadId: "root",
        kind: "local_delegate",
        requestKey: "command:mcp:ns:delegate-task:k",
        requestNamespace: "ns",
        clientRequestId: "k",
        roleSlug: "reviewer",
        roleSource: "delegate_role",
      },
      5,
    );
    const handled = yield* handleStoredEvent(
      created("c1", "root", "command:mcp:ns:delegate-task:k"),
    );
    expect(handled).toBe(true);
    expect(membershipOf("c1")).toMatchObject({ depth: 1, rootThreadId: "root" });
    expect(yield* store.getMember("c1")).toMatchObject({
      taskId: "task-c1",
      source: "follower",
      roleSlug: "reviewer",
      reservationId: "res",
    });
    expect(yield* store.getReservation("res")).toMatchObject({
      state: "bound",
      childThreadId: "c1",
    });
    expect(yield* handleStoredEvent(created("x", "nobody"))).toBe(false);
  }).pipe(Effect.provide(Layer.mergeAll(layerWithRoots(["root"]), world.layer)));
});

it.effect("evicts the whole tree when a root thread is deleted", () => {
  const world = new FakeWorld();
  world.add("root");
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* handleStoredEvent(created("c1", "root"));
    expect(membershipOf("c1")).toBeDefined();
    yield* handleStoredEvent({
      sequence: 2,
      commandId: null,
      event: {
        type: "thread.deleted",
        threadId: "root",
        occurredAt: DateTime.makeUnsafe("2026-01-02T00:00:00.000Z"),
      },
    } as never);
    expect(yield* store.getMode("root")).toMatchObject({
      enabled: false,
      deletedAt: "2026-01-02T00:00:00.000Z",
    });
    expect(membershipOf("c1")).toBeUndefined();
    expect(membershipOf("root")).toBeUndefined();
  }).pipe(Effect.provide(Layer.mergeAll(layerWithRoots(["root"]), world.layer)));
});

it.effect("soft-deletes a deleted member and frees its reservation", () => {
  const world = new FakeWorld();
  world.add("root");
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* handleStoredEvent(created("c1", "root"));
    yield* store.reserve(
      {
        id: "res",
        rootThreadId: "root",
        parentThreadId: "root",
        kind: "local_delegate",
        requestKey: "k",
        requestNamespace: "ns",
        clientRequestId: "k",
      },
      5,
    );
    yield* store.bindReservation("res", { childThreadId: "c1", taskId: "task-c1" });
    yield* handleStoredEvent({
      sequence: 3,
      commandId: null,
      event: {
        type: "thread.deleted",
        threadId: "c1",
        occurredAt: DateTime.makeUnsafe("2026-01-03T00:00:00.000Z"),
      },
    } as never);
    expect(yield* store.getMember("c1")).toMatchObject({ deletedAt: "2026-01-03T00:00:00.000Z" });
    expect((yield* store.getReservation("res"))?.state).toBe("released");
    expect(membershipOf("c1")).toBeUndefined();
  }).pipe(Effect.provide(Layer.mergeAll(layerWithRoots(["root"]), world.layer)));
});

it.effect("grandfathers threads that use fronts or scripts once", () =>
  withProjection(
    [
      { id: "root", payload: { lineage: { parentThreadId: null, relationshipToParent: null } } },
      { id: "kid", payload: sub("root") },
      { id: "plain", payload: { lineage: { parentThreadId: null, relationshipToParent: null } } },
    ],
    (projection) =>
      Effect.gen(function* () {
        const path = yield* Path.Path;
        const fileSystem = yield* FileSystem.FileSystem;
        const directory = path.dirname(projection);
        const fronts = new NodeSqlite.DatabaseSync(path.join(directory, "fronts.sqlite"));
        fronts.exec("CREATE TABLE fork_fronts (thread_id TEXT, retired_at TEXT)");
        fronts.exec("CREATE TABLE fork_fronts_notify (thread_id TEXT, state TEXT)");
        fronts.exec("INSERT INTO fork_fronts VALUES ('kid', NULL)");
        fronts.close();
        const flows = new NodeSqlite.DatabaseSync(path.join(directory, "workflows.sqlite"));
        flows.exec("CREATE TABLE fork_wf_jobs (caller_thread_id TEXT)");
        flows.exec("INSERT INTO fork_wf_jobs VALUES ('root')");
        flows.close();
        expect(yield* fileSystem.exists(directory)).toBe(true);
        const store = yield* OrchStore;
        const first = yield* grandfather(directory, path.join);
        expect(first).toEqual(["root"]);
        expect(yield* store.getMode("root")).toMatchObject({ enabled: true, source: "migration" });
        expect(yield* store.getMode("plain")).toBeNull();
        expect(yield* grandfather(directory, path.join)).toEqual([]);
      }).pipe(Effect.provide(layerWithRoots([]))),
  ),
);

const stored = (sequence: number, type: string, threadId: string, payload: object = {}) =>
  ({
    sequence,
    commandId: null,
    event: {
      type,
      threadId,
      occurredAt: DateTime.makeUnsafe("2026-01-04T00:00:00.000Z"),
      payload,
    },
  }) as never;

const deletedAt = "2026-01-04T00:00:00.000Z";

const openJob = (jobs: WorkflowsJobStore["Service"], key: string, runId: string, caller: string) =>
  jobs
    .admit({
      startKey: key,
      hostVersion: 1,
      callerThreadId: caller,
      projectId: "p",
      payloadJson: "{}",
    })
    .pipe(Effect.andThen(jobs.started(key, runId)));

const workerThread = (fake: FakeWorld, id: string, parent: string, runId: string) => {
  fake.add(id, { parent, workflowRunId: runId });
  fake.threads.get(id)!.relationship = null;
};

it.effect("counts neither terminal delegates nor settled script workers after a boot scan", () => {
  const fake = new FakeWorld();
  fake.add("root");
  fake.child("root", "kid-done", "task-done");
  fake.child("root", "kid-live", "task-live");
  fake.threads.get("root")!.tasks.find((task) => task.id === "task-done")!.status = "completed";
  workerThread(fake, "sw-done", "root", "run-done");
  workerThread(fake, "sw-live", "root", "run-live");
  return withProjection(
    [
      { id: "sw-done", payload: { workflowRun: { runId: "run-done" } } },
      { id: "sw-live", payload: { workflowRun: { runId: "run-live" } } },
    ],
    () =>
      Effect.gen(function* () {
        const store = yield* OrchStore;
        const jobs = yield* WorkflowsJobStore;
        applyMode(
          yield* store.putMode("root", { enabled: true, maxActive: 2, source: "owner" }, 1),
        );
        yield* openJob(jobs, "key", "script-root", "root");
        for (const [name, child] of [
          ["a", "run-done"],
          ["b", "run-live"],
        ] as const) {
          yield* jobs.appendCall("script-root", name, { callHash: name, call: {} });
          yield* jobs.setChild("script-root", name, child);
        }
        yield* jobs.appendSettle("script-root", "a", { outcome: { ok: true, value: 1 } });
        for (const asker of ["sw-done", "sw-live"]) {
          yield* store.questions.ask({
            questionId: `q-${asker}`,
            rootThreadId: "root",
            askerThreadId: asker,
            askerTaskId: null,
            askerRunId: null,
            askerDepth: 1,
            targetThreadId: "root",
            question: `question from ${asker}`,
            context: null,
            options: [],
            blocking: false,
            requestNamespace: `provider:${asker}`,
            clientRequestId: undefined,
            noteText: "note",
          });
        }
        yield* bootScan("boot");
        expect(yield* store.questions.get("q-sw-done")).toMatchObject({
          status: "cancelled",
          closeReason: "asker settled",
        });
        expect(yield* store.questions.get("q-sw-live")).toMatchObject({ status: "open" });
        const ended = (id: string) =>
          store.getMember(id).pipe(Effect.map((row) => row?.endedAt !== null));
        expect(yield* ended("kid-done")).toBe(true);
        expect(yield* ended("sw-done")).toBe(true);
        expect(yield* ended("kid-live")).toBe(false);
        expect(yield* ended("sw-live")).toBe(false);
        expect(yield* store.activeCount("root")).toBe(2);
      }).pipe(Effect.provide(Layer.mergeAll(layerWithRoots(["root"]), fake.layer, workflowsLayer))),
  );
});

it.effect(
  "switches off an enabled root that is gone from the projection and skips its tree",
  () => {
    const fake = new FakeWorld();
    fake.add("root", { deleted: true });
    fake.child("root", "kid", "task-kid");
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* bootScan("boot");
      expect(yield* store.getMode("root")).toMatchObject({ enabled: false });
      expect((yield* store.getMode("root"))?.deletedAt).not.toBeNull();
      expect(yield* store.getMember("kid")).toBeNull();
      expect(membershipOf("root")).toBeUndefined();
    }).pipe(Effect.provide(Layer.mergeAll(layerWithRoots(["root"]), fake.layer)));
  },
);

it("does not trust a cached ancestor whose root is deleted or no longer enabled", () => {
  resetForTests();
  putRoot("root", rootMode);
  const lookup = (id: string) =>
    id === "root" ? facts({ deleted: true }) : chainFacts({ c1: "root", c2: "c1" })(id);
  expect(
    walkToRoot("c2", chainFacts({ root: null, c1: "root", c2: "c1" }), () => undefined),
  ).toBeDefined();
  expect(walkToRoot("c2", lookup, () => undefined)).toBeUndefined();
  resetForTests();
  putRoot("other", rootMode);
  expect(walkToRoot("c2", lookup, () => undefined)).toBeUndefined();
});

const upsertFailing = (state: { failing: boolean }) =>
  Layer.effect(
    OrchStore,
    Effect.gen(function* () {
      const store = yield* OrchStore;
      return OrchStore.of({
        ...store,
        upsertMember: (input) =>
          state.failing
            ? Effect.fail(new OrchStoreError({ message: "the store is down" }))
            : store.upsertMember(input),
      });
    }),
  ).pipe(Layer.provide(layerWithRoots(["root"])));

const replay = (events: ReadonlyArray<{ readonly sequence: number }>, after: number) =>
  Stream.fromIterable(events.filter((event) => event.sequence > after)) as never;

const streaming = (events: ReadonlyArray<{ readonly sequence: number }>) =>
  Layer.mock(ThreadManagementService.ThreadManagementService)({
    streamStoredEventsFrom: (input) => replay(events, input?.afterSequence ?? 0),
  });

it.effect(
  "keeps the watermark behind an event it could not handle and replays it on recovery",
  () => {
    const state = { failing: true };
    const events = [
      { ...(created("c1", "root") as object), sequence: 1 },
      { ...(created("c2", "root") as object), sequence: 2 },
    ];
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* Effect.forkScoped(follow(0));
      yield* TestClock.adjust("30 seconds");
      expect(yield* store.getMeta("follower_seq")).toBeNull();
      expect(yield* store.getMember("c1")).toBeNull();
      state.failing = false;
      yield* TestClock.adjust("2 minutes");
      expect(yield* store.getMeta("follower_seq")).toBe("2");
      expect(yield* store.getMember("c1")).toMatchObject({ taskId: "task-c1" });
      expect(yield* store.getMember("c2")).toMatchObject({ taskId: "task-c2" });
    }).pipe(Effect.scoped, Effect.provide(Layer.mergeAll(upsertFailing(state), streaming(events))));
  },
);

it.effect("reconnects from the watermark when the event stream drops", () => {
  let opened = 0;
  const events = [{ ...(created("c1", "root") as object), sequence: 1 }];
  const flaky = Layer.mock(ThreadManagementService.ThreadManagementService)({
    streamStoredEventsFrom: (input) => {
      opened += 1;
      return opened === 1
        ? (Stream.fail({ _tag: "Dropped", message: "socket closed" }) as never)
        : replay(events, input?.afterSequence ?? 0);
    },
  });
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* Effect.forkScoped(follow(0));
    yield* TestClock.adjust("2 minutes");
    expect(opened).toBeGreaterThanOrEqual(2);
    expect(yield* store.getMember("c1")).not.toBeNull();
    expect(yield* store.getMeta("follower_seq")).toBe("1");
  }).pipe(Effect.scoped, Effect.provide(Layer.mergeAll(layerWithRoots(["root"]), flaky)));
});

it.effect("still ends a child and frees its reservation after its root was switched off", () => {
  const world = new FakeWorld();
  world.add("root");
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* handleStoredEvent(created("c1", "root"));
    yield* store.reserve(
      {
        id: "res",
        rootThreadId: "root",
        parentThreadId: "root",
        kind: "local_delegate",
        requestKey: "k",
        requestNamespace: "ns",
        clientRequestId: "k",
      },
      5,
    );
    yield* store.bindReservation("res", { childThreadId: "c1", taskId: "task-c1" });
    applyMode(yield* store.putMode("root", { enabled: false, source: "owner" }, null));
    expect(membershipOf("root")).toBeUndefined();
    const handled = yield* handleStoredEvent(
      stored(5, "subagent.updated", "root", {
        id: "task-c1",
        threadId: "root",
        childThreadId: "c1",
        origin: "app_owned",
        status: "completed",
      }),
    );
    expect(handled).toBe(true);
    expect((yield* store.getMember("c1"))?.endedAt).toBe(deletedAt);
    expect(yield* store.getReservation("res")).toMatchObject({
      state: "released",
      releaseReason: "terminal",
    });
  }).pipe(Effect.provide(Layer.mergeAll(layerWithRoots(["root"]), world.layer)));
});

it.effect("ignores a non-terminal task update once its root is switched off", () => {
  const world = new FakeWorld();
  world.add("root");
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* handleStoredEvent(created("c1", "root"));
    applyMode(yield* store.putMode("root", { enabled: false, source: "owner" }, null));
    const handled = yield* handleStoredEvent(
      stored(6, "subagent.updated", "root", {
        id: "task-c1",
        threadId: "root",
        childThreadId: "c1",
        origin: "app_owned",
        status: "running",
      }),
    );
    expect(handled).toBe(false);
    expect((yield* store.getMember("c1"))?.endedAt).toBeNull();
  }).pipe(Effect.provide(Layer.mergeAll(layerWithRoots(["root"]), world.layer)));
});

const cancelSpy = (stopped: Array<string>) =>
  Layer.mock(Workflows)({ cancel: (runId: string) => Effect.sync(() => void stopped.push(runId)) });

it.effect(
  "stops the scripts of a task cancelled upstream, within the lower of owner and child",
  () => {
    const world = new FakeWorld();
    world.add("root");
    world.child("root", "lead", "task-lead");
    world.threads.get("lead")!.runtimeMode = "auto-accept-edits";
    const stopped: Array<string> = [];
    const cancelled = (status: string) =>
      stored(7, "subagent.updated", "root", {
        id: "task-lead",
        threadId: "root",
        childThreadId: "lead",
        origin: "app_owned",
        status,
      });
    return Effect.gen(function* () {
      const jobs = yield* WorkflowsJobStore;
      for (const [key, runId, runtimeMode] of [
        ["k-low", "run-low", "auto-accept-edits"],
        ["k-high", "run-high", "full-access"],
      ] as const) {
        yield* jobs.admit({
          startKey: key,
          hostVersion: 1,
          callerThreadId: "lead",
          projectId: "p",
          payloadJson: JSON.stringify({ runtimeMode, interactionMode: "default" }),
        });
        yield* jobs.started(key, runId);
      }
      yield* handleStoredEvent(cancelled("completed"));
      expect(stopped).toEqual([]);
      yield* handleStoredEvent(cancelled("cancelled"));
      expect(stopped).toEqual(["run-low"]);
    }).pipe(
      Effect.provide(
        Layer.mergeAll(layerWithRoots(["root"]), world.layer, workflowsLayer, cancelSpy(stopped)),
      ),
    );
  },
);

const leadCancelled = stored(7, "subagent.updated", "root", {
  id: "task-lead",
  threadId: "root",
  childThreadId: "lead",
  origin: "app_owned",
  status: "cancelled",
});

const admitScript = (jobs: WorkflowsJobStore["Service"], runId: string, runtimeMode: string) =>
  jobs
    .admit({
      startKey: `k-${runId}`,
      hostVersion: 1,
      callerThreadId: "lead",
      projectId: "p",
      payloadJson: JSON.stringify({ runtimeMode, interactionMode: "default" }),
    })
    .pipe(Effect.andThen(jobs.started(`k-${runId}`, runId)));

const cascadeRows = Effect.gen(function* () {
  const store = yield* OrchStore;
  return (yield* store.metaWithPrefix("cascade:")).map((row) => row.key);
});

it.effect.each([
  ["a typed error", () => Effect.fail(new WorkflowInputError({ problem: "SQLITE_BUSY" }))],
  ["a defect", () => Effect.die(new Error("SQLITE_BUSY"))],
] as const)(
  "keeps a cascade intent when its stop fails with %s, and forgets it once a retry stops the script",
  ([, transient]) => {
    const world = new FakeWorld();
    world.add("root");
    world.child("root", "lead", "task-lead");
    const stopped: Array<string> = [];
    let failures = 1;
    const flaky = Layer.mock(Workflows)({
      cancel: (runId: string) =>
        failures-- > 0 ? transient() : Effect.sync(() => void stopped.push(runId)),
    });
    return Effect.gen(function* () {
      yield* admitScript(yield* WorkflowsJobStore, "run-lead", "full-access");
      yield* handleStoredEvent(leadCancelled);
      expect(stopped).toEqual([]);
      expect(yield* cascadeRows).toEqual(["cascade:lead:task-lead"]);
      expect(yield* drainPendingCascades()).toBe(0);
      expect(stopped).toEqual(["run-lead"]);
      expect(yield* cascadeRows).toEqual([]);
    }).pipe(
      Effect.provide(Layer.mergeAll(layerWithRoots(["root"]), world.layer, workflowsLayer, flaky)),
    );
  },
);

it.effect("forgets a cascade whose scripts are held by the ceiling or already gone", () => {
  const world = new FakeWorld();
  world.add("root");
  world.child("root", "lead", "task-lead");
  world.threads.get("lead")!.runtimeMode = "auto-accept-edits";
  const asked: Array<string> = [];
  const gone = Layer.mock(Workflows)({
    cancel: (runId: string) =>
      Effect.sync(() => void asked.push(runId)).pipe(
        Effect.andThen(Effect.fail(new WorkflowRunNotFoundError({ runId }))),
      ),
  });
  return Effect.gen(function* () {
    const jobs = yield* WorkflowsJobStore;
    yield* admitScript(jobs, "run-high", "full-access");
    yield* admitScript(jobs, "run-gone", "auto-accept-edits");
    yield* handleStoredEvent(leadCancelled);
    expect(asked).toEqual(["run-gone"]);
    expect(yield* cascadeRows).toEqual([]);
  }).pipe(
    Effect.provide(Layer.mergeAll(layerWithRoots(["root"]), world.layer, workflowsLayer, gone)),
  );
});

it.effect("retries an unresolved cascade from one pump on backoff until it resolves", () => {
  const world = new FakeWorld();
  world.add("root");
  world.child("root", "lead", "task-lead");
  const stopped: Array<string> = [];
  let failures = 2;
  const flaky = Layer.mock(Workflows)({
    cancel: (runId: string) =>
      failures-- > 0
        ? Effect.fail(new WorkflowInputError({ problem: "SQLITE_BUSY" }))
        : Effect.sync(() => void stopped.push(runId)),
  });
  return Effect.gen(function* () {
    yield* admitScript(yield* WorkflowsJobStore, "run-lead", "full-access");
    yield* handleStoredEvent(leadCancelled);
    const pump = yield* Effect.forkChild(pumpCascades());
    yield* Effect.yieldNow;
    expect(yield* cascadeRows).toEqual(["cascade:lead:task-lead"]);
    yield* TestClock.adjust(cascadeTuning.baseMs);
    expect(stopped).toEqual(["run-lead"]);
    expect(yield* cascadeRows).toEqual([]);
    yield* Fiber.interrupt(pump);
  }).pipe(
    Effect.provide(Layer.mergeAll(layerWithRoots(["root"]), world.layer, workflowsLayer, flaky)),
  );
});

const collectBus = (count: number) =>
  Bus.subscribe.pipe(
    Effect.flatMap((feed) => feed.pipe(Stream.take(count), Stream.runCollect)),
    Effect.scoped,
    Effect.forkChild({ startImmediately: true }),
  );

it.effect("pings the tree of a member thread whose run, turn or question changed", () => {
  const world = new FakeWorld();
  world.add("root");
  return Effect.gen(function* () {
    yield* handleStoredEvent(created("c1", "root"));
    const feed = yield* collectBus(2);
    expect(yield* handleStoredEvent(stored(8, "run.updated", "c1"))).toBe(false);
    expect(yield* handleStoredEvent(stored(9, "node.updated", "c1"))).toBe(false);
    yield* handleStoredEvent(stored(10, "turn-item.updated", "c1", { type: "assistant_message" }));
    yield* handleStoredEvent(stored(11, "turn-item.updated", "c1", { type: "user_input_request" }));
    yield* handleStoredEvent(stored(12, "node.updated", "stranger"));
    yield* flushTreePings;
    const events = yield* Fiber.join(feed);
    expect([...events]).toEqual([
      { type: "summary", rootThreadId: "root" },
      { type: "ops", rootThreadId: "root", sections: ["tree", "summary", "holds"] },
    ]);
  }).pipe(Effect.provide(Layer.mergeAll(layerWithRoots(["root"]), world.layer)));
});

it.effect("pings the tree for every card change", () => {
  const world = new FakeWorld();
  world.add("root");
  const cases: ReadonlyArray<readonly [string, object]> = [
    ["thread.metadata-updated", {}],
    ["thread.model-selection-updated", {}],
    ["thread.provider-switched", {}],
    ["provider-thread.updated", {}],
    ["run.background-work-cancelled", {}],
    ["runtime-request.updated", {}],
    ["run.created", {}],
    ["turn-item.updated", { type: "secret_request", status: "in_progress" }],
    ["turn-item.updated", { type: "secret_request", status: "completed" }],
    ["turn-item.updated", { type: "link_request", status: "in_progress" }],
    ["turn-item.updated", { type: "link_request", status: "completed" }],
    ["message.updated", { role: "user", createdBy: "user" }],
    ["plan.updated", { kind: "proposed_plan" }],
    ["turn-item.updated", { type: "todo_list" }],
    [
      "thread.pull-request-link-updated",
      {
        host: "github.com",
        repository: "acme/app",
        number: 42,
        source: "agent",
        watch: { checksPending: true },
      },
    ],
    [
      "thread.pull-request-link-updated",
      { host: "github.com", repository: "acme/app", number: 42, source: "agent" },
    ],
    ["turn-item.updated", { type: "command_execution", status: "running" }],
    ["turn-item.updated", { type: "command_execution", status: "completed" }],
    ["turn-item.updated", { type: "dynamic_tool", status: "running" }],
    ["turn-item.updated", { type: "subagent", status: "running" }],
  ];
  return Effect.gen(function* () {
    yield* handleStoredEvent(created("c1", "root"));
    let seq = 10;
    for (const [type, payload] of cases) {
      const feed = yield* collectBus(1);
      expect(yield* handleStoredEvent(stored(seq++, type, "c1", payload))).toBe(false);
      yield* flushTreePings;
      expect([...(yield* Fiber.join(feed))]).toEqual([
        { type: "ops", rootThreadId: "root", sections: ["tree", "holds"] },
      ]);
    }
    const strangerFeed = yield* collectBus(1);
    expect(yield* handleStoredEvent(stored(seq++, "run.created", "stranger"))).toBe(false);
    expect(yield* handleStoredEvent(stored(seq++, "thread.metadata-updated", "stranger"))).toBe(
      false,
    );
    yield* flushTreePings;
    Bus.publish({ type: "roles" });
    expect([...(yield* Fiber.join(strangerFeed))]).toEqual([{ type: "roles" }]);
  }).pipe(Effect.provide(Layer.mergeAll(layerWithRoots(["root"]), world.layer)));
});

it.effect("does not ping on assistant streaming, token ticks or non-user messages", () => {
  const world = new FakeWorld();
  world.add("root");
  return Effect.gen(function* () {
    yield* handleStoredEvent(created("c1", "root"));
    const feed = yield* collectBus(1);
    expect(yield* handleStoredEvent(stored(19, "provider-turn.updated", "c1"))).toBe(false);
    yield* handleStoredEvent(
      stored(20, "message.updated", "c1", { role: "assistant", createdBy: "agent" }),
    );
    yield* handleStoredEvent(
      stored(21, "message.updated", "c1", { role: "user", createdBy: "agent" }),
    );
    yield* handleStoredEvent(stored(22, "turn-item.updated", "c1", { type: "assistant_message" }));
    yield* flushTreePings;
    Bus.publish({ type: "roles" });
    expect([...(yield* Fiber.join(feed))]).toEqual([{ type: "roles" }]);
  }).pipe(Effect.provide(Layer.mergeAll(layerWithRoots(["root"]), world.layer)));
});

it.effect("drops cached card facts and native progress on stored events", () => {
  const world = new FakeWorld();
  world.add("root");
  const sampleFacts: NodeShellFacts = {
    title: "Worker",
    providerInstanceId: "p1",
    modelInstanceId: "p1",
    model: "m1",
    status: "idle",
    activityRunStatus: null,
    activityRunStartedAtMs: null,
    activeRunId: null,
    updatedAtMs: 0,
    blockedOnThreadWait: false,
    deleted: false,
    pendingRequestKind: null,
    pendingRequest: null,
    activeBackground: 0,
    activeSubagents: 0,
    backgroundTasks: [],
    watchedPullRequests: [],
  };
  const sampleProgress = { done: 1, total: 3 };
  return Effect.gen(function* () {
    resetTreeCacheForTests();
    yield* handleStoredEvent(created("c1", "root"));
    yield* shellFactsCache.get("c1", Effect.succeed(sampleFacts), () => true);
    yield* nativeProgressCache.get("c1", Effect.succeed(sampleProgress), () => true);
    expect(treeCacheRetainedForTests()).toEqual({
      shell: { entries: 1, inFlight: 0 },
      native: { entries: 1, inFlight: 0 },
    });

    yield* handleStoredEvent(stored(30, "run.updated", "c1"));
    expect(treeCacheRetainedForTests().shell.entries).toBe(0);
    expect(treeCacheRetainedForTests().native.entries).toBe(0);

    yield* shellFactsCache.get("c1", Effect.succeed(sampleFacts), () => true);
    yield* nativeProgressCache.get("c1", Effect.succeed(sampleProgress), () => true);
    yield* handleStoredEvent(stored(31, "provider-thread.updated", "c1"));
    expect(treeCacheRetainedForTests().shell.entries).toBe(0);
    expect(treeCacheRetainedForTests().native.entries).toBe(1);
    resetTreeCacheForTests();
  }).pipe(Effect.provide(Layer.mergeAll(layerWithRoots(["root"]), world.layer)));
});

const createdWorker = (sequence: number, id: string, runId: string) =>
  ({
    sequence,
    commandId: null,
    event: {
      type: "thread.created",
      occurredAt: DateTime.makeUnsafe("2026-01-05T00:00:00.000Z"),
      payload: {
        id,
        lineage: { parentThreadId: null, relationshipToParent: null, workflowStep: true },
        workflowRun: { runId },
      },
    },
  }) as never;

const journalWorker = (
  jobs: WorkflowsJobStore["Service"],
  caller: string,
  name: string,
  child: string,
  finish: "stopped" | "settled" | null,
) =>
  Effect.gen(function* () {
    yield* jobs.appendCall("script-root", name, { callHash: name, call: {} });
    yield* jobs.journalAttempt({
      runId: "script-root",
      callName: name,
      payloadJson: "{}",
      payloadHash: name,
      reservationId: `res-${name}`,
    });
    yield* jobs.bindAttemptChild("script-root", name, child);
    yield* jobs.setChild("script-root", name, child);
    if (finish !== null) yield* jobs.closeAttempt("script-root", name, finish);
    return caller;
  });

it.effect("ends a worker at once when its script stopped before the worker thread was seen", () => {
  const fake = new FakeWorld();
  fake.add("root");
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    const jobs = yield* WorkflowsJobStore;
    applyMode(yield* store.putMode("root", { enabled: true, maxActive: 1, source: "owner" }, 1));
    yield* openJob(jobs, "key", "script-root", "root");
    yield* journalWorker(jobs, "root", "a", "run-a", "stopped");
    yield* store.reserve(
      {
        id: "res-a",
        rootThreadId: "root",
        parentThreadId: "root",
        kind: "script_attempt",
        requestKey: "script-root/a",
      },
      1,
    );
    yield* store.releaseReservation("res-a", "terminal");
    expect(yield* jobs.settleOf("script-root", "a")).toBeNull();
    expect(yield* handleStoredEvent(createdWorker(1, "worker-a", "run-a"))).toBe(true);
    expect((yield* store.getMember("worker-a"))?.endedAt).not.toBeNull();
    expect(yield* store.activeCount("root")).toBe(0);
    expect(
      yield* reserveSlot({
        rootThreadId: "root",
        parentThreadId: "root",
        kind: "script_attempt",
        requestKey: "script-root/b",
      }),
    ).toMatchObject({ _tag: "Reserved" });
  }).pipe(Effect.provide(Layer.mergeAll(layerWithRoots(["root"]), fake.layer, workflowsLayer)));
});

it.effect("keeps counting a worker whose script is still running", () => {
  const fake = new FakeWorld();
  fake.add("root");
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    const jobs = yield* WorkflowsJobStore;
    yield* openJob(jobs, "key", "script-root", "root");
    yield* journalWorker(jobs, "root", "a", "run-a", null);
    yield* handleStoredEvent(createdWorker(1, "worker-a", "run-a"));
    expect((yield* store.getMember("worker-a"))?.endedAt).toBeNull();
  }).pipe(Effect.provide(Layer.mergeAll(layerWithRoots(["root"]), fake.layer, workflowsLayer)));
});

it.effect("keeps a live fallback attempt counted in the tree and its role cap", () => {
  const fake = new FakeWorld();
  fake.add("root");
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    const jobs = yield* WorkflowsJobStore;
    yield* openJob(jobs, "key", "script-root", "root");
    yield* journalWorker(jobs, "root", "a", "run-a0", "settled");
    yield* jobs.appendAttempt({
      runId: "script-root",
      callName: "a",
      attemptIndex: 1,
      attemptKey: "a~a1",
      payloadJson: "{}",
      payloadHash: "a~a1",
      modelJson: null,
      routeJson: null,
      decisionJson: "{}",
      failed: { attemptKey: "a", tokenDelta: 0, tokenUnknown: false },
    });
    yield* jobs.journalAttempt({
      runId: "script-root",
      callName: "a",
      attemptKey: "a~a1",
      attemptIndex: 1,
      payloadJson: "{}",
      payloadHash: "a~a1",
      reservationId: "res-a1",
    });
    yield* jobs.bindAttemptChild("script-root", "a~a1", "run-a1");
    const slot = {
      id: "res-a1",
      rootThreadId: "root",
      parentThreadId: "root",
      kind: "script_attempt" as const,
      requestKey: "script-root/a~a1",
      roleSlug: "reviewer",
      roleSource: "script_opt",
    };
    yield* store.reserve(slot, 24);
    yield* store.bindReservation("res-a1", { childRunId: "run-a1" });
    expect(yield* handleStoredEvent(createdWorker(1, "worker-a1", "run-a1"))).toBe(true);
    expect(yield* store.getMember("worker-a1")).toMatchObject({
      attempt: 1,
      endedAt: null,
      roleSlug: "reviewer",
    });
    expect(yield* store.activeCount("root")).toBe(1);
    const other = { ...slot, id: "res-b", requestKey: "script-root/b", rootThreadId: "other" };
    expect(yield* store.reserve(other, 24, { slugs: ["reviewer"], limit: 1 })).toBe("role_full");
    expect(yield* store.reserve({ ...other, rootThreadId: "root" }, 1, null)).toBe("full");
  }).pipe(Effect.provide(Layer.mergeAll(layerWithRoots(["root"]), fake.layer, workflowsLayer)));
});

const failingOrigin = (state: { failures: number }) =>
  Layer.effect(
    WorkflowsJobStore,
    Effect.gen(function* () {
      const jobs = yield* WorkflowsJobStore;
      return WorkflowsJobStore.of({
        ...jobs,
        callerOfChildRun: (runId) =>
          state.failures > 0
            ? Effect.sync(() => void (state.failures -= 1)).pipe(
                Effect.andThen(
                  Effect.fail(
                    new WorkflowsStoreError({ message: "the workflow store is down" } as never),
                  ),
                ),
              )
            : jobs.callerOfChildRun(runId),
      });
    }),
  ).pipe(Layer.provideMerge(workflowsLayer));

it.effect("retries a worker whose origin lookup failed instead of skipping its event", () => {
  const fake = new FakeWorld();
  fake.add("root");
  const state = { failures: 1 };
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    const jobs = yield* WorkflowsJobStore;
    yield* openJob(jobs, "key", "script-root", "root");
    yield* journalWorker(jobs, "root", "a", "run-a", null);
    const first = yield* handleStoredEvent(createdWorker(1, "worker-a", "run-a")).pipe(Effect.flip);
    expect(first.message).toContain("down");
    expect(yield* store.getMember("worker-a")).toBeNull();
    expect(yield* handleStoredEvent(createdWorker(1, "worker-a", "run-a"))).toBe(true);
    expect(yield* store.getMember("worker-a")).toMatchObject({ kind: "script_worker" });
  }).pipe(
    Effect.provide(Layer.mergeAll(layerWithRoots(["root"]), fake.layer, failingOrigin(state))),
  );
});

const watermarkFailing = (state: { failing: boolean }) =>
  Layer.effect(
    OrchStore,
    Effect.gen(function* () {
      const store = yield* OrchStore;
      return OrchStore.of({
        ...store,
        setMeta: (key, value) =>
          state.failing && key === "follower_seq" && value !== "1"
            ? Effect.fail(new OrchStoreError({ message: "the watermark write failed" }))
            : store.setMeta(key, value),
      });
    }),
  ).pipe(Layer.provide(layerWithRoots(["root"])));

it.effect(
  "reconnects from the persisted cursor and rolls the writes back with a failed watermark",
  () => {
    const state = { failing: false };
    const opened: Array<number> = [];
    const events = [
      { ...(created("c1", "root") as object), sequence: 1 },
      { ...(stored(2, "run.updated", "stranger") as object), sequence: 2 },
      { ...(created("c3", "root") as object), sequence: 3 },
    ];
    const recording = Layer.mock(ThreadManagementService.ThreadManagementService)({
      streamStoredEventsFrom: (input) => {
        opened.push(input?.afterSequence ?? 0);
        return replay(events, input?.afterSequence ?? 0);
      },
    });
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      state.failing = true;
      yield* Effect.forkScoped(follow(0));
      yield* TestClock.adjust("30 seconds");
      expect(yield* store.getMeta("follower_seq")).toBe("1");
      expect(yield* store.getMember("c1")).not.toBeNull();
      expect(yield* store.getMember("c3")).toBeNull();
      expect(opened.length).toBeGreaterThanOrEqual(2);
      expect(opened[0]).toBe(0);
      expect(opened.slice(1).every((cursor) => cursor === 1)).toBe(true);
      state.failing = false;
      yield* TestClock.adjust("2 minutes");
      expect(yield* store.getMeta("follower_seq")).toBe("3");
      expect(yield* store.getMember("c3")).toMatchObject({ taskId: "task-c3" });
    }).pipe(Effect.scoped, Effect.provide(Layer.mergeAll(watermarkFailing(state), recording)));
  },
);

it.effect(
  "fails the boot scan when a root's shell cannot be read instead of trusting it live",
  () => {
    const unreadable = Layer.mock(ThreadManagementService.ThreadManagementService)({
      getThreadShell: () =>
        Effect.fail({ _tag: "ProjectionUnavailable", message: "busy" } as never),
      listAppOwnedChildThreadIds: () => Effect.succeed([]),
      getThreadRecords: () => Effect.succeed({ subagents: [] } as never),
    });
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      const failure = yield* bootScan("boot").pipe(Effect.flip);
      expect(failure.message).toContain("busy");
      expect(yield* store.getMode("root")).toMatchObject({ enabled: true, deletedAt: null });
    }).pipe(Effect.provide(Layer.mergeAll(layerWithRoots(["root"]), unreadable)));
  },
);

it.effect(
  "cancels the delegates of a cancelled task's script workers, not only its scripts",
  () => {
    const world = new FakeWorld();
    world.add("root");
    world.child("root", "lead", "task-lead");
    world.add("sw", { parent: "lead", workflowRunId: "child-run" });
    world.threads.get("sw")!.relationship = null;
    world.child("sw", "nested", "task-nested");
    const stopped: Array<string> = [];
    const seen: Array<string> = [];
    rememberCancelRunner((scope, input) => {
      seen.push(`${scope.thread!.threadId}:${input.taskId}`);
      return Effect.succeed({ taskId: input.taskId, status: "cancel_requested" } as never);
    });
    return withProjection([{ id: "sw", payload: { workflowRun: { runId: "child-run" } } }], () =>
      Effect.gen(function* () {
        const jobs = yield* WorkflowsJobStore;
        yield* openJob(jobs, "key", "script-lead", "lead");
        yield* jobs.appendCall("script-lead", "a", { callHash: "a", call: {} });
        yield* jobs.setChild("script-lead", "a", "child-run");
        yield* handleStoredEvent(
          stored(9, "subagent.updated", "root", {
            id: "task-lead",
            threadId: "root",
            childThreadId: "lead",
            origin: "app_owned",
            status: "cancelled",
          }),
        );
        expect(stopped).toEqual(["script-lead"]);
        expect(seen).toEqual(["sw:task-nested"]);
      }).pipe(
        Effect.provide(
          Layer.mergeAll(layerWithRoots(["root"]), world.layer, workflowsLayer, cancelSpy(stopped)),
        ),
        Effect.ensuring(Effect.sync(() => rememberCancelRunner(undefined))),
      ),
    );
  },
);

const failingWorkers = Layer.effect(
  WorkflowsJobStore,
  Effect.gen(function* () {
    const jobs = yield* WorkflowsJobStore;
    return WorkflowsJobStore.of({
      ...jobs,
      workersByCaller: () =>
        Effect.fail(new WorkflowsStoreError({ message: "workersByCaller failed" } as never)),
    });
  }),
).pipe(Layer.provideMerge(workflowsLayer));

it.effect.each([
  ["descendants", "listAppOwnedChildThreadIds:root"],
  ["subagent records", "getThreadRecords:root"],
  ["a child shell", "getThreadShell:kid"],
  ["script workers", null],
] as const)(
  "fails the boot scan when the %s lookup fails instead of skipping members",
  ([, failing]) => {
    const world = new FakeWorld();
    world.add("root");
    world.child("root", "kid", "task-kid");
    if (failing !== null) world.failing.add(failing);
    return Effect.gen(function* () {
      const failure = yield* bootScan("boot").pipe(Effect.flip);
      expect(failure.message).toContain("failed");
    }).pipe(
      Effect.provide(
        Layer.mergeAll(
          layerWithRoots(["root"]),
          world.layer,
          failing === null ? failingWorkers : workflowsLayer,
        ),
      ),
    );
  },
);

it.effect("drains a cascade whose intent committed with the watermark before a crash", () => {
  const world = new FakeWorld();
  world.add("root");
  world.child("root", "lead", "task-lead");
  world.events.push({
    ...(stored(9, "subagent.updated", "root", {
      id: "task-lead",
      threadId: "root",
      childThreadId: "lead",
      origin: "app_owned",
      status: "cancelled",
    }) as object),
    sequence: 9,
  });
  const stopped: Array<string> = [];
  return Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const directory = yield* fileSystem.makeTempDirectoryScoped({ prefix: "fork-orch-cascade-" });
    const filename = path.join(directory, "orchestration.sqlite");
    const jobs = yield* WorkflowsJobStore;
    yield* openJob(jobs, "k-lead", "run-lead", "lead");
    const entered = yield* Deferred.make<void>();
    const crashing = Layer.mock(Workflows)({
      cancel: () => Deferred.succeed(entered, undefined).pipe(Effect.andThen(Effect.never)),
    });
    yield* Effect.gen(function* () {
      const store = yield* OrchStore;
      resetForTests();
      applyMode(yield* store.putMode("root", { enabled: true, source: "owner" }, null));
      const fiber = yield* Effect.forkChild(Effect.scoped(follow(0)));
      yield* Deferred.await(entered);
      yield* Fiber.interrupt(fiber);
      expect(yield* store.getMeta("follower_seq")).toBe("9");
      expect((yield* store.metaWithPrefix("cascade:")).map((row) => row.key)).toEqual([
        "cascade:lead:task-lead",
      ]);
    }).pipe(Effect.provide(Layer.mergeAll(layerFile(filename), world.layer, crashing)));
    yield* Effect.gen(function* () {
      const store = yield* OrchStore;
      resetForTests();
      yield* refreshCache();
      yield* bootScan("boot");
      const drained = yield* Effect.forkChild(
        awaitCancelRunner.pipe(Effect.andThen(drainPendingCascades())),
      );
      yield* Effect.yieldNow;
      expect(stopped).toEqual([]);
      rememberCancelRunner(() => Effect.die("no delegate should be cancelled"));
      yield* Fiber.join(drained);
      expect(stopped).toEqual(["run-lead"]);
      expect(yield* store.metaWithPrefix("cascade:")).toEqual([]);
    }).pipe(
      Effect.provide(Layer.mergeAll(layerFile(filename), world.layer, cancelSpy(stopped))),
      Effect.ensuring(Effect.sync(() => rememberCancelRunner(undefined))),
    );
  }).pipe(Effect.scoped, Effect.provide(Layer.mergeAll(workflowsLayer, NodeServices.layer)));
});

it.effect(
  "retains and retries a worker's failed delegate stop even after its script ends and the worker settles",
  () => {
    const world = new FakeWorld();
    world.add("root");
    world.child("root", "lead", "task-lead");
    world.add("sw");
    world.child("sw", "nested", "task-nested");
    const stopped: Array<string> = [];
    const seen: Array<string> = [];
    let failDelegate = true;
    rememberCancelRunner((scope, input) => {
      if (failDelegate) {
        return Effect.fail({
          _tag: "OrchestratorMcpFailure",
          code: "transient",
          message: "boom",
        } as never);
      }
      seen.push(`${scope.thread!.threadId}:${input.taskId}`);
      return Effect.succeed({ taskId: input.taskId, status: "cancel_requested" } as never);
    });
    return withProjection([{ id: "sw", payload: { workflowRun: { runId: "child-run" } } }], () =>
      Effect.gen(function* () {
        const store = yield* OrchStore;
        const jobs = yield* WorkflowsJobStore;
        yield* openJob(jobs, "k-settled", "script-lead", "lead");
        yield* jobs.appendCall("script-lead", "a", { callHash: "a", call: {} });
        yield* jobs.setChild("script-lead", "a", "child-run");
        yield* handleStoredEvent(
          stored(9, "subagent.updated", "root", {
            id: "task-lead",
            threadId: "root",
            childThreadId: "lead",
            origin: "app_owned",
            status: "cancelled",
          }),
        );
        expect(stopped).toEqual(["script-lead"]);
        expect(seen).toEqual([]);
        const rows = yield* store.metaWithPrefix("cascade:");
        expect(rows.map((row) => row.key)).toEqual(["cascade:lead:task-lead"]);
        const persisted = JSON.parse(rows[0]!.value) as {
          plan?: { actions: Array<{ _tag: string; taskId?: string }> };
        };
        expect(persisted.plan?.actions).toEqual([
          { _tag: "Task", taskId: "task-nested", ownerThreadId: "sw", childThreadId: "nested" },
        ]);
        yield* jobs.appendSettle("script-lead", "a", {
          outcome: { ok: false, reason: "cancelled" },
        });
        yield* jobs.transition("script-lead", ["running"], "ended");
        expect(yield* jobs.openJobsByCallerThread("lead")).toEqual([]);
        expect(yield* jobs.liveWorkersOfRun("script-lead")).toEqual([]);
        failDelegate = false;
        expect(yield* drainPendingCascades()).toBe(0);
        expect(seen).toEqual(["sw:task-nested"]);
        expect(yield* store.metaWithPrefix("cascade:")).toEqual([]);
      }).pipe(
        Effect.provide(
          Layer.mergeAll(layerWithRoots(["root"]), world.layer, workflowsLayer, cancelSpy(stopped)),
        ),
        Effect.ensuring(Effect.sync(() => rememberCancelRunner(undefined))),
      ),
    );
  },
);

it.effect(
  "preserves a delegate action appended to the journal while a script stop is in flight",
  () => {
    const world = new FakeWorld();
    world.add("root");
    world.child("root", "lead", "task-lead");
    world.add("sw");
    world.child("sw", "late", "task-late");
    const stopped: Array<string> = [];
    const seen: Array<string> = [];
    rememberCancelRunner((scope, input) => {
      seen.push(`${scope.thread!.threadId}:${input.taskId}`);
      return Effect.succeed({ taskId: input.taskId, status: "cancel_requested" } as never);
    });
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      const jobs = yield* WorkflowsJobStore;
      yield* openJob(jobs, "k-inflight", "script-lead", "lead");
      const cancelling = Layer.mock(Workflows)({
        cancel: (runId) =>
          Effect.gen(function* () {
            stopped.push(runId);
            yield* recordCascadeIntent(store, {
              ownerThreadId: "root",
              childThreadId: "lead",
              taskId: "task-lead",
              plan: {
                effectiveCeiling: { runtimeMode: "full-access", interactionMode: "default" },
                actions: [
                  {
                    _tag: "Task",
                    taskId: "task-late",
                    ownerThreadId: "sw",
                    childThreadId: "late",
                  },
                ],
              },
            });
          }).pipe(Effect.orDie),
      });
      yield* handleStoredEvent(
        stored(9, "subagent.updated", "root", {
          id: "task-lead",
          threadId: "root",
          childThreadId: "lead",
          origin: "app_owned",
          status: "cancelled",
        }),
      ).pipe(Effect.provide(cancelling));
      expect(stopped).toEqual(["script-lead"]);
      expect(seen).toEqual([]);
      const rows = yield* store.metaWithPrefix("cascade:");
      expect(rows.map((row) => row.key)).toEqual(["cascade:lead:task-lead"]);
      const persisted = JSON.parse(rows[0]!.value) as {
        plan?: { actions: Array<{ _tag: string; taskId?: string }> };
      };
      expect(persisted.plan?.actions).toEqual([
        { _tag: "Task", taskId: "task-late", ownerThreadId: "sw", childThreadId: "late" },
      ]);
      yield* jobs.transition("script-lead", ["running"], "ended");
      expect(yield* drainPendingCascades().pipe(Effect.provide(cancelSpy(stopped)))).toBe(0);
      expect(seen).toEqual(["sw:task-late"]);
      expect(yield* store.metaWithPrefix("cascade:")).toEqual([]);
    }).pipe(
      Effect.provide(Layer.mergeAll(layerWithRoots(["root"]), world.layer, workflowsLayer)),
      Effect.ensuring(Effect.sync(() => rememberCancelRunner(undefined))),
    );
  },
);

it.effect(
  "wakes the cascade pump when an external fiber interrupts a running follower cascade",
  () => {
    const world = new FakeWorld();
    world.add("root");
    world.child("root", "lead", "task-lead");
    const stopped: Array<string> = [];
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      const jobs = yield* WorkflowsJobStore;
      yield* openJob(jobs, "k-ext-int", "script-ext", "lead");
      const entered = yield* Deferred.make<void>();
      const finished = yield* Deferred.make<void>();
      let first = true;
      const workflows = Layer.mock(Workflows)({
        cancel: (runId) => {
          if (first) {
            first = false;
            return Deferred.succeed(entered, undefined).pipe(Effect.andThen(Effect.never));
          }
          stopped.push(runId);
          return Deferred.succeed(finished, undefined).pipe(Effect.asVoid);
        },
      });
      const pump = yield* Effect.forkChild(pumpCascades().pipe(Effect.provide(workflows)));
      yield* Effect.yieldNow;
      const follower = yield* Effect.forkChild(
        handleStoredEvent(
          stored(9, "subagent.updated", "root", {
            id: "task-lead",
            threadId: "root",
            childThreadId: "lead",
            origin: "app_owned",
            status: "cancelled",
          }),
        ).pipe(Effect.provide(workflows)),
      );
      yield* Deferred.await(entered);
      yield* Fiber.interrupt(follower);
      yield* Deferred.await(finished);
      yield* Effect.yieldNow;
      expect(stopped).toEqual(["script-ext"]);
      expect(yield* store.metaWithPrefix("cascade:")).toEqual([]);
      yield* Fiber.interrupt(pump);
    }).pipe(
      Effect.provide(Layer.mergeAll(layerWithRoots(["root"]), world.layer, workflowsLayer)),
      Effect.ensuring(Effect.sync(() => rememberCancelRunner(undefined))),
    );
  },
);

it.effect("reconciles a worker's queued steer when the follower sees its thread change", () => {
  const projection = {
    deleted: false,
    runStatus: "queued" as string,
    reads: [] as Array<string>,
  };
  const threads = Layer.mock(ThreadManagementService.ThreadManagementService)({
    getThreadShell: (id) =>
      Effect.succeed(projection.deleted ? null : ({ id, deletedAt: null } as never)),
    getThreadRecords: (id, fields, filter) =>
      Effect.sync(() => {
        projection.reads.push(`${id}:${fields.join(",")}`);
        return {
          messages: (filter?.messageIds ?? []).map((messageId) => ({
            id: messageId,
            runId: "followup-run",
          })),
          runs: [{ id: "followup-run", status: projection.runStatus }],
        };
      }) as never,
  });
  return Effect.gen(function* () {
    const jobs = yield* WorkflowsJobStore;
    for (const seq of [1, 2]) {
      yield* jobs.insertSteer({
        runId: "script-steer",
        callName: "worker~1",
        attemptIndex: 0,
        childRunId: "child-run",
        childThreadId: seq === 1 ? "worker-steer" : "worker-gone",
        targetRunId: "turn-1",
        text: "steer",
        by: "owner",
        seq,
      });
      yield* jobs.updateSteer("script-steer", seq, { state: "queued" });
    }
    yield* reconcileSteersOnBoot(() => Effect.succeed(true));
    expect((yield* jobs.listSteers("script-steer")).map((row) => row.state)).toEqual([
      "queued",
      "queued",
    ]);
    projection.reads.length = 0;
    projection.runStatus = "running";
    yield* handleStoredEvent(stored(20, "run.updated", "unrelated"));
    yield* handleStoredEvent(stored(21, "node.updated", "worker-steer"));
    expect(projection.reads).toEqual([]);
    yield* handleStoredEvent(stored(22, "run.updated", "worker-steer"));
    expect(yield* jobs.getSteer("script-steer", 1)).toMatchObject({
      state: "started_followup",
      landedRunId: "followup-run",
    });
    projection.deleted = true;
    yield* handleStoredEvent(stored(23, "thread.deleted", "worker-gone"));
    expect(yield* jobs.getSteer("script-steer", 2)).toMatchObject({
      state: "rejected",
      error: "the worker thread was deleted",
    });
    projection.reads.length = 0;
    yield* handleStoredEvent(stored(24, "run.updated", "worker-steer"));
    expect(projection.reads).toEqual([]);
  }).pipe(Effect.provide(Layer.mergeAll(layerWithRoots([]), threads, workflowsLayer)));
});

const achatRevoked = Bus.subscribe.pipe(
  Effect.flatMap((feed) =>
    feed.pipe(
      Stream.filter((event) => event.type === "achat_revoked"),
      Stream.take(1),
      Stream.runCollect,
    ),
  ),
  Effect.scoped,
  Effect.forkChild({ startImmediately: true }),
);

const bindWithPendingNote = Effect.gen(function* () {
  const store = yield* OrchStore;
  const bound = yield* store.putAChatBinding({
    rootThreadId: "root",
    identity: "@umcode/main",
    listenerEnabled: true,
    storageHosts: [],
    boundBySession: "session-1",
    expectedRevision: 0,
  });
  yield* store.enqueueOutbox({
    commandId: "cmd-achat",
    messageId: "msg-achat",
    threadId: "root",
    kind: "achat",
    dedupeKey: "achat:@umcode/main:b1",
    text: "[a-chat] note",
    createdBy: "agent",
    bindingRevision: bound.revision,
  });
  return bound;
});

it.effect("switching a root off revokes its a-chat binding and pending notes", () => {
  const world = new FakeWorld();
  world.add("root");
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* bindWithPendingNote;
    yield* refreshCache();
    expect(activeBindingOf("root")).toEqual({ identity: "@umcode/main", revision: 1 });
    const feed = yield* achatRevoked;
    applyMode(yield* store.putMode("root", { enabled: false, source: "owner" }, null));
    expect([...(yield* Fiber.join(feed))]).toEqual([
      { type: "achat_revoked", rootThreadId: "root", revision: 2, reason: "mode_disabled" },
    ]);
    expect(yield* store.getAChatBinding("root")).toMatchObject({
      listenerEnabled: false,
      revision: 2,
    });
    expect(yield* store.getOutbox("cmd-achat")).toMatchObject({
      state: "abandoned",
      lastError: "binding changed",
    });
    expect(activeBindingOf("root")).toBeUndefined();
    yield* refreshCache();
    expect(activeBindingOf("root")).toBeUndefined();
  }).pipe(Effect.provide(Layer.mergeAll(layerWithRoots(["root"]), world.layer)));
});

it.effect("deleting a root removes its a-chat binding and abandons its pending notes", () => {
  const world = new FakeWorld();
  world.add("root");
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* bindWithPendingNote;
    const feed = yield* achatRevoked;
    yield* handleStoredEvent({
      sequence: 2,
      commandId: null,
      event: {
        type: "thread.deleted",
        threadId: "root",
        occurredAt: DateTime.makeUnsafe("2026-01-02T00:00:00.000Z"),
      },
    } as never);
    expect([...(yield* Fiber.join(feed))]).toEqual([
      { type: "achat_revoked", rootThreadId: "root", revision: 2, reason: "thread_deleted" },
    ]);
    expect(yield* store.getAChatBinding("root")).toBeNull();
    expect(yield* store.getOutbox("cmd-achat")).toMatchObject({
      state: "abandoned",
      lastError: "binding changed",
    });
    expect(activeBindingOf("root")).toBeUndefined();
  }).pipe(Effect.provide(Layer.mergeAll(layerWithRoots(["root"]), world.layer)));
});

it.effect("root deletion acquires the thread lock and boot sweep skips live bindings", () => {
  const world = new FakeWorld();
  world.add("root");
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* bindWithPendingNote;
    yield* revokeDeletedRootAChat("root");
    expect(yield* store.getAChatBinding("root")).not.toBeNull();

    const entered = yield* Deferred.make<void>();
    const release = yield* Deferred.make<void>();
    const holder = yield* store
      .withThreadLock(
        "root",
        Deferred.succeed(entered, undefined).pipe(Effect.andThen(Deferred.await(release))),
      )
      .pipe(Effect.forkChild);
    yield* Deferred.await(entered);

    const deletion = yield* handleStoredEvent({
      sequence: 2,
      commandId: null,
      event: {
        type: "thread.deleted",
        threadId: "root",
        occurredAt: DateTime.makeUnsafe("2026-01-02T00:00:00.000Z"),
      },
    } as never).pipe(Effect.forkChild);
    yield* Effect.yieldNow;
    yield* Effect.yieldNow;
    expect(yield* store.getAChatBinding("root")).not.toBeNull();

    yield* Deferred.succeed(release, undefined);
    yield* Fiber.join(holder);
    yield* Fiber.join(deletion);
    expect(yield* store.getAChatBinding("root")).toBeNull();
  }).pipe(Effect.provide(Layer.mergeAll(layerWithRoots(["root"]), world.layer)));
});

it.effect(
  "root deletion takes thread lock before plan lock, archives active plan, abandons decision outbox, and does not deadlock with plan writes",
  () => {
    const world = new FakeWorld();
    world.add("root");
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.plans.init({
        planId: "plan_mem_del",
        rootThreadId: "root",
        title: "Plan",
        createdBy: "root",
      });
      yield* store.enqueueOutbox({
        commandId: "cmd-plan-mem",
        messageId: "msg-plan-mem",
        threadId: "root",
        kind: "plan_decision",
        dedupeKey: "plan_decision:plan_mem_del:D1:2:root",
        subjectId: "plan_mem_del/D1",
        fromRevision: 2,
        text: "Owner answered",
        createdBy: "user",
      });

      const enteredPlan = yield* Deferred.make<void>();
      const releasePlan = yield* Deferred.make<void>();
      const planWriter = yield* store
        .withPlanLock(
          "root",
          Deferred.succeed(enteredPlan, undefined).pipe(
            Effect.andThen(Deferred.await(releasePlan)),
            Effect.andThen(
              store.transaction(
                store.plans.addNode("plan_mem_del", {
                  nodeId: "lane-a",
                  title: "Lane A",
                  kind: "lane",
                }),
              ),
            ),
          ),
        )
        .pipe(Effect.forkChild);
      yield* Deferred.await(enteredPlan);

      const deletion = yield* handleStoredEvent({
        sequence: 2,
        commandId: null,
        event: {
          type: "thread.deleted",
          threadId: "root",
          occurredAt: DateTime.makeUnsafe("2026-01-02T00:00:00.000Z"),
        },
      } as never).pipe(Effect.forkChild);
      yield* Effect.yieldNow;
      yield* Effect.yieldNow;
      expect((yield* store.plans.getActive("root"))?.planId).toBe("plan_mem_del");

      yield* Deferred.succeed(releasePlan, undefined);
      yield* Fiber.join(planWriter);
      yield* Fiber.join(deletion);

      expect(yield* store.plans.getActive("root")).toBeNull();
      expect(yield* store.plans.get("plan_mem_del")).toMatchObject({
        state: "archived",
        archiveReason: "root_deleted",
      });
      expect(yield* store.plans.getNode("plan_mem_del", "lane-a")).not.toBeNull();
      expect(yield* store.getOutbox("cmd-plan-mem")).toMatchObject({
        state: "abandoned",
        lastError: "root deleted",
      });
    }).pipe(Effect.provide(Layer.mergeAll(layerWithRoots(["root"]), world.layer)));
  },
);

it.effect("bootScan rootIsLive archives active plan under thread then plan lock", () => {
  const fake = new FakeWorld();
  fake.add("root", { deleted: true });
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* store.plans.init({
      planId: "plan_boot_del",
      rootThreadId: "root",
      title: "Boot Plan",
      createdBy: "root",
    });
    yield* store.enqueueOutbox({
      commandId: "cmd-boot-plan",
      messageId: "msg-boot-plan",
      threadId: "root",
      kind: "plan_decision",
      dedupeKey: "plan_decision:plan_boot_del:D1:2:root",
      subjectId: "plan_boot_del/D1",
      fromRevision: 2,
      text: "Answered",
      createdBy: "user",
    });
    yield* bootScan("boot");
    expect(yield* store.plans.getActive("root")).toBeNull();
    expect(yield* store.plans.get("plan_boot_del")).toMatchObject({
      state: "archived",
      archiveReason: "root_deleted",
    });
    expect(yield* store.getOutbox("cmd-boot-plan")).toMatchObject({
      state: "abandoned",
      lastError: "root deleted",
    });
  }).pipe(Effect.provide(Layer.mergeAll(layerWithRoots(["root"]), fake.layer)));
});

it.effect(
  "publishes ops plan on durable child thread end and member deletion, never on run.updated",
  () => {
    const world = new FakeWorld();
    world.add("root");
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* handleStoredEvent(created("c1", "root"));
      yield* handleStoredEvent(created("c2", "root"));
      yield* store.plans.init({
        planId: "plan_ops_pub",
        rootThreadId: "root",
        title: "Plan Ops",
        createdBy: "root",
      });

      const runFeed = yield* collectBus(2);
      yield* handleStoredEvent(stored(10, "run.updated", "c1"));
      yield* flushTreePings;
      const runEvents = [...(yield* Fiber.join(runFeed))];
      expect(
        runEvents.some((event) => event.type === "ops" && event.sections.includes("plan")),
      ).toBe(false);

      const termFeed = yield* collectBus(3);
      yield* handleStoredEvent(
        stored(11, "subagent.updated", "root", {
          id: "task-c1",
          threadId: "root",
          childThreadId: "c1",
          origin: "app_owned",
          status: "completed",
        }),
      );
      const termEvents = [...(yield* Fiber.join(termFeed))];
      expect(
        termEvents.some(
          (event) =>
            event.type === "ops" &&
            event.rootThreadId === "root" &&
            event.sections.includes("plan"),
        ),
      ).toBe(true);

      const delFeed = yield* collectBus(4);
      yield* handleStoredEvent({
        sequence: 12,
        commandId: null,
        event: {
          type: "thread.deleted",
          threadId: "c2",
          occurredAt: DateTime.makeUnsafe("2026-01-03T00:00:00.000Z"),
        },
      } as never);
      const delEvents = [...(yield* Fiber.join(delFeed))];
      expect(
        delEvents.some(
          (event) =>
            event.type === "ops" &&
            event.rootThreadId === "root" &&
            event.sections.includes("plan"),
        ),
      ).toBe(true);
    }).pipe(Effect.provide(Layer.mergeAll(layerWithRoots(["root"]), world.layer)));
  },
);

it.effect(
  "notifies plan metadata listener on thread.metadata-updated for bound running plan threads",
  () => {
    const world = new FakeWorld();
    world.add("root");
    const seen: Array<PlanMetadataUpdate> = [];
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* Effect.acquireRelease(
        Effect.sync(() => {
          setPlanMetadataListener((update) => Effect.sync(() => void seen.push(update)));
        }),
        () => Effect.sync(() => setPlanMetadataListener(null)),
      );
      yield* store.plans.init({
        planId: "plan_meta_hook",
        rootThreadId: "root",
        title: "Meta Plan",
        createdBy: "root",
        nodes: [{ nodeId: "lane-1", title: "Lane 1", kind: "lane", ownedFiles: ["src/a.ts"] }],
      });
      yield* store.plans.claimNode("plan_meta_hook", "lane-1", {
        launchAttemptId: "la_meta1",
        dispatchCommandId: "cmd-meta-1",
        clientRequestAlias: null,
        claimRootHead: null,
      });
      yield* store.plans.bindNodeExecution("plan_meta_hook", "lane-1", {
        launchAttemptId: "la_meta1",
        threadId: "child-plan",
        taskId: "task-plan",
      });

      yield* handleStoredEvent(
        stored(20, "thread.metadata-updated", "unrelated-thread", {
          worktreePath: "/tmp/unrelated",
        }),
      );
      expect(seen).toEqual([]);

      yield* handleStoredEvent(
        stored(21, "thread.metadata-updated", "child-plan", {
          worktreePath: "/tmp/worktree-lane-1",
        }),
      );
      expect(seen).toEqual([
        {
          rootThreadId: "root",
          planId: "plan_meta_hook",
          nodeId: "lane-1",
          threadId: "child-plan",
          worktreePath: "/tmp/worktree-lane-1",
        },
      ]);
    }).pipe(Effect.scoped, Effect.provide(Layer.mergeAll(layerWithRoots(["root"]), world.layer)));
  },
);

it.effect("reopens an ended member when a follow-up task starts on its thread", () => {
  const world = new FakeWorld();
  world.add("root");
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* store.reserve(
      {
        id: "res",
        rootThreadId: "root",
        parentThreadId: "root",
        kind: "local_delegate",
        requestKey: "command:mcp:ns:delegate-task:k",
        requestNamespace: "ns",
        clientRequestId: "k",
        roleSlug: "reviewer",
        roleSource: "orch_delegate",
        reviewSubject: "pr-1",
      },
      5,
    );
    yield* handleStoredEvent(created("c1", "root", "command:mcp:ns:delegate-task:k"));
    expect(yield* store.getMember("c1")).toMatchObject({
      taskId: "task-c1",
      reviewSubject: "pr-1",
      roleSlug: "reviewer",
    });
    yield* handleStoredEvent(
      stored(5, "subagent.updated", "root", {
        id: "task-c1",
        threadId: "root",
        childThreadId: "c1",
        origin: "app_owned",
        status: "completed",
      }),
    );
    expect((yield* store.getMember("c1"))?.endedAt).not.toBeNull();
    expect(yield* store.activeCount("root")).toBe(0);

    yield* handleStoredEvent(
      stored(6, "subagent.updated", "root", {
        id: "task-c1",
        threadId: "root",
        childThreadId: "c1",
        origin: "app_owned",
        status: "running",
      }),
    );
    expect((yield* store.getMember("c1"))?.endedAt).not.toBeNull();

    yield* handleStoredEvent(
      stored(7, "subagent.updated", "root", {
        id: "task-c1-r2",
        threadId: "root",
        childThreadId: "c1",
        origin: "app_owned",
        status: "running",
      }),
    );
    expect(yield* store.getMember("c1")).toMatchObject({
      taskId: "task-c1-r2",
      endedAt: null,
      reviewSubject: "pr-1",
      roleSlug: "reviewer",
    });
    expect(yield* store.activeCount("root")).toBe(1);
    expect((yield* store.memberByTask("task-c1-r2"))?.threadId).toBe("c1");
    expect(yield* store.memberByTask("task-c1")).toBeNull();

    yield* handleStoredEvent(
      stored(8, "subagent.updated", "root", {
        id: "task-c1-r2",
        threadId: "root",
        childThreadId: "c1",
        origin: "app_owned",
        status: "completed",
      }),
    );
    expect((yield* store.getMember("c1"))?.endedAt).not.toBeNull();
    expect(yield* store.activeCount("root")).toBe(0);
  }).pipe(Effect.provide(Layer.mergeAll(layerWithRoots(["root"]), world.layer)));
});

it.effect(
  "counts a re-check toward the tree limit and leaves other parents' children alone",
  () => {
    const world = new FakeWorld();
    world.add("root");
    world.add("other", { parent: "root" });
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      applyMode(yield* store.putMode("root", { enabled: true, maxActive: 1, source: "owner" }, 1));
      yield* handleStoredEvent(created("c1", "root"));
      yield* store.markEnded("c1", "2026-01-01T00:00:00.000Z");
      yield* handleStoredEvent(
        stored(9, "subagent.updated", "other", {
          id: "task-c1-r2",
          threadId: "other",
          childThreadId: "c1",
          origin: "app_owned",
          status: "running",
        }),
      );
      expect((yield* store.getMember("c1"))?.endedAt).not.toBeNull();
      yield* handleStoredEvent(
        stored(10, "subagent.updated", "root", {
          id: "task-c1-r2",
          threadId: "root",
          childThreadId: "c1",
          origin: "app_owned",
          status: "running",
        }),
      );
      const refused = yield* store.reserve(
        {
          id: "extra",
          rootThreadId: "root",
          parentThreadId: "root",
          kind: "local_delegate",
          requestKey: "k-extra",
          requestNamespace: "ns",
          clientRequestId: "k-extra",
        },
        1,
      );
      expect(refused).toBe("full");
    }).pipe(Effect.provide(Layer.mergeAll(layerWithRoots(["root"]), world.layer)));
  },
);

const subagentUpdate = (sequence: number, id: string, status: string) =>
  stored(sequence, "subagent.updated", "root", {
    id,
    threadId: "root",
    childThreadId: "c1",
    origin: "app_owned",
    status,
  });

it.effect("keeps a re-check round active when round 1's terminal event arrives late", () => {
  const world = new FakeWorld();
  world.add("root");
  world.child("root", "c1", "task-c1");
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* handleStoredEvent(created("c1", "root"));
    yield* handleStoredEvent(subagentUpdate(5, "task-c1", "completed"));
    world.threads.get("root")!.tasks.find((task) => task.id === "task-c1")!.status = "completed";
    world.threads
      .get("root")!
      .tasks.push({ id: "task-c1-r2", childThreadId: "c1", status: "running" });
    yield* handleStoredEvent(subagentUpdate(6, "task-c1-r2", "running"));
    expect(yield* store.getMember("c1")).toMatchObject({ taskId: "task-c1-r2", endedAt: null });

    yield* handleStoredEvent(subagentUpdate(7, "task-c1", "completed"));
    expect(yield* store.getMember("c1")).toMatchObject({ taskId: "task-c1-r2", endedAt: null });
    expect(yield* store.activeCount("root")).toBe(1);

    yield* handleStoredEvent(subagentUpdate(8, "task-c1", "running"));
    expect((yield* store.getMember("c1"))?.taskId).toBe("task-c1-r2");

    world.threads.get("root")!.tasks.find((task) => task.id === "task-c1-r2")!.status = "completed";
    yield* handleStoredEvent(subagentUpdate(9, "task-c1-r2", "completed"));
    expect((yield* store.getMember("c1"))?.endedAt).not.toBeNull();
  }).pipe(Effect.provide(Layer.mergeAll(layerWithRoots(["root"]), world.layer)));
});

it.effect("ends a member when a newer round finishes before its running event arrives", () => {
  const world = new FakeWorld();
  world.add("root");
  world.child("root", "c1", "task-c1");
  world.threads.get("root")!.tasks[0]!.status = "completed";
  world.threads
    .get("root")!
    .tasks.push({ id: "task-c1-r2", childThreadId: "c1", status: "completed" });
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* handleStoredEvent(created("c1", "root"));
    yield* handleStoredEvent(subagentUpdate(5, "task-c1", "completed"));
    yield* handleStoredEvent(subagentUpdate(6, "task-c1-r2", "completed"));
    expect((yield* store.getMember("c1"))?.endedAt).not.toBeNull();
  }).pipe(Effect.provide(Layer.mergeAll(layerWithRoots(["root"]), world.layer)));
});

it.effect("boot scan keeps the follow-up task a reviewer is on instead of the forked one", () => {
  const world = new FakeWorld();
  world.add("root");
  world.child("root", "c1", "task-c1", { forkedFromNode: "task-c1" });
  world.threads.get("root")!.tasks[0]!.status = "completed";
  world.threads
    .get("root")!
    .tasks.push({ id: "task-c1-r2", childThreadId: "c1", status: "running" });
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* store.upsertMember({
      threadId: "c1",
      rootThreadId: "root",
      parentThreadId: "root",
      depth: 1,
      kind: "subagent",
      taskId: "task-c1-r2",
      source: "follower",
    });
    yield* bootScan("boot");
    expect(yield* store.getMember("c1")).toMatchObject({ taskId: "task-c1-r2", endedAt: null });
    expect(yield* store.activeCount("root")).toBe(1);

    world.threads.get("root")!.tasks.find((task) => task.id === "task-c1-r2")!.status = "completed";
    yield* bootScan("boot");
    expect(yield* store.getMember("c1")).toMatchObject({ taskId: "task-c1-r2" });
    expect((yield* store.getMember("c1"))?.endedAt).not.toBeNull();
  }).pipe(Effect.provide(Layer.mergeAll(layerWithRoots(["root"]), world.layer)));
});

it.effect(
  "propagates projection read failures instead of letting a stale event end round 2",
  () => {
    const world = new FakeWorld();
    world.add("root");
    world.child("root", "c1", "task-c1");
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* handleStoredEvent(created("c1", "root"));
      yield* handleStoredEvent(subagentUpdate(5, "task-c1", "completed"));
      world.threads.get("root")!.tasks.find((task) => task.id === "task-c1")!.status = "completed";
      world.threads
        .get("root")!
        .tasks.push({ id: "task-c1-r2", childThreadId: "c1", status: "running" });
      yield* handleStoredEvent(subagentUpdate(6, "task-c1-r2", "running"));
      expect(yield* store.getMember("c1")).toMatchObject({ taskId: "task-c1-r2", endedAt: null });

      world.failing.add("getThreadRecords:root");
      const err = yield* handleStoredEvent(subagentUpdate(7, "task-c1", "completed")).pipe(
        Effect.flip,
      );
      expect(err._tag).toBe("OrchStoreError");
      expect(yield* store.getMember("c1")).toMatchObject({ taskId: "task-c1-r2", endedAt: null });
    }).pipe(Effect.provide(Layer.mergeAll(layerWithRoots(["root"]), world.layer)));
  },
);

const askedBy = (
  store: OrchStore["Service"],
  id: string,
  asker: string,
  target: string,
  blocking: boolean,
) =>
  store.questions.ask({
    questionId: id,
    rootThreadId: "root",
    askerThreadId: asker,
    askerTaskId: null,
    askerRunId: null,
    askerDepth: 1,
    targetThreadId: target,
    question: `question ${id}`,
    context: null,
    options: [],
    blocking,
    requestNamespace: `provider:${asker}`,
    clientRequestId: undefined,
    noteText: "note",
  });

it.effect(
  "settling closes only the child's non-blocking questions and cancelling closes all",
  () => {
    const world = new FakeWorld();
    world.add("root");
    const update = (sequence: number, status: string) =>
      stored(sequence, "subagent.updated", "root", {
        id: "task-c1",
        threadId: "root",
        childThreadId: "c1",
        origin: "app_owned",
        status,
      });
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* handleStoredEvent(created("c1", "root"));
      yield* askedBy(store, "q-quiet", "c1", "root", false);
      yield* askedBy(store, "q-block", "c1", "root", true);
      yield* handleStoredEvent(update(5, "completed"));
      expect(yield* store.questions.get("q-quiet")).toMatchObject({
        status: "cancelled",
        closeReason: "asker settled",
      });
      expect(yield* store.questions.get("q-block")).toMatchObject({ status: "open" });
      yield* handleStoredEvent(update(6, "cancelled"));
      expect(yield* store.questions.get("q-block")).toMatchObject({
        status: "cancelled",
        closeReason: "asker cancelled",
      });
    }).pipe(Effect.provide(Layer.mergeAll(layerWithRoots(["root"]), world.layer)));
  },
);

it.effect("a deleted asker's questions close and a deleted target's move up", () => {
  const world = new FakeWorld();
  world.add("root");
  world.child("root", "c1", "task-c1");
  world.child("c1", "c2", "task-c2");
  const deleted = (sequence: number, threadId: string) =>
    ({
      sequence,
      commandId: null,
      event: {
        type: "thread.deleted",
        threadId,
        occurredAt: DateTime.makeUnsafe("2026-01-03T00:00:00.000Z"),
      },
    }) as never;
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* handleStoredEvent(created("c1", "root"));
    yield* handleStoredEvent(created("c2", "c1"));
    yield* askedBy(store, "q-from-c1", "c1", "root", true);
    yield* askedBy(store, "q-to-c1", "c2", "c1", true);
    world.threads.get("c1")!.deleted = true;
    yield* handleStoredEvent(deleted(7, "c1"));
    expect(yield* store.questions.get("q-from-c1")).toMatchObject({
      status: "cancelled",
      closeReason: "thread deleted",
    });
    expect(yield* store.questions.get("q-to-c1")).toMatchObject({
      status: "open",
      targetThreadId: "root",
    });
  }).pipe(Effect.provide(Layer.mergeAll(layerWithRoots(["root"]), world.layer)));
});

const reserveRole = (requestKey: string, roleSlug: string | null) =>
  reserveSlot({
    rootThreadId: "root",
    parentThreadId: "root",
    kind: "local_delegate",
    requestKey,
    requestNamespace: "ns",
    clientRequestId: requestKey,
    roleSlug,
    roleSource: roleSlug === null ? null : "delegate_role",
    routeJson: null,
    reviewSubject: null,
  });

it.effect(
  "keeps an existing role-less worker role-less while a sibling's lead reservation is live",
  () => {
    const world = new FakeWorld();
    world.add("root");
    world.child("root", "plain", "task-plain");
    return Effect.gen(function* () {
      yield* resolveMembership("plain");
      yield* reserveRole("command:lead", "lead");
      yield* resolveMembership("plain");
      expect(membershipOf("plain")?.roleSlug).toBeNull();
      expect(agentPolicyOf("plain")?.kind).toBe("worker");
      expect(effectiveCanDelegate("plain")).toBe(false);
    }).pipe(Effect.provide(Layer.mergeAll(layerWithRoots(["root"]), world.layer)));
  },
);

it.effect("clears a cached role that the stored member no longer carries", () => {
  const world = new FakeWorld();
  world.add("root");
  world.child("root", "kid", "task-kid");
  return Effect.gen(function* () {
    yield* resolveMembership("kid");
    setMemberRole("kid", "lead");
    expect(membershipOf("kid")?.roleSlug).toBe("lead");
    yield* resolveMembership("kid");
    expect(membershipOf("kid")?.roleSlug).toBeNull();
  }).pipe(Effect.provide(Layer.mergeAll(layerWithRoots(["root"]), world.layer)));
});

it.effect("reads persisted roles when the cache loads, before any background refresh", () => {
  const world = new FakeWorld();
  world.add("root");
  world.child("root", "boss", "task-boss");
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* store.upsertMember({
      threadId: "boss",
      rootThreadId: "root",
      parentThreadId: "root",
      depth: 1,
      kind: "subagent",
      roleSlug: "lead",
      roleSource: "orch_delegate",
      source: "delegate",
    });
    const lead = (yield* store.listRoles()).find((role) => role.slug === "lead")!;
    yield* store.putRole({ ...lead, canDelegate: false }, lead.revision);
    resetRolesSnapshotForTests();
    expect(roleRow("lead")?.canDelegate).toBe(true);
    yield* refreshCache();
    expect(agentPolicyOf("boss")?.kind).toBe("worker");
    expect(effectiveCanDelegate("boss")).toBe(false);
  }).pipe(Effect.provide(Layer.mergeAll(layerWithRoots(["root"]), world.layer)));
});

it.effect(
  "preserves a resumed child's newer task_id and ended_at across resolveMembership, fallback flushes, and replayed thread.created",
  () => {
    const world = new FakeWorld();
    world.add("root");
    world.child("root", "c1", "task-1", { forkedFromNode: "task-1" });
    return withProjection(
      [
        { id: "root", payload: { lineage: { parentThreadId: null, relationshipToParent: null } } },
        { id: "c1", payload: sub("root", "task-1") },
      ],
      () =>
        Effect.gen(function* () {
          const store = yield* OrchStore;
          yield* handleStoredEvent({
            sequence: 1,
            commandId: null,
            event: {
              type: "thread.created",
              occurredAt: DateTime.makeUnsafe("2026-01-01T00:00:00.000Z"),
              payload: { id: "c1", ...sub("root", "task-1") },
            },
          } as never);
          expect(yield* store.getMember("c1")).toMatchObject({ taskId: "task-1", endedAt: null });

          world.threads.get("root")!.tasks[0]!.status = "completed";
          yield* handleStoredEvent(
            stored(2, "subagent.updated", "root", {
              id: "task-1",
              threadId: "root",
              childThreadId: "c1",
              origin: "app_owned",
              status: "completed",
            }),
          );
          expect((yield* store.getMember("c1"))?.endedAt).not.toBeNull();

          world.threads
            .get("root")!
            .tasks.push({ id: "task-2", childThreadId: "c1", status: "running" });
          yield* handleStoredEvent(
            stored(3, "subagent.updated", "root", {
              id: "task-2",
              threadId: "root",
              childThreadId: "c1",
              origin: "app_owned",
              status: "running",
            }),
          );
          expect(yield* store.getMember("c1")).toMatchObject({ taskId: "task-2", endedAt: null });

          yield* resolveMembership("c1");
          resetForTests();
          putRoot("root", rootMode);
          expect(membershipOf("c1")).toMatchObject({ rootThreadId: "root", depth: 1 });
          yield* flushFallbackUpserts();
          yield* handleStoredEvent({
            sequence: 4,
            commandId: null,
            event: {
              type: "thread.created",
              occurredAt: DateTime.makeUnsafe("2026-01-01T00:00:00.000Z"),
              payload: { id: "c1", ...sub("root", "task-1") },
            },
          } as never);
          expect(yield* store.getMember("c1")).toMatchObject({ taskId: "task-2", endedAt: null });

          world.threads.get("root")!.tasks[1]!.status = "completed";
          yield* handleStoredEvent(
            stored(5, "subagent.updated", "root", {
              id: "task-2",
              threadId: "root",
              childThreadId: "c1",
              origin: "app_owned",
              status: "completed",
            }),
          );
          const completedEndedAt = (yield* store.getMember("c1"))?.endedAt;
          expect(completedEndedAt).not.toBeNull();

          yield* resolveMembership("c1");
          resetForTests();
          putRoot("root", rootMode);
          expect(membershipOf("c1")).toMatchObject({ rootThreadId: "root", depth: 1 });
          yield* flushFallbackUpserts();
          expect(yield* store.getMember("c1")).toMatchObject({
            taskId: "task-2",
            endedAt: completedEndedAt,
          });
        }).pipe(Effect.provide(Layer.mergeAll(layerWithRoots(["root"]), world.layer))),
    );
  },
);

it.effect(
  "bootScan self-heals clobbered task_ids from latest subagent and preserves newer task_id when subagent records are missing",
  () => {
    const world = new FakeWorld();
    world.add("root");
    world.child("root", "c-run", "task-run-1", { forkedFromNode: "task-run-1" });
    world.threads.get("root")!.tasks[0]!.status = "completed";
    world.threads
      .get("root")!
      .tasks.push({ id: "task-run-2", childThreadId: "c-run", status: "running" });

    world.child("root", "c-done", "task-done-1", { forkedFromNode: "task-done-1" });
    world.threads.get("root")!.tasks.find((t) => t.id === "task-done-1")!.status = "completed";
    world.threads
      .get("root")!
      .tasks.push({ id: "task-done-2", childThreadId: "c-done", status: "completed" });

    world.add("c-missing", { parent: "root", forkedFromNode: "task-missing-1" });

    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.upsertMember({
        threadId: "c-run",
        rootThreadId: "root",
        parentThreadId: "root",
        depth: 1,
        kind: "subagent",
        taskId: "task-run-1",
        source: "delegate",
      });
      yield* store.upsertMember({
        threadId: "c-done",
        rootThreadId: "root",
        parentThreadId: "root",
        depth: 1,
        kind: "subagent",
        taskId: "task-done-1",
        source: "delegate",
      });
      yield* store.upsertMember({
        threadId: "c-missing",
        rootThreadId: "root",
        parentThreadId: "root",
        depth: 1,
        kind: "subagent",
        taskId: "task-missing-2",
        source: "follower",
      });
      yield* store.markEnded("c-missing", "2026-01-02T00:00:00.000Z");

      yield* bootScan("boot");

      expect(yield* store.getMember("c-run")).toMatchObject({
        taskId: "task-run-2",
        endedAt: null,
      });
      const doneMember = yield* store.getMember("c-done");
      expect(doneMember?.taskId).toBe("task-done-2");
      expect(doneMember?.endedAt).not.toBeNull();
      expect(yield* store.getMember("c-missing")).toMatchObject({
        taskId: "task-missing-2",
        endedAt: "2026-01-02T00:00:00.000Z",
      });
    }).pipe(Effect.provide(Layer.mergeAll(layerWithRoots(["root"]), world.layer)));
  },
);

it.effect(
  "scanRoot does not clobber a newer task recorded concurrently after subagent snapshot",
  () => {
    const world = new FakeWorld();
    world.add("root");
    world.child("root", "c1", "task-1", { forkedFromNode: "task-1" });
    world.threads.get("root")!.tasks[0]!.status = "completed";
    world.threads.get("root")!.tasks[0]!.startedAt = "2026-01-01T00:00:00.000Z";
    let interleaved = false;
    const baseLayer = world.layer;
    const racingLayer = Layer.effect(
      ThreadManagementService.ThreadManagementService,
      Effect.gen(function* () {
        const base = yield* ThreadManagementService.ThreadManagementService;
        const store = yield* OrchStore;
        return {
          ...base,
          getThreadShell: (id) =>
            Effect.gen(function* () {
              if (id === "c1" && !interleaved) {
                interleaved = true;
                world.threads.get("root")!.tasks.push({
                  id: "task-2",
                  childThreadId: "c1",
                  status: "running",
                  startedAt: "2026-01-01T00:01:00.000Z",
                });
                yield* store
                  .upsertMember({
                    threadId: "c1",
                    rootThreadId: "root",
                    parentThreadId: "root",
                    depth: 1,
                    kind: "subagent",
                    taskId: "task-2",
                    source: "follower",
                  })
                  .pipe(Effect.orDie);
              }
              return yield* base.getThreadShell(id);
            }),
        };
      }),
    );
    const fullLayer = racingLayer.pipe(
      Layer.provideMerge(Layer.mergeAll(layerWithRoots(["root"]), baseLayer)),
    );
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.upsertMember({
        threadId: "c1",
        rootThreadId: "root",
        parentThreadId: "root",
        depth: 1,
        kind: "subagent",
        taskId: "task-1",
        source: "delegate",
      });
      yield* bootScan("boot");
      expect(interleaved).toBe(true);
      expect(yield* store.getMember("c1")).toMatchObject({
        taskId: "task-2",
        endedAt: null,
      });
    }).pipe(Effect.provide(fullLayer));
  },
);

it.effect(
  "scanRoot CAS upsert does not overwrite a newer task committed between getMember and upsertMember",
  () => {
    const world = new FakeWorld();
    world.add("root");
    world.child("root", "c1", "task-1", { forkedFromNode: "task-1" });
    world.threads.get("root")!.tasks[0]!.status = "completed";
    world.threads.get("root")!.tasks[0]!.startedAt = "2026-01-01T00:00:00.000Z";
    world.threads.get("root")!.tasks.push({
      id: "task-2",
      childThreadId: "c1",
      status: "completed",
      startedAt: "2026-01-01T00:01:00.000Z",
    });
    let raced = false;
    const baseStoreLayer = layerWithRoots(["root"]);
    const racingStoreLayer = Layer.effect(
      OrchStore,
      Effect.gen(function* () {
        const base = yield* OrchStore;
        return {
          ...base,
          upsertMember: (input) =>
            Effect.gen(function* () {
              if (
                input.threadId === "c1" &&
                input.source === "boot" &&
                input.taskId === "task-2" &&
                !raced
              ) {
                raced = true;
                yield* base.upsertMember({
                  threadId: "c1",
                  rootThreadId: "root",
                  parentThreadId: "root",
                  depth: 1,
                  kind: "subagent",
                  taskId: "task-3",
                  source: "follower",
                });
                yield* base.markEnded("c1", "2026-01-01T00:03:00.000Z", {
                  expectedTaskId: "task-3",
                });
              }
              return yield* base.upsertMember(input);
            }),
        };
      }),
    );
    const fullLayer = Layer.mergeAll(
      racingStoreLayer.pipe(Layer.provide(baseStoreLayer)),
      world.layer,
    );
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.upsertMember({
        threadId: "c1",
        rootThreadId: "root",
        parentThreadId: "root",
        depth: 1,
        kind: "subagent",
        taskId: "task-1",
        source: "delegate",
      });
      yield* store.markEnded("c1", "2026-01-01T00:00:30.000Z");
      yield* bootScan("boot");
      expect(raced).toBe(true);
      expect(yield* store.getMember("c1")).toMatchObject({
        taskId: "task-3",
        endedAt: "2026-01-01T00:03:00.000Z",
      });
    }).pipe(Effect.provide(fullLayer));
  },
);

it.effect("resolveMembership fast-path keeps membershipCache depth in sync with store", () => {
  const world = new FakeWorld();
  world.add("root");
  world.child("root", "c1", "task-1", { forkedFromNode: "task-1" });
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* store.upsertMember({
      threadId: "c1",
      rootThreadId: "root",
      parentThreadId: "root",
      depth: 2,
      kind: "subagent",
      taskId: "task-1",
      source: "delegate",
    });
    resetForTests();
    putRoot("root", rootMode);
    const resolved = yield* resolveMembership("c1");
    expect(resolved?.depth).toBe(2);
    expect(membershipOf("c1")?.depth).toBe(2);
  }).pipe(Effect.provide(Layer.mergeAll(layerWithRoots(["root"]), world.layer)));
});

const roundEvent = (sequence: number, id: string, status: string) =>
  stored(sequence, "subagent.updated", "root", {
    id,
    threadId: "root",
    childThreadId: "lead",
    origin: "app_owned",
    status,
  });

const roundsWorld = (rounds: ReadonlyArray<readonly [string, string]>) => {
  const world = new FakeWorld();
  world.add("root");
  const firstId = rounds[0]![0];
  world.child("root", "lead", firstId, { forkedFromNode: firstId });
  const tasks = world.threads.get("root")!.tasks;
  tasks[0]!.status = rounds[0]![1];
  for (const [id, status] of rounds.slice(1)) {
    tasks.push({ id, childThreadId: "lead", status });
  }
  return world;
};

const memberOnTask = (store: OrchStore["Service"], taskId: string) =>
  store.upsertMember({
    threadId: "lead",
    rootThreadId: "root",
    parentThreadId: "root",
    depth: 1,
    kind: "subagent",
    taskId,
    source: "follower",
  });

it.effect("bootScan advances a zombie member row past newer completed rounds and ends it", () => {
  const world = roundsWorld([
    ["zombie", "completed"],
    ["t2", "completed"],
    ["t3", "completed"],
  ]);
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* memberOnTask(store, "zombie");
    yield* bootScan("boot");
    const member = yield* store.getMember("lead");
    expect(member?.taskId).toBe("t3");
    expect(member?.endedAt).not.toBeNull();
  }).pipe(Effect.provide(Layer.mergeAll(layerWithRoots(["root"]), world.layer)));
});

it.effect.each(["interrupted", "completed", "cancelled"] as const)(
  "a zombie task settling as %s after bootScan hands the child to the newer completed round",
  (status) => {
    const world = roundsWorld([
      ["zombie", "running"],
      ["t3", "completed"],
    ]);
    const stopped: Array<string> = [];
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* memberOnTask(store, "zombie");
      yield* askedBy(store, "q-quiet", "lead", "root", false);
      yield* admitScript(yield* WorkflowsJobStore, "run-lead", "full-access");
      yield* bootScan("boot");
      expect(yield* store.getMember("lead")).toMatchObject({ taskId: "zombie", endedAt: null });

      world.threads.get("root")!.tasks[0]!.status = status;
      const feed = yield* collectBus(3);
      yield* handleStoredEvent(roundEvent(10, "zombie", status));
      expect([...(yield* Fiber.join(feed))]).toContainEqual({
        type: "members",
        rootThreadId: "root",
        threadIds: ["lead"],
      });
      const member = yield* store.getMember("lead");
      expect(member?.taskId).toBe("t3");
      expect(member?.endedAt).not.toBeNull();
      expect(yield* store.questions.get("q-quiet")).toMatchObject({
        status: "cancelled",
        closeReason: "asker settled",
      });
      expect(stopped).toEqual([]);
      expect(yield* cascadeRows).toEqual([]);
    }).pipe(
      Effect.provide(
        Layer.mergeAll(layerWithRoots(["root"]), world.layer, workflowsLayer, cancelSpy(stopped)),
      ),
    );
  },
);

it.effect.each(["completed", "cancelled"] as const)(
  "a round settling as %s hands the child to a still-running sibling without ending it",
  (status) => {
    const world = roundsWorld([
      ["t1", "running"],
      ["t2", "running"],
    ]);
    const stopped: Array<string> = [];
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* memberOnTask(store, "t1");
      yield* askedBy(store, "q-quiet", "lead", "root", false);
      yield* admitScript(yield* WorkflowsJobStore, "run-lead", "full-access");

      world.threads.get("root")!.tasks[0]!.status = status;
      yield* handleStoredEvent(roundEvent(10, "t1", status));
      expect(yield* store.getMember("lead")).toMatchObject({ taskId: "t2", endedAt: null });
      expect(yield* store.questions.get("q-quiet")).toMatchObject({ status: "open" });
      expect(stopped).toEqual([]);
      expect(yield* cascadeRows).toEqual([]);

      world.threads.get("root")!.tasks[1]!.status = "completed";
      yield* handleStoredEvent(roundEvent(11, "t2", "completed"));
      expect(yield* store.getMember("lead")).toMatchObject({ taskId: "t2" });
      expect((yield* store.getMember("lead"))?.endedAt).not.toBeNull();
      expect(yield* store.questions.get("q-quiet")).toMatchObject({ status: "cancelled" });
    }).pipe(
      Effect.provide(
        Layer.mergeAll(layerWithRoots(["root"]), world.layer, workflowsLayer, cancelSpy(stopped)),
      ),
    );
  },
);

it.effect("bootScan keeps a running task whose completion delivery was disposed live", () => {
  const world = roundsWorld([["zombie", "running"]]);
  world.threads.get("root")!.tasks[0]!.disposed = true;
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* memberOnTask(store, "zombie");
    yield* bootScan("boot");
    expect(yield* store.getMember("lead")).toMatchObject({ taskId: "zombie", endedAt: null });
  }).pipe(Effect.provide(Layer.mergeAll(layerWithRoots(["root"]), world.layer)));
});

it.effect(
  "terminal handoff and bootScan record the winning sibling's completedAt instead of event time",
  () => {
    const world = roundsWorld([
      ["zombie", "running"],
      ["t3", "interrupted"],
    ]);
    world.threads.get("root")!.tasks[1]!.completedAt = "2026-01-01T00:05:00.000Z";
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* memberOnTask(store, "zombie");
      world.threads.get("root")!.tasks[0]!.status = "completed";
      yield* handleStoredEvent({
        sequence: 10,
        commandId: null,
        event: {
          type: "subagent.updated",
          threadId: "root",
          occurredAt: DateTime.makeUnsafe("2026-01-01T00:07:00.000Z"),
          payload: {
            id: "zombie",
            threadId: "root",
            childThreadId: "lead",
            origin: "app_owned",
            status: "completed",
            completedAt: DateTime.makeUnsafe("2026-01-01T00:07:00.000Z"),
          },
        },
      } as never);
      expect(yield* store.getMember("lead")).toMatchObject({
        taskId: "t3",
        endedAt: "2026-01-01T00:05:00.000Z",
      });

      // Boot-order A (bootScan advancing from zombie to t3) also records t3's completedAt.
      yield* memberOnTask(store, "zombie");
      yield* bootScan("boot");
      expect(yield* store.getMember("lead")).toMatchObject({
        taskId: "t3",
        endedAt: "2026-01-01T00:05:00.000Z",
      });
    }).pipe(Effect.provide(Layer.mergeAll(layerWithRoots(["root"]), world.layer)));
  },
);

it.effect(
  "a newer winning terminal event advances task_id from an older terminal task and updates endedAt",
  () => {
    const world = roundsWorld([
      ["t1", "completed"],
      ["t2", "interrupted"],
    ]);
    const tasks = world.threads.get("root")!.tasks;
    tasks[0]!.completedAt = "2026-01-01T00:01:00.000Z";
    tasks[1]!.completedAt = "2026-01-01T00:03:00.000Z";
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* memberOnTask(store, "t1");
      yield* store.markEnded("lead", "2026-01-01T00:01:00.000Z", { expectedTaskId: "t1" });
      const feed = yield* collectBus(3);
      yield* handleStoredEvent({
        sequence: 10,
        commandId: null,
        event: {
          type: "subagent.updated",
          threadId: "root",
          occurredAt: DateTime.makeUnsafe("2026-01-01T00:04:00.000Z"),
          payload: {
            id: "t2",
            threadId: "root",
            childThreadId: "lead",
            origin: "app_owned",
            status: "interrupted",
            completedAt: DateTime.makeUnsafe("2026-01-01T00:03:00.000Z"),
          },
        },
      } as never);
      expect([...(yield* Fiber.join(feed))]).toContainEqual({
        type: "members",
        rootThreadId: "root",
        threadIds: ["lead"],
      });
      expect(yield* store.getMember("lead")).toMatchObject({
        taskId: "t2",
        endedAt: "2026-01-01T00:03:00.000Z",
      });
    }).pipe(Effect.provide(Layer.mergeAll(layerWithRoots(["root"]), world.layer)));
  },
);

it.effect(
  "terminal handoff to a cancelled sibling runs its Stop cascade and closes blocking questions",
  () => {
    const world = roundsWorld([
      ["t1", "running"],
      ["t2", "running"],
    ]);
    const stopped: Array<string> = [];
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* memberOnTask(store, "t1");
      yield* askedBy(store, "q-block", "lead", "root", true);
      yield* admitScript(yield* WorkflowsJobStore, "run-lead", "full-access");

      // t2 cancels while t1 is still live, so its own event is superseded and skipped.
      world.threads.get("root")!.tasks[1]!.status = "cancelled";
      world.threads.get("root")!.tasks[1]!.completedAt = "2026-01-01T00:05:00.000Z";
      yield* handleStoredEvent(roundEvent(10, "t2", "cancelled"));
      expect(stopped).toEqual([]);
      expect(yield* store.questions.get("q-block")).toMatchObject({ status: "open" });

      // When t1 later settles and hands off to cancelled t2, t2's cascade and question cancel run.
      world.threads.get("root")!.tasks[0]!.status = "completed";
      yield* handleStoredEvent(roundEvent(11, "t1", "completed"));
      expect(yield* store.getMember("lead")).toMatchObject({
        taskId: "t2",
        endedAt: "2026-01-01T00:05:00.000Z",
      });
      expect(stopped).toEqual(["run-lead"]);
      expect(yield* store.questions.get("q-block")).toMatchObject({
        status: "cancelled",
        closeReason: "asker cancelled",
      });
    }).pipe(
      Effect.provide(
        Layer.mergeAll(layerWithRoots(["root"]), world.layer, workflowsLayer, cancelSpy(stopped)),
      ),
    );
  },
);

it.effect("terminal handoff to a failed sibling enqueues its deduplicated failover note", () => {
  const world = roundsWorld([
    ["t1", "running"],
    ["t2", "running"],
  ]);
  world.records.set("lead", {
    turnItems: [
      {
        type: "error",
        failure: {
          class: "usage_limit",
          message: "5-hour limit reached",
          code: null,
          retryable: false,
        },
      },
    ],
    providerTurns: [],
  });
  const routeJson = JSON.stringify({
    roleSlug: "reviewer",
    via: "reviewer",
    entryIndex: 0,
    target: { providerInstanceId: "claudeAgent", model: "claude-opus", effort: null },
    skipped: [],
  });
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* store.upsertMember({
      threadId: "lead",
      rootThreadId: "root",
      parentThreadId: "root",
      depth: 1,
      kind: "subagent",
      taskId: "t1",
      roleSlug: "reviewer",
      roleSource: "orch_delegate",
      routeJson,
      source: "delegate",
    });

    // t2 fails while t1 is still live, so its failover note is skipped on t2's own event.
    world.threads.get("root")!.tasks[1]!.status = "failed";
    world.threads.get("root")!.tasks[1]!.completedAt = "2026-01-01T00:05:00.000Z";
    yield* handleStoredEvent(roundEvent(10, "t2", "failed"));
    expect(yield* store.pendingOutbox("2026-01-01T00:10:00.000Z", 10)).toHaveLength(0);

    // When t1 settles and hands off to failed t2, the failover note is enqueued once for t2.
    world.threads.get("root")!.tasks[0]!.status = "completed";
    yield* handleStoredEvent(roundEvent(11, "t1", "completed"));
    const notes = yield* store.pendingOutbox("2026-01-01T00:10:00.000Z", 10);
    expect(notes).toHaveLength(1);
    expect(notes[0]).toMatchObject({
      threadId: "root",
      kind: "failover",
      dedupeKey: "failover:lead:t2",
    });
  }).pipe(Effect.provide(Layer.mergeAll(layerWithRoots(["root"]), world.layer)));
});

it.effect(
  "a delayed fallback Stop handoff stops only work from before the winning sibling was cancelled",
  () => {
    const world = roundsWorld([
      ["t1", "running"],
      ["t2", "running"],
    ]);
    const stopped: Array<string> = [];
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      const jobs = yield* WorkflowsJobStore;
      yield* memberOnTask(store, "t1");

      // Work opened before t2 was cancelled at 00:05.
      yield* TestClock.setTime(Date.parse("2026-01-01T00:04:00.000Z"));
      yield* askedBy(store, "q-old", "lead", "root", true);
      yield* admitScript(jobs, "run-old", "full-access");

      // t2 cancels at 00:05 while t1 is still live.
      world.threads.get("root")!.tasks[1]!.status = "cancelled";
      world.threads.get("root")!.tasks[1]!.completedAt = "2026-01-01T00:05:00.000Z";
      yield* handleStoredEvent(roundEvent(10, "t2", "cancelled"));

      // Child resumes at 00:06 and opens a new script and blocking question.
      yield* TestClock.setTime(Date.parse("2026-01-01T00:06:00.000Z"));
      yield* askedBy(store, "q-new", "lead", "root", true);
      yield* admitScript(jobs, "run-new", "full-access");

      // Zombie t1 settles at 00:07 and hands off to cancelled t2.
      yield* TestClock.setTime(Date.parse("2026-01-01T00:07:00.000Z"));
      world.threads.get("root")!.tasks[0]!.status = "completed";
      yield* handleStoredEvent(roundEvent(11, "t1", "completed"));

      expect(stopped).toEqual(["run-old"]);
      expect(yield* store.questions.get("q-old")).toMatchObject({
        status: "cancelled",
        closeReason: "asker cancelled",
      });
      expect(yield* store.questions.get("q-new")).toMatchObject({ status: "open" });

      // Processing t2's own terminal event afterwards must preserve the same cutoff.
      yield* handleStoredEvent(roundEvent(12, "t2", "cancelled"));
      expect(stopped).not.toContain("run-new");
      expect([...new Set(stopped)]).toEqual(["run-old"]);
      expect(yield* store.questions.get("q-new")).toMatchObject({ status: "open" });
    }).pipe(
      Effect.provide(
        Layer.mergeAll(layerWithRoots(["root"]), world.layer, workflowsLayer, cancelSpy(stopped)),
      ),
    );
  },
);

it.effect(
  "a delayed bound Stop handoff uses the existing Stop snapshot without sweeping resumed work",
  () => {
    const world = roundsWorld([
      ["t1", "running"],
      ["t2", "cancelled"],
    ]);
    world.threads.get("root")!.tasks[1]!.completedAt = "2026-01-01T00:05:00.000Z";
    const stopped: Array<string> = [];
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      const jobs = yield* WorkflowsJobStore;
      yield* memberOnTask(store, "t1");

      yield* TestClock.setTime(Date.parse("2026-01-01T00:04:00.000Z"));
      yield* askedBy(store, "q-old", "lead", "root", true);
      yield* admitScript(jobs, "run-old", "full-access");

      // A fork Stop already journaled a bound snapshot naming only run-old and q-old.
      yield* recordCascadeIntent(store, {
        ownerThreadId: "root",
        childThreadId: "lead",
        taskId: "t2",
        bound: true,
        state: "prepared",
        plan: {
          effectiveCeiling: { runtimeMode: "full-access", interactionMode: "default" },
          actions: [
            {
              _tag: "Script",
              runId: "run-old",
              modes: { runtimeMode: "full-access", interactionMode: "default" },
            },
          ],
          questionIds: ["q-old"],
        },
      });

      // Resumed work opened afterwards (even before t2's fallback timestamp) must not be swept.
      yield* TestClock.setTime(Date.parse("2026-01-01T00:04:30.000Z"));
      yield* askedBy(store, "q-new", "lead", "root", true);
      yield* admitScript(jobs, "run-new", "full-access");

      yield* TestClock.setTime(Date.parse("2026-01-01T00:07:00.000Z"));
      world.threads.get("root")!.tasks[0]!.status = "completed";
      yield* handleStoredEvent(roundEvent(11, "t1", "completed"));

      expect(stopped).toEqual(["run-old"]);
      expect(yield* store.questions.get("q-old")).toMatchObject({
        status: "cancelled",
        closeReason: "task cancelled",
      });
      expect(yield* store.questions.get("q-new")).toMatchObject({ status: "open" });

      // Processing t2's own terminal event afterwards must still honor the settled bound snapshot.
      yield* handleStoredEvent(roundEvent(12, "t2", "cancelled"));
      expect(stopped).toEqual(["run-old"]);
      expect(yield* store.questions.get("q-new")).toMatchObject({ status: "open" });
    }).pipe(
      Effect.provide(
        Layer.mergeAll(layerWithRoots(["root"]), world.layer, workflowsLayer, cancelSpy(stopped)),
      ),
    );
  },
);

it.effect(
  "existing unbound Stop journals preserve the winning cutoff on handoff and boot recovery",
  () => {
    const world = roundsWorld([
      ["t1", "running"],
      ["t2", "cancelled"],
    ]);
    world.threads.get("root")!.tasks[1]!.completedAt = "2026-01-01T00:05:00.000Z";
    const stopped: Array<string> = [];
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      const jobs = yield* WorkflowsJobStore;
      yield* memberOnTask(store, "t1");

      yield* TestClock.setTime(Date.parse("2026-01-01T00:04:00.000Z"));
      yield* askedBy(store, "q-old", "lead", "root", true);
      yield* admitScript(jobs, "run-old", "full-access");

      // An unbound prepared Stop journal (e.g. from forkCancelTask) with no cutoff persisted yet.
      yield* recordCascadeIntent(store, {
        ownerThreadId: "root",
        childThreadId: "lead",
        taskId: "t2",
        sweepPending: true,
        state: "prepared",
        plan: {
          effectiveCeiling: { runtimeMode: "full-access", interactionMode: "default" },
          actions: [],
        },
      });

      yield* TestClock.setTime(Date.parse("2026-01-01T00:06:00.000Z"));
      yield* askedBy(store, "q-new", "lead", "root", true);
      yield* admitScript(jobs, "run-new", "full-access");

      // Boot recovery (drainPendingCascades) derives cutoffAt from t2.completedAt.
      expect(yield* drainPendingCascades()).toBe(0);
      expect(stopped).toEqual(["run-old"]);
      expect(yield* store.questions.get("q-old")).toMatchObject({ status: "cancelled" });
      expect(yield* store.questions.get("q-new")).toMatchObject({ status: "open" });

      // Same unbound journal activated through follower handoff persists cutoffAt and preserves resumed work.
      stopped.length = 0;
      yield* recordCascadeIntent(store, {
        ownerThreadId: "root",
        childThreadId: "lead",
        taskId: "t2",
        sweepPending: true,
        state: "prepared",
        plan: {
          effectiveCeiling: { runtimeMode: "full-access", interactionMode: "default" },
          actions: [],
        },
      });
      yield* TestClock.setTime(Date.parse("2026-01-01T00:07:00.000Z"));
      world.threads.get("root")!.tasks[0]!.status = "completed";
      yield* handleStoredEvent(roundEvent(11, "t1", "completed"));
      expect(stopped).not.toContain("run-new");
      expect([...new Set(stopped)]).toEqual(["run-old"]);
      expect(yield* store.questions.get("q-new")).toMatchObject({ status: "open" });
    }).pipe(
      Effect.provide(
        Layer.mergeAll(layerWithRoots(["root"]), world.layer, workflowsLayer, cancelSpy(stopped)),
      ),
    );
  },
);

it.effect(
  "bootScan applies a winning cancelled round's terminal effects even when the zombie event replays later as superseded",
  () => {
    const world = roundsWorld([
      ["t1", "running"],
      ["t2", "running"],
    ]);
    const tasks = world.threads.get("root")!.tasks;
    tasks[0]!.startedAt = DateTime.makeUnsafe("2026-01-01T00:01:00.000Z");
    tasks[1]!.startedAt = DateTime.makeUnsafe("2026-01-01T00:02:00.000Z");
    const stopped: Array<string> = [];
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      const jobs = yield* WorkflowsJobStore;
      yield* memberOnTask(store, "t1");

      yield* TestClock.setTime(Date.parse("2026-01-01T00:04:00.000Z"));
      yield* askedBy(store, "q-old", "lead", "root", true);
      yield* admitScript(jobs, "run-old", "full-access");

      // t2 cancels at 00:05 while zombie t1 is still live, so t2's own event is superseded.
      tasks[1]!.status = "cancelled";
      tasks[1]!.completedAt = "2026-01-01T00:05:00.000Z";
      yield* handleStoredEvent({
        sequence: 10,
        commandId: null,
        event: {
          type: "subagent.updated",
          threadId: "root",
          occurredAt: DateTime.makeUnsafe("2026-01-01T00:05:00.000Z"),
          payload: {
            id: "t2",
            threadId: "root",
            childThreadId: "lead",
            origin: "app_owned",
            status: "cancelled",
            startedAt: DateTime.makeUnsafe("2026-01-01T00:02:00.000Z"),
            completedAt: DateTime.makeUnsafe("2026-01-01T00:05:00.000Z"),
          },
        },
      } as never);
      expect(stopped).toEqual([]);
      expect(yield* store.questions.get("q-old")).toMatchObject({ status: "open" });

      // Child resumes at 00:06 with new work.
      yield* TestClock.setTime(Date.parse("2026-01-01T00:06:00.000Z"));
      yield* askedBy(store, "q-new", "lead", "root", true);
      yield* admitScript(jobs, "run-new", "full-access");

      // Recovery settles zombie t1 in projection before bootScan runs.
      tasks[0]!.status = "completed";
      tasks[0]!.completedAt = "2026-01-01T00:07:00.000Z";
      yield* TestClock.setTime(Date.parse("2026-01-01T00:07:00.000Z"));
      yield* bootScan("boot");

      expect(yield* store.getMember("lead")).toMatchObject({
        taskId: "t2",
        endedAt: "2026-01-01T00:05:00.000Z",
      });
      expect(stopped).toEqual(["run-old"]);
      expect(yield* store.questions.get("q-old")).toMatchObject({
        status: "cancelled",
        closeReason: "asker cancelled",
      });
      expect(yield* store.questions.get("q-new")).toMatchObject({ status: "open" });

      // Replaying t1's settlement event afterward is superseded by t2 (00:02 > 00:01) and leaves resumed work intact.
      yield* handleStoredEvent({
        sequence: 11,
        commandId: null,
        event: {
          type: "subagent.updated",
          threadId: "root",
          occurredAt: DateTime.makeUnsafe("2026-01-01T00:07:00.000Z"),
          payload: {
            id: "t1",
            threadId: "root",
            childThreadId: "lead",
            origin: "app_owned",
            status: "completed",
            startedAt: DateTime.makeUnsafe("2026-01-01T00:01:00.000Z"),
            completedAt: DateTime.makeUnsafe("2026-01-01T00:07:00.000Z"),
          },
        },
      } as never);
      expect(stopped).toEqual(["run-old"]);
      expect(yield* store.questions.get("q-new")).toMatchObject({ status: "open" });
    }).pipe(
      Effect.provide(
        Layer.mergeAll(layerWithRoots(["root"]), world.layer, workflowsLayer, cancelSpy(stopped)),
      ),
    );
  },
);

it.effect(
  "unbound Stop recovery defers without cancelling resumed work when reading the cutoff fails transiently",
  () => {
    const world = roundsWorld([
      ["t1", "running"],
      ["t2", "cancelled"],
    ]);
    world.threads.get("root")!.tasks[1]!.completedAt = "2026-01-01T00:05:00.000Z";
    const stopped: Array<string> = [];
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      const jobs = yield* WorkflowsJobStore;
      yield* memberOnTask(store, "t1");

      yield* TestClock.setTime(Date.parse("2026-01-01T00:04:00.000Z"));
      yield* askedBy(store, "q-old", "lead", "root", true);
      yield* admitScript(jobs, "run-old", "full-access");

      yield* recordCascadeIntent(store, {
        ownerThreadId: "root",
        childThreadId: "lead",
        taskId: "t2",
        sweepPending: true,
        state: "prepared",
        plan: {
          effectiveCeiling: { runtimeMode: "full-access", interactionMode: "default" },
          actions: [],
        },
      });

      yield* TestClock.setTime(Date.parse("2026-01-01T00:06:00.000Z"));
      yield* askedBy(store, "q-new", "lead", "root", true);
      yield* admitScript(jobs, "run-new", "full-access");

      // Transient owner projection failure must keep the journal pending instead of rescanning unbounded.
      world.failing.add("getThreadRecords:root");
      expect(yield* drainPendingCascades()).toBe(1);
      expect(stopped).toEqual([]);
      expect(yield* store.questions.get("q-old")).toMatchObject({ status: "open" });
      expect(yield* store.questions.get("q-new")).toMatchObject({ status: "open" });

      // Once the projection read recovers, the cutoff is established and only pre-Stop work is cancelled.
      world.failing.delete("getThreadRecords:root");
      expect(yield* drainPendingCascades()).toBe(0);
      expect(stopped).toEqual(["run-old"]);
      expect(yield* store.questions.get("q-old")).toMatchObject({ status: "cancelled" });
      expect(yield* store.questions.get("q-new")).toMatchObject({ status: "open" });
    }).pipe(
      Effect.provide(
        Layer.mergeAll(layerWithRoots(["root"]), world.layer, workflowsLayer, cancelSpy(stopped)),
      ),
    );
  },
);

it.effect(
  "unbound Stop recovery derives cutoff from cancelledRunId task updatedAt when completedAt is still null",
  () => {
    const world = roundsWorld([
      ["t1", "running"],
      ["t2", "running"],
    ]);
    const t2 = world.threads.get("root")!.tasks[1]!;
    t2.cancelledRunId = "run-child-2";
    t2.completedAt = null;
    t2.updatedAt = "2026-01-01T00:05:00.000Z";
    const stopped: Array<string> = [];
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      const jobs = yield* WorkflowsJobStore;
      yield* memberOnTask(store, "t1");

      yield* TestClock.setTime(Date.parse("2026-01-01T00:04:00.000Z"));
      yield* askedBy(store, "q-old", "lead", "root", true);
      yield* admitScript(jobs, "run-old", "full-access");

      yield* recordCascadeIntent(store, {
        ownerThreadId: "root",
        childThreadId: "lead",
        taskId: "t2",
        sweepPending: true,
        state: "prepared",
        plan: {
          effectiveCeiling: { runtimeMode: "full-access", interactionMode: "default" },
          actions: [],
        },
      });

      yield* TestClock.setTime(Date.parse("2026-01-01T00:06:00.000Z"));
      yield* askedBy(store, "q-new", "lead", "root", true);
      yield* admitScript(jobs, "run-new", "full-access");

      expect(yield* drainPendingCascades()).toBe(0);
      expect(stopped).toEqual(["run-old"]);
      expect(yield* store.questions.get("q-old")).toMatchObject({ status: "cancelled" });
      expect(yield* store.questions.get("q-new")).toMatchObject({ status: "open" });
    }).pipe(
      Effect.provide(
        Layer.mergeAll(layerWithRoots(["root"]), world.layer, workflowsLayer, cancelSpy(stopped)),
      ),
    );
  },
);

it.effect(
  "unbound Stop recovery persists its cutoff so a retry after later task settlement cannot widen it",
  () => {
    const world = roundsWorld([
      ["t1", "running"],
      ["t2", "running"],
    ]);
    const t2 = world.threads.get("root")!.tasks[1]!;
    t2.cancelledRunId = "run-child-2";
    t2.completedAt = null;
    t2.updatedAt = "2026-01-01T00:05:00.000Z";
    const stopped: Array<string> = [];
    let failFirstCancel = true;
    const flakyWorkflows = Layer.mock(Workflows)({
      cancel: (runId) => {
        if (failFirstCancel && runId === "run-old") {
          failFirstCancel = false;
          return Effect.fail(new WorkflowInputError({ problem: "transient cancel failure" }));
        }
        stopped.push(runId);
        return Effect.void;
      },
    });
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      const jobs = yield* WorkflowsJobStore;
      yield* memberOnTask(store, "t1");

      yield* TestClock.setTime(Date.parse("2026-01-01T00:04:00.000Z"));
      yield* askedBy(store, "q-old", "lead", "root", true);
      yield* admitScript(jobs, "run-old", "full-access");

      yield* recordCascadeIntent(store, {
        ownerThreadId: "root",
        childThreadId: "lead",
        taskId: "t2",
        sweepPending: true,
        state: "prepared",
        plan: {
          effectiveCeiling: { runtimeMode: "full-access", interactionMode: "default" },
          actions: [],
        },
      });

      // Child resumes at 00:06 with new work.
      yield* TestClock.setTime(Date.parse("2026-01-01T00:06:00.000Z"));
      yield* askedBy(store, "q-new", "lead", "root", true);
      yield* admitScript(jobs, "run-new", "full-access");

      // First recovery pass fails on run-old, but persists cutoffAt = 00:05 before failing.
      expect(yield* drainPendingCascades()).toBe(1);
      expect(yield* store.questions.get("q-old")).toMatchObject({ status: "cancelled" });
      expect(yield* store.questions.get("q-new")).toMatchObject({ status: "open" });

      // Task t2 settles later at 00:07; follower and retry must still honor the persisted 00:05 cutoff.
      t2.status = "cancelled";
      t2.completedAt = "2026-01-01T00:07:00.000Z";
      world.threads.get("root")!.tasks[0]!.status = "completed";
      yield* TestClock.setTime(Date.parse("2026-01-01T00:07:00.000Z"));
      yield* handleStoredEvent(roundEvent(11, "t1", "completed"));
      expect(yield* drainPendingCascades()).toBe(0);
      expect(stopped).toEqual(["run-old"]);
      expect(yield* store.questions.get("q-new")).toMatchObject({ status: "open" });
    }).pipe(
      Effect.provide(
        Layer.mergeAll(layerWithRoots(["root"]), world.layer, workflowsLayer, flakyWorkflows),
      ),
    );
  },
);

it.effect(
  "follower fails and retries instead of widening cutoff when reading the Stop receipt fails transiently",
  () => {
    const world = roundsWorld([
      ["t1", "running"],
      ["t2", "cancelled"],
    ]);
    world.threads.get("root")!.tasks[1]!.completedAt = "2026-01-01T00:07:00.000Z";
    const stopped: Array<string> = [];
    let failReceipt = true;
    const receiptsLayer = Layer.mock(CommandReceiptStoreV2)({
      getByCommandId: (commandId) =>
        failReceipt
          ? Effect.fail(
              new CommandReceiptStoreReadError({
                commandId,
                cause: "transient receipt error",
              }),
            )
          : Effect.succeed(
              commandId === "cmd-stop-t2"
                ? Option.some({
                    commandId,
                    aggregateKind: "thread",
                    threadId: "lead",
                    commandType: "thread.stop",
                    status: "accepted",
                    acceptedAt: DateTime.makeUnsafe("2026-01-01T00:05:00.000Z"),
                  } as never)
                : Option.none(),
            ),
    });
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      const jobs = yield* WorkflowsJobStore;
      yield* memberOnTask(store, "t1");

      yield* TestClock.setTime(Date.parse("2026-01-01T00:04:00.000Z"));
      yield* askedBy(store, "q-old", "lead", "root", true);
      yield* admitScript(jobs, "run-old", "full-access");

      yield* recordCascadeIntent(store, {
        ownerThreadId: "root",
        childThreadId: "lead",
        taskId: "t2",
        sweepPending: true,
        state: "prepared",
        stopCommandId: "cmd-stop-t2",
        plan: {
          effectiveCeiling: { runtimeMode: "full-access", interactionMode: "default" },
          actions: [],
        },
      });

      yield* TestClock.setTime(Date.parse("2026-01-01T00:06:00.000Z"));
      yield* askedBy(store, "q-new", "lead", "root", true);
      yield* admitScript(jobs, "run-new", "full-access");

      // Transient receipt failure aborts the event without closing q-new or widening cutoffAt to 00:07.
      world.threads.get("root")!.tasks[0]!.status = "completed";
      yield* TestClock.setTime(Date.parse("2026-01-01T00:07:00.000Z"));
      const failure = yield* handleStoredEvent(roundEvent(11, "t1", "completed")).pipe(Effect.flip);
      expect(failure.message).toContain("Stop receipt");
      expect(stopped).toEqual([]);
      expect(yield* store.questions.get("q-new")).toMatchObject({ status: "open" });

      // Once the receipt read recovers, the 00:05 receipt cutoff applies and spares resumed work.
      failReceipt = false;
      yield* handleStoredEvent(roundEvent(11, "t1", "completed"));
      expect(stopped).toEqual(["run-old"]);
      expect(yield* store.questions.get("q-old")).toMatchObject({ status: "cancelled" });
      expect(yield* store.questions.get("q-new")).toMatchObject({ status: "open" });
    }).pipe(
      Effect.provide(
        Layer.mergeAll(
          layerWithRoots(["root"]),
          world.layer,
          workflowsLayer,
          cancelSpy(stopped),
          receiptsLayer,
        ),
      ),
    );
  },
);

it.effect(
  "concurrent recovery adopts an earlier persisted cutoff and never overwrites it when merging plans",
  () => {
    const world = roundsWorld([
      ["t1", "running"],
      ["t2", "cancelled"],
    ]);
    // t2 settled late at 00:07, while an earlier pass already persisted cutoff 00:05 on the journal.
    world.threads.get("root")!.tasks[1]!.completedAt = "2026-01-01T00:07:00.000Z";
    const stopped: Array<string> = [];
    let raced = false;
    const baseStoreLayer = layerWithRoots(["root"]);
    const racingStoreLayer = Layer.effect(
      OrchStore,
      Effect.gen(function* () {
        const base = yield* OrchStore;
        return {
          ...base,
          // Simulate another concurrent drain persisting cutoffAt = 00:05 after this drain reads the journal.
          getMeta: (key) =>
            Effect.gen(function* () {
              const raw = yield* base.getMeta(key);
              if (!raced && raw !== null && key === "cascade:lead:t2") {
                raced = true;
                const parsed = JSON.parse(raw) as Record<string, unknown>;
                yield* base.setMeta(
                  key,
                  JSON.stringify({ ...parsed, cutoffAt: "2026-01-01T00:05:00.000Z" }),
                );
              }
              return raw;
            }),
        };
      }),
    );
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      const jobs = yield* WorkflowsJobStore;
      yield* memberOnTask(store, "t1");

      yield* TestClock.setTime(Date.parse("2026-01-01T00:04:00.000Z"));
      yield* askedBy(store, "q-old", "lead", "root", true);
      yield* admitScript(jobs, "run-old", "full-access");

      yield* recordCascadeIntent(store, {
        ownerThreadId: "root",
        childThreadId: "lead",
        taskId: "t2",
        sweepPending: true,
        state: "prepared",
        cutoffAt: "2026-01-01T00:05:00.000Z",
        plan: {
          effectiveCeiling: { runtimeMode: "full-access", interactionMode: "default" },
          actions: [],
        },
      });

      yield* TestClock.setTime(Date.parse("2026-01-01T00:06:00.000Z"));
      yield* askedBy(store, "q-new", "lead", "root", true);
      yield* admitScript(jobs, "run-new", "full-access");

      // Merging a later cutoff must preserve the earlier stored cutoff.
      const merged = yield* recordCascadeIntent(store, {
        ownerThreadId: "root",
        childThreadId: "lead",
        taskId: "t2",
        cutoffAt: "2026-01-01T00:07:00.000Z",
      });
      expect(merged.intent.cutoffAt).toBe("2026-01-01T00:05:00.000Z");

      // Reset journal to no cutoff, let the race inject 00:05 after the drain reads it, and drain.
      yield* store.deleteMeta("cascade:lead:t2");
      raced = true;
      yield* recordCascadeIntent(store, {
        ownerThreadId: "root",
        childThreadId: "lead",
        taskId: "t2",
        sweepPending: true,
        state: "prepared",
        plan: {
          effectiveCeiling: { runtimeMode: "full-access", interactionMode: "default" },
          actions: [],
        },
      });
      raced = false;
      expect(yield* drainPendingCascades()).toBe(0);
      expect(raced).toBe(true);
      expect(stopped).toEqual(["run-old"]);
      expect(yield* store.questions.get("q-old")).toMatchObject({ status: "cancelled" });
      expect(yield* store.questions.get("q-new")).toMatchObject({ status: "open" });
    }).pipe(
      Effect.provide(
        Layer.mergeAll(
          racingStoreLayer.pipe(Layer.provide(baseStoreLayer)),
          world.layer,
          workflowsLayer,
          cancelSpy(stopped),
        ),
      ),
    );
  },
);

it.effect(
  "bootScan rolls back endedAt when recording terminal effects fails so the next scan retries cleanly",
  () => {
    const world = roundsWorld([
      ["t1", "completed"],
      ["t2", "cancelled"],
    ]);
    const tasks = world.threads.get("root")!.tasks;
    tasks[0]!.startedAt = DateTime.makeUnsafe("2026-01-01T00:01:00.000Z");
    tasks[1]!.startedAt = DateTime.makeUnsafe("2026-01-01T00:02:00.000Z");
    tasks[1]!.completedAt = "2026-01-01T00:05:00.000Z";
    const stopped: Array<string> = [];
    let failOnce = true;
    const baseStoreLayer = layerWithRoots(["root"]);
    const flakyStoreLayer = Layer.effect(
      OrchStore,
      Effect.gen(function* () {
        const base = yield* OrchStore;
        return {
          ...base,
          questions: {
            ...base.questions,
            cancelAsked: (...args) =>
              failOnce
                ? Effect.sync(() => {
                    failOnce = false;
                  }).pipe(
                    Effect.flatMap(() =>
                      Effect.fail(new OrchStoreError({ message: "injected question write error" })),
                    ),
                  )
                : base.questions.cancelAsked(...args),
          },
        };
      }),
    );
    const fullLayer = Layer.mergeAll(
      flakyStoreLayer.pipe(Layer.provide(baseStoreLayer)),
      world.layer,
      workflowsLayer,
      cancelSpy(stopped),
    );
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      const jobs = yield* WorkflowsJobStore;
      yield* memberOnTask(store, "t1");
      yield* TestClock.setTime(Date.parse("2026-01-01T00:04:00.000Z"));
      yield* askedBy(store, "q-old", "lead", "root", true);
      yield* admitScript(jobs, "run-old", "full-access");

      yield* TestClock.setTime(Date.parse("2026-01-01T00:07:00.000Z"));
      const failure = yield* bootScan("boot").pipe(Effect.flip);
      expect(failure.message).toContain("injected question write error");
      // Rollback preserved endedAt = null so the next scan does not skip terminal effects.
      expect(yield* store.getMember("lead")).toMatchObject({ taskId: "t2", endedAt: null });
      expect(stopped).toEqual([]);
      expect(yield* store.questions.get("q-old")).toMatchObject({ status: "open" });

      yield* bootScan("boot");
      expect(yield* store.getMember("lead")).toMatchObject({
        taskId: "t2",
        endedAt: "2026-01-01T00:05:00.000Z",
      });
      expect(stopped).toEqual(["run-old"]);
      expect(yield* store.questions.get("q-old")).toMatchObject({
        status: "cancelled",
        closeReason: "asker cancelled",
      });
    }).pipe(Effect.provide(fullLayer));
  },
);

it.effect(
  "retiring an unbound cutoff cascade keeps a settled marker so late terminal events and slow drains leave resumed work intact",
  () => {
    const world = roundsWorld([
      ["t1", "completed"],
      ["t2", "cancelled"],
    ]);
    const tasks = world.threads.get("root")!.tasks;
    tasks[0]!.startedAt = DateTime.makeUnsafe("2026-01-01T00:01:00.000Z");
    tasks[1]!.startedAt = DateTime.makeUnsafe("2026-01-01T00:02:00.000Z");
    // Task settles at 00:07 after an unbound Stop accepted at 00:05 and resumed work at 00:06.
    tasks[1]!.completedAt = "2026-01-01T00:07:00.000Z";
    const stopped: Array<string> = [];
    const baseStoreLayer = layerWithRoots(["root"]);
    let injectSlowDrainRead = false;
    const racingStoreLayer = Layer.effect(
      OrchStore,
      Effect.gen(function* () {
        const base = yield* OrchStore;
        return {
          ...base,
          getMeta: (key) =>
            base.getMeta(key).pipe(
              Effect.flatMap((raw) => {
                // Simulate a slower overlapping drain reading the pre-settled unbound row
                // right before the first drain settles it.
                if (key === "cascade:lead:t2" && injectSlowDrainRead && raw !== null) {
                  injectSlowDrainRead = false;
                  const preSettled = {
                    ownerThreadId: "root",
                    childThreadId: "lead",
                    taskId: "t2",
                    sweepPending: true,
                  };
                  return Effect.succeed(JSON.stringify(preSettled));
                }
                return Effect.succeed(raw);
              }),
            ),
        };
      }),
    );
    const fullLayer = Layer.mergeAll(
      racingStoreLayer.pipe(Layer.provide(baseStoreLayer)),
      world.layer,
      workflowsLayer,
      cancelSpy(stopped),
    );
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      const jobs = yield* WorkflowsJobStore;
      yield* memberOnTask(store, "t1");

      yield* TestClock.setTime(Date.parse("2026-01-01T00:04:00.000Z"));
      yield* askedBy(store, "q-old", "lead", "root", true);
      yield* admitScript(jobs, "run-old", "full-access");

      yield* recordCascadeIntent(store, {
        ownerThreadId: "root",
        childThreadId: "lead",
        taskId: "t2",
        sweepPending: true,
        cutoffAt: "2026-01-01T00:05:00.000Z",
      });

      yield* TestClock.setTime(Date.parse("2026-01-01T00:06:00.000Z"));
      yield* askedBy(store, "q-new", "lead", "root", true);
      yield* admitScript(jobs, "run-new", "full-access");

      // First drain settles the unbound cutoff cascade and must retain a settled marker.
      expect(yield* drainPendingCascades()).toBe(0);
      expect(stopped).toEqual(["run-old"]);
      expect(yield* store.questions.get("q-old")).toMatchObject({ status: "cancelled" });
      expect(yield* store.questions.get("q-new")).toMatchObject({ status: "open" });

      const stored = yield* store.getMeta("cascade:lead:t2");
      expect(stored).not.toBeNull();
      expect(JSON.parse(stored!)).toMatchObject({
        state: "settled",
        cutoffAt: "2026-01-01T00:05:00.000Z",
      });

      // An overlapping slow drain that read the row before settlement sees it settled in recordCutoff and exits.
      injectSlowDrainRead = true;
      expect(
        yield* runCascade("cascade:lead:t2", {
          ownerThreadId: "root",
          childThreadId: "lead",
          taskId: "t2",
          sweepPending: true,
        }),
      ).toBe(true);
      expect(injectSlowDrainRead).toBe(false);
      expect(stopped).toEqual(["run-old"]);
      expect(yield* store.questions.get("q-new")).toMatchObject({ status: "open" });

      // A later bootScan / terminal settlement with completedAt 00:07 respects the settled marker.
      yield* TestClock.setTime(Date.parse("2026-01-01T00:07:00.000Z"));
      yield* bootScan("boot");
      expect(stopped).toEqual(["run-old"]);
      expect(yield* store.questions.get("q-new")).toMatchObject({ status: "open" });
      expect(yield* store.getMember("lead")).toMatchObject({
        taskId: "t2",
        endedAt: "2026-01-01T00:07:00.000Z",
      });
    }).pipe(Effect.provide(fullLayer));
  },
);
