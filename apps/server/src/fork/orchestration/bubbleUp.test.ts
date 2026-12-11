import { expect, it } from "@effect/vitest";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as TestClock from "effect/testing/TestClock";

import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import { attemptKeyOf } from "../workflows/names.ts";
import { WorkflowsJobStore } from "../workflows/store.ts";
import { pendingParents, queued } from "./bubbleQueue.ts";
import { bubbledKey, bubbleLayer, reconcile, requestBubble } from "./bubbleUp.ts";
import { makeLayer as makeHubLayer } from "./opsHub.ts";
import { deliver } from "./outbox.ts";
import { putMember } from "./membershipCache.ts";
import { endMember, member, Phase3World, seedTodos } from "./phase3.testkit.ts";
import { layerMemory, OrchStore, OrchStoreError, type OutboxRow } from "./store.ts";
import { statusNoteFor } from "./status.ts";
import { FakeRouting, layerWithRoots } from "./testkit.ts";
import { isOpenTodo } from "./todoStore.ts";
import { afterAgentWrite, logTodo, ownerTodoAction, upsertTodo } from "./todos.ts";

const ROOT = "thread:bub-root";
const CHILD = "thread:bub-child";
const OTHER = "thread:bub-other";
const GRAND = "thread:bub-grand";

const provide = (world: Phase3World, base: typeof layerMemory = layerMemory) => {
  const services = Layer.mergeAll(
    layerWithRoots([ROOT], base),
    world.layer,
    new FakeRouting().layer(),
  );
  return Effect.provide(makeHubLayer().pipe(Layer.provideMerge(services)));
};

const openOn = (threadId: string) =>
  Effect.gen(function* () {
    const store = yield* OrchStore;
    return (yield* store.todos.list(threadId)).filter(isOpenTodo);
  });

const pendingNotes = Effect.gen(function* () {
  const store = yield* OrchStore;
  return yield* store.pendingOutbox("9999", 100);
});

const ended = (
  world: Phase3World,
  threadId: string,
  taskId: string,
  over: { result?: string | null; wake?: string } = {},
) =>
  world.idle(threadId).task(ROOT, {
    id: taskId,
    childThreadId: threadId,
    status: "completed",
    result: "did it",
    ...over,
  });

it.effect(
  "fires once per terminal episode, never while the child is live, and without waiting for member.endedAt",
  () => {
    const world = new Phase3World()
      .idle(ROOT)
      .idle(CHILD)
      .run(CHILD, { id: "run-c", ordinal: 1, status: "running" })
      .task(ROOT, { id: "task-c", childThreadId: CHILD, status: "running" })
      .task(CHILD, { id: "task-g", childThreadId: GRAND, status: "running" });
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* member(CHILD, ROOT, ROOT, { taskId: "task-c" });
      yield* member(GRAND, CHILD, ROOT, { taskId: "task-g" });
      yield* upsertTodo(store, CHILD, { id: "a", title: "A" });
      yield* upsertTodo(store, CHILD, { id: "b", title: "B" });
      expect(yield* reconcile(ROOT)).toEqual([]);
      world.task(ROOT, { id: "task-c", childThreadId: CHILD, status: "completed", result: "done" });
      expect(yield* reconcile(ROOT)).toEqual([]);
      world.run(CHILD, { id: "run-c", ordinal: 1, status: "completed" });
      expect(yield* reconcile(ROOT)).toEqual([]);
      world.task(CHILD, { id: "task-g", childThreadId: GRAND, status: "completed" });
      expect((yield* store.getMember(CHILD))?.endedAt).toBeNull();
      const [result] = yield* reconcile(ROOT);
      expect(result).toMatchObject({
        episode: `${CHILD}:task-c`,
        moved: 2,
        stayed: 0,
        silentExit: false,
      });
      expect(
        (yield* openOn(ROOT)).map((row) => [row.id, row.ownerThreadId, row.originThreadId]),
      ).toEqual([
        ["a", null, CHILD],
        ["b", null, CHILD],
      ]);
      expect((yield* openOn(ROOT))[0]!.journal.at(-1)?.text).toBe(
        `handed up from thread ${CHILD}: child ended completed`,
      );
      expect(yield* openOn(CHILD)).toEqual([]);
      expect(yield* store.getMeta(bubbledKey(`${CHILD}:task-c`))).not.toBeNull();
      expect(world.sent.filter((note) => note.threadId === ROOT)).toHaveLength(1);
      expect(yield* reconcile(ROOT)).toEqual([]);
      expect(world.sent).toHaveLength(1);
    }).pipe(provide(world));
  },
);

it.effect("a held queued run or an open script job holds the episode back", () => {
  const world = new Phase3World().idle(ROOT);
  ended(world, CHILD, "task-c");
  world.run(CHILD, { id: "run-1", ordinal: 1, status: "completed" });
  world.run(CHILD, { id: "run-2", ordinal: 2, status: "queued", queueHeld: true });
  const openJobs: Array<unknown> = [{ runId: "run-1" }];
  const jobs = Layer.mock(WorkflowsJobStore)({
    openJobsByCallerThread: () => Effect.succeed(openJobs as never),
  });
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* member(CHILD, ROOT, ROOT, { taskId: "task-c" });
    yield* upsertTodo(store, CHILD, { id: "a", title: "A" });
    yield* endMember(CHILD);
    expect(yield* reconcile(ROOT)).toEqual([]);
    world.run(CHILD, { id: "run-2", ordinal: 2, status: "cancelled" });
    expect(yield* reconcile(ROOT)).toEqual([]);
    openJobs.length = 0;
    expect(yield* reconcile(ROOT)).toHaveLength(1);
  }).pipe(provide(world), Effect.provide(jobs));
});

it.effect(
  "renames colliding ids and makes one todo per watched PR across children and passes",
  () => {
    const pr = { url: "https://github.test/o/r/pull/7", number: 7, watch: {} } as never;
    const world = new Phase3World().idle(ROOT);
    ended(world, CHILD, "task-c").thread(CHILD, { pullRequests: [pr] });
    ended(world, OTHER, "task-o").thread(OTHER, { pullRequests: [pr] });
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* member(CHILD, ROOT, ROOT, { taskId: "task-c" });
      yield* member(OTHER, ROOT, ROOT, { taskId: "task-o" });
      yield* upsertTodo(store, ROOT, { id: "a", title: "Parent A" });
      yield* upsertTodo(store, ROOT, { id: "thread-bub-child-a", title: "Taken" });
      yield* upsertTodo(store, CHILD, { id: "a", title: "Child A" });
      yield* endMember(CHILD);
      yield* endMember(OTHER);
      yield* reconcile(ROOT);
      yield* reconcile(ROOT);
      const ids = (yield* openOn(ROOT)).map((row) => row.id);
      expect(ids).toContain("thread-bub-child-a-2");
      expect((yield* store.todos.get(ROOT, "thread-bub-child-a-2"))?.title).toBe("Child A");
      const prTodos = (yield* openOn(ROOT)).filter(
        (row) => row.ref === "https://github.test/o/r/pull/7",
      );
      expect(prTodos).toHaveLength(1);
      expect(prTodos[0]!.title).toMatch(
        /^Watch PR #7 \(was watched by thread thread:bub-(child|other)\)$/,
      );
    }).pipe(provide(world));
  },
);

it.effect(
  "p = 150, n = 80 moves 49 plus one overflow todo; a real second episode on the reused child updates that todo",
  () => {
    const world = new Phase3World().idle(ROOT);
    ended(world, CHILD, "task-c");
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* member(CHILD, ROOT, ROOT, { taskId: "task-c" });
      yield* seedTodos(ROOT, 150, "p");
      yield* seedTodos(CHILD, 80, "c");
      yield* endMember(CHILD);
      const [first] = yield* reconcile(ROOT);
      expect(first).toMatchObject({ moved: 49, stayed: 31 });
      expect(yield* openOn(ROOT)).toHaveLength(200);
      const overflow = yield* store.todos.get(ROOT, "handed-up-thread-bub-child");
      expect(overflow).toMatchObject({
        title: `31 more open todos from thread ${CHILD}`,
        ref: `thread ${CHILD}`,
        handedUpFrom: CHILD,
      });
      const stayed = yield* openOn(CHILD);
      expect(stayed).toHaveLength(31);
      expect(stayed.every((row) => row.handedUpFrom === ROOT)).toBe(true);
      for (let n = 1; n <= 10; n++) {
        const row = (yield* store.todos.get(ROOT, `p-${n}`))!;
        yield* store.todos.write({
          ...row,
          status: "done",
          closedAt: row.updatedAt,
          closedBy: "agent",
        });
      }
      world.task(ROOT, { id: "task-c2", childThreadId: CHILD, status: "running" });
      yield* member(CHILD, ROOT, ROOT, { taskId: "task-c2" });
      expect(yield* store.getMember(CHILD)).toMatchObject({ taskId: "task-c2", endedAt: null });
      expect(yield* reconcile(ROOT)).toEqual([]);
      world.task(ROOT, {
        id: "task-c2",
        childThreadId: CHILD,
        status: "completed",
        result: "again",
      });
      const [second] = yield* reconcile(ROOT);
      expect(second).toMatchObject({ episode: `${CHILD}:task-c2`, moved: 10, stayed: 21 });
      expect(yield* openOn(ROOT)).toHaveLength(200);
      expect((yield* openOn(ROOT)).filter((row) => row.id.startsWith("handed-up-"))).toHaveLength(
        1,
      );
      expect((yield* store.todos.get(ROOT, "handed-up-thread-bub-child"))?.title).toBe(
        `21 more open todos from thread ${CHILD}`,
      );
    }).pipe(provide(world));
  },
);

it.effect(
  "a child todo that owns the generated overflow id moves under a fresh id and nothing is lost",
  () => {
    const world = new Phase3World().idle(ROOT);
    ended(world, CHILD, "task-c");
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* member(CHILD, ROOT, ROOT, { taskId: "task-c" });
      yield* seedTodos(ROOT, 198, "p");
      yield* upsertTodo(store, CHILD, { id: "handed-up-thread-bub-child", title: "Collide" });
      yield* upsertTodo(store, CHILD, { id: "x", title: "X" });
      yield* upsertTodo(store, CHILD, { id: "y", title: "Y" });
      const [result] = yield* reconcile(ROOT);
      expect(result).toMatchObject({ moved: 1, stayed: 2 });
      const parent = yield* openOn(ROOT);
      expect(parent).toHaveLength(200);
      const moved = parent.find((row) => row.title === "Collide");
      const overflow = parent.find((row) => row.handedUpFrom === CHILD);
      expect(moved).toBeDefined();
      expect(overflow?.title).toBe(`2 more open todos from thread ${CHILD}`);
      expect(moved!.id).not.toBe(overflow!.id);
      expect((yield* openOn(CHILD)).map((row) => row.title)).toEqual(["X", "Y"]);
    }).pipe(provide(world));
  },
);

it.effect("a parent at 50 fronts never takes a 51st; the front stays on the child", () => {
  const world = new Phase3World().idle(ROOT);
  ended(world, CHILD, "task-c");
  const front = { state: "parked" as const, why: "w", unparkCondition: "u" };
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* member(CHILD, ROOT, ROOT, { taskId: "task-c" });
    for (let n = 1; n <= 50; n++)
      yield* upsertTodo(store, ROOT, { id: `f-${n}`, title: `F ${n}`, front });
    yield* upsertTodo(store, CHILD, { id: "cf", title: "Child front", front });
    yield* upsertTodo(store, CHILD, { id: "cp", title: "Child plain" });
    const [result] = yield* reconcile(ROOT);
    expect(result).toMatchObject({ moved: 1, stayed: 1 });
    expect((yield* store.todos.openCounts(ROOT)).fronts).toBe(50);
    expect((yield* openOn(ROOT)).map((row) => row.title)).toContain("Child plain");
    const stayed = yield* openOn(CHILD);
    expect(stayed.map((row) => [row.title, row.frontState, row.handedUpFrom])).toEqual([
      ["Child front", "parked", ROOT],
    ]);
    expect((yield* openOn(ROOT)).find((row) => row.handedUpFrom === CHILD)?.title).toBe(
      `1 more open todos from thread ${CHILD}`,
    );
  }).pipe(provide(world));
});

it.effect(
  "p = 199 moves nothing and carries the count in the note; p = 199, n = 1 moves it",
  () => {
    const world = new Phase3World().idle(ROOT);
    ended(world, CHILD, "task-c");
    world.task(ROOT, { id: "task-o", childThreadId: OTHER, status: "running" });
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* member(CHILD, ROOT, ROOT, { taskId: "task-c" });
      yield* member(OTHER, ROOT, ROOT, { taskId: "task-o" });
      yield* seedTodos(ROOT, 199, "p");
      yield* seedTodos(CHILD, 5, "c");
      yield* seedTodos(OTHER, 1, "o");
      yield* endMember(CHILD);
      const [result] = yield* reconcile(ROOT);
      expect(result).toMatchObject({ moved: 0, stayed: 5 });
      expect(yield* openOn(ROOT)).toHaveLength(199);
      expect(yield* store.todos.get(ROOT, "handed-up-thread-bub-child")).toBeNull();
      expect((yield* pendingNotes).length + world.sent.length).toBeGreaterThan(0);
      expect(world.sent.at(-1)?.text).toContain("5 more stay on its list");
      ended(world, OTHER, "task-o");
      const [single] = yield* reconcile(ROOT);
      expect(single).toMatchObject({ moved: 1, stayed: 0 });
      expect(yield* openOn(ROOT)).toHaveLength(200);
    }).pipe(provide(world));
  },
);

it.effect("a crash mid-episode leaves all or nothing", () => {
  const world = new Phase3World().idle(ROOT);
  ended(world, CHILD, "task-c");
  const failing = Layer.effect(
    OrchStore,
    Effect.map(OrchStore, (inner) =>
      OrchStore.of({
        ...inner,
        setMeta: (key, value) =>
          key.startsWith("bubbled:")
            ? Effect.fail(new OrchStoreError({ message: "disk full" }))
            : inner.setMeta(key, value),
      }),
    ),
  ).pipe(Layer.provide(layerMemory));
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* member(CHILD, ROOT, ROOT, { taskId: "task-c" });
    yield* upsertTodo(store, CHILD, { id: "a", title: "A" });
    yield* endMember(CHILD);
    expect(yield* reconcile(ROOT)).toEqual([]);
    expect((yield* openOn(CHILD)).map((row) => row.id)).toEqual(["a"]);
    expect(yield* openOn(ROOT)).toEqual([]);
    expect(yield* pendingNotes).toEqual([]);
    expect(world.sent).toEqual([]);
  }).pipe(provide(world, failing));
});

it.effect(
  "a silent exit flags once per episode and clears when the parent touches every handed-up todo",
  () => {
    const world = new Phase3World().idle(ROOT);
    ended(world, CHILD, "task-c", { result: null });
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* member(CHILD, ROOT, ROOT, { taskId: "task-c" });
      yield* upsertTodo(store, CHILD, { id: "a", title: "A" });
      yield* upsertTodo(store, CHILD, { id: "b", title: "B" });
      yield* endMember(CHILD);
      const [result] = yield* reconcile(ROOT);
      expect(result?.silentExit).toBe(true);
      yield* reconcile(ROOT);
      const flags = (yield* store.todos.openFlags([CHILD])).filter(
        (flag) => flag.kind === "silent_exit",
      );
      expect(flags).toHaveLength(1);
      expect(flags[0]).toMatchObject({
        episode: `${CHILD}:task-c`,
        detail: { count: 2, parentThreadId: ROOT },
      });
      expect(flags[0]!.notifiedAt).not.toBeNull();
      expect(world.sent.filter((note) => note.text.includes("Silent exit"))).toHaveLength(1);
      yield* logTodo(store, ROOT, "a", "looked at it");
      yield* afterAgentWrite(store, ROOT, ["a"]);
      expect(yield* store.todos.openFlags([CHILD])).toHaveLength(1);
      yield* logTodo(store, ROOT, "b", "looked at it");
      yield* afterAgentWrite(store, ROOT, ["b"]);
      expect(yield* store.todos.openFlags([CHILD])).toEqual([]);
    }).pipe(provide(world));
  },
);

it.effect(
  "no note while the parent works or a completion wake is pending; the move still happens",
  () => {
    const world = new Phase3World();
    ended(world, CHILD, "task-c");
    world.task(ROOT, { id: "task-o", childThreadId: OTHER, status: "running" });
    world.working(ROOT);
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* member(CHILD, ROOT, ROOT, { taskId: "task-c" });
      yield* member(OTHER, ROOT, ROOT, { taskId: "task-o" });
      yield* upsertTodo(store, CHILD, { id: "a", title: "A" });
      yield* upsertTodo(store, OTHER, { id: "b", title: "B" });
      yield* endMember(CHILD);
      yield* reconcile(ROOT);
      expect((yield* openOn(ROOT)).map((row) => row.id)).toEqual(["a"]);
      world.idle(ROOT);
      ended(world, OTHER, "task-o", { wake: "pending" });
      yield* reconcile(ROOT);
      expect((yield* openOn(ROOT)).map((row) => row.id).sort()).toEqual(["a", "b"]);
      expect(world.sent).toEqual([]);
      expect(yield* pendingNotes).toEqual([]);
    }).pipe(provide(world));
  },
);

it.effect(
  "the final run's assistant message counts as a summary when the task result is empty",
  () => {
    const world = new Phase3World().idle(ROOT);
    ended(world, CHILD, "task-c", { result: null });
    world.thread(CHILD, { latestVisibleMessage: null });
    world.run(CHILD, { id: "run-1", ordinal: 1, status: "completed" });
    world.message(CHILD, {
      id: "m-1",
      runId: "run-1",
      role: "assistant",
      text: "Shipped the fix.",
    });
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* member(CHILD, ROOT, ROOT, { taskId: "task-c" });
      yield* upsertTodo(store, CHILD, { id: "a", title: "A" });
      const [result] = yield* reconcile(ROOT);
      expect(result).toMatchObject({ moved: 1, silentExit: false });
      expect(yield* store.todos.openFlags([CHILD])).toEqual([]);
    }).pipe(provide(world));
  },
);

it.effect("an empty result and a final run with no assistant text flag a silent exit", () => {
  const world = new Phase3World().idle(ROOT);
  ended(world, CHILD, "task-c", { result: "" });
  world.run(CHILD, { id: "run-1", ordinal: 1, status: "completed" });
  world.run(CHILD, { id: "run-2", ordinal: 2, status: "completed" });
  world.message(CHILD, { id: "m-1", runId: "run-1", role: "assistant", text: "Earlier words." });
  world.message(CHILD, { id: "m-2", runId: "run-2", role: "assistant", text: "  " });
  world.message(CHILD, { id: "m-3", runId: "run-2", role: "user", text: "go on" });
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* member(CHILD, ROOT, ROOT, { taskId: "task-c" });
    yield* upsertTodo(store, CHILD, { id: "a", title: "A" });
    const [result] = yield* reconcile(ROOT);
    expect(result?.silentExit).toBe(true);
    expect(
      (yield* store.todos.openFlags([CHILD])).map((flag) => [flag.kind, flag.episode]),
    ).toEqual([["silent_exit", `${CHILD}:task-c`]]);
  }).pipe(provide(world));
});

it.effect("the status note still goes out when holds are the only outstanding work", () => {
  const world = new Phase3World().idle(ROOT).working(CHILD);
  return Effect.gen(function* () {
    yield* member(CHILD, ROOT, ROOT, { taskId: "task-c" });
    putMember(CHILD, {
      rootThreadId: ROOT,
      depth: 1,
      kind: "subagent",
      parentThreadId: ROOT,
      roleSlug: null,
    });
    const note = yield* statusNoteFor(ROOT);
    expect(note?.text).toContain("Open todos here: 0");
    expect(note?.text).toContain("Tree holds: 1 running, 0 waiting.");
  }).pipe(provide(world));
});

const FRONT = { state: "parked" as const, why: "w", unparkCondition: "u" };

const unpark = (threadId: string, todoId: string) =>
  Effect.gen(function* () {
    const store = yield* OrchStore;
    const row = (yield* store.todos.get(threadId, todoId))!;
    return yield* ownerTodoAction(store, threadId, todoId, row.revision, "unpark", true);
  });

it.effect(
  "a front created and unparked after the lock snapshot is relocked; bubble-up waits for the in-flight send and never abandons it",
  () => {
    const world = new Phase3World().idle(ROOT);
    ended(world, CHILD, "task-c");
    const started = Deferred.makeUnsafe<void>();
    const gate = Deferred.makeUnsafe<void>();
    let hook: Effect.Effect<void> | undefined;
    let armed = false;
    let bubbleTookLate = false;
    const racing = Layer.effect(
      OrchStore,
      Effect.map(OrchStore, (inner) =>
        OrchStore.of({
          ...inner,
          withThreadLock: (threadId, effect) => {
            const run = threadId === ROOT ? hook : undefined;
            if (run !== undefined) hook = undefined;
            return run === undefined
              ? inner.withThreadLock(threadId, effect)
              : run.pipe(Effect.andThen(inner.withThreadLock(threadId, effect)));
          },
          withTodoLock: (threadId, todoId, effect) => {
            if (!armed || threadId !== CHILD || todoId !== "late")
              return inner.withTodoLock(threadId, todoId, effect);
            bubbleTookLate = true;
            return Deferred.succeed(gate, undefined).pipe(
              Effect.andThen(inner.withTodoLock(threadId, todoId, effect)),
            );
          },
        }),
      ),
    ).pipe(Layer.provide(layerMemory));
    const gatedThreads = Layer.effect(
      ThreadManagementService.ThreadManagementService,
      Effect.map(ThreadManagementService.ThreadManagementService, (inner) =>
        ThreadManagementService.ThreadManagementService.of({
          ...inner,
          sendToThread: (input) =>
            String(input.commandId).startsWith("fork-fronts-unpark")
              ? Deferred.succeed(started, undefined).pipe(
                  Effect.andThen(Deferred.await(gate)),
                  Effect.andThen(inner.sendToThread(input)),
                )
              : inner.sendToThread(input),
        }),
      ),
    ).pipe(Layer.provide(world.layer));
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      const services = yield* Effect.context<
        OrchStore | ThreadManagementService.ThreadManagementService
      >();
      yield* member(CHILD, ROOT, ROOT, { taskId: "task-c" });
      yield* upsertTodo(store, CHILD, { id: "a", title: "A" });
      let sending: Fiber.Fiber<OutboxRow | null, OrchStoreError> | undefined;
      let noteId = "";
      hook = Effect.gen(function* () {
        yield* upsertTodo(store, CHILD, { id: "late", title: "Late", front: FRONT });
        const { notify } = yield* unpark(CHILD, "late");
        noteId = notify!.commandId;
        sending = yield* deliver(notify!).pipe(Effect.forkChild({ startImmediately: true }));
        yield* Deferred.await(started);
        armed = true;
      }).pipe(Effect.provideContext(services), Effect.orDie);
      const [result] = yield* reconcile(ROOT);
      yield* Deferred.succeed(gate, undefined);
      yield* Fiber.join(sending!);
      expect(bubbleTookLate).toBe(true);
      expect(result).toMatchObject({ moved: 2, stayed: 0 });
      expect((yield* openOn(ROOT)).map((row) => row.id)).toEqual(["a", "late"]);
      expect(yield* store.getOutbox(noteId)).toMatchObject({ state: "sent" });
      expect((yield* store.getOutbox(noteId))?.lastError ?? null).toBeNull();
      expect(world.sent.filter((note) => note.commandId === noteId)).toHaveLength(1);
    }).pipe(Effect.provide(Layer.mergeAll(layerWithRoots([ROOT], racing), gatedThreads)));
  },
);

it.effect(
  "a handed-up id keeps its revision on the child, so a reused id unparks afresh instead of replaying the old receipt",
  () => {
    const world = new Phase3World().idle(ROOT);
    ended(world, CHILD, "task-c");
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* member(CHILD, ROOT, ROOT, { taskId: "task-c" });
      yield* upsertTodo(store, CHILD, { id: "same", title: "First", front: FRONT });
      const first = yield* unpark(CHILD, "same");
      expect(first.row.revision).toBe(2);
      yield* deliver(first.notify!);
      expect(yield* store.getOutbox(first.notify!.commandId)).toMatchObject({ state: "sent" });
      expect(yield* reconcile(ROOT)).toMatchObject([{ moved: 1 }]);
      expect((yield* openOn(ROOT)).map((row) => row.title)).toEqual(["First"]);
      expect(yield* store.todos.get(CHILD, "same")).toMatchObject({
        status: "dropped",
        frontState: null,
        closedBy: "system",
        closeReason: "handed_up",
        revision: 3,
      });
      expect(yield* store.todos.openCounts(CHILD)).toEqual({ open: 0, fronts: 0 });
      world.task(ROOT, { id: "task-c2", childThreadId: CHILD, status: "running" });
      yield* member(CHILD, ROOT, ROOT, { taskId: "task-c2" });
      const reused = yield* upsertTodo(store, CHILD, { id: "same", title: "Second", front: FRONT });
      expect(reused.revision).toBeGreaterThan(2);
      const second = yield* unpark(CHILD, "same");
      expect(second.replayed).toBe(false);
      expect(second.notify).toMatchObject({ title: "Second", fromRevision: reused.revision });
      expect(second.notify!.commandId).not.toBe(first.notify!.commandId);
      expect(second.notify!.state).toBe("pending");
    }).pipe(provide(world));
  },
);

it.effect(
  "an ended script worker without a terminal attempt row never bubbles, flags or records an episode",
  () => {
    const world = new Phase3World().idle(ROOT).idle(CHILD);
    let attempts: Effect.Effect<
      ReadonlyArray<{ readonly attemptIndex: number; readonly status: string }>,
      OrchStoreError
    > = Effect.succeed([]);
    const jobs = Layer.mock(WorkflowsJobStore)({
      attemptsOf: () => attempts as never,
      openJobsByCallerThread: () => Effect.succeed([]),
    });
    const episode = `run-s:${attemptKeyOf("work", 0)}`;
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* member(CHILD, ROOT, ROOT, {
        kind: "script_worker",
        taskId: null,
        scriptRunId: "run-s",
        callName: "work",
        attempt: 0,
      });
      yield* upsertTodo(store, CHILD, { id: "a", title: "A" });
      yield* endMember(CHILD);
      const untouched = Effect.gen(function* () {
        expect(yield* reconcile(ROOT)).toEqual([]);
        expect((yield* openOn(CHILD)).map((row) => row.id)).toEqual(["a"]);
        expect(yield* openOn(ROOT)).toEqual([]);
        expect(yield* store.todos.openFlags([CHILD])).toEqual([]);
        expect(yield* store.getMeta(bubbledKey(episode))).toBeNull();
      });
      yield* untouched;
      attempts = Effect.fail(new OrchStoreError({ message: "jobs down" }));
      yield* untouched;
      attempts = Effect.succeed([{ attemptIndex: 0, status: "admitted" }]);
      yield* untouched;
      attempts = Effect.succeed([{ attemptIndex: 0, status: "settled" }]);
      expect(yield* reconcile(ROOT)).toMatchObject([{ episode, moved: 1 }]);
    }).pipe(provide(world), Effect.provide(jobs));
  },
);

it.effect(
  "one root pass hands a grandchild's todo up through its ended parent, and waits while the grandchild is not quiet",
  () => {
    const world = new Phase3World().idle(ROOT);
    ended(world, CHILD, "task-c");
    world
      .idle(GRAND)
      .task(CHILD, { id: "task-g", childThreadId: GRAND, status: "completed", result: "done" })
      .run(GRAND, { id: "run-g", ordinal: 1, status: "running" });
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* member(CHILD, ROOT, ROOT, { taskId: "task-c" });
      yield* member(GRAND, CHILD, ROOT, { taskId: "task-g" });
      yield* upsertTodo(store, GRAND, { id: "g", title: "Grand work" });
      expect(yield* reconcile(ROOT)).toEqual([]);
      expect(yield* store.getMeta(bubbledKey(`${CHILD}:task-c`))).toBeNull();
      expect((yield* openOn(GRAND)).map((row) => row.id)).toEqual(["g"]);
      world.run(GRAND, { id: "run-g", ordinal: 1, status: "completed" });
      expect(yield* reconcile(ROOT)).toMatchObject([{ episode: `${CHILD}:task-c`, moved: 1 }]);
      expect((yield* openOn(ROOT)).map((row) => [row.id, row.title])).toEqual([
        ["g", "Grand work"],
      ]);
      expect(yield* openOn(CHILD)).toEqual([]);
      expect(yield* openOn(GRAND)).toEqual([]);
      expect(yield* store.getMeta(bubbledKey(`${GRAND}:task-g`))).not.toBeNull();
    }).pipe(provide(world));
  },
);

it.effect(
  "defers an ancestor episode while a nested script worker's attempt is unreadable or missing",
  () => {
    const world = new Phase3World().idle(ROOT);
    ended(world, CHILD, "task-c");
    world.idle(GRAND);
    let attempts: Effect.Effect<
      ReadonlyArray<{ readonly attemptIndex: number; readonly status: string }>,
      OrchStoreError
    > = Effect.succeed([]);
    const jobs = Layer.mock(WorkflowsJobStore)({
      openJobs: () => Effect.succeed([]),
      openJobsByCallerThread: () => Effect.succeed([]),
      attemptsOf: () => attempts as never,
    });
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* member(CHILD, ROOT, ROOT, { taskId: "task-c" });
      yield* member(GRAND, CHILD, ROOT, {
        kind: "script_worker",
        scriptRunId: "wf-nested",
        callName: "leaf",
        attempt: 0,
      });
      yield* store.markEnded(GRAND, "2026-12-04T00:00:00.000Z");
      yield* upsertTodo(store, GRAND, { id: "g", title: "Nested script work" });
      expect(yield* reconcile(ROOT)).toEqual([]);
      expect(yield* store.getMeta(bubbledKey(`${CHILD}:task-c`))).toBeNull();
      attempts = Effect.fail(new OrchStoreError({ message: "jobs busy" }));
      expect(yield* reconcile(ROOT)).toEqual([]);
      expect(yield* store.getMeta(bubbledKey(`${CHILD}:task-c`))).toBeNull();
      attempts = Effect.succeed([{ attemptIndex: 0, status: "settled" }]);
      expect(yield* reconcile(ROOT)).toMatchObject([{ episode: `${CHILD}:task-c`, moved: 1 }]);
      expect((yield* openOn(ROOT)).map((row) => [row.id, row.title])).toEqual([
        ["g", "Nested script work"],
      ]);
      expect(yield* openOn(CHILD)).toEqual([]);
      expect(yield* openOn(GRAND)).toEqual([]);
    }).pipe(provide(world), Effect.provide(jobs));
  },
);

it.effect(
  "holds the hand-up while the child has an open blocking question and runs it after the answer",
  () => {
    const world = new Phase3World().idle(ROOT);
    ended(world, CHILD, "task-c");
    world.run(CHILD, { id: "run-1", ordinal: 1, status: "completed" });
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* member(CHILD, ROOT, ROOT, { taskId: "task-c" });
      yield* upsertTodo(store, CHILD, { id: "a", title: "A" });
      yield* endMember(CHILD);
      const seed = (id: string, blocking: boolean) =>
        store.questions.ask({
          questionId: id,
          rootThreadId: ROOT,
          askerThreadId: CHILD,
          askerTaskId: null,
          askerRunId: null,
          askerDepth: 1,
          targetThreadId: ROOT,
          question: `question ${id}`,
          context: null,
          options: [],
          blocking,
          requestNamespace: `provider:${CHILD}`,
          clientRequestId: undefined,
          noteText: "note",
        });
      yield* seed("q-quiet", false);
      yield* seed("q-block", true);
      expect(yield* reconcile(ROOT)).toEqual([]);
      expect((yield* openOn(CHILD)).map((row) => row.id)).toEqual(["a"]);
      yield* store.questions.answer({
        questionId: "q-block",
        by: ROOT,
        answer: "yes",
        textFor: () => "answer",
      });
      expect(yield* reconcile(ROOT)).toHaveLength(1);
      expect(yield* openOn(CHILD)).toEqual([]);
    }).pipe(provide(world));
  },
);

const spied = (world: Phase3World) => {
  const subagentReads = new Map<string, number>();
  const metaManyCalls: Array<number> = [];
  const gate: { afterChildrenRead: Effect.Effect<void> | null } = { afterChildrenRead: null };
  const store = Layer.effect(
    OrchStore,
    Effect.map(OrchStore, (inner) =>
      OrchStore.of({
        ...inner,
        metaMany: (keys) => {
          metaManyCalls.push(keys.length);
          return inner.metaMany(keys);
        },
        membersByParent: (parentThreadId) =>
          inner
            .membersByParent(parentThreadId)
            .pipe(Effect.tap(() => gate.afterChildrenRead ?? Effect.void)),
      }),
    ),
  ).pipe(Layer.provide(layerMemory));
  const threads = Layer.effect(
    ThreadManagementService.ThreadManagementService,
    Effect.map(ThreadManagementService.ThreadManagementService, (inner) =>
      ThreadManagementService.ThreadManagementService.of({
        ...inner,
        getThreadRecords: (id, fields, filter) => {
          if ((fields as ReadonlyArray<string>).includes("subagents"))
            subagentReads.set(String(id), (subagentReads.get(String(id)) ?? 0) + 1);
          return inner.getThreadRecords(id, fields, filter);
        },
      }),
    ),
  ).pipe(Layer.provide(world.layer));
  return {
    subagentReads,
    metaManyCalls,
    gate,
    layer: Layer.mergeAll(layerWithRoots([ROOT], store), threads),
  };
};

const reset = Effect.sync(() => {
  pendingParents.clear();
  queued.clear();
});

it.effect("already bubbled episodes cost one record read and one metaMany call per pass", () => {
  const world = new Phase3World().idle(ROOT);
  ended(world, CHILD, "task-c");
  const spy = spied(world);
  return Effect.gen(function* () {
    yield* reset;
    const store = yield* OrchStore;
    yield* member(CHILD, ROOT, ROOT, { taskId: "task-c" });
    yield* endMember(CHILD);
    yield* store.setMeta(bubbledKey(`${CHILD}:task-c`), "2026-12-04T00:00:00.000Z");
    expect(yield* reconcile(ROOT)).toEqual([]);
    expect(spy.subagentReads.get(ROOT)).toBe(1);
    expect(spy.metaManyCalls).toEqual([1]);
    expect(pendingParents.has(ROOT)).toBe(false);
    ended(world, OTHER, "task-o");
    yield* member(OTHER, ROOT, ROOT, { taskId: "task-o" });
    yield* endMember(OTHER);
    expect(yield* reconcile(ROOT)).toHaveLength(1);
    expect(spy.subagentReads.get(ROOT)).toBe(2);
    expect(spy.metaManyCalls).toEqual([1, 2]);
  }).pipe(Effect.provide(spy.layer));
});

it.effect("a parent stays pending while a child is unfinished and leaves once all bubbled", () => {
  const world = new Phase3World().idle(ROOT).working(CHILD);
  world.task(ROOT, { id: "task-c", childThreadId: CHILD, status: "running" });
  return Effect.gen(function* () {
    yield* reset;
    yield* member(CHILD, ROOT, ROOT, { taskId: "task-c" });
    yield* reconcile(ROOT);
    expect(pendingParents.has(ROOT)).toBe(true);
    world.idle(CHILD).task(ROOT, {
      id: "task-c",
      childThreadId: CHILD,
      status: "completed",
      result: "done",
    });
    yield* endMember(CHILD);
    expect(yield* reconcile(ROOT)).toHaveLength(1);
    expect(pendingParents.has(ROOT)).toBe(false);
  }).pipe(provide(world));
});

it.effect("a terminal child event adds its parent to the pending set and the queue", () =>
  Effect.gen(function* () {
    yield* reset;
    requestBubble(ROOT);
    expect([...pendingParents.keys()]).toEqual([ROOT]);
    expect([...queued]).toEqual([ROOT]);
  }),
);

it.effect(
  "boot seeds the set from candidates, settled ones drop out, and each tick reconciles only pending parents",
  () => {
    const MID_A = "thread:bub-mid-a";
    const MID_B = "thread:bub-mid-b";
    const LEAF_A = "thread:bub-leaf-a";
    const LEAF_B = "thread:bub-leaf-b";
    const DONE_PARENT = "thread:bub-done-parent";
    const DONE_CHILD = "thread:bub-done-child";
    const world = new Phase3World().idle(ROOT);
    for (const [mid, leaf] of [
      [MID_A, LEAF_A],
      [MID_B, LEAF_B],
    ] as const) {
      world
        .working(mid)
        .working(leaf)
        .task(ROOT, { id: `task-${mid}`, childThreadId: mid, status: "running" })
        .task(mid, { id: `task-${leaf}`, childThreadId: leaf, status: "running" });
    }
    world
      .idle(DONE_PARENT)
      .idle(DONE_CHILD)
      .task(ROOT, { id: "task-done-parent", childThreadId: DONE_PARENT, status: "completed" })
      .task(DONE_PARENT, { id: "task-done-child", childThreadId: DONE_CHILD, status: "completed" });
    const spy = spied(world);
    return Effect.gen(function* () {
      yield* reset;
      const store = yield* OrchStore;
      for (const [mid, leaf] of [
        [MID_A, LEAF_A],
        [MID_B, LEAF_B],
      ] as const) {
        yield* member(mid, ROOT, ROOT, { taskId: `task-${mid}` });
        yield* member(leaf, mid, ROOT, { taskId: `task-${leaf}` });
      }
      yield* member(DONE_PARENT, ROOT, ROOT, { taskId: "task-done-parent" });
      yield* member(DONE_CHILD, DONE_PARENT, ROOT, { taskId: "task-done-child" });
      yield* endMember(DONE_PARENT);
      yield* endMember(DONE_CHILD);
      const at = "2026-12-04T00:00:00.000Z";
      yield* store.setMeta(bubbledKey(`${DONE_PARENT}:task-done-parent`), at);
      yield* store.setMeta(bubbledKey(`${DONE_CHILD}:task-done-child`), at);
      yield* Effect.scoped(
        Effect.gen(function* () {
          yield* Layer.build(bubbleLayer);
          yield* TestClock.adjust("1 second");
          const pending = [ROOT, MID_A, MID_B];
          expect([...pendingParents.keys()].toSorted()).toEqual(pending.toSorted());
          expect([...spy.subagentReads.keys()].toSorted()).toEqual(
            [...pending, DONE_PARENT].toSorted(),
          );
          spy.subagentReads.clear();
          yield* TestClock.adjust("1 minute");
          expect([...spy.subagentReads.entries()].toSorted()).toEqual(
            pending.toSorted().map((id) => [id, 1]),
          );
        }),
      );
    }).pipe(Effect.provide(spy.layer));
  },
);

it.effect(
  "a parent dropped without a pass is re-seeded and reconciled after 10 minutes, not before",
  () => {
    const world = new Phase3World().idle(ROOT).working(CHILD);
    world.task(ROOT, { id: "task-c", childThreadId: CHILD, status: "running" });
    const spy = spied(world);
    return Effect.gen(function* () {
      yield* reset;
      yield* member(CHILD, ROOT, ROOT, { taskId: "task-c" });
      yield* Effect.scoped(
        Effect.gen(function* () {
          yield* Layer.build(bubbleLayer);
          yield* TestClock.adjust("1 second");
          expect(spy.subagentReads.get(ROOT)).toBe(1);
          pendingParents.delete(ROOT);
          queued.clear();
          spy.subagentReads.clear();
          yield* TestClock.adjust("598 seconds");
          expect(spy.subagentReads.size).toBe(0);
          expect(pendingParents.has(ROOT)).toBe(false);
          yield* TestClock.adjust("2 seconds");
          expect(spy.subagentReads.get(ROOT)).toBe(1);
          expect(pendingParents.has(ROOT)).toBe(true);
        }),
      );
    }).pipe(Effect.provide(spy.layer));
  },
);

it.effect("a reused child whose member task_id lags still bubbles its second episode", () => {
  const world = new Phase3World().idle(ROOT);
  ended(world, CHILD, "task-1");
  return Effect.gen(function* () {
    yield* reset;
    const store = yield* OrchStore;
    yield* member(CHILD, ROOT, ROOT, { taskId: "task-1" });
    yield* endMember(CHILD);
    expect(yield* reconcile(ROOT)).toMatchObject([{ episode: `${CHILD}:task-1` }]);
    yield* upsertTodo(store, CHILD, { id: "late", title: "Late" });
    ended(world, CHILD, "task-2");
    yield* endMember(CHILD);
    expect(yield* store.getMember(CHILD)).toMatchObject({ taskId: "task-1" });
    expect(yield* reconcile(ROOT)).toMatchObject([{ episode: `${CHILD}:task-2`, moved: 1 }]);
    expect((yield* openOn(ROOT)).map((row) => row.title)).toEqual(["Late"]);
  }).pipe(provide(world));
});

it.effect("the boot seed finds a lagging reused child's unbubbled episode after a restart", () => {
  const world = new Phase3World().idle(ROOT);
  ended(world, CHILD, "task-1");
  return Effect.gen(function* () {
    yield* reset;
    const store = yield* OrchStore;
    yield* member(CHILD, ROOT, ROOT, { taskId: "task-1" });
    yield* endMember(CHILD);
    yield* reconcile(ROOT);
    yield* upsertTodo(store, CHILD, { id: "late", title: "Late" });
    ended(world, CHILD, "task-2");
    yield* reset;
    yield* Effect.scoped(
      Effect.gen(function* () {
        yield* Layer.build(bubbleLayer);
        yield* TestClock.adjust("1 second");
        expect((yield* openOn(ROOT)).map((row) => row.title)).toEqual(["Late"]);
        expect(yield* store.getMeta(bubbledKey(`${CHILD}:task-2`))).not.toBeNull();
      }),
    );
  }).pipe(provide(world));
});

it.effect("a stale pass never evicts a parent re-requested or found pending while it ran", () => {
  const world = new Phase3World().idle(ROOT).working(CHILD);
  world.task(ROOT, { id: "task-c", childThreadId: CHILD, status: "running" });
  const spy = spied(world);
  const stalePass = Effect.gen(function* () {
    const entered = yield* Deferred.make<void>();
    const release = yield* Deferred.make<void>();
    spy.gate.afterChildrenRead = Deferred.succeed(entered, undefined).pipe(
      Effect.andThen(Deferred.await(release)),
    );
    const fiber = yield* reconcile(ROOT).pipe(Effect.forkChild({ startImmediately: true }));
    yield* Deferred.await(entered);
    spy.gate.afterChildrenRead = null;
    return Deferred.succeed(release, undefined).pipe(Effect.andThen(Fiber.join(fiber)));
  });
  return Effect.gen(function* () {
    yield* reset;
    const finish = yield* stalePass;
    requestBubble(ROOT);
    expect(yield* finish).toEqual([]);
    expect(pendingParents.has(ROOT)).toBe(true);
    expect(yield* reconcile(ROOT)).toEqual([]);
    expect(pendingParents.has(ROOT)).toBe(false);
    const finishAgain = yield* stalePass;
    yield* member(CHILD, ROOT, ROOT, { taskId: "task-c" });
    yield* reconcile(ROOT);
    expect(yield* finishAgain).toEqual([]);
    expect(pendingParents.has(ROOT)).toBe(true);
  }).pipe(Effect.provide(spy.layer));
});
