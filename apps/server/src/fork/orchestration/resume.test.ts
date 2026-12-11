import { expect, it } from "@effect/vitest";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";

import { CommandReceiptStoreV2 } from "../../orchestration-v2/CommandReceiptStore.ts";
import { awaitCancelRunner, cancelTaskAsThread, rememberCancelRunner } from "./cancel.ts";
import { handleStoredEvent } from "./membership.ts";
import { putMember, setEnvironmentId } from "./membershipCache.ts";
import { resumeTreeMember } from "./resume.ts";
import { OrchStore } from "./store.ts";
import { FakeWorld, layerWithRoots } from "./testkit.ts";

const ROOT = "root";
const KID = "kid";
const AT = "2026-12-01T00:00:00.000Z";

const mkRun = (id: string, ordinal: number, status: string, over: object = {}) => ({
  id,
  ordinal,
  status,
  startedAt: AT,
  completedAt: status === "queued" ? null : AT,
  createdAt: AT,
  queueHeld: false,
  ...over,
});

const interrupted = mkRun("run-1", 1, "interrupted");
const heldRun = mkRun("run-held", 2, "queued", { queueHeld: true, startedAt: null });

const world = () => {
  const fake = new FakeWorld();
  fake.add(ROOT);
  fake.child(ROOT, KID, `task-${KID}`);
  fake.records.set(KID, { runs: [interrupted] });
  return fake;
};

const receiptsLayer = (known: Map<string, "accepted" | "rejected">) =>
  Layer.mock(CommandReceiptStoreV2)({
    getByCommandId: (commandId) =>
      Effect.succeed(
        known.has(commandId)
          ? Option.some({ commandId, status: known.get(commandId) } as never)
          : Option.none(),
      ),
  });

const env = (fake: FakeWorld, known = new Map<string, "accepted" | "rejected">()) =>
  Layer.mergeAll(layerWithRoots([ROOT]), fake.layer, receiptsLayer(known));

const seed = (
  threadId: string,
  over: Partial<Parameters<OrchStore["Service"]["upsertMember"]>[0]> = {},
) =>
  Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* store.upsertMember({
      threadId,
      rootThreadId: ROOT,
      parentThreadId: ROOT,
      depth: 1,
      kind: "subagent",
      taskId: `task-${threadId}`,
      source: "delegate",
      ...over,
    });
    putMember(threadId, {
      rootThreadId: over.rootThreadId ?? ROOT,
      depth: 1,
      kind: over.kind ?? "subagent",
      parentThreadId: ROOT,
      roleSlug: null,
    });
  });

const resume = (clientRequestId: string, threadId = KID) =>
  resumeTreeMember({ rootThreadId: ROOT, threadId, clientRequestId });

const outcome = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
  effect.pipe(
    Effect.as("ok" as const),
    Effect.catch((error: E) =>
      Effect.succeed(
        error !== null && typeof error === "object" && "reason" in error
          ? (error.reason as string)
          : String((error as { _tag?: string })._tag),
      ),
    ),
  );

const commandIds = (fake: FakeWorld) =>
  fake.dispatched.map((command) => (command as { commandId?: string }).commandId);

it.effect("sends exactly T3's manual continuation fields for an interrupted member", () => {
  const fake = world();
  return Effect.gen(function* () {
    yield* seed(KID);
    yield* resume("r-1");
    expect(fake.dispatched).toEqual([
      {
        type: "message.dispatch",
        commandId: "command:umcode-orch:resume:msg:kid:r-1",
        createdBy: "user",
        creationSource: "web",
        threadId: "kid",
        messageId: "message:umcode-orch:resume:kid:r-1",
        manualContinuationOfRunId: "run-1",
        text: "Continue where you left off.",
        attachments: [],
        dispatchMode: { type: "start_immediately" },
      },
    ]);
  }).pipe(Effect.provide(env(fake)));
});

it.effect("releases held runs through the continuation itself, with no queue.resume", () => {
  const fake = world();
  fake.records.set(KID, { runs: [interrupted, heldRun] });
  return Effect.gen(function* () {
    yield* seed(KID);
    yield* resume("r-1");
    expect(fake.dispatched.map((command) => command.type)).toEqual(["message.dispatch"]);
  }).pipe(Effect.provide(env(fake)));
});

it.effect("resumes the root itself without a member row", () => {
  const fake = world();
  fake.records.set(ROOT, { runs: [interrupted] });
  return Effect.gen(function* () {
    yield* resume("r-1", ROOT);
    expect(fake.dispatched).toEqual([
      expect.objectContaining({
        type: "message.dispatch",
        threadId: ROOT,
        commandId: "command:umcode-orch:resume:msg:root:r-1",
        manualContinuationOfRunId: "run-1",
      }),
    ]);
  }).pipe(Effect.provide(env(fake)));
});

it.effect("resumes a member whose row has already ended", () => {
  const fake = world();
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* seed(KID);
    yield* store.markEnded(KID, AT);
    expect((yield* store.getMember(KID))?.endedAt).not.toBeNull();
    expect(yield* outcome(resume("r-1"))).toBe("ok");
    expect(fake.dispatched).toHaveLength(1);
  }).pipe(Effect.provide(env(fake)));
});

it.effect(
  "answers not found for a deleted member, another root's member and a script worker",
  () => {
    const fake = world();
    fake.add("kid-deleted", { parent: ROOT });
    fake.add("kid-worker", { parent: ROOT });
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* seed("kid-deleted");
      yield* store.softDeleteMember("kid-deleted", AT);
      yield* seed("kid-foreign", { rootThreadId: "other-root" });
      yield* seed("kid-worker", {
        kind: "script_worker",
        taskId: null,
        scriptRunId: "run-w",
        callName: "a",
        attempt: 0,
        childRunId: "child-run",
      });
      expect(yield* outcome(resume("r-1", "kid-deleted"))).toBe("ResumeNotFound");
      expect(yield* outcome(resume("r-1", "kid-foreign"))).toBe("ResumeNotFound");
      expect(yield* outcome(resume("r-1", "kid-worker"))).toBe("ResumeNotFound");
      expect(yield* outcome(resume("r-1", "kid-missing"))).toBe("ResumeNotFound");
      expect(fake.dispatched).toEqual([]);
    }).pipe(Effect.provide(env(fake)));
  },
);

it.effect("sends queue.resume with the queue id and requireIdle when only held runs remain", () => {
  const fake = world();
  fake.records.set(KID, { runs: [mkRun("run-done", 1, "completed"), heldRun] });
  return Effect.gen(function* () {
    yield* seed(KID);
    yield* resume("r-1");
    expect(fake.dispatched).toEqual([
      {
        type: "queue.resume",
        commandId: "command:umcode-orch:resume:queue:kid:r-1",
        threadId: "kid",
        requireIdle: true,
      },
    ]);
  }).pipe(Effect.provide(env(fake)));
});

it.effect(
  "answers already_running without releasing holds when a run starts before dispatch",
  () => {
    const fake = world();
    fake.records.set(KID, { runs: [mkRun("run-done", 1, "completed"), heldRun] });
    fake.dispatchFailures = 1;
    fake.onDispatch = () =>
      void fake.records.set(KID, {
        runs: [mkRun("run-done", 1, "completed"), mkRun("run-new", 2, "running")],
      });
    return Effect.gen(function* () {
      yield* seed(KID);
      expect(yield* outcome(resume("r-1"))).toBe("already_running");
      expect(fake.dispatched).toEqual([
        expect.objectContaining({ type: "queue.resume", requireIdle: true }),
      ]);
    }).pipe(Effect.provide(env(fake)));
  },
);

it.effect(
  "answers already_running when a run starts between preflight and the continuation",
  () => {
    const fake = world();
    fake.dispatchFailures = 1;
    fake.onDispatch = () =>
      void fake.records.set(KID, { runs: [interrupted, mkRun("run-new", 2, "starting")] });
    return Effect.gen(function* () {
      yield* seed(KID);
      expect(yield* outcome(resume("r-1"))).toBe("already_running");
      expect(fake.dispatched).toHaveLength(1);
    }).pipe(Effect.provide(env(fake)));
  },
);

it.effect(
  "answers pending_request when the continuation is rejected behind a pending request",
  () => {
    const fake = world();
    fake.dispatchFailures = 1;
    fake.onDispatch = () =>
      void fake.records.set(KID, { runs: [interrupted], runtimeRequests: [{ status: "pending" }] });
    return Effect.gen(function* () {
      yield* seed(KID);
      expect(yield* outcome(resume("r-1"))).toBe("pending_request");
    }).pipe(Effect.provide(env(fake)));
  },
);

it.effect("keeps the queue-only id and the continuation id disjoint for any request id", () => {
  const fake = world();
  fake.records.set(KID, { runs: [mkRun("run-done", 1, "completed"), heldRun] });
  const known = new Map<string, "accepted" | "rejected">();
  return Effect.gen(function* () {
    yield* seed(KID);
    yield* resume("x");
    known.set("command:umcode-orch:resume:queue:kid:x", "accepted");
    fake.records.set(KID, { runs: [interrupted] });
    yield* resume("x:queue");
    expect(commandIds(fake)).toEqual([
      "command:umcode-orch:resume:queue:kid:x",
      "command:umcode-orch:resume:msg:kid:x%3Aqueue",
    ]);
    expect(new Set(commandIds(fake)).size).toBe(2);
  }).pipe(Effect.provide(env(fake, known)));
});

it.effect(
  "replays an accepted continuation as ok and dispatches nothing, even after a later Stop",
  () => {
    const fake = world();
    const known = new Map([["command:umcode-orch:resume:msg:kid:r-1", "accepted" as const]]);
    fake.records.set(KID, { runs: [interrupted, mkRun("run-2", 3, "interrupted"), heldRun] });
    return Effect.gen(function* () {
      yield* seed(KID);
      expect(yield* outcome(resume("r-1"))).toBe("ok");
      expect(fake.dispatched).toEqual([]);
    }).pipe(Effect.provide(env(fake, known)));
  },
);

it.effect("replays an accepted queue-only resume by re-sending the same queue.resume", () => {
  const fake = world();
  const known = new Map([["command:umcode-orch:resume:queue:kid:r-1", "accepted" as const]]);
  fake.records.set(KID, {
    runs: [mkRun("run-done", 1, "completed"), mkRun("run-2", 2, "running")],
  });
  return Effect.gen(function* () {
    yield* seed(KID);
    expect(yield* outcome(resume("r-1"))).toBe("ok");
    expect(fake.dispatched).toEqual([
      {
        type: "queue.resume",
        commandId: "command:umcode-orch:resume:queue:kid:r-1",
        threadId: "kid",
        requireIdle: true,
      },
    ]);
  }).pipe(Effect.provide(env(fake, known)));
});

it.effect("replays an accepted queue-only resume after a later Stop re-held the queue", () => {
  const fake = world();
  const known = new Map([["command:umcode-orch:resume:queue:kid:r-1", "accepted" as const]]);
  fake.records.set(KID, { runs: [mkRun("run-done", 1, "completed"), heldRun] });
  return Effect.gen(function* () {
    yield* seed(KID);
    expect(yield* outcome(resume("r-1"))).toBe("ok");
    expect(commandIds(fake)).toEqual(["command:umcode-orch:resume:queue:kid:r-1"]);
    expect(fake.dispatched.map((command) => command.type)).toEqual(["queue.resume"]);
  }).pipe(Effect.provide(env(fake, known)));
});

it.effect("never lets colon-containing thread and request ids share a continuation id", () => {
  const fake = world();
  fake.child(ROOT, "thread:a:b", "task-thread:a:b");
  fake.records.set("thread:a:b", { runs: [interrupted] });
  const known = new Map([["command:umcode-orch:resume:msg:thread%3Aa:b%3Ac", "accepted" as const]]);
  return Effect.gen(function* () {
    yield* seed("thread:a");
    yield* seed("thread:a:b");
    expect(yield* outcome(resume("b:c", "thread:a"))).toBe("ok");
    expect(fake.dispatched).toEqual([]);
    expect(yield* outcome(resume("c", "thread:a:b"))).toBe("ok");
    expect(commandIds(fake)).toEqual(["command:umcode-orch:resume:msg:thread%3Aa%3Ab:c"]);
  }).pipe(Effect.provide(env(fake, known)));
});

it.effect("never lets colon-containing thread and request ids share a queue-only id", () => {
  const fake = world();
  fake.child(ROOT, "thread:a:b", "task-thread:a:b");
  const held = { runs: [mkRun("run-done", 1, "completed"), heldRun] };
  fake.records.set("thread:a:b", held);
  const known = new Map([
    ["command:umcode-orch:resume:queue:thread%3Aa:b%3Ac", "accepted" as const],
  ]);
  return Effect.gen(function* () {
    yield* seed("thread:a");
    yield* seed("thread:a:b");
    fake.records.set("thread:a", held);
    yield* resume("b:c", "thread:a");
    yield* resume("c", "thread:a:b");
    expect(commandIds(fake)).toEqual([
      "command:umcode-orch:resume:queue:thread%3Aa:b%3Ac",
      "command:umcode-orch:resume:queue:thread%3Aa%3Ab:c",
    ]);
  }).pipe(Effect.provide(env(fake, known)));
});

it.effect("answers not_resumable for a rejected receipt of either id", () => {
  const fake = world();
  return Effect.gen(function* () {
    yield* seed(KID);
    const primary = new Map([["command:umcode-orch:resume:msg:kid:r-1", "rejected" as const]]);
    const queue = new Map([["command:umcode-orch:resume:queue:kid:r-2", "rejected" as const]]);
    expect(yield* outcome(resume("r-1").pipe(Effect.provide(receiptsLayer(primary))))).toBe(
      "not_resumable",
    );
    expect(yield* outcome(resume("r-2").pipe(Effect.provide(receiptsLayer(queue))))).toBe(
      "not_resumable",
    );
    expect(fake.dispatched).toEqual([]);
  }).pipe(Effect.provide(Layer.mergeAll(layerWithRoots([ROOT]), fake.layer)));
});

it.effect(
  "answers not_resumable for a cancelled run and for a completed run, never a prompt",
  () => {
    const fake = world();
    return Effect.gen(function* () {
      yield* seed(KID);
      fake.records.set(KID, { runs: [mkRun("run-1", 1, "cancelled")] });
      expect(yield* outcome(resume("r-1"))).toBe("not_resumable");
      fake.records.set(KID, { runs: [mkRun("run-1", 1, "completed")] });
      expect(yield* outcome(resume("r-2"))).toBe("not_resumable");
      fake.records.set(KID, { runs: [] });
      expect(yield* outcome(resume("r-3"))).toBe("not_resumable");
      expect(fake.dispatched).toEqual([]);
    }).pipe(Effect.provide(env(fake)));
  },
);

it.effect(
  "answers pending_request and already_running from preflight with nothing dispatched",
  () => {
    const fake = world();
    return Effect.gen(function* () {
      yield* seed(KID);
      fake.records.set(KID, { runs: [interrupted], runtimeRequests: [{ status: "pending" }] });
      expect(yield* outcome(resume("r-1"))).toBe("pending_request");
      for (const status of ["preparing", "starting", "running", "waiting"]) {
        fake.records.set(KID, { runs: [mkRun("run-live", 1, status)] });
        expect(yield* outcome(resume(`r-${status}`))).toBe("already_running");
      }
      expect(fake.dispatched).toEqual([]);
    }).pipe(Effect.provide(env(fake)));
  },
);

it.effect(
  "queues the continuation behind an unfinished worktree setup without queue.resume",
  () => {
    const fake = world();
    const setup = mkRun("run-setup", 1, "interrupted", {
      startedAt: null,
      workspacePreparation: { type: "worktree" },
    });
    fake.records.set(KID, { runs: [setup, heldRun] });
    return Effect.gen(function* () {
      yield* seed(KID);
      expect(yield* outcome(resume("r-1"))).toBe("ok");
      expect(fake.dispatched).toEqual([
        expect.objectContaining({
          type: "message.dispatch",
          manualContinuationOfRunId: "run-setup",
          dispatchMode: { type: "start_immediately" },
        }),
      ]);
      expect(fake.dispatched.some((command) => command.type === "queue.resume")).toBe(false);
    }).pipe(Effect.provide(env(fake)));
  },
);

const sub = (sequence: number, owner: string, id: string, child: string, status: string) =>
  ({
    sequence,
    commandId: null,
    event: {
      type: "subagent.updated",
      threadId: owner,
      occurredAt: DateTime.makeUnsafe("2026-12-01T00:00:00.000Z"),
      payload: { id, threadId: owner, childThreadId: child, origin: "app_owned", status },
    },
  }) as never;

const setTask = (fake: FakeWorld, owner: string, id: string, child: string, status: string) => {
  const tasks = fake.threads.get(owner)!.tasks;
  const found = tasks.find((task) => task.id === id);
  if (found === undefined) tasks.push({ id, childThreadId: child, status });
  else found.status = status;
};

const withRunner = <A, E, R>(
  body: (seen: Array<string>) => Effect.Effect<A, E, R>,
): Effect.Effect<A, E, R> =>
  Effect.acquireUseRelease(
    Effect.sync(() => {
      const seen: Array<string> = [];
      rememberCancelRunner((_scope, input) => {
        seen.push(input.taskId);
        return Effect.succeed({ taskId: input.taskId, status: "cancel_requested" } as never);
      });
      setEnvironmentId("environment:local");
      return seen;
    }),
    body,
    () =>
      awaitCancelRunner.pipe(
        Effect.andThen(
          Effect.sync(() => {
            rememberCancelRunner(undefined);
            setEnvironmentId(undefined);
          }),
        ),
      ),
  );

const cancelCode = (owner: string, taskId: string) =>
  cancelTaskAsThread(owner, { taskId } as never).pipe(
    Effect.as("stopped"),
    Effect.catch((error: unknown) => Effect.succeed((error as { code: string }).code)),
  );

const bindingWorld = () => {
  const fake = new FakeWorld();
  fake.add(ROOT);
  fake.child(ROOT, "lead", "task-lead");
  fake.child("lead", "leaf", "task-leaf");
  fake.records.set("lead", { runs: [interrupted] });
  fake.records.set("leaf", { runs: [interrupted] });
  return fake;
};

const seedChain = Effect.gen(function* () {
  yield* seed("lead");
  yield* seed("leaf", { parentThreadId: "lead", depth: 2 });
});

const levels = [
  { depth: "child", owner: ROOT, child: "lead", first: "task-lead", followUp: "task-lead-f" },
  {
    depth: "nested grandchild",
    owner: "lead",
    child: "leaf",
    first: "task-leaf",
    followUp: "task-leaf-f",
  },
];

it.effect.each(levels)(
  "stops a $depth again through its follow-up task after Stop then Resume",
  ({ owner, child, first, followUp }) => {
    const fake = bindingWorld();
    return withRunner((seen) =>
      Effect.gen(function* () {
        const store = yield* OrchStore;
        yield* seedChain;
        setTask(fake, owner, first, child, "interrupted");
        yield* handleStoredEvent(sub(1, owner, first, child, "interrupted"));
        expect((yield* store.getMember(child))?.endedAt).not.toBeNull();

        yield* resume("r-1", child);
        expect(fake.dispatched).toEqual([
          expect.objectContaining({ type: "message.dispatch", threadId: child }),
        ]);
        setTask(fake, owner, followUp, child, "running");
        yield* handleStoredEvent(sub(2, owner, followUp, child, "running"));

        expect(yield* store.getMember(child)).toMatchObject({ taskId: followUp, endedAt: null });
        expect((yield* store.memberByTask(followUp))?.threadId).toBe(child);
        expect(yield* store.memberByTask(first)).toBeNull();

        if (owner === ROOT) {
          expect(yield* cancelCode(ROOT, first)).toBe("task_not_cancellable");
          expect(seen).toEqual([]);
        }
        expect(yield* cancelCode(ROOT, followUp)).toBe("stopped");
        expect(seen).toEqual([followUp]);
      }),
    ).pipe(Effect.provide(env(fake)));
  },
);

it.effect.each(
  levels.flatMap((level) =>
    (["completed", "failed"] as const).map((status) => ({ ...level, status })),
  ),
)(
  "ends a $depth row when its resumed follow-up $status",
  ({ owner, child, first, followUp, status }) => {
    const fake = bindingWorld();
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* seedChain;
      setTask(fake, owner, first, child, "interrupted");
      yield* handleStoredEvent(sub(1, owner, first, child, "interrupted"));
      yield* resume("r-1", child);
      setTask(fake, owner, followUp, child, "running");
      yield* handleStoredEvent(sub(2, owner, followUp, child, "running"));
      expect((yield* store.getMember(child))?.endedAt).toBeNull();

      setTask(fake, owner, followUp, child, status);
      yield* handleStoredEvent(sub(3, owner, followUp, child, status));
      expect(yield* store.getMember(child)).toMatchObject({ taskId: followUp });
      expect((yield* store.getMember(child))?.endedAt).not.toBeNull();
      expect(yield* store.activeCount(ROOT)).toBe(1);
    }).pipe(Effect.provide(env(fake)));
  },
);

it.effect(
  "rejects a stale terminal task id after a follow-up was registered, stopping nothing",
  () => {
    const fake = bindingWorld();
    return withRunner((seen) =>
      Effect.gen(function* () {
        yield* seedChain;
        setTask(fake, ROOT, "task-lead", "lead", "completed");
        setTask(fake, ROOT, "task-lead-f", "lead", "running");
        expect(yield* cancelCode(ROOT, "task-lead")).toBe("task_not_cancellable");
        expect(seen).toEqual([]);
        expect(fake.dispatched).toEqual([]);
      }),
    ).pipe(Effect.provide(env(fake)));
  },
);

it.effect("keeps the row on the oldest active task while a queued sibling waits", () => {
  const fake = bindingWorld();
  return withRunner((seen) =>
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* seedChain;
      setTask(fake, ROOT, "task-lead", "lead", "running");
      setTask(fake, ROOT, "task-lead-f2", "lead", "idle");
      yield* handleStoredEvent(sub(1, ROOT, "task-lead-f2", "lead", "idle"));
      expect((yield* store.getMember("lead"))?.taskId).toBe("task-lead");

      expect(yield* cancelCode(ROOT, "task-lead")).toBe("stopped");
      expect(seen).toEqual(["task-lead"]);

      setTask(fake, ROOT, "task-lead", "lead", "interrupted");
      yield* handleStoredEvent(sub(2, ROOT, "task-lead", "lead", "interrupted"));
      expect(yield* store.getMember("lead")).toMatchObject({
        taskId: "task-lead-f2",
        endedAt: null,
      });
      yield* handleStoredEvent(sub(3, ROOT, "task-lead-f2", "lead", "idle"));
      expect(yield* store.getMember("lead")).toMatchObject({
        taskId: "task-lead-f2",
        endedAt: null,
      });
      expect(fake.sent).toEqual([]);
    }),
  ).pipe(Effect.provide(env(fake)));
});

it.effect(
  "ends the row when an executing sibling finalizes interrupted after the named task",
  () => {
    const fake = bindingWorld();
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* seedChain;
      setTask(fake, ROOT, "task-lead", "lead", "running");
      setTask(fake, ROOT, "task-lead-f2", "lead", "running");
      yield* handleStoredEvent(sub(1, ROOT, "task-lead-f2", "lead", "running"));
      expect((yield* store.getMember("lead"))?.taskId).toBe("task-lead");
      setTask(fake, ROOT, "task-lead", "lead", "interrupted");
      setTask(fake, ROOT, "task-lead-f2", "lead", "interrupted");
      yield* handleStoredEvent(sub(2, ROOT, "task-lead", "lead", "interrupted"));
      yield* handleStoredEvent(sub(3, ROOT, "task-lead-f2", "lead", "interrupted"));
      expect((yield* store.getMember("lead"))?.endedAt).not.toBeNull();
      expect(fake.sent).toEqual([]);
    }).pipe(Effect.provide(env(fake)));
  },
);
