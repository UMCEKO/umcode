import * as NodeSqlite from "node:sqlite";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import {
  OrchestratorMcpFailure,
  type OrchestratorMcpTaskCancelInput,
  type OrchestratorMcpTaskCancelResult,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";

import type * as McpInvocationContext from "../../mcp/McpInvocationContext.ts";
import { CommandReceiptStoreV2 } from "../../orchestration-v2/CommandReceiptStore.ts";
import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import { Workflows } from "../../workflows/Workflows.ts";
import { layerMemory as workflowsLayer, WorkflowsJobStore } from "../workflows/store.ts";
import { barrierOver } from "./admission.ts";
import {
  cancelLimits,
  cascadeCancelledChild,
  forkCancelTask,
  rememberCancelRunner,
} from "./cancel.ts";
import {
  applyMode,
  drainPendingCascades,
  handleStoredEvent,
  pumpCascades,
  recordCascadeIntent,
} from "./membership.ts";
import { openFallback, putMember, readStopReceipt } from "./membershipCache.ts";
import { OrchStore, OrchStoreError } from "./store.ts";
import { FakeWorld, layerWithRoots, withProjection } from "./testkit.ts";

const scopeOf = (threadId: string): McpInvocationContext.McpThreadInvocationScope =>
  ({
    environmentId: "environment:local",
    requestNamespace: "ns",
    thread: { threadId, providerSessionId: "s", providerInstanceId: "codex" },
    client: undefined,
    capabilities: new Set(["orchestration"]),
    issuedAt: 1,
  }) as never;

const cancelInput = (taskId: string): OrchestratorMcpTaskCancelInput =>
  ({ taskId, reason: "no longer needed" }) as never;

const cancelled = {
  taskId: "t",
  status: "cancel_requested",
} as unknown as OrchestratorMcpTaskCancelResult;

interface Seen {
  readonly threadId: string;
  readonly subagent: boolean | undefined;
  readonly taskId: string;
}

const recorder = () => {
  const seen: Array<Seen> = [];
  const run = (
    scope: McpInvocationContext.McpInvocationScope,
    input: OrchestratorMcpTaskCancelInput,
  ) => {
    seen.push({
      threadId: scope.thread!.threadId,
      subagent: scope.thread!.subagent,
      taskId: input.taskId,
    });
    return Effect.succeed(cancelled);
  };
  return { seen, run };
};

const member = (
  store: OrchStore["Service"],
  threadId: string,
  parentThreadId: string,
  depth: number,
  taskId: string,
) =>
  Effect.gen(function* () {
    yield* store.upsertMember({
      threadId,
      rootThreadId: "root",
      parentThreadId,
      depth,
      kind: "subagent",
      taskId,
      source: "delegate",
    });
    putMember(threadId, {
      rootThreadId: "root",
      depth,
      kind: "subagent",
      parentThreadId,
      roleSlug: null,
    });
  });

const tree = () => {
  const fake = new FakeWorld();
  fake.add("root");
  fake.child("root", "lead", "task-lead");
  fake.child("lead", "worker", "task-worker");
  fake.child("worker", "leaf", "task-leaf");
  return fake;
};

const seed = Effect.gen(function* () {
  const store = yield* OrchStore;
  yield* member(store, "lead", "root", 1, "task-lead");
  yield* member(store, "worker", "lead", 2, "task-worker");
  yield* member(store, "leaf", "worker", 3, "task-leaf");
  return store;
});

const env = (fake: FakeWorld, scripts = false) => {
  const base = Layer.mergeAll(layerWithRoots(["root"]), fake.layer);
  return scripts ? Layer.mergeAll(base, workflowsLayer) : base;
};

it.effect("passes a non-member and the caller's own task straight to upstream", () => {
  const fake = tree();
  fake.add("outsider");
  const { seen, run } = recorder();
  return Effect.gen(function* () {
    yield* seed;
    yield* forkCancelTask(scopeOf("outsider"), cancelInput("task-worker"), run);
    yield* forkCancelTask(scopeOf("root"), cancelInput("task-lead"), run);
    expect(seen.map((entry) => entry.threadId)).toEqual(["outsider", "root"]);
    expect(seen[1]!.subagent).toBeUndefined();
  }).pipe(Effect.provide(env(fake)));
});

it.effect("cancels a grandchild as its owner, tells the owner and clears the barrier", () => {
  const fake = tree();
  const { seen, run } = recorder();
  return Effect.gen(function* () {
    yield* seed;
    const result = yield* forkCancelTask(scopeOf("root"), cancelInput("task-worker"), run);
    expect(result.status).toBe("cancel_requested");
    expect(seen[0]).toMatchObject({ threadId: "lead", subagent: true, taskId: "task-worker" });
    expect(barrierOver("worker")).toBeUndefined();
    expect(barrierOver("leaf")).toBeUndefined();
    const note = fake.sent.find((entry) => entry.threadId === "lead");
    expect(note?.text).toContain(
      "Your delegated task task-worker (task-worker) was cancelled by ancestor",
    );
    expect(note?.text).toContain("no longer needed");
    expect(fake.calls.every((call) => call.startsWith("getThreadRecords:"))).toBe(true);
  }).pipe(Effect.provide(env(fake)));
});

it.effect("sends the ancestor note under a stable id, once", () => {
  const fake = tree();
  const { run } = recorder();
  return Effect.gen(function* () {
    const store = yield* seed;
    yield* forkCancelTask(scopeOf("root"), cancelInput("task-worker"), run);
    yield* forkCancelTask(scopeOf("root"), cancelInput("task-worker"), run);
    const notes = fake.sent.filter((entry) => entry.threadId === "lead");
    expect(notes).toHaveLength(1);
    expect(notes[0]!.commandId).toBe("command:umcode-orch:ancestor-cancel:task-worker");
    expect(yield* store.getOutbox(notes[0]!.commandId)).toMatchObject({
      state: "sent",
      delivery: "queued",
    });
  }).pipe(Effect.provide(env(fake)));
});

it.effect("refuses on the one effective ceiling and stops nothing", () => {
  const fake = tree();
  fake.threads.get("lead")!.runtimeMode = "auto-accept-edits";
  fake.threads.get("leaf")!.runtimeMode = "full-access";
  const { seen, run } = recorder();
  return Effect.gen(function* () {
    yield* seed;
    const refused = yield* forkCancelTask(scopeOf("root"), cancelInput("task-worker"), run).pipe(
      Effect.flip,
    );
    expect(refused.code).toBe("runtime_mode_escalation_denied");
    expect(seen).toHaveLength(0);
    expect(fake.sent).toHaveLength(0);
    expect(barrierOver("worker")).toBeUndefined();
  }).pipe(Effect.provide(env(fake)));
});

it.effect("refuses on an interaction mode above the ceiling too", () => {
  const fake = tree();
  fake.threads.get("lead")!.interactionMode = "plan";
  const { seen, run } = recorder();
  return Effect.gen(function* () {
    yield* seed;
    const refused = yield* forkCancelTask(scopeOf("root"), cancelInput("task-worker"), run).pipe(
      Effect.flip,
    );
    expect(refused.code).toBe("interaction_mode_escalation_denied");
    expect(seen).toHaveLength(0);
  }).pipe(Effect.provide(env(fake)));
});

it.effect("falls back to upstream when the task record no longer matches the member row", () => {
  const fake = tree();
  fake.threads.get("lead")!.tasks.find((task) => task.id === "task-worker")!.disposed = true;
  const { seen, run } = recorder();
  return Effect.gen(function* () {
    yield* seed;
    yield* forkCancelTask(scopeOf("root"), cancelInput("task-worker"), run);
    expect(seen[0]).toMatchObject({ threadId: "root" });
  }).pipe(Effect.provide(env(fake)));
});

const withScript = (
  callerThreadId: string,
  modes: { readonly runtimeMode: string; readonly interactionMode: string },
) =>
  Effect.gen(function* () {
    const jobs = yield* WorkflowsJobStore;
    yield* jobs.admit({
      startKey: `key-${callerThreadId}`,
      hostVersion: 1,
      callerThreadId,
      projectId: "project",
      payloadJson: JSON.stringify(modes),
    });
    yield* jobs.started(`key-${callerThreadId}`, `run-${callerThreadId}`);
  });

const workflowsSpy = (stopped: Array<string>) =>
  Layer.mock(Workflows)({
    cancel: (runId: string) => Effect.sync(() => void stopped.push(runId)),
  });

it.effect("stops a script of a cancelled subtree, within the ceiling", () => {
  const fake = tree();
  const stopped: Array<string> = [];
  const { run } = recorder();
  return Effect.gen(function* () {
    yield* seed;
    yield* withScript("leaf", { runtimeMode: "full-access", interactionMode: "default" });
    yield* forkCancelTask(scopeOf("root"), cancelInput("task-worker"), run);
    expect(stopped).toEqual(["run-leaf"]);
  }).pipe(Effect.provide(Layer.mergeAll(env(fake, true), workflowsSpy(stopped))));
});

it.effect("refuses when a script in the subtree runs above the ceiling", () => {
  const fake = tree();
  fake.threads.get("lead")!.runtimeMode = "auto";
  const stopped: Array<string> = [];
  const { seen, run } = recorder();
  return Effect.gen(function* () {
    yield* seed;
    fake.threads.get("leaf")!.runtimeMode = "auto";
    yield* withScript("leaf", { runtimeMode: "full-access", interactionMode: "default" });
    const refused = yield* forkCancelTask(scopeOf("root"), cancelInput("task-worker"), run).pipe(
      Effect.flip,
    );
    expect(refused.code).toBe("runtime_mode_escalation_denied");
    expect(seen).toHaveLength(0);
    expect(stopped).toHaveLength(0);
  }).pipe(Effect.provide(Layer.mergeAll(env(fake, true), workflowsSpy(stopped))));
});

it.effect("cascades into the subagents of a script worker", () => {
  const fake = tree();
  fake.add("sw", { parent: "leaf", relationship: null, workflowRunId: "child-run" });
  fake.child("sw", "nested", "task-nested");
  const stopped: Array<string> = [];
  const { seen, run } = recorder();
  return withProjection([{ id: "sw", payload: { workflowRun: { runId: "child-run" } } }], () =>
    Effect.gen(function* () {
      const store = yield* seed;
      yield* withScript("leaf", { runtimeMode: "full-access", interactionMode: "default" });
      const jobs = yield* WorkflowsJobStore;
      yield* jobs.appendCall("run-leaf", "a", { callHash: "h", call: {} });
      yield* jobs.setChild("run-leaf", "a", "child-run");
      yield* store.upsertMember({
        threadId: "sw",
        rootThreadId: "root",
        parentThreadId: "leaf",
        depth: 4,
        kind: "script_worker",
        scriptRunId: "run-leaf",
        callName: "a",
        attempt: 0,
        childRunId: "child-run",
        source: "delegate",
      });
      putMember("sw", {
        rootThreadId: "root",
        depth: 4,
        kind: "script_worker",
        roleSlug: null,
        parentThreadId: "leaf",
      });
      yield* forkCancelTask(scopeOf("root"), cancelInput("task-worker"), run);
      expect(stopped).toContain("run-leaf");
      expect(seen.map((entry) => `${entry.threadId}:${entry.taskId}`)).toEqual([
        "lead:task-worker",
        "sw:task-nested",
      ]);
    }).pipe(Effect.provide(Layer.mergeAll(env(fake, true), workflowsSpy(stopped)))),
  );
});

const LOW = "auto-accept-edits";

const workerWorld = () => {
  const fake = tree();
  fake.add("sw", { parent: "leaf", workflowRunId: "child-run" });
  fake.threads.get("sw")!.relationship = null;
  fake.child("sw", "nested", "task-nested");
  for (const thread of fake.threads.values()) thread.runtimeMode = LOW;
  return fake;
};

const seedWorker = (stopped: Array<string>) =>
  Effect.gen(function* () {
    const store = yield* seed;
    yield* withScript("leaf", { runtimeMode: LOW, interactionMode: "default" });
    const jobs = yield* WorkflowsJobStore;
    yield* jobs.appendCall("run-leaf", "a", { callHash: "h", call: {} });
    yield* jobs.setChild("run-leaf", "a", "child-run");
    yield* store.upsertMember({
      threadId: "sw",
      rootThreadId: "root",
      parentThreadId: "leaf",
      depth: 4,
      kind: "script_worker",
      scriptRunId: "run-leaf",
      callName: "a",
      attempt: 0,
      childRunId: "child-run",
      source: "delegate",
    });
    putMember("sw", {
      rootThreadId: "root",
      depth: 4,
      kind: "script_worker",
      roleSlug: null,
      parentThreadId: "leaf",
    });
    return stopped;
  });

const workerEnv = (fake: FakeWorld, stopped: Array<string>) =>
  Layer.mergeAll(env(fake, true), workflowsSpy(stopped));

const withSw = <A, E, R>(body: Effect.Effect<A, E, R>) =>
  withProjection([{ id: "sw", payload: { workflowRun: { runId: "child-run" } } }], () => body);

it.effect(
  "refuses the whole cancel when a delegate under a script worker is above the ceiling",
  () => {
    const fake = workerWorld();
    fake.threads.get("nested")!.runtimeMode = "full-access";
    const stopped: Array<string> = [];
    const { seen, run } = recorder();
    return withSw(
      Effect.gen(function* () {
        yield* seedWorker(stopped);
        const refused = yield* forkCancelTask(
          scopeOf("root"),
          cancelInput("task-worker"),
          run,
        ).pipe(Effect.flip);
        expect(refused.code).toBe("runtime_mode_escalation_denied");
        expect(refused.message).toContain("nested");
        expect(seen).toHaveLength(0);
        expect(stopped).toHaveLength(0);
        expect(barrierOver("sw")).toBeUndefined();
      }).pipe(Effect.provide(workerEnv(fake, stopped))),
    );
  },
);

it.effect(
  "refuses when a linked child hangs off a script worker that runs above the ceiling",
  () => {
    const fake = workerWorld();
    fake.threads.get("sw")!.runtimeMode = "full-access";
    fake.threads.get("sw")!.tasks.push({
      id: "task-remote",
      childThreadId: null,
      status: "running",
      remote: true,
    });
    const stopped: Array<string> = [];
    const { seen, run } = recorder();
    return withSw(
      Effect.gen(function* () {
        yield* seedWorker(stopped);
        const refused = yield* forkCancelTask(
          scopeOf("root"),
          cancelInput("task-worker"),
          run,
        ).pipe(Effect.flip);
        expect(refused.code).toBe("runtime_mode_escalation_denied");
        expect(seen).toHaveLength(0);
        expect(stopped).toHaveLength(0);
      }).pipe(Effect.provide(workerEnv(fake, stopped))),
    );
  },
);

it.effect("never stops the workers of a script that already ended", () => {
  const fake = workerWorld();
  fake.threads.get("nested")!.runtimeMode = "full-access";
  const stopped: Array<string> = [];
  const { seen, run } = recorder();
  return withSw(
    Effect.gen(function* () {
      yield* seedWorker(stopped);
      const jobs = yield* WorkflowsJobStore;
      yield* jobs.appendSettle("run-leaf", "a", { outcome: { ok: true, value: 1 } });
      yield* forkCancelTask(scopeOf("root"), cancelInput("task-worker"), run);
      expect(seen.map((entry) => entry.taskId)).toEqual(["task-worker"]);
    }).pipe(Effect.provide(workerEnv(fake, stopped))),
  );
});

it.effect("refuses a subtree past the check limit instead of stopping part of it", () => {
  const fake = tree();
  const stopped: Array<string> = [];
  const { seen, run } = recorder();
  cancelLimits.maxCollected = 1;
  return Effect.gen(function* () {
    yield* seed;
    const refused = yield* forkCancelTask(scopeOf("root"), cancelInput("task-worker"), run).pipe(
      Effect.flip,
    );
    expect(refused.code).toBe("orchestration_error");
    expect(refused.message).toContain("Nothing was stopped");
    expect(seen).toHaveLength(0);
    expect(barrierOver("worker")).toBeUndefined();
  }).pipe(
    Effect.provide(workerEnv(fake, stopped)),
    Effect.ensuring(Effect.sync(() => void (cancelLimits.maxCollected = 2_000))),
  );
});

it.effect("stops a local child that appeared during the cancel, as its owner", () => {
  const fake = tree();
  const seen: Array<string> = [];
  const run = (
    scope: McpInvocationContext.McpInvocationScope,
    input: OrchestratorMcpTaskCancelInput,
  ) => {
    seen.push(`${scope.thread!.threadId}:${input.taskId}`);
    if (input.taskId === "task-worker") fake.child("worker", "late", "task-late");
    return Effect.succeed(cancelled);
  };
  return Effect.gen(function* () {
    yield* seed;
    yield* forkCancelTask(scopeOf("root"), cancelInput("task-worker"), run);
    expect(seen).toEqual(["lead:task-worker", "worker:task-late"]);
    expect(barrierOver("late")).toBeUndefined();
  }).pipe(Effect.provide(env(fake)));
});

it.effect("stops a linked child that appeared during the cancel, as its owner", () => {
  const fake = tree();
  const seen: Array<string> = [];
  const run = (
    scope: McpInvocationContext.McpInvocationScope,
    input: OrchestratorMcpTaskCancelInput,
  ) => {
    seen.push(`${scope.thread!.threadId}:${input.taskId}`);
    if (input.taskId === "task-worker") {
      fake.threads.get("worker")!.tasks.push({
        id: "task-peer",
        childThreadId: null,
        status: "running",
        remote: true,
      });
    }
    return Effect.succeed(cancelled);
  };
  return Effect.gen(function* () {
    yield* seed;
    yield* forkCancelTask(scopeOf("root"), cancelInput("task-worker"), run);
    expect(seen).toEqual(["lead:task-worker", "worker:task-peer"]);
  }).pipe(Effect.provide(env(fake)));
});

it.effect(
  "clears every barrier id, the swept ones too, when the cancel is interrupted midway",
  () => {
    const fake = tree();
    const run = (
      _scope: McpInvocationContext.McpInvocationScope,
      input: OrchestratorMcpTaskCancelInput,
    ) => {
      if (input.taskId === "task-late") return Effect.interrupt;
      fake.child("worker", "late", "task-late");
      return Effect.succeed(cancelled);
    };
    return Effect.gen(function* () {
      yield* seed;
      const exit = yield* forkCancelTask(scopeOf("root"), cancelInput("task-worker"), run).pipe(
        Effect.exit,
      );
      expect(Exit.isFailure(exit)).toBe(true);
      for (const id of ["worker", "leaf", "late"]) expect(barrierOver(id)).toBeUndefined();
    }).pipe(Effect.provide(env(fake)));
  },
);

it.effect("still stops the rest of the plan and answers when one late stop dies", () => {
  const fake = tree();
  const seen: Array<string> = [];
  const run = (
    _scope: McpInvocationContext.McpInvocationScope,
    input: OrchestratorMcpTaskCancelInput,
  ) => {
    seen.push(input.taskId);
    if (input.taskId === "task-late") return Effect.die("boom");
    if (input.taskId === "task-worker") {
      fake.child("worker", "late", "task-late");
      fake.child("worker", "later", "task-later");
    }
    return Effect.succeed(cancelled);
  };
  return Effect.gen(function* () {
    yield* seed;
    expect(yield* forkCancelTask(scopeOf("root"), cancelInput("task-worker"), run)).toEqual(
      cancelled,
    );
    expect(seen).toEqual(["task-worker", "task-late", "task-later"]);
  }).pipe(Effect.provide(env(fake)));
});

it.effect("stops a linked task owned directly by a script worker", () => {
  const fake = workerWorld();
  fake.threads.get("sw")!.tasks.push({
    id: "task-remote",
    childThreadId: null,
    status: "running",
    remote: true,
  });
  const stopped: Array<string> = [];
  const { seen, run } = recorder();
  return withSw(
    Effect.gen(function* () {
      yield* seedWorker(stopped);
      yield* forkCancelTask(scopeOf("root"), cancelInput("task-worker"), run);
      expect(seen.map((entry) => `${entry.threadId}:${entry.taskId}`)).toEqual([
        "lead:task-worker",
        "sw:task-nested",
        "sw:task-remote",
      ]);
      expect(stopped).toEqual(["run-leaf"]);
    }).pipe(Effect.provide(workerEnv(fake, stopped))),
  );
});

it.effect(
  "leaves a script running when a worker rose above the ceiling after the preflight",
  () => {
    const fake = workerWorld();
    const stopped: Array<string> = [];
    const seen: Array<string> = [];
    const run = (
      scope: McpInvocationContext.McpInvocationScope,
      input: OrchestratorMcpTaskCancelInput,
    ) => {
      seen.push(`${scope.thread!.threadId}:${input.taskId}`);
      if (input.taskId === "task-worker") fake.threads.get("sw")!.runtimeMode = "full-access";
      return Effect.succeed(cancelled);
    };
    return withSw(
      Effect.gen(function* () {
        yield* seedWorker(stopped);
        yield* forkCancelTask(scopeOf("root"), cancelInput("task-worker"), run);
        expect(stopped).toEqual([]);
        expect(seen).toEqual(["lead:task-worker"]);
        expect(barrierOver("sw")).toBeUndefined();
      }).pipe(Effect.provide(workerEnv(fake, stopped))),
    );
  },
);

it.effect(
  "runs the same plan for a task cancelled upstream, delegates of its workers included",
  () => {
    const fake = workerWorld();
    fake.threads.get("sw")!.tasks.push({
      id: "task-remote",
      childThreadId: null,
      status: "running",
      remote: true,
    });
    const stopped: Array<string> = [];
    const { seen, run } = recorder();
    return withSw(
      Effect.gen(function* () {
        yield* seedWorker(stopped);
        rememberCancelRunner(run);
        yield* cascadeCancelledChild({ ownerThreadId: "lead", childThreadId: "worker" });
        expect(stopped).toEqual(["run-leaf"]);
        expect(seen.map((entry) => `${entry.threadId}:${entry.taskId}`)).toEqual([
          "sw:task-nested",
          "sw:task-remote",
        ]);
      }).pipe(
        Effect.provide(workerEnv(fake, stopped)),
        Effect.ensuring(Effect.sync(() => rememberCancelRunner(undefined))),
      ),
    );
  },
);

it.effect("cascades only the scripts when no cancel runner is known yet", () => {
  const fake = workerWorld();
  const stopped: Array<string> = [];
  return withSw(
    Effect.gen(function* () {
      yield* seedWorker(stopped);
      rememberCancelRunner(undefined);
      yield* cascadeCancelledChild({ ownerThreadId: "lead", childThreadId: "worker" });
      expect(stopped).toEqual(["run-leaf"]);
    }).pipe(Effect.provide(workerEnv(fake, stopped))),
  );
});

it.effect(
  "recovers a worker's delegate after forkCancelTask is interrupted right after the script stops and settles",
  () => {
    const fake = workerWorld();
    const stopped: Array<string> = [];
    const { seen, run } = recorder();
    return withSw(
      Effect.gen(function* () {
        const store = yield* OrchStore;
        const jobs = yield* WorkflowsJobStore;
        yield* seedWorker(stopped);
        const interruptingWorkflows = Layer.mock(Workflows)({
          cancel: (runId) =>
            Effect.gen(function* () {
              stopped.push(runId);
              yield* jobs.appendSettle(runId, "a", {
                outcome: { ok: false, reason: "cancelled" },
              });
              yield* jobs.transition(runId, ["running"], "ended");
              return yield* Effect.interrupt;
            }).pipe(Effect.orDie),
        });
        const fiber = yield* Effect.forkChild(
          forkCancelTask(scopeOf("root"), cancelInput("task-worker"), run).pipe(
            Effect.provide(interruptingWorkflows),
          ),
        );
        const exit = yield* Fiber.await(fiber);
        expect(Exit.isFailure(exit)).toBe(true);
        expect(stopped).toEqual(["run-leaf"]);
        expect(seen.map((entry) => `${entry.threadId}:${entry.taskId}`)).toEqual([
          "lead:task-worker",
        ]);
        expect(yield* jobs.openJobsByCallerThread("worker")).toEqual([]);
        expect(yield* jobs.liveWorkersOfRun("run-leaf")).toEqual([]);
        fake.threads.get("worker")!.tasks[0]!.status = "cancelled";
        yield* handleStoredEvent({
          sequence: 1,
          commandId: null,
          event: {
            eventId: "e-1",
            occurredAt: DateTime.makeUnsafe("2026-01-01T00:00:00.000Z"),
            type: "subagent.updated",
            payload: {
              id: "task-worker",
              threadId: "lead",
              childThreadId: "worker",
              origin: "app_owned",
              status: "cancelled",
            },
          },
        } as never);
        expect(yield* drainPendingCascades()).toBe(0);
        expect(seen.map((entry) => `${entry.threadId}:${entry.taskId}`)).toEqual([
          "lead:task-worker",
          "sw:task-nested",
        ]);
        expect(yield* store.metaWithPrefix("cascade:")).toEqual([]);
      }).pipe(
        Effect.provide(workerEnv(fake, stopped)),
        Effect.ensuring(Effect.sync(() => rememberCancelRunner(undefined))),
      ),
    );
  },
);

it.effect(
  "wakes the cascade pump when an interrupted late sweep exits after the follower already handled the terminal event",
  () => {
    const fake = tree();
    const stoppedLate = Deferred.makeUnsafe<void>();
    const seen: Array<string> = [];
    let interruptLateOnce = true;
    const run = (
      scope: McpInvocationContext.McpInvocationScope,
      input: OrchestratorMcpTaskCancelInput,
    ) => {
      if (input.taskId === "task-worker") {
        fake.threads.get("worker")!.tasks[0]!.status = "cancelled";
        fake.child("worker", "late", "task-late");
        seen.push(`${scope.thread!.threadId}:${input.taskId}`);
        return Effect.succeed(cancelled);
      }
      if (input.taskId === "task-late" && interruptLateOnce) {
        interruptLateOnce = false;
        return Effect.interrupt;
      }
      seen.push(`${scope.thread!.threadId}:${input.taskId}`);
      if (input.taskId === "task-late") Deferred.doneUnsafe(stoppedLate, Exit.void);
      return Effect.succeed(cancelled);
    };
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* seed;
      rememberCancelRunner(run);
      const pump = yield* Effect.forkChild(pumpCascades());
      yield* Effect.yieldNow;
      yield* handleStoredEvent({
        sequence: 1,
        commandId: null,
        event: {
          eventId: "e-before",
          occurredAt: DateTime.makeUnsafe("2026-01-01T00:00:00.000Z"),
          type: "subagent.updated",
          payload: {
            id: "task-worker",
            threadId: "lead",
            childThreadId: "worker",
            origin: "app_owned",
            status: "cancelled",
          },
        },
      } as never);
      expect(yield* store.metaWithPrefix("cascade:")).toEqual([]);
      const cancelFiber = yield* Effect.forkChild(
        forkCancelTask(scopeOf("root"), cancelInput("task-worker"), run),
      );
      const exit = yield* Fiber.await(cancelFiber);
      expect(Exit.isFailure(exit)).toBe(true);
      yield* Deferred.await(stoppedLate);
      yield* Effect.yieldNow;
      expect(seen).toEqual(["lead:task-worker", "worker:task-late"]);
      expect(yield* store.metaWithPrefix("cascade:")).toEqual([]);
      yield* Fiber.interrupt(pump);
    }).pipe(
      Effect.provide(env(fake)),
      Effect.ensuring(Effect.sync(() => rememberCancelRunner(undefined))),
    );
  },
);

it.effect(
  "refuses to execute stops when journaling the initial cancel anchor fails, leaving the subtree intact",
  () => {
    const fake = workerWorld();
    const stopped: Array<string> = [];
    const { seen, run } = recorder();
    return withSw(
      Effect.gen(function* () {
        const store = yield* OrchStore;
        yield* seedWorker(stopped);
        const failingJournal = Layer.succeed(OrchStore, {
          ...store,
          setMeta: () => Effect.fail(new OrchStoreError({ message: "SQLITE_BUSY" })),
        });
        const error = yield* forkCancelTask(scopeOf("root"), cancelInput("task-worker"), run).pipe(
          Effect.provide(failingJournal),
          Effect.flip,
        );
        expect(error.message).toContain("SQLITE_BUSY");
        expect(stopped).toEqual([]);
        expect(seen).toEqual([]);
      }).pipe(
        Effect.provide(workerEnv(fake, stopped)),
        Effect.ensuring(Effect.sync(() => rememberCancelRunner(undefined))),
      ),
    );
  },
);

it.effect(
  "retries a late sweep under the original ancestor ceiling when the sweep journal write fails after the follower cleared its intent",
  () => {
    const fake = tree();
    fake.threads.get("root")!.runtimeMode = "auto-accept-edits";
    fake.threads.get("lead")!.runtimeMode = "auto-accept-edits";
    fake.threads.get("worker")!.runtimeMode = "auto-accept-edits";
    fake.threads.get("leaf")!.runtimeMode = "auto-accept-edits";
    const stoppedLate = Deferred.makeUnsafe<void>();
    const seen: Array<string> = [];
    const run = (
      scope: McpInvocationContext.McpInvocationScope,
      input: OrchestratorMcpTaskCancelInput,
    ) => {
      if (input.taskId === "task-worker") {
        fake.threads.get("worker")!.tasks[0]!.status = "cancelled";
        fake.child("worker", "late", "task-late");
        fake.threads.get("late")!.runtimeMode = "auto-accept-edits";
        fake.threads.get("lead")!.runtimeMode = "full-access";
      }
      seen.push(`${scope.thread!.threadId}:${input.taskId}`);
      if (input.taskId === "task-late") Deferred.doneUnsafe(stoppedLate, Exit.void);
      return Effect.succeed(cancelled);
    };
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* seed;
      rememberCancelRunner(run);
      const pump = yield* Effect.forkChild(pumpCascades());
      yield* Effect.yieldNow;
      yield* handleStoredEvent({
        sequence: 1,
        commandId: null,
        event: {
          eventId: "e-before-sweep-fail",
          occurredAt: DateTime.makeUnsafe("2026-01-01T00:00:00.000Z"),
          type: "subagent.updated",
          payload: {
            id: "task-worker",
            threadId: "lead",
            childThreadId: "worker",
            origin: "app_owned",
            status: "cancelled",
          },
        },
      } as never);
      expect(yield* store.metaWithPrefix("cascade:")).toEqual([]);
      let sweepWriteFailed = false;
      const flakySweepStore = Layer.succeed(OrchStore, {
        ...store,
        setMeta: (key, value) => {
          if (!sweepWriteFailed && value.includes("task-late")) {
            sweepWriteFailed = true;
            return Effect.fail(new OrchStoreError({ message: "SQLITE_BUSY" }));
          }
          return store.setMeta(key, value);
        },
      });
      yield* forkCancelTask(scopeOf("root"), cancelInput("task-worker"), run).pipe(
        Effect.provide(flakySweepStore),
      );
      expect(sweepWriteFailed).toBe(true);
      expect(seen).toEqual(["lead:task-worker"]);
      fake.child("worker", "elevated", "task-elevated");
      fake.threads.get("elevated")!.runtimeMode = "full-access";
      yield* Deferred.await(stoppedLate);
      yield* Effect.yieldNow;
      expect(seen).toEqual(["lead:task-worker", "worker:task-late"]);
      expect(yield* store.metaWithPrefix("cascade:")).toEqual([]);
      yield* Fiber.interrupt(pump);
    }).pipe(
      Effect.provide(env(fake)),
      Effect.ensuring(Effect.sync(() => rememberCancelRunner(undefined))),
    );
  },
);

it.effect(
  "does not stop descendants while upstream cancel is pending and discards the prepared anchor if upstream refuses",
  () => {
    const fake = workerWorld();
    const stopped: Array<string> = [];
    const entered = Deferred.makeUnsafe<void>();
    const release = Deferred.makeUnsafe<void>();
    const run = () =>
      Deferred.succeed(entered, undefined).pipe(
        Effect.andThen(Deferred.await(release)),
        Effect.andThen(
          Effect.fail({
            _tag: "OrchestratorMcpFailure",
            code: "invalid_request",
            message: "upstream refused",
          } as never),
        ),
      );
    return withSw(
      Effect.gen(function* () {
        const store = yield* OrchStore;
        yield* seedWorker(stopped);
        const fiber = yield* Effect.forkChild(
          forkCancelTask(scopeOf("root"), cancelInput("task-worker"), run),
        );
        yield* Deferred.await(entered);
        expect(yield* drainPendingCascades()).toBe(1);
        expect(stopped).toEqual([]);
        const rows = yield* store.metaWithPrefix("cascade:");
        expect(rows.map((row) => row.key)).toEqual(["cascade:worker:task-worker"]);
        expect(JSON.parse(rows[0]!.value).state).toBe("prepared");
        yield* Deferred.succeed(release, undefined);
        const exit = yield* Fiber.await(fiber);
        expect(Exit.isFailure(exit)).toBe(true);
        expect(stopped).toEqual([]);
        expect(yield* store.metaWithPrefix("cascade:")).toEqual([]);
      }).pipe(
        Effect.provide(workerEnv(fake, stopped)),
        Effect.ensuring(Effect.sync(() => rememberCancelRunner(undefined))),
      ),
    );
  },
);

it.effect(
  "preserves the original ancestor ceiling when upstream stops the target and then fails during cleanup",
  () => {
    const fake = workerWorld();
    for (const thread of fake.threads.values()) {
      thread.runtimeMode = "auto-accept-edits";
    }
    const stopped: Array<string> = [];
    return withSw(
      Effect.gen(function* () {
        const store = yield* OrchStore;
        const jobs = yield* WorkflowsJobStore;
        yield* seedWorker(stopped);
        const run = () =>
          Effect.gen(function* () {
            fake.threads.get("lead")!.tasks[0]!.status = "cancelled";
            fake.threads.get("worker")!.tasks[0]!.status = "cancelled";
            fake.threads.get("lead")!.runtimeMode = "full-access";
            fake.threads.get("worker")!.runtimeMode = "full-access";
            fake.threads.get("sw")!.runtimeMode = "full-access";
            yield* jobs
              .admit({
                startKey: "k-elevated",
                callerThreadId: "worker",
                projectId: "project",
                hostVersion: 1,
                payloadJson: JSON.stringify({
                  runtimeMode: "full-access",
                  interactionMode: "default",
                }),
              })
              .pipe(Effect.orDie);
            yield* jobs.started("k-elevated", "run-elevated").pipe(Effect.orDie);
            return yield* new OrchestratorMcpFailure({
              code: "orchestration_error",
              message: "queued-run cleanup failed",
            });
          });
        const exit = yield* forkCancelTask(scopeOf("root"), cancelInput("task-worker"), run).pipe(
          Effect.exit,
        );
        expect(Exit.isFailure(exit)).toBe(true);
        const rows = yield* store.metaWithPrefix("cascade:");
        expect(rows.map((row) => row.key)).toEqual(["cascade:worker:task-worker"]);
        const persisted = JSON.parse(rows[0]!.value) as {
          state?: string;
          plan?: { effectiveCeiling: { runtimeMode: string } };
        };
        expect(persisted.state).toBeUndefined();
        expect(persisted.plan?.effectiveCeiling.runtimeMode).toBe("auto-accept-edits");
        yield* handleStoredEvent({
          sequence: 1,
          commandId: null,
          event: {
            eventId: "e-cleanup-fail",
            occurredAt: DateTime.makeUnsafe("2026-01-01T00:00:00.000Z"),
            type: "subagent.updated",
            payload: {
              id: "task-worker",
              threadId: "lead",
              childThreadId: "worker",
              origin: "app_owned",
              status: "cancelled",
            },
          },
        } as never);
        expect(yield* drainPendingCascades()).toBe(0);
        expect(stopped).toEqual([]);
        expect(yield* store.metaWithPrefix("cascade:")).toEqual([]);
      }).pipe(
        Effect.provide(workerEnv(fake, stopped)),
        Effect.ensuring(Effect.sync(() => rememberCancelRunner(undefined))),
      ),
    );
  },
);

it.effect(
  "preserves the original ancestor ceiling when upstream commits cancelledRunId and Stop receipt while the task is still running",
  () => {
    const fake = workerWorld();
    for (const thread of fake.threads.values()) {
      thread.runtimeMode = "auto-accept-edits";
    }
    const stopped: Array<string> = [];
    return withSw(
      Effect.gen(function* () {
        const store = yield* OrchStore;
        const jobs = yield* WorkflowsJobStore;
        yield* seedWorker(stopped);
        const run = (
          _scope: McpInvocationContext.McpInvocationScope,
          req: OrchestratorMcpTaskCancelInput,
        ) =>
          Effect.gen(function* () {
            fake.threads.get("lead")!.tasks[0]!.cancelledRunId = "run-worker-1";
            fake.receipts.add(
              `command:mcp:ns:cancel-task:${encodeURIComponent(req.clientRequestId!)}`,
            );
            fake.threads.get("lead")!.runtimeMode = "full-access";
            fake.threads.get("worker")!.runtimeMode = "full-access";
            fake.threads.get("sw")!.runtimeMode = "full-access";
            yield* jobs
              .admit({
                startKey: "k-elevated-running",
                callerThreadId: "worker",
                projectId: "project",
                hostVersion: 1,
                payloadJson: JSON.stringify({
                  runtimeMode: "full-access",
                  interactionMode: "default",
                }),
              })
              .pipe(Effect.orDie);
            yield* jobs.started("k-elevated-running", "run-elevated").pipe(Effect.orDie);
            return yield* new OrchestratorMcpFailure({
              code: "orchestration_error",
              message: "queued-run cleanup failed",
            });
          });
        const exit = yield* forkCancelTask(scopeOf("root"), cancelInput("task-worker"), run).pipe(
          Effect.exit,
        );
        expect(Exit.isFailure(exit)).toBe(true);
        const rows = yield* store.metaWithPrefix("cascade:");
        expect(rows.map((row) => row.key)).toEqual(["cascade:worker:task-worker"]);
        const persisted = JSON.parse(rows[0]!.value) as {
          state?: string;
          plan?: { effectiveCeiling: { runtimeMode: string } };
        };
        expect(persisted.state).toBeUndefined();
        expect(persisted.plan?.effectiveCeiling.runtimeMode).toBe("auto-accept-edits");
        fake.threads.get("lead")!.tasks[0]!.status = "cancelled";
        fake.threads.get("worker")!.tasks[0]!.status = "cancelled";
        yield* handleStoredEvent({
          sequence: 1,
          commandId: null,
          event: {
            eventId: "e-stop-committed-running",
            occurredAt: DateTime.makeUnsafe("2026-01-01T00:00:00.000Z"),
            type: "subagent.updated",
            payload: {
              id: "task-worker",
              threadId: "lead",
              childThreadId: "worker",
              origin: "app_owned",
              status: "cancelled",
            },
          },
        } as never);
        expect(yield* drainPendingCascades()).toBe(0);
        expect(stopped).toEqual([]);
        expect(yield* store.metaWithPrefix("cascade:")).toEqual([]);
      }).pipe(
        Effect.provide(workerEnv(fake, stopped)),
        Effect.ensuring(Effect.sync(() => rememberCancelRunner(undefined))),
      ),
    );
  },
);

it.effect(
  "keeps the first cancel's barrier and prepared anchor intact when an overlapping cancel is interrupted",
  () => {
    const fake = workerWorld();
    const stopped: Array<string> = [];
    const entered = Deferred.makeUnsafe<void>();
    const release = Deferred.makeUnsafe<void>();
    const { seen, run: recordRun } = recorder();
    const firstRun = (
      scope: McpInvocationContext.McpInvocationScope,
      req: OrchestratorMcpTaskCancelInput,
    ) =>
      req.taskId === "task-worker"
        ? Deferred.succeed(entered, undefined).pipe(
            Effect.andThen(Deferred.await(release)),
            Effect.andThen(recordRun(scope, req)),
          )
        : recordRun(scope, req);
    return withSw(
      Effect.gen(function* () {
        const store = yield* OrchStore;
        yield* seedWorker(stopped);
        const first = yield* Effect.forkChild(
          forkCancelTask(scopeOf("root"), cancelInput("task-worker"), firstRun),
        );
        yield* Deferred.await(entered);
        const second = yield* Effect.forkChild(
          forkCancelTask(scopeOf("root"), cancelInput("task-worker"), recordRun),
        );
        yield* Effect.yieldNow;
        yield* Fiber.interrupt(second);
        expect(barrierOver("worker")).toBe("worker");
        expect(yield* drainPendingCascades()).toBe(1);
        expect(stopped).toEqual([]);
        const rows = yield* store.metaWithPrefix("cascade:");
        expect(rows.map((row) => row.key)).toEqual(["cascade:worker:task-worker"]);
        expect(JSON.parse(rows[0]!.value).state).toBe("prepared");
        yield* Deferred.succeed(release, undefined);
        yield* Fiber.join(first);
        expect(barrierOver("worker")).toBeUndefined();
        expect(stopped).toEqual(["run-leaf"]);
        expect(seen.map((entry) => `${entry.threadId}:${entry.taskId}`)).toEqual([
          "lead:task-worker",
          "sw:task-nested",
        ]);
        expect(yield* store.metaWithPrefix("cascade:")).toEqual([]);
      }).pipe(
        Effect.provide(workerEnv(fake, stopped)),
        Effect.ensuring(Effect.sync(() => rememberCancelRunner(undefined))),
      ),
    );
  },
);

it.effect.each([
  ["a rejected thread.stop receipt", "worker", "thread.stop", "rejected"],
  ["an accepted receipt tied to a different thread", "other-thread", "thread.stop", "accepted"],
  ["an accepted receipt for a different command type", "worker", "thread.turn.start", "accepted"],
] as const)(
  "does not activate a prepared cascade on %s when upstream refuses the Stop",
  ([, receiptThreadId, commandType, status]) => {
    const fake = workerWorld();
    const stopped: Array<string> = [];
    return withSw(
      Effect.gen(function* () {
        const store = yield* OrchStore;
        yield* seedWorker(stopped);
        const receiptById = new Map<
          string,
          { readonly threadId: string; readonly commandType: string; readonly status: string }
        >();
        const receipts = Layer.mock(CommandReceiptStoreV2)({
          getByCommandId: (id) =>
            Effect.succeed(
              receiptById.has(id)
                ? Option.some({
                    commandId: id,
                    ...receiptById.get(id)!,
                    acceptedAt: DateTime.makeUnsafe("2026-01-01T00:00:00.000Z"),
                    resultSequence: 1,
                    error: status === "rejected" ? "refused" : null,
                  } as never)
                : Option.none(),
            ),
        });
        const run = (
          _scope: McpInvocationContext.McpInvocationScope,
          req: OrchestratorMcpTaskCancelInput,
        ) => {
          const id = `command:mcp:ns:cancel-task:${encodeURIComponent(req.clientRequestId!)}`;
          receiptById.set(id, { threadId: receiptThreadId, commandType, status });
          fake.receipts.add(id);
          return Effect.fail({
            _tag: "OrchestratorMcpFailure",
            code: "task_not_cancellable",
            message: "upstream refused",
          } as never);
        };
        const exit = yield* forkCancelTask(scopeOf("root"), cancelInput("task-worker"), run).pipe(
          Effect.provide(receipts),
          Effect.exit,
        );
        expect(Exit.isFailure(exit)).toBe(true);
        expect(stopped).toEqual([]);
        expect(yield* store.metaWithPrefix("cascade:")).toEqual([]);
        expect(yield* drainPendingCascades().pipe(Effect.provide(receipts))).toBe(0);
        expect(stopped).toEqual([]);
      }).pipe(
        Effect.provide(workerEnv(fake, stopped)),
        Effect.ensuring(Effect.sync(() => rememberCancelRunner(undefined))),
      ),
    );
  },
);

it.effect(
  "activates a prepared cascade when an accepted thread.stop receipt exists for the intended child thread even before cancelledRunId or status updates",
  () => {
    const fake = workerWorld();
    const stopped: Array<string> = [];
    return withSw(
      Effect.gen(function* () {
        const store = yield* OrchStore;
        yield* seedWorker(stopped);
        const receiptById = new Map<string, object>();
        const receipts = Layer.mock(CommandReceiptStoreV2)({
          getByCommandId: (id) =>
            Effect.succeed(
              receiptById.has(id) ? Option.some(receiptById.get(id)! as never) : Option.none(),
            ),
        });
        const run = (
          _scope: McpInvocationContext.McpInvocationScope,
          req: OrchestratorMcpTaskCancelInput,
        ) => {
          const id = `command:mcp:ns:cancel-task:${encodeURIComponent(req.clientRequestId!)}`;
          receiptById.set(id, {
            commandId: id,
            threadId: "worker",
            commandType: "thread.stop",
            acceptedAt: DateTime.makeUnsafe("2026-01-01T00:00:00.000Z"),
            resultSequence: 1,
            status: "accepted",
            error: null,
          });
          return Effect.fail({
            _tag: "OrchestratorMcpFailure",
            code: "internal_error",
            message: "cleanup failed after Stop accepted",
          } as never);
        };
        const exit = yield* forkCancelTask(scopeOf("root"), cancelInput("task-worker"), run).pipe(
          Effect.provide(receipts),
          Effect.exit,
        );
        expect(Exit.isFailure(exit)).toBe(true);
        const rows = yield* store.metaWithPrefix("cascade:");
        expect(rows.map((row) => row.key)).toEqual(["cascade:worker:task-worker"]);
        expect(JSON.parse(rows[0]!.value).state).toBeUndefined();
      }).pipe(
        Effect.provide(workerEnv(fake, stopped)),
        Effect.ensuring(Effect.sync(() => rememberCancelRunner(undefined))),
      ),
    );
  },
);

it.effect(
  "refuses before side effects when a cancel request key collides with an existing non-stop receipt that upstream would replay as success",
  () => {
    const fake = workerWorld();
    const stopped: Array<string> = [];
    const { seen, run } = recorder();
    return withSw(
      Effect.gen(function* () {
        const store = yield* OrchStore;
        yield* seedWorker(stopped);
        const collidingId = "command:mcp:ns:cancel-task:reused-key";
        const receipts = Layer.mock(CommandReceiptStoreV2)({
          getByCommandId: (id) =>
            Effect.succeed(
              id === collidingId
                ? Option.some({
                    commandId: id,
                    threadId: "worker",
                    commandType: "thread.turn.start",
                    acceptedAt: DateTime.makeUnsafe("2026-01-01T00:00:00.000Z"),
                    resultSequence: 1,
                    status: "accepted",
                    error: null,
                  } as never)
                : Option.none(),
            ),
        });
        const error = yield* forkCancelTask(
          scopeOf("root"),
          { ...cancelInput("task-worker"), clientRequestId: "reused-key" } as never,
          run,
        ).pipe(Effect.provide(receipts), Effect.flip);
        expect(error.code).toBe("invalid_request");
        expect(seen).toEqual([]);
        expect(stopped).toEqual([]);
        expect(yield* store.metaWithPrefix("cascade:")).toEqual([]);
      }).pipe(
        Effect.provide(workerEnv(fake, stopped)),
        Effect.ensuring(Effect.sync(() => rememberCancelRunner(undefined))),
      ),
    );
  },
);

it.effect(
  "refuses to activate or stop descendants if a non-stop receipt appears while upstream returns success",
  () => {
    const fake = workerWorld();
    const stopped: Array<string> = [];
    return withSw(
      Effect.gen(function* () {
        const store = yield* OrchStore;
        yield* seedWorker(stopped);
        const receiptById = new Map<string, object>();
        const receipts = Layer.mock(CommandReceiptStoreV2)({
          getByCommandId: (id) =>
            Effect.succeed(
              receiptById.has(id) ? Option.some(receiptById.get(id)! as never) : Option.none(),
            ),
        });
        const run = (
          _scope: McpInvocationContext.McpInvocationScope,
          req: OrchestratorMcpTaskCancelInput,
        ) => {
          const id = `command:mcp:ns:cancel-task:${encodeURIComponent(req.clientRequestId!)}`;
          receiptById.set(id, {
            commandId: id,
            threadId: "worker",
            commandType: "thread.turn.start",
            acceptedAt: DateTime.makeUnsafe("2026-01-01T00:00:00.000Z"),
            resultSequence: 1,
            status: "accepted",
            error: null,
          });
          return Effect.succeed(cancelled);
        };
        const error = yield* forkCancelTask(scopeOf("root"), cancelInput("task-worker"), run).pipe(
          Effect.provide(receipts),
          Effect.flip,
        );
        expect(error.code).toBe("invalid_request");
        expect(stopped).toEqual([]);
        expect(yield* store.metaWithPrefix("cascade:")).toEqual([]);
      }).pipe(
        Effect.provide(workerEnv(fake, stopped)),
        Effect.ensuring(Effect.sync(() => rememberCancelRunner(undefined))),
      ),
    );
  },
);

it.effect(
  "serializes concurrent same-root cancels sharing a clientRequestId so the second refuses before upstream stops any descendants",
  () => {
    const fake = workerWorld();
    fake.child("lead", "other", "task-other");
    fake.child("other", "other-child", "task-other-child");
    fake.threads.get("other")!.runtimeMode = "auto-accept-edits";
    fake.threads.get("other-child")!.runtimeMode = "auto-accept-edits";
    const stopped: Array<string> = [];
    const enteredFirst = Deferred.makeUnsafe<void>();
    const releaseFirst = Deferred.makeUnsafe<void>();
    const upstreamDescendantsStopped: Array<string> = [];
    return withSw(
      Effect.gen(function* () {
        const store = yield* OrchStore;
        yield* seedWorker(stopped);
        yield* member(store, "other", "lead", 2, "task-other");
        yield* member(store, "other-child", "other", 3, "task-other-child");
        const receiptById = new Map<string, object>();
        const receipts = Layer.mock(CommandReceiptStoreV2)({
          getByCommandId: (id) =>
            Effect.succeed(
              receiptById.has(id) ? Option.some(receiptById.get(id)! as never) : Option.none(),
            ),
        });
        const run = (
          _scope: McpInvocationContext.McpInvocationScope,
          req: OrchestratorMcpTaskCancelInput,
        ) =>
          Effect.gen(function* () {
            if (req.taskId === "task-worker") {
              yield* Deferred.succeed(enteredFirst, undefined);
              yield* Deferred.await(releaseFirst);
              const id = `command:mcp:ns:cancel-task:${encodeURIComponent(req.clientRequestId!)}`;
              receiptById.set(id, {
                commandId: id,
                threadId: "worker",
                commandType: "thread.stop",
                acceptedAt: DateTime.makeUnsafe("2026-01-01T00:00:00.000Z"),
                resultSequence: 1,
                status: "accepted",
                error: null,
              });
              return cancelled;
            }
            if (req.taskId === "task-other") {
              upstreamDescendantsStopped.push("other-child");
            }
            return cancelled;
          });
        const first = yield* Effect.forkChild(
          forkCancelTask(
            scopeOf("root"),
            { ...cancelInput("task-worker"), clientRequestId: "shared-key" } as never,
            run,
          ).pipe(Effect.provide(receipts)),
        );
        yield* Deferred.await(enteredFirst);
        const second = yield* Effect.forkChild(
          forkCancelTask(
            scopeOf("root"),
            { ...cancelInput("task-other"), clientRequestId: "shared-key" } as never,
            run,
          ).pipe(Effect.provide(receipts), Effect.flip),
        );
        yield* Effect.yieldNow;
        yield* Deferred.succeed(releaseFirst, undefined);
        yield* Fiber.join(first);
        const secondError = yield* Fiber.join(second);
        expect(secondError.code).toBe("invalid_request");
        expect(upstreamDescendantsStopped).toEqual([]);
        expect(stopped).toEqual(["run-leaf"]);
      }).pipe(
        Effect.provide(workerEnv(fake, stopped)),
        Effect.ensuring(Effect.sync(() => rememberCancelRunner(undefined))),
      ),
    );
  },
);

it.effect(
  "still rejects a direct-child cancel reusing an earlier ancestor cancel's clientRequestId after Orchestration Mode is switched off",
  () => {
    const fake = workerWorld();
    const stopped: Array<string> = [];
    const seen: Array<string> = [];
    return withSw(
      Effect.gen(function* () {
        const store = yield* OrchStore;
        yield* seedWorker(stopped);
        const receiptById = new Map<string, object>();
        const receipts = Layer.mock(CommandReceiptStoreV2)({
          getByCommandId: (id) =>
            Effect.succeed(
              receiptById.has(id) ? Option.some(receiptById.get(id)! as never) : Option.none(),
            ),
        });
        const run = (
          _scope: McpInvocationContext.McpInvocationScope,
          req: OrchestratorMcpTaskCancelInput,
        ) => {
          seen.push(req.taskId);
          if (req.taskId === "task-worker") {
            const id = `command:mcp:ns:cancel-task:${encodeURIComponent(req.clientRequestId!)}`;
            receiptById.set(id, {
              commandId: id,
              threadId: "worker",
              commandType: "thread.stop",
              acceptedAt: DateTime.makeUnsafe("2026-01-01T00:00:00.000Z"),
              resultSequence: 1,
              status: "accepted",
              error: null,
            });
          }
          return Effect.succeed(cancelled);
        };
        yield* forkCancelTask(
          scopeOf("root"),
          { ...cancelInput("task-worker"), clientRequestId: "reused-after-off" } as never,
          run,
        ).pipe(Effect.provide(receipts));
        applyMode(yield* store.putMode("root", { enabled: false, source: "owner" }, 1));
        const error = yield* forkCancelTask(
          scopeOf("root"),
          { ...cancelInput("task-lead"), clientRequestId: "reused-after-off" } as never,
          run,
        ).pipe(Effect.provide(receipts), Effect.flip);
        expect(error.code).toBe("invalid_request");
        expect(seen).toEqual(["task-worker", "task-nested"]);
      }).pipe(
        Effect.provide(workerEnv(fake, stopped)),
        Effect.ensuring(Effect.sync(() => rememberCancelRunner(undefined))),
      ),
    );
  },
);

it.effect("readStopReceipt returns receipt metadata from statev2.sqlite for Stop validation", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const dir = yield* fs.makeTempDirectoryScoped({ prefix: "fork-orch-receipt-" });
    const file = path.join(dir, "statev2.sqlite");
    const db = new NodeSqlite.DatabaseSync(file);
    db.exec(`CREATE TABLE orchestration_command_receipts (
      command_id TEXT PRIMARY KEY,
      aggregate_kind TEXT NOT NULL,
      aggregate_id TEXT NOT NULL,
      command_type TEXT NOT NULL,
      accepted_at TEXT NOT NULL,
      result_sequence INTEGER NOT NULL,
      status TEXT NOT NULL,
      error TEXT
    )`);
    const insert = db.prepare(
      `INSERT INTO orchestration_command_receipts VALUES (?, 'thread', ?, ?, '2026-01-01T00:00:00.000Z', 1, ?, NULL)`,
    );
    insert.run("cmd-rejected", "worker", "thread.stop", "rejected");
    insert.run("cmd-other-thread", "other", "thread.stop", "accepted");
    insert.run("cmd-other-type", "worker", "thread.turn.start", "accepted");
    insert.run("cmd-ok", "worker", "thread.stop", "accepted");
    db.close();
    const close = openFallback({ projectionPath: file, workflowsPath: undefined });
    try {
      expect(readStopReceipt("cmd-missing")).toBeNull();
      expect(readStopReceipt("cmd-rejected")).toEqual({
        aggregateKind: "thread",
        threadId: "worker",
        commandType: "thread.stop",
        status: "rejected",
        acceptedAt: "2026-01-01T00:00:00.000Z",
      });
      expect(readStopReceipt("cmd-other-thread")?.threadId).toBe("other");
      expect(readStopReceipt("cmd-other-type")?.commandType).toBe("thread.turn.start");
      expect(readStopReceipt("cmd-ok")).toEqual({
        aggregateKind: "thread",
        threadId: "worker",
        commandType: "thread.stop",
        status: "accepted",
        acceptedAt: "2026-01-01T00:00:00.000Z",
      });
    } finally {
      close();
    }
  }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);

const askFrom = (
  store: OrchStore["Service"],
  id: string,
  asker: string,
  target: string,
  blocking = true,
) =>
  store.questions.ask({
    questionId: id,
    rootThreadId: "root",
    askerThreadId: asker,
    askerTaskId: null,
    askerRunId: null,
    askerDepth: 3,
    targetThreadId: target,
    question: `question ${id}`,
    context: null,
    options: [],
    blocking,
    requestNamespace: `provider:${asker}`,
    clientRequestId: undefined,
    noteText: "note",
  });

it.effect("closes the questions of a cancelled subtree, blocking ones too", () => {
  const fake = tree();
  const { run } = recorder();
  return Effect.gen(function* () {
    const store = yield* seed;
    const inside = yield* askFrom(store, "q-leaf", "leaf", "worker");
    const outside = yield* askFrom(store, "q-lead", "lead", "root");
    expect(inside._tag).toBe("Created");
    expect(outside._tag).toBe("Created");
    yield* forkCancelTask(scopeOf("root"), cancelInput("task-worker"), run);
    expect(yield* store.questions.get("q-leaf")).toMatchObject({
      status: "cancelled",
      closeReason: "task cancelled",
    });
    expect(yield* store.questions.get("q-lead")).toMatchObject({ status: "open" });
    const note = yield* store.getOutbox("command:umcode-orch:parent-question:q-leaf");
    expect(note).toMatchObject({ state: "abandoned" });
  }).pipe(Effect.provide(env(fake)));
});

it.effect("closes the questions of the caller's own cancelled task", () => {
  const fake = tree();
  const { run } = recorder();
  return Effect.gen(function* () {
    const store = yield* seed;
    yield* askFrom(store, "q-own", "lead", "root");
    yield* forkCancelTask(scopeOf("root"), cancelInput("task-lead"), run);
    expect(yield* store.questions.get("q-own")).toMatchObject({ status: "cancelled" });
  }).pipe(Effect.provide(env(fake)));
});

it.effect("keeps the open questions of a subtree whose stop was rejected", () => {
  const fake = tree();
  const run = () =>
    Effect.fail({
      _tag: "OrchestratorMcpFailure",
      code: "task_not_cancellable",
      message: "upstream refused",
    } as never);
  return Effect.gen(function* () {
    const store = yield* seed;
    yield* askFrom(store, "q-kept", "leaf", "worker");
    const exit = yield* forkCancelTask(scopeOf("root"), cancelInput("task-worker"), run).pipe(
      Effect.exit,
    );
    expect(Exit.isFailure(exit)).toBe(true);
    expect(yield* store.questions.get("q-kept")).toMatchObject({ status: "open" });
    expect(yield* store.getOutbox("command:umcode-orch:parent-question:q-kept")).toMatchObject({
      state: "pending",
    });
  }).pipe(Effect.provide(env(fake)));
});

it.effect("abandons a queued answer note to a cancelled child", () => {
  const fake = tree();
  const { run } = recorder();
  return Effect.gen(function* () {
    const store = yield* seed;
    yield* askFrom(store, "q-answered", "leaf", "worker");
    const answered = yield* store.questions.answer({
      questionId: "q-answered",
      by: "worker",
      answer: "go left",
      textFor: () => "answer note",
    });
    expect(answered._tag).toBe("Answered");
    const note = "command:umcode-orch:question-answer:q-answered";
    expect(yield* store.getOutbox(note)).toMatchObject({ state: "pending", threadId: "leaf" });
    yield* forkCancelTask(scopeOf("root"), cancelInput("task-worker"), run);
    expect(yield* store.getOutbox(note)).toMatchObject({ state: "abandoned" });
  }).pipe(Effect.provide(env(fake)));
});

it.effect(
  "stops the script under a directly cancelled child even when upstream settles it as interrupted",
  () => {
    const fake = tree();
    const stopped: Array<string> = [];
    const run = (
      _scope: McpInvocationContext.McpInvocationScope,
      _input: OrchestratorMcpTaskCancelInput,
    ) =>
      Effect.sync(() => {
        const task = fake.threads.get("root")!.tasks.find((entry) => entry.id === "task-lead")!;
        task.status = "interrupted";
        task.cancelledRunId = "run-1";
        return cancelled;
      });
    return Effect.gen(function* () {
      yield* seed;
      yield* withScript("lead", { runtimeMode: "full-access", interactionMode: "default" });
      yield* forkCancelTask(scopeOf("root"), cancelInput("task-lead"), run);
      expect(stopped).toEqual(["run-lead"]);
    }).pipe(Effect.provide(Layer.mergeAll(env(fake, true), workflowsSpy(stopped))));
  },
);

it.effect("refuses to stop a descendant task whose live record already finished", () => {
  const fake = tree();
  fake.threads.get("lead")!.tasks.find((task) => task.id === "task-worker")!.status = "completed";
  const { seen, run } = recorder();
  return Effect.gen(function* () {
    yield* seed;
    const refused = yield* forkCancelTask(scopeOf("root"), cancelInput("task-worker"), run).pipe(
      Effect.flip,
    );
    expect(refused.code).toBe("task_not_cancellable");
    expect(seen).toHaveLength(0);
    expect(fake.sent).toHaveLength(0);
    expect(barrierOver("worker")).toBeUndefined();
  }).pipe(Effect.provide(env(fake)));
});

it.effect("refuses to stop a direct child whose live record already finished", () => {
  const fake = tree();
  fake.threads.get("root")!.tasks.find((task) => task.id === "task-lead")!.status = "interrupted";
  const { seen, run } = recorder();
  return Effect.gen(function* () {
    yield* seed;
    const refused = yield* forkCancelTask(scopeOf("root"), cancelInput("task-lead"), run).pipe(
      Effect.flip,
    );
    expect(refused.code).toBe("task_not_cancellable");
    expect(seen).toHaveLength(0);
    expect(barrierOver("lead")).toBeUndefined();
  }).pipe(Effect.provide(env(fake)));
});

const journalStates = (store: OrchStore["Service"]) =>
  store
    .metaWithPrefix("cascade:")
    .pipe(
      Effect.map((rows) =>
        rows.map((row) => (JSON.parse(row.value) as { state?: string }).state ?? "active"),
      ),
    );

const startScript = (callerThreadId: string, key: string) =>
  Effect.gen(function* () {
    const jobs = yield* WorkflowsJobStore;
    yield* jobs.admit({
      startKey: key,
      hostVersion: 1,
      callerThreadId,
      projectId: "project",
      payloadJson: JSON.stringify({ runtimeMode: "full-access", interactionMode: "default" }),
    });
    yield* jobs.started(key, `run-${key}`);
  });

it.effect(
  "settles the cascade journal after a direct Stop and spares a script started later",
  () => {
    const fake = tree();
    const stopped: Array<string> = [];
    const { run } = recorder();
    return Effect.gen(function* () {
      const store = yield* seed;
      yield* withScript("lead", { runtimeMode: "full-access", interactionMode: "default" });
      yield* forkCancelTask(scopeOf("root"), cancelInput("task-lead"), run);
      expect(stopped).toEqual(["run-lead"]);
      expect(yield* journalStates(store)).toEqual(["settled"]);
      yield* startScript("lead", "later");
      expect(yield* drainPendingCascades()).toBe(0);
      expect(stopped).toEqual(["run-lead"]);
    }).pipe(Effect.provide(Layer.mergeAll(env(fake, true), workflowsSpy(stopped))));
  },
);

it.effect("retries a failed direct-Stop cascade against its snapshot only", () => {
  const fake = tree();
  const stopped: Array<string> = [];
  let failing = true;
  const flaky = Layer.mock(Workflows)({
    cancel: (runId: string) =>
      failing ? Effect.die("workflow engine down") : Effect.sync(() => void stopped.push(runId)),
  });
  const { run } = recorder();
  return Effect.gen(function* () {
    const store = yield* seed;
    yield* withScript("lead", { runtimeMode: "full-access", interactionMode: "default" });
    yield* forkCancelTask(scopeOf("root"), cancelInput("task-lead"), run);
    expect(stopped).toEqual([]);
    expect(yield* journalStates(store)).toEqual(["active"]);
    yield* startScript("lead", "later");
    failing = false;
    expect(yield* drainPendingCascades()).toBe(0);
    expect(stopped).toEqual(["run-lead"]);
    expect(yield* journalStates(store)).toEqual(["settled"]);
  }).pipe(Effect.provide(Layer.mergeAll(env(fake, true), flaky)));
});

it.effect("hands requireLive to upstream and leaves nothing behind when upstream refuses", () => {
  const fake = tree();
  const options: Array<unknown> = [];
  const refuse = (
    _scope: McpInvocationContext.McpInvocationScope,
    _input: OrchestratorMcpTaskCancelInput,
    option?: { readonly requireLive?: boolean },
  ) => {
    options.push(option);
    return Effect.fail(
      new OrchestratorMcpFailure({
        code: "task_not_cancellable",
        message: "no longer active",
      }) as never,
    );
  };
  return Effect.gen(function* () {
    const store = yield* seed;
    for (const taskId of ["task-lead", "task-worker"]) {
      const refused = yield* forkCancelTask(scopeOf("root"), cancelInput(taskId), refuse, {
        requireLive: true,
      }).pipe(Effect.flip);
      expect(refused.code).toBe("task_not_cancellable");
    }
    expect(options).toEqual([{ requireLive: true }, { requireLive: true }]);
    expect(yield* journalStates(store)).toEqual([]);
    expect(fake.sent).toHaveLength(0);
    expect(barrierOver("lead")).toBeUndefined();
    expect(barrierOver("worker")).toBeUndefined();
  }).pipe(Effect.provide(env(fake)));
});

it.effect(
  "ignores the delayed interrupted event of a direct Stop whose cascade already settled",
  () => {
    const fake = tree();
    const stopped: Array<string> = [];
    const run = () =>
      Effect.sync(() => {
        const task = fake.threads.get("root")!.tasks.find((entry) => entry.id === "task-lead")!;
        task.status = "interrupted";
        task.cancelledRunId = "run-1";
        return cancelled;
      });
    return Effect.gen(function* () {
      const store = yield* seed;
      yield* withScript("lead", { runtimeMode: "full-access", interactionMode: "default" });
      yield* forkCancelTask(scopeOf("root"), cancelInput("task-lead"), run);
      expect(stopped).toEqual(["run-lead"]);
      expect(yield* journalStates(store)).toEqual(["settled"]);
      yield* startScript("lead", "later");
      yield* handleStoredEvent({
        sequence: 1,
        commandId: null,
        event: {
          eventId: "e-late",
          occurredAt: DateTime.makeUnsafe("2026-01-01T00:00:00.000Z"),
          type: "subagent.updated",
          payload: {
            id: "task-lead",
            threadId: "root",
            childThreadId: "lead",
            origin: "app_owned",
            status: "interrupted",
            cancelledRunId: "run-1",
          },
        },
      } as never);
      expect(yield* journalStates(store)).toEqual(["settled"]);
      expect(yield* drainPendingCascades()).toBe(0);
      expect(stopped).toEqual(["run-lead"]);
    }).pipe(Effect.provide(Layer.mergeAll(env(fake, true), workflowsSpy(stopped))));
  },
);

it.effect(
  "rejects a requireLive cancel without calling upstream once orchestration is off for the caller",
  () => {
    const fake = tree();
    fake.add("off");
    fake.child("off", "kid", "task-kid");
    const { seen, run } = recorder();
    return Effect.gen(function* () {
      const refused = yield* forkCancelTask(scopeOf("off"), cancelInput("task-kid"), run, {
        requireLive: true,
      }).pipe(Effect.flip);
      expect(refused.code).toBe("task_not_cancellable");
      expect(seen).toHaveLength(0);
      yield* forkCancelTask(scopeOf("off"), cancelInput("task-kid"), run);
      expect(seen).toHaveLength(1);
    }).pipe(Effect.provide(env(fake)));
  },
);

const interruptedEvent = {
  sequence: 1,
  commandId: null,
  event: {
    eventId: "e-during-stop",
    occurredAt: DateTime.makeUnsafe("2026-01-01T00:00:00.000Z"),
    type: "subagent.updated",
    payload: {
      id: "task-lead",
      threadId: "root",
      childThreadId: "lead",
      origin: "app_owned",
      status: "interrupted",
      cancelledRunId: "run-1",
    },
  },
} as never;

it.effect(
  "keeps the bound plan when the completion event lands before the post-Stop promote",
  () => {
    const fake = tree();
    const stopped: Array<string> = [];
    let failing = true;
    const flaky = Layer.mock(Workflows)({
      cancel: (runId: string) =>
        failing ? Effect.die("workflow engine down") : Effect.sync(() => void stopped.push(runId)),
    });
    return Effect.gen(function* () {
      const store = yield* seed;
      const threads = yield* ThreadManagementService.ThreadManagementService;
      const run = () =>
        Effect.gen(function* () {
          const task = fake.threads.get("root")!.tasks.find((entry) => entry.id === "task-lead")!;
          task.status = "interrupted";
          task.cancelledRunId = "run-1";
          yield* handleStoredEvent(interruptedEvent).pipe(
            Effect.provideService(OrchStore, store),
            Effect.provideService(ThreadManagementService.ThreadManagementService, threads),
            Effect.orDie,
          );
          return cancelled;
        });
      yield* withScript("lead", { runtimeMode: "full-access", interactionMode: "default" });
      yield* forkCancelTask(scopeOf("root"), cancelInput("task-lead"), run);
      const [journal] = yield* store.metaWithPrefix("cascade:");
      expect(JSON.parse(journal!.value)).toMatchObject({
        bound: true,
        cancelledRunId: "run-1",
        plan: { actions: [{ _tag: "Script", runId: "run-lead" }] },
      });
      yield* startScript("lead", "later");
      failing = false;
      expect(yield* drainPendingCascades()).toBe(0);
      expect(stopped).toEqual(["run-lead"]);
      expect(yield* journalStates(store)).toEqual(["settled"]);
    }).pipe(Effect.provide(Layer.mergeAll(env(fake, true), flaky)));
  },
);

it.effect.each(["during", "after"] as const)(
  "a Stop that keeps descendants leaves later work alone when the follower runs %s it",
  (landing) => {
    const fake = tree();
    fake.threads.get("lead")!.tasks.push({
      id: "task-peer",
      childThreadId: null,
      status: "running",
      remote: true,
    });
    const stopped: Array<string> = [];
    const calls: Array<string> = [];
    return Effect.gen(function* () {
      const store = yield* seed;
      const threads = yield* ThreadManagementService.ThreadManagementService;
      const follow = handleStoredEvent(interruptedEvent).pipe(
        Effect.provideService(OrchStore, store),
        Effect.provideService(ThreadManagementService.ThreadManagementService, threads),
        Effect.orDie,
      );
      const run = (
        _scope: McpInvocationContext.McpInvocationScope,
        input: OrchestratorMcpTaskCancelInput,
        options?: { readonly stopDescendants?: boolean },
      ) =>
        Effect.gen(function* () {
          calls.push(`${input.taskId}:${options?.stopDescendants}`);
          if (input.taskId !== "task-lead") return cancelled;
          const task = fake.threads.get("root")!.tasks.find((entry) => entry.id === "task-lead")!;
          task.status = "interrupted";
          task.cancelledRunId = "run-1";
          if (landing === "during") yield* follow;
          return cancelled;
        });
      yield* withScript("lead", { runtimeMode: "full-access", interactionMode: "default" });
      yield* forkCancelTask(scopeOf("root"), cancelInput("task-lead"), run, {
        requireLive: true,
        stopDescendants: false,
      });
      if (landing === "after") yield* follow;
      expect(yield* drainPendingCascades()).toBe(0);
      expect(calls).toEqual(["task-lead:false"]);
      expect(stopped).toEqual([]);
      expect(yield* journalStates(store)).toEqual(["settled"]);
    }).pipe(Effect.provide(Layer.mergeAll(env(fake, true), workflowsSpy(stopped))));
  },
);

const preparedPlan = {
  ownerThreadId: "root",
  childThreadId: "lead",
  taskId: "task-lead",
  state: "prepared" as const,
  bound: true,
  plan: {
    effectiveCeiling: { runtimeMode: "full-access", interactionMode: "default" },
    actions: [{ _tag: "Script", runId: "run-lead", modes: null }],
  },
} as never;

it.effect("recovers a journaled Stop that committed before the promote write", () => {
  const fake = tree();
  const stopped: Array<string> = [];
  return Effect.gen(function* () {
    const store = yield* seed;
    yield* withScript("lead", { runtimeMode: "full-access", interactionMode: "default" });
    yield* recordCascadeIntent(store, preparedPlan);
    const task = fake.threads.get("root")!.tasks.find((entry) => entry.id === "task-lead")!;
    task.status = "interrupted";
    task.cancelledRunId = "run-1";
    expect(yield* drainPendingCascades()).toBe(0);
    expect(stopped).toEqual(["run-lead"]);
    expect(yield* journalStates(store)).toEqual(["settled"]);
  }).pipe(Effect.provide(Layer.mergeAll(env(fake, true), workflowsSpy(stopped))));
});

it.effect("discards a journaled Stop that never committed", () => {
  const fake = tree();
  const stopped: Array<string> = [];
  return Effect.gen(function* () {
    const store = yield* seed;
    yield* withScript("lead", { runtimeMode: "full-access", interactionMode: "default" });
    yield* recordCascadeIntent(store, preparedPlan);
    expect(yield* drainPendingCascades()).toBe(0);
    expect(stopped).toEqual([]);
    expect(yield* journalStates(store)).toEqual([]);
  }).pipe(Effect.provide(Layer.mergeAll(env(fake, true), workflowsSpy(stopped))));
});

it.effect(
  "refuses a direct Stop, with no upstream call, when its journal cannot be written",
  () => {
    const fake = tree();
    const { seen, run } = recorder();
    return Effect.gen(function* () {
      const real = yield* seed;
      const failing = {
        ...real,
        setMeta: () => Effect.fail(new OrchStoreError({ message: "SQLITE_BUSY" })),
      } as OrchStore["Service"];
      const refused = yield* forkCancelTask(scopeOf("root"), cancelInput("task-lead"), run).pipe(
        Effect.provideService(OrchStore, failing),
        Effect.flip,
      );
      expect(refused.code).toBe("orchestration_error");
      expect(seen).toHaveLength(0);
      expect(barrierOver("lead")).toBeUndefined();
      expect(yield* journalStates(real)).toEqual([]);
    }).pipe(Effect.provide(env(fake)));
  },
);

it.effect("closes only the snapshotted questions when a committed Stop is recovered", () => {
  const fake = tree();
  const stopped: Array<string> = [];
  return Effect.gen(function* () {
    const store = yield* seed;
    yield* askFrom(store, "q-old", "lead", "root");
    yield* recordCascadeIntent(store, {
      ownerThreadId: "root",
      childThreadId: "lead",
      taskId: "task-lead",
      state: "prepared",
      bound: true,
      plan: {
        effectiveCeiling: { runtimeMode: "full-access", interactionMode: "default" },
        actions: [],
        questionIds: ["q-old"],
      },
    } as never);
    yield* askFrom(store, "q-new", "lead", "root", false);
    const task = fake.threads.get("root")!.tasks.find((entry) => entry.id === "task-lead")!;
    task.status = "interrupted";
    task.cancelledRunId = "run-1";
    expect(yield* drainPendingCascades()).toBe(0);
    expect(yield* store.questions.get("q-old")).toMatchObject({ status: "cancelled" });
    expect(yield* store.questions.get("q-new")).toMatchObject({ status: "open" });
    expect(yield* journalStates(store)).toEqual(["settled"]);
  }).pipe(Effect.provide(Layer.mergeAll(env(fake, true), workflowsSpy(stopped))));
});

it.effect("refuses a direct Stop, with no upstream call, when its snapshot cannot be read", () => {
  const fake = tree();
  const { seen, run } = recorder();
  return Effect.gen(function* () {
    const real = yield* seed;
    const failing = {
      ...real,
      questions: {
        ...real.questions,
        closableBy: () => Effect.fail(new OrchStoreError({ message: "SQLITE_BUSY" })),
      },
    } as OrchStore["Service"];
    const refused = yield* forkCancelTask(scopeOf("root"), cancelInput("task-lead"), run).pipe(
      Effect.provideService(OrchStore, failing),
      Effect.flip,
    );
    expect(refused.code).toBe("orchestration_error");
    expect(seen).toHaveLength(0);
    expect(barrierOver("lead")).toBeUndefined();
    expect(yield* journalStates(real)).toEqual([]);
  }).pipe(Effect.provide(env(fake)));
});

it.effect(
  "scoped delayed cascades skip already-terminal tasks and pass requireLive + stopDescendants: false for live ones",
  () => {
    const fake = tree();
    fake.child("lead", "worker-live", "task-live");
    fake.child("lead", "worker-done", "task-done");
    fake.threads.get("lead")!.tasks.find((entry) => entry.id === "task-done")!.status = "completed";
    const calls: Array<{
      readonly taskId: string;
      readonly options:
        | { readonly requireLive?: boolean; readonly stopDescendants?: boolean }
        | undefined;
    }> = [];
    const run = (
      _scope: McpInvocationContext.McpThreadInvocationScope,
      input: OrchestratorMcpTaskCancelInput,
      options?: { readonly requireLive?: boolean; readonly stopDescendants?: boolean },
    ) =>
      Effect.sync(() => {
        calls.push({ taskId: input.taskId, options });
        return cancelled;
      });
    return Effect.gen(function* () {
      const store = yield* seed;
      rememberCancelRunner(run as never);
      yield* recordCascadeIntent(store, {
        ownerThreadId: "root",
        childThreadId: "lead",
        taskId: "task-lead",
        state: "prepared",
        bound: true,
        plan: {
          effectiveCeiling: { runtimeMode: "full-access", interactionMode: "default" },
          actions: [
            {
              _tag: "Task",
              taskId: "task-done",
              ownerThreadId: "lead",
              childThreadId: "worker-done",
            },
            {
              _tag: "Task",
              taskId: "task-live",
              ownerThreadId: "lead",
              childThreadId: "worker-live",
            },
          ],
          questionIds: [],
        },
      } as never);
      const task = fake.threads.get("root")!.tasks.find((entry) => entry.id === "task-lead")!;
      task.status = "cancelled";
      task.cancelledRunId = "run-1";
      expect(yield* drainPendingCascades()).toBe(0);
      expect(calls).toEqual([
        { taskId: "task-live", options: { requireLive: true, stopDescendants: false } },
      ]);
    }).pipe(Effect.provide(env(fake, true)));
  },
);
