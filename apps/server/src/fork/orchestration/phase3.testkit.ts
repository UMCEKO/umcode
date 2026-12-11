import {
  EnvironmentId,
  ProviderInstanceId,
  RunId,
  ThreadId,
  type OrchestrationV2ThreadShell,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import * as McpInvocationContext from "../../mcp/McpInvocationContext.ts";
import { liveThreadShell } from "../../mcp/McpToolAccess.testkit.ts";
import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import { OrchStore, type MemberUpsert } from "./store.ts";
import type { TodoRow } from "./todoStore.ts";

export interface WorldTask {
  readonly id: string;
  readonly childThreadId: string | null;
  status: string;
  result?: string | null;
  wake?: string;
  origin?: "app_owned" | "provider_native";
}

export interface WorldRun {
  readonly id: string;
  readonly ordinal: number;
  status: string;
  queueHeld?: boolean;
  delegatedTaskId?: string;
}

export interface WorldMessage {
  readonly id: string;
  readonly runId: string | null;
  readonly role: "user" | "assistant" | "system";
  readonly text: string;
}

/** A mutable world for Phase 3: every shell field the holds, bubble-up and watchdog read can be set per thread. */
export class Phase3World {
  readonly shells = new Map<string, Partial<OrchestrationV2ThreadShell>>();
  readonly tasks = new Map<string, Array<WorldTask>>();
  readonly runs = new Map<string, Array<WorldRun>>();
  readonly messages = new Map<string, Array<WorldMessage>>();
  readonly runtimeRequests = new Map<string, Array<unknown>>();
  readonly turnItems = new Map<string, Array<{ readonly type: string; readonly status: string }>>();
  readonly sent: Array<{
    readonly threadId: string;
    readonly text: string;
    readonly commandId: string;
    readonly messageId: string;
  }> = [];
  readonly providerTurns = new Map<
    string,
    Array<{ readonly tokenUsage: { readonly usedTokens: number } | null }>
  >();
  readonly shellFailOnce = new Set<string>();
  sendFailures = 0;
  beforeSend: ((input: { readonly threadId: string }) => Effect.Effect<void>) | null = null;
  shellGate: ((id: string) => Effect.Effect<void>) | null = null;

  thread(id: string, over: Partial<OrchestrationV2ThreadShell> = {}) {
    this.shells.set(id, { ...this.shells.get(id), ...over });
    return this;
  }

  idle(id: string, over: Partial<OrchestrationV2ThreadShell> = {}) {
    return this.thread(id, { activeRunId: null, status: "idle", activityRunStatus: null, ...over });
  }

  working(id: string, over: Partial<OrchestrationV2ThreadShell> = {}) {
    return this.thread(id, { activeRunId: RunId.make(`run:${id}`), status: "running", ...over });
  }

  task(owner: string, task: WorldTask) {
    const list = this.tasks.get(owner) ?? [];
    const existing = list.findIndex((entry) => entry.id === task.id);
    if (existing >= 0) list[existing] = task;
    else list.push(task);
    this.tasks.set(owner, list);
    return this;
  }

  run(threadId: string, run: WorldRun) {
    const list = (this.runs.get(threadId) ?? []).filter((entry) => entry.id !== run.id);
    this.runs.set(threadId, [...list, run]);
    return this;
  }

  message(threadId: string, message: WorldMessage) {
    this.messages.set(threadId, [...(this.messages.get(threadId) ?? []), message]);
    return this;
  }

  shellOf(id: string): OrchestrationV2ThreadShell | null {
    const over = this.shells.get(id);
    if (over === undefined) return null;
    return {
      ...liveThreadShell(ThreadId.make(id)),
      title: id,
      ...over,
    } as OrchestrationV2ThreadShell;
  }

  runsOf(
    id: string,
    filter?: {
      readonly runStatuses?: ReadonlyArray<string>;
      readonly latestRunLimit?: number;
    },
  ) {
    const all = (this.runs.get(id) ?? []).toSorted((a, b) => b.ordinal - a.ordinal);
    const latest = new Set(
      filter?.latestRunLimit === undefined ? [] : all.slice(0, filter.latestRunLimit),
    );
    if (filter?.runStatuses === undefined && filter?.latestRunLimit === undefined) return all;
    return all.filter(
      (run) => latest.has(run) || (filter.runStatuses?.includes(run.status) ?? false),
    );
  }

  get layer() {
    const world = this;
    return Layer.mock(ThreadManagementService.ThreadManagementService)({
      getThreadShell: (id) =>
        (world.shellGate?.(id) ?? Effect.void).pipe(
          Effect.andThen(
            Effect.suspend(() => {
              if (world.shellFailOnce.delete(id)) {
                return Effect.fail({ _tag: "ShellReadFailed", message: "boom" } as never);
              }
              return Effect.sync(() => world.shellOf(id));
            }),
          ),
        ),
      getThreadRecords: (id, _fields, filter) =>
        Effect.succeed({
          subagents: (world.tasks.get(id) ?? [])
            .filter(
              (task) =>
                (filter?.subagentIds === undefined ||
                  filter.subagentIds.includes(task.id as never)) &&
                (filter?.subagentChildThreadIds === undefined ||
                  filter.subagentChildThreadIds.includes(task.childThreadId as never)),
            )
            .map((task) => ({
              id: task.id,
              origin: task.origin ?? "app_owned",
              status: task.status,
              result: task.result ?? null,
              childThreadId: task.childThreadId,
              completedAt: null,
              completionDelivery:
                task.wake === undefined ? undefined : { state: task.wake, observedByRunId: null },
            })),
          runs: world.runsOf(id, filter),
          messages: (world.messages.get(id) ?? []).filter(
            (message) =>
              (filter?.messageRunIds === undefined ||
                filter.messageRunIds.includes(message.runId as never)) &&
              (filter?.messageRoles === undefined || filter.messageRoles.includes(message.role)),
          ),
          runtimeRequests: world.runtimeRequests.get(id) ?? [],
          turnItems: world.turnItems.get(id) ?? [],
          providerTurns: world.providerTurns.get(id) ?? [],
        } as never),
      sendToThread: (input) =>
        (world.beforeSend?.(input) ?? Effect.void).pipe(
          Effect.andThen(
            Effect.suspend(() => {
              if (world.sendFailures > 0) {
                world.sendFailures -= 1;
                return Effect.fail({ _tag: "SendFailed", message: "no" } as never);
              }
              world.sent.push({
                threadId: input.threadId,
                text: input.text,
                commandId: input.commandId,
                messageId: input.messageId,
              });
              return Effect.succeed({ delivery: "queued" } as never);
            }),
          ),
        ),
    });
  }
}

export const member = (
  threadId: string,
  parentThreadId: string,
  rootThreadId: string,
  over: Partial<MemberUpsert> = {},
) =>
  Effect.gen(function* () {
    const store = yield* OrchStore;
    const parent = yield* store.getMember(parentThreadId);
    return yield* store.upsertMember({
      threadId,
      rootThreadId,
      parentThreadId,
      depth: (parent?.depth ?? 0) + 1,
      kind: "subagent",
      taskId: `task-${threadId}`,
      source: "follower",
      ...over,
    });
  });

export const endMember = (threadId: string) =>
  Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* store.markEnded(threadId, DateTime.formatIso(yield* DateTime.now));
  });

/** Writes `count` open todos straight to a list (ids `<prefix>-<n>`), for cap fixtures. */
export const seedTodos = (threadId: string, count: number, prefix = "t") =>
  Effect.gen(function* () {
    const store = yield* OrchStore;
    const at = DateTime.formatIso(yield* DateTime.now);
    const start = yield* store.todos.nextSortKey(threadId);
    for (let index = 0; index < count; index++) {
      const row: TodoRow = {
        threadId,
        id: `${prefix}-${index + 1}`,
        title: `${prefix} ${index + 1}`,
        status: "pending",
        frontState: null,
        why: null,
        unparkCondition: null,
        doneCondition: null,
        ref: null,
        ownerThreadId: null,
        originThreadId: threadId,
        checklist: [],
        journal: [],
        sortKey: start + index,
        revision: 1,
        createdAt: at,
        updatedAt: at,
        closedAt: null,
        closedBy: null,
        closeReason: null,
        lastFrontState: null,
        handedUpFrom: null,
      };
      yield* store.todos.write(row);
    }
  });

export const scopeFor = (threadId: string) =>
  Layer.succeed(McpInvocationContext.McpInvocationContext, {
    environmentId: EnvironmentId.make("environment:phase3"),
    requestNamespace: `provider:${threadId}`,
    thread: {
      threadId: ThreadId.make(threadId),
      providerSessionId: `provider:${threadId}`,
      providerInstanceId: ProviderInstanceId.make("codex"),
    },
    client: undefined,
    capabilities: new Set(["orchestration" as const]),
    issuedAt: 0,
  });
