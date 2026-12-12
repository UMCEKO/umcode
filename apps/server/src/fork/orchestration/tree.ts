import { NodeId, ThreadId } from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";

import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import { num } from "./bloat.ts";
import { linkOf } from "./context.ts";
import { MAX_WALK_HOPS } from "./membershipCache.ts";
import { readNativeProgress } from "./nativePlan.ts";
import { computeNodeProgress, PROGRESS_FUTURE_SKEW_MS, PROGRESS_RECENT_MS } from "./progress.ts";
import { routeOf } from "./roles/intake.ts";
import { liveRoleView } from "./roles/store.ts";
import type { QuestionRow } from "./questionStore.ts";
import { OrchStore, type MemberRow } from "./store.ts";
import type { FlagRow } from "./todoStore.ts";
import {
  readManyCached,
  readShellFactsMany,
  subagentKey,
  subagentStatusCache,
  type NodeShellFacts,
} from "./treeCache.ts";
import { threadBurn } from "./usage/burn.ts";
import {
  QUESTION_OPEN_PER_ROOT,
  TREE_NODE_LIMIT,
  type NodeStatus,
  type OpsTreeNode,
  type TreeFlag,
  type TreeNode,
} from "./wire.ts";

const MEMBER_READ_LIMIT = 1_000;
const TASK_STATUS: Readonly<Record<string, NodeStatus>> = {
  idle: "idle",
  pending: "starting",
  running: "working",
  waiting: "waiting",
  completed: "completed",
  failed: "failed",
  cancelled: "cancelled",
  interrupted: "interrupted",
};
const RUN_STATUS: Readonly<Record<string, NodeStatus>> = {
  idle: "idle",
  preparing: "starting",
  queued: "starting",
  starting: "starting",
  running: "working",
  waiting: "waiting",
  completed: "completed",
  failed: "failed",
  cancelled: "cancelled",
  interrupted: "interrupted",
  rolled_back: "cancelled",
};

const TERMINAL_STATUS: ReadonlySet<NodeStatus> = new Set([
  "completed",
  "failed",
  "cancelled",
  "interrupted",
]);

export type TreeFocus = "all" | "leads" | "subtree";

export interface TreeRequest {
  readonly rootThreadId: string;
  readonly scopeThreadId: string;
  readonly focus: TreeFocus;
  readonly progress?: boolean;
  readonly includeEnded?: boolean;
}

type Threads = ThreadManagementService.ThreadManagementService["Service"];

const memberDepth = (row: MemberRow | null) => (row === null ? 0 : row.depth);

export const isDescendantOf = Effect.fn("OrchTree.isDescendantOf")(function* (
  store: OrchStore["Service"],
  ancestorId: string,
  threadId: string,
) {
  let cursor = (yield* store.getMember(threadId))?.parentThreadId ?? null;
  for (let hops = 0; cursor !== null && hops < MAX_WALK_HOPS; hops++) {
    if (cursor === ancestorId) return true;
    cursor = (yield* store.getMember(cursor))?.parentThreadId ?? null;
  }
  return false;
});

/** Structure and counters only: no transcript text reaches the wire. */
export const buildTree = Effect.fn("OrchTree.build")(function* (request: TreeRequest) {
  const store = yield* OrchStore;
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const members = yield* store.membersOfRoot(request.rootThreadId, {
    limit: MEMBER_READ_LIMIT,
    liveFirst: true,
  });
  const byThread = new Map(members.map((row) => [row.threadId, row] as const));
  const children = new Map<string, Array<string>>();
  for (const row of members) {
    const siblings = children.get(row.parentThreadId) ?? [];
    siblings.push(row.threadId);
    children.set(row.parentThreadId, siblings);
  }
  const ordered: Array<string> = [];
  const queue = [request.scopeThreadId];
  const seen = new Set(queue);
  while (queue.length > 0) {
    const current = queue.shift()!;
    ordered.push(current);
    for (const child of children.get(current) ?? []) {
      if (seen.has(child)) continue;
      seen.add(child);
      queue.push(child);
    }
  }
  const wanted =
    request.focus === "leads"
      ? ordered.filter((id) => id === request.scopeThreadId || (children.get(id)?.length ?? 0) > 0)
      : ordered;
  const visible =
    request.includeEnded === false
      ? wanted.filter((id) => id === request.scopeThreadId || byThread.get(id)?.endedAt == null)
      : wanted;
  const asked = new Map<string, QuestionRow>();
  const toAnswer = new Map<string, number>();
  for (const question of yield* store.questions.openForRoot(
    request.rootThreadId,
    QUESTION_OPEN_PER_ROOT,
  )) {
    if (question.escalatedFrom === null && !asked.has(question.askerThreadId)) {
      asked.set(question.askerThreadId, question);
    }
    toAnswer.set(question.targetThreadId, (toAnswer.get(question.targetThreadId) ?? 0) + 1);
  }
  const truncated = visible.length > TREE_NODE_LIMIT;
  const picked = truncated
    ? yield* pickWithinLimit({
        store,
        wanted: visible,
        scopeThreadId: request.scopeThreadId,
        byThread,
        questioned: new Set([...asked.keys(), ...toAnswer.keys()]),
      })
    : visible;
  const owners = new Map<string, Set<string>>();
  for (const id of picked) {
    const row = byThread.get(id);
    if (row === undefined || row.taskId === null) continue;
    const taskIds = owners.get(row.parentThreadId) ?? new Set<string>();
    taskIds.add(row.taskId);
    owners.set(row.parentThreadId, taskIds);
  }
  const records = yield* readTaskStatuses(threads, owners);
  const shells = yield* readShellFactsMany(threads, picked);
  const marks = yield* treeMarks(picked);
  const rawNodes = yield* Effect.forEach(
    picked,
    (id) =>
      nodeOf(
        shells.get(id) ?? null,
        id,
        byThread.get(id) ?? null,
        request.rootThreadId,
        records,
        asked.get(id) ?? null,
        toAnswer.get(id) ?? 0,
      ).pipe(
        Effect.map((node): OpsTreeNode | null =>
          node === null
            ? null
            : {
                ...node,
                todo: marks.todos.get(id) ?? null,
                flags: marks.flags.get(id) ?? [],
              },
        ),
      ),
    { concurrency: 8 },
  );
  const builtNodes = rawNodes.filter((node): node is OpsTreeNode => node !== null);
  const progress =
    request.progress === true
      ? yield* buildProgress({
          store,
          rootThreadId: request.rootThreadId,
          picked,
          builtNodes,
        })
      : null;
  const nodes =
    progress === null
      ? builtNodes
      : builtNodes.map((node) => {
          const nodeProgress = progress.get(node.threadId);
          return nodeProgress === undefined ? node : { ...node, progress: nodeProgress };
        });
  const active = yield* store.activeCount(request.rootThreadId);
  return { nodes, truncated, active };
});

const buildProgress = Effect.fn("OrchTree.progress")(function* (input: {
  readonly store: OrchStore["Service"];
  readonly rootThreadId: string;
  readonly picked: ReadonlyArray<string>;
  readonly builtNodes: ReadonlyArray<OpsTreeNode>;
}) {
  const { store, rootThreadId, picked, builtNodes } = input;
  const now = yield* DateTime.now;
  const recentCutoff = DateTime.subtract(now, { milliseconds: PROGRESS_RECENT_MS });
  const recentUpper = DateTime.add(now, { milliseconds: PROGRESS_FUTURE_SKEW_MS });
  const recentCutoffMs = DateTime.toEpochMillis(recentCutoff);
  const recentUpperMs = DateTime.toEpochMillis(recentUpper);
  const recentSinceIso = DateTime.formatIso(recentCutoff);
  const recentUntilIso = DateTime.formatIso(recentUpper);

  const nodeById = new Map(builtNodes.map((node) => [node.threadId as string, node] as const));
  const isRecentIso = (iso: string | null): boolean => {
    if (iso === null) return false;
    const ms = Date.parse(iso);
    return Number.isFinite(ms) && ms >= recentCutoffMs && ms <= recentUpperMs;
  };
  const isNodeActivelyLive = (node: OpsTreeNode | undefined): boolean =>
    node !== undefined &&
    (node.status === "starting" ||
      node.status === "working" ||
      node.status === "waiting" ||
      node.activeBackground > 0 ||
      isRecentIso(node.endedAt));

  const units = yield* store.todos.progressUnits(picked, {
    rootThreadId,
    recentClosedSince: recentSinceIso,
    recentClosedUntil: recentUntilIso,
  });
  const todoByThread = new Map(units.map((u) => [u.threadId, u] as const));
  const pickedSet = new Set(picked);
  // Never fall back to native plans once root has t3_todos history; scope native-only roots to the list's owning run.
  const rootHasTodoHistory =
    todoByThread.has(rootThreadId) ||
    (pickedSet.has(rootThreadId) && (yield* store.todos.hasNonDroppedTodo(rootThreadId)));
  const rootNativeScope = {
    minCompletedAtMs: recentCutoffMs,
    maxCompletedAtMs: recentUpperMs,
    allowRunless: isNodeActivelyLive(nodeById.get(rootThreadId)),
  } as const;

  const nativeTargets: Array<readonly [string, Parameters<typeof readNativeProgress>[1]]> = [];
  for (const id of picked) {
    const todo = todoByThread.get(id);
    if (id === rootThreadId) {
      if (!rootHasTodoHistory) nativeTargets.push([id, rootNativeScope]);
      continue;
    }
    if (todo === undefined) {
      nativeTargets.push([id, undefined]);
    } else if (todo.done === 0 && !todo.hasDelegated) {
      const updatedMs =
        todo.latestUpdatedAt === null || todo.latestUpdatedAt === undefined
          ? Number.POSITIVE_INFINITY
          : Date.parse(todo.latestUpdatedAt);
      nativeTargets.push([
        id,
        {
          minCompletedAtMs: Number.isFinite(updatedMs) ? updatedMs : Number.POSITIVE_INFINITY,
          allowRunless: isNodeActivelyLive(nodeById.get(id)),
        },
      ]);
    }
  }

  const native = new Map(
    yield* Effect.forEach(
      nativeTargets,
      ([id, scope]) => Effect.map(readNativeProgress(id, scope), (p) => [id, p] as const),
      { concurrency: 8 },
    ),
  );
  return computeNodeProgress({
    threadIds: picked,
    todoUnits: units,
    native,
  });
});

/** Tier 1: the scope and live members; tier 2: members with open questions or flags; tier 3: history, shallow and newest first. Each tier brings its ancestors, and one that does not fit whole is skipped. */
const pickWithinLimit = Effect.fn("OrchTree.pick")(function* (input: {
  readonly store: OrchStore["Service"];
  readonly wanted: ReadonlyArray<string>;
  readonly scopeThreadId: string;
  readonly byThread: ReadonlyMap<string, MemberRow>;
  readonly questioned: ReadonlySet<string>;
}) {
  const { store, wanted, scopeThreadId, byThread, questioned } = input;
  const inScope = new Set(wanted);
  const flagged = new Set((yield* store.todos.openFlags(wanted)).map((flag) => flag.threadId));
  const chosen = new Set<string>();
  const take = (id: string) => {
    const chain: Array<string> = [];
    for (
      let cursor: string | undefined = id;
      cursor !== undefined && inScope.has(cursor) && !chosen.has(cursor);
      cursor = byThread.get(cursor)?.parentThreadId
    ) {
      chain.push(cursor);
    }
    if (chosen.size + chain.length > TREE_NODE_LIMIT) return;
    for (const link of chain) chosen.add(link);
  };
  take(scopeThreadId);
  for (const id of wanted) if (byThread.get(id)?.endedAt === null) take(id);
  for (const id of wanted) if (questioned.has(id) || flagged.has(id)) take(id);
  for (const id of wanted) take(id);
  return wanted.filter((id) => chosen.has(id));
});

/** Each member's open assigned todo (in progress first) and its open flags. */
const treeMarks = Effect.fn("OrchTree.marks")(function* (threadIds: ReadonlyArray<string>) {
  const store = yield* OrchStore;
  const nowMs = DateTime.toEpochMillis(yield* DateTime.now);
  const todos = new Map<string, NonNullable<TreeNode["todo"]>>();
  const owned = yield* store.todos.openOwnedBy(threadIds);
  for (const row of owned.toSorted(
    (a, b) => Number(b.status === "in_progress") - Number(a.status === "in_progress"),
  )) {
    if (row.ownerThreadId === null || todos.has(row.ownerThreadId)) continue;
    todos.set(row.ownerThreadId, { id: row.id, title: row.title, status: row.status });
  }
  const flags = new Map<string, Array<TreeFlag>>();
  for (const flag of yield* store.todos.openFlags(threadIds)) {
    const list = flags.get(flag.threadId) ?? [];
    list.push(treeFlagOf(flag, nowMs));
    flags.set(flag.threadId, list);
  }
  return { todos, flags };
});

const treeFlagOf = (flag: FlagRow, nowMs: number): TreeFlag => {
  const since = flag.kind === "quiet" ? Number(flag.episode) : Date.parse(flag.raisedAt);
  const tokens = num(flag.detail.tokens);
  const items = num(flag.detail.items);
  return {
    kind: flag.kind,
    ...(Number.isFinite(since) ? { sinceMs: Math.max(0, nowMs - since) } : {}),
    ...(flag.detail.bgUnknown === true ? { bgUnknown: true as const } : {}),
    ...(tokens === undefined ? {} : { tokens }),
    ...(items === undefined ? {} : { items }),
  };
};

/** Each picked task's status by task id, from the subagent cache and one records read per owner for the misses. */
const readTaskStatuses = Effect.fn("OrchTree.taskStatuses")(function* (
  threads: Threads,
  owners: ReadonlyMap<string, ReadonlySet<string>>,
) {
  const statuses = new Map<string, string>();
  yield* Effect.forEach(
    owners,
    ([owner, tasks]) =>
      readManyCached(
        subagentStatusCache,
        [...tasks].map((task) => subagentKey(owner, task)),
        (misses) =>
          threads
            .getThreadRecords(ThreadId.make(owner), ["subagents"], {
              subagentIds: misses.map((key) => NodeId.make(key.slice(owner.length + 1))),
            })
            .pipe(
              Effect.map(
                ({ subagents }) =>
                  new Map(
                    subagents.map((task) => [subagentKey(owner, task.id), task.status] as const),
                  ),
              ),
              Effect.orElseSucceed(() => new Map<string, string>()),
            ),
        () => true,
        () => Effect.undefined,
      ).pipe(
        Effect.map((found) => {
          for (const [key, status] of found) {
            if (status !== undefined) statuses.set(key.slice(owner.length + 1), status);
          }
        }),
      ),
    { concurrency: 8, discard: true },
  );
  return statuses;
});

const resolveNodeStatus = (input: {
  readonly taskStatus: string | undefined;
  readonly ended: boolean;
  readonly facts: NodeShellFacts;
  readonly openQuestion: QuestionRow | null;
}): NodeStatus => {
  const { taskStatus, ended, facts, openQuestion } = input;
  const settled: NodeStatus =
    taskStatus !== undefined
      ? (TASK_STATUS[taskStatus] ?? "idle")
      : ended
        ? (RUN_STATUS[facts.status] ?? "completed")
        : (RUN_STATUS[facts.activityRunStatus ?? facts.status] ?? "idle");
  const waitingOnParent = openQuestion?.blocking === true && TERMINAL_STATUS.has(settled);
  return facts.pendingRequestKind !== null && !ended
    ? "input"
    : waitingOnParent
      ? "waiting"
      : settled;
};

const nodeOf = Effect.fn("OrchTree.node")(function* (
  facts: NodeShellFacts | null,
  threadId: string,
  row: MemberRow | null,
  rootThreadId: string,
  taskStatuses: ReadonlyMap<string, string>,
  openQuestion: QuestionRow | null,
  questionsToAnswer: number,
) {
  const id = ThreadId.make(threadId);
  if (facts === null) return null;
  const usage = yield* threadBurn(threadId);
  const status = resolveNodeStatus({
    taskStatus: row?.taskId == null ? undefined : taskStatuses.get(row.taskId),
    ended: row?.endedAt != null,
    facts,
    openQuestion,
  });
  const role = liveRoleView(row?.roleSlug ?? null);
  const route = routeOf(row?.routeJson ?? null) ?? null;
  const node: TreeNode = {
    threadId: id,
    taskId: row?.taskId ?? null,
    parentThreadId: row === null ? null : ThreadId.make(row.parentThreadId),
    depth: memberDepth(row),
    kind: row === null ? "root" : row.kind,
    title: facts.title,
    link: linkOf(threadId),
    status,
    providerInstanceId: facts.providerInstanceId,
    model: facts.model,
    effort: route?.target?.effort ?? null,
    tokens: { total: usage.tokens, unknown: usage.unknown },
    role:
      role === null
        ? null
        : { slug: role.slug, label: role.label, glyph: role.glyph, tint: role.tint },
    failedOver: (row?.attempt ?? 0) > 0 || (route?.entryIndex ?? 0) > 0,
    route,
    todo: null,
    flags: [],
    activeBackground: facts.activeBackground,
    pendingQuestion: facts.pendingRequestKind !== null,
    pendingRequestKind: facts.pendingRequestKind,
    openQuestion:
      openQuestion === null
        ? null
        : {
            questionId: openQuestion.questionId,
            toThreadId: ThreadId.make(openQuestion.targetThreadId),
            blocking: openQuestion.blocking,
            createdAt: openQuestion.createdAt,
          },
    questionsToAnswer,
    ...(row?.scriptRunId == null ? {} : { scriptRunId: row.scriptRunId }),
    ...(row?.callName == null ? {} : { callName: row.callName }),
    ...(row?.attempt == null ? {} : { attempt: row.attempt }),
    startedAt: row?.createdAt ?? null,
    endedAt: row?.endedAt ?? null,
  };
  return rootThreadId === threadId ? { ...node, kind: "root" as const } : node;
});
