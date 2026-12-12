import * as NodeSqlite from "node:sqlite";
import {
  CommandId,
  NodeId,
  ProviderInteractionMode,
  RuntimeMode,
  ThreadId,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2StoredEvent,
  type OrchestrationV2Subagent,
} from "@t3tools/contracts";
import * as Cause from "effect/Cause";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Latch from "effect/Latch";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Schedule from "effect/Schedule";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";

import * as ServerConfig from "../../config.ts";
import { ServerEnvironmentIdentity } from "../../environment/ServerEnvironment.ts";
import { forkParked } from "../../serverActivation.ts";
import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import { attemptKeyOf } from "../workflows/names.ts";
import {
  hasQueuedSteer,
  reconcileQueuedSteersForThread,
  reconcileSteersOnBoot,
  watchUnresolvedSteers,
} from "../workflows/steer.ts";
import { WorkflowsJobStore } from "../workflows/store.ts";
import { holdScriptHooks, openScriptHooksAfter } from "../workflows/scriptHooks.ts";
import { requestBubble } from "./bubbleUp.ts";
import * as Bus from "./bus.ts";
import { retargetQuestionsOf } from "./questions.ts";
import { enqueueFailoverNote, intakeTurnError } from "./roles/intake.ts";
import { loadRoles } from "./roles/store.ts";
import {
  actionKey,
  awaitCancelRunner,
  cascadeCancelledChild,
  mergePlanActions,
  type PersistedCascadePlan,
} from "./cancel.ts";
import {
  adoptChain,
  admittedWorkerOf,
  drainFallbackUpserts,
  drainWarnings,
  evictThread,
  evictTree,
  isTopLevel,
  MAX_WALK_HOPS,
  cachedMembership,
  membershipOf,
  openFallback,
  putMember,
  putRoot,
  setMemberRole,
  readLatestSequence,
  readRunThreadMap,
  readThreadFacts,
  readWorkerOrigin,
  registerWorkerRow,
  replaceBoundRoots,
  replaceCache,
  replaceReservedRoles,
  setEnvironmentId,
  type Membership,
  type ThreadFacts,
  type WorkerOrigin,
} from "./membershipCache.ts";
import {
  OrchStore,
  type MemberSource,
  type MemberUpsert,
  type ModeRow,
  OrchStoreError,
} from "./store.ts";
import { dropDeletedThread } from "./todos.ts";
import { noteTreeEvent, resetTreeCache } from "./treeCache.ts";
import { noteBurnEvent, resetBurnCache } from "./usage/burn.ts";
import { noteActivity, noteLiveWorkDirty } from "./watchdog.ts";
import { resolveWorkerTerminalState, terminalSourcesFromContext } from "./workerTerminal.ts";

export { membershipOf, type Membership } from "./membershipCache.ts";

const TERMINAL = new Set(["completed", "failed", "cancelled", "interrupted"]);
const WATERMARK_KEY = "follower_seq";
const CASCADE_PREFIX = "cascade:";
const FLUSH_EVERY_MS = 2000;
const EVENT_RETRIES = 5;
const RETRY_BASE_MS = 250;
const BACKOFF_CAP_MS = 30_000;
const TREE_PING_MS = 300;

type Shell = NonNullable<
  Effect.Success<
    ReturnType<ThreadManagementService.ThreadManagementService["Service"]["getThreadShell"]>
  >
>;

const storeFailure = (error: unknown) =>
  new OrchStoreError({
    message:
      typeof error === "object" && error !== null && "message" in error
        ? String(error.message)
        : String(error),
  });

export const shellFacts = (shell: Shell): ThreadFacts => ({
  deleted: shell.deletedAt !== null,
  parent: shell.lineage.parentThreadId,
  relationship: shell.lineage.relationshipToParent,
  sideChat: shell.lineage.sideChat === true,
  workflowStep: shell.lineage.workflowStep === true,
  runId: shell.workflowRun?.runId ?? null,
  nodeId: shell.forkedFrom?.type === "node" ? shell.forkedFrom.nodeId : null,
  rootThreadId: shell.lineage.rootThreadId,
});

const toRootMode = (mode: ModeRow) => ({
  enabledAt: mode.enabledAt ?? mode.updatedAt,
  maxDepth: mode.maxDepth,
  maxActive: mode.maxActive,
  scriptsForLeads: mode.scriptsForLeads,
  unassignedCanDelegate: mode.unassignedCanDelegate,
  quietAfterMs: mode.quietAfterMs,
});

const toMemberUpsert = (
  node: {
    readonly threadId: string;
    readonly rootThreadId: string;
    readonly parentThreadId: string;
    readonly depth: number;
    readonly kind: "subagent" | "script_worker";
    readonly taskId: string | null;
    readonly childRunId: string | null;
    readonly origin: WorkerOrigin | null;
  },
  source: MemberSource,
): MemberUpsert => ({
  threadId: node.threadId,
  rootThreadId: node.rootThreadId,
  parentThreadId: node.parentThreadId,
  depth: node.depth,
  kind: node.kind,
  taskId: node.taskId,
  childRunId: node.childRunId,
  source,
  ...(node.kind === "script_worker" && node.origin !== null
    ? {
        scriptRunId: node.origin.scriptRunId,
        callName: node.origin.callName,
        attempt: node.origin.attempt,
      }
    : {}),
});

/** A member stored without a role keeps the role its delegation was reserved for. */
const adoptReservedRole = Effect.fn("OrchMembership.adoptReservedRole")(function* (
  threadId: string,
) {
  const store = yield* OrchStore;
  const reservation = yield* store.reservedRoleForChild(threadId);
  if (reservation === null || reservation.roleSlug === null) return null;
  yield* store.setMemberIdentity(threadId, {
    roleSlug: reservation.roleSlug,
    roleSource: (reservation.roleSource as never) ?? null,
    routeJson: reservation.routeJson,
    reservationId: reservation.id,
    reviewSubject: reservation.reviewSubject,
  });
  return reservation.roleSlug;
});

/** Loads enabled roots and their live member rows into the synchronous cache. */
export const refreshCache = Effect.fn("OrchMembership.refreshCache")(function* () {
  const store = yield* OrchStore;
  yield* loadRoles();
  const modes = (yield* store.listModes()).filter(
    (mode) => mode.enabled && mode.deletedAt === null,
  );
  const members = yield* store.liveMembersOfEnabledRoots();
  replaceReservedRoles(yield* store.reservedChildRoles());
  const roles = new Map<string, string>();
  for (const row of members) {
    if (row.kind !== "subagent" || row.roleSlug !== null) continue;
    const reserved = yield* adoptReservedRole(row.threadId);
    if (reserved !== null) roles.set(row.threadId, reserved);
  }
  const workers: Array<readonly [string, WorkerOrigin]> = [];
  for (const row of members) {
    if (row.kind === "script_worker" && row.childRunId !== null && row.scriptRunId !== null) {
      workers.push([
        row.childRunId,
        {
          callerThreadId: row.parentThreadId,
          scriptRunId: row.scriptRunId,
          callName: row.callName ?? "",
          attempt: row.attempt ?? 0,
        },
      ]);
    }
  }
  replaceCache(
    modes.map((mode) => [mode.threadId, toRootMode(mode)] as const),
    members.map(
      (row) =>
        [
          row.threadId,
          {
            rootThreadId: row.rootThreadId,
            depth: row.depth,
            kind: row.kind,
            parentThreadId: row.parentThreadId,
            roleSlug: row.roleSlug ?? roles.get(row.threadId) ?? null,
          },
        ] as const,
    ),
    workers,
  );
  const enabled = new Set(modes.map((mode) => mode.threadId));
  const bindings = yield* store.listAChatBindings();
  replaceBoundRoots(
    bindings
      .filter((binding) => enabled.has(binding.rootThreadId))
      .map(
        (binding) =>
          [
            binding.rootThreadId,
            { identity: binding.identity, revision: binding.revision },
          ] as const,
      ),
  );
});

/** Removes a deleted root's a-chat binding under its thread lock and ends its streams; never fails the caller. */
export const revokeDeletedRootAChat = Effect.fn("OrchMembership.revokeDeletedRootAChat")(
  function* (rootThreadId: string) {
    const store = yield* OrchStore;
    const result = yield* store.deleteAChatBinding(rootThreadId, null, "thread_deleted", true);
    if (!result.removed) return;
    Bus.publish({
      type: "achat_revoked",
      rootThreadId,
      revision: result.revision,
      reason: "thread_deleted",
    });
    Bus.publish({ type: "ops", rootThreadId, sections: ["achat", "summary"] });
  },
  (effect, rootThreadId) =>
    effect.pipe(
      Effect.catch((error) =>
        Effect.logWarning("Could not remove a deleted root's a-chat binding.", {
          rootThreadId,
          message: error._tag === "OrchStale" ? "stale" : error.message,
        }),
      ),
    ),
);

/** Applies one mode change to the cache; enabling clears the negative cache, disabling evicts the tree. */
export const applyMode = (mode: ModeRow): ReadonlyArray<string> => {
  if (mode.enabled && mode.deletedAt === null) {
    putRoot(mode.threadId, toRootMode(mode));
    return [];
  }
  return evictTree(mode.threadId);
};

export const flushFallbackUpserts = Effect.fn("OrchMembership.flushFallbackUpserts")(function* () {
  const upserts = drainFallbackUpserts();
  if (upserts.length === 0) return;
  const store = yield* OrchStore;
  for (const upsert of upserts) {
    yield* store
      .upsertMember(toMemberUpsert(upsert, "fallback"))
      .pipe(
        Effect.catch((error) =>
          Effect.logWarning("Could not persist a fallback membership.", { message: error.message }),
        ),
      );
  }
  const root = upserts[0]?.rootThreadId;
  if (root !== undefined) {
    Bus.publish({ type: "members", rootThreadId: root, threadIds: upserts.map((u) => u.threadId) });
  }
});

const workerOriginAuthoritative = Effect.fn("OrchMembership.workerOrigin")(function* (
  runId: string,
) {
  const known = admittedWorkerOf(runId);
  if (known !== undefined) return known;
  const store = yield* OrchStore;
  const row = yield* store.memberByChildRun(runId);
  if (row !== null && row.scriptRunId !== null) {
    return {
      callerThreadId: row.parentThreadId,
      scriptRunId: row.scriptRunId,
      callName: row.callName ?? "",
      attempt: row.attempt ?? 0,
    } satisfies WorkerOrigin;
  }
  const workflows = yield* Effect.serviceOption(WorkflowsJobStore);
  if (Option.isSome(workflows)) {
    const origin = yield* workflows.value
      .callerOfChildRun(runId)
      .pipe(Effect.mapError((error) => new OrchStoreError({ message: error.message })));
    return origin === null ? undefined : origin;
  }
  return readWorkerOrigin(runId);
});

export const resolveMembership = Effect.fn("OrchMembership.resolve")(function* (threadId: string) {
  const store = yield* OrchStore;
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const chain: Array<{
    readonly id: string;
    readonly parent: string;
    readonly kind: "subagent" | "script_worker";
    readonly taskId: string | null;
    readonly childRunId: string | null;
    readonly origin: WorkerOrigin | null;
  }> = [];
  const visited = new Set<string>();
  let current = threadId;
  for (let hops = 0; hops <= MAX_WALK_HOPS; hops++) {
    if (visited.has(current)) return null;
    visited.add(current);
    const shell = yield* threads
      .getThreadShell(ThreadId.make(current))
      .pipe(Effect.mapError(storeFailure));
    if (shell === null || shell.deletedAt !== null) return null;
    const facts = shellFacts(shell);
    const mode = yield* store.getMode(current);
    if (mode !== null && mode.enabled && mode.deletedAt === null && isTopLevel(facts)) {
      if (chain.length === 0) {
        putRoot(current, toRootMode(mode));
        return {
          rootThreadId: current,
          depth: 0,
          kind: "root",
          parentThreadId: null,
          roleSlug: null,
        } satisfies Membership;
      }
      const upserts = adoptChain(chain, {
        rootThreadId: current,
        depth: 0,
        kind: "root",
        parentThreadId: null,
        roleSlug: null,
      });
      for (const upsert of upserts) {
        yield* store.upsertMember(toMemberUpsert(upsert, "fallback"));
        const stored = yield* store.getMember(upsert.threadId);
        const role =
          stored?.roleSlug ??
          (upsert.kind === "subagent" ? yield* adoptReservedRole(upsert.threadId) : null);
        setMemberRole(upsert.threadId, role);
      }
      const found = membershipOf(threadId);
      const row = yield* store.getMember(threadId);
      return row?.deletedAt != null ? null : (found ?? null);
    }
    const row = yield* store.getMember(current);
    if (row?.deletedAt != null) return null;
    if (facts.workflowStep && facts.runId !== null) {
      const origin = yield* workerOriginAuthoritative(facts.runId);
      if (origin === undefined) return null;
      chain.push({
        id: current,
        parent: origin.callerThreadId,
        kind: "script_worker",
        taskId: null,
        childRunId: facts.runId,
        origin,
      });
      current = origin.callerThreadId;
      continue;
    }
    if (facts.relationship === "subagent" && facts.parent !== null) {
      chain.push({
        id: current,
        parent: facts.parent,
        kind: "subagent",
        taskId: facts.nodeId,
        childRunId: null,
        origin: null,
      });
      current = facts.parent;
      continue;
    }
    return null;
  }
  return null;
});

const upsertChild = Effect.fn("OrchMembership.upsertChild")(function* (input: {
  readonly threadId: string;
  readonly parent: Membership;
  readonly parentThreadId: string;
  readonly kind: "subagent" | "script_worker";
  readonly taskId: string | null;
  readonly childRunId: string | null;
  readonly origin: WorkerOrigin | null;
  readonly source: MemberSource;
  readonly defer: (effect: Deferred) => void;
}) {
  const store = yield* OrchStore;
  const depth = input.parent.depth + 1;
  if (depth > MAX_WALK_HOPS) return false;
  yield* store.upsertMember(
    toMemberUpsert(
      {
        threadId: input.threadId,
        rootThreadId: input.parent.rootThreadId,
        parentThreadId: input.parentThreadId,
        depth,
        kind: input.kind,
        taskId: input.taskId,
        childRunId: input.childRunId,
        origin: input.origin,
      },
      input.source,
    ),
  );
  const roleSlug =
    input.kind === "subagent"
      ? ((yield* store.getMember(input.threadId))?.roleSlug ??
        (yield* adoptReservedRole(input.threadId)))
      : null;
  input.defer(
    Effect.sync(() => {
      putMember(input.threadId, {
        rootThreadId: input.parent.rootThreadId,
        depth,
        kind: input.kind,
        parentThreadId: input.parentThreadId,
        roleSlug,
      });
      if (input.childRunId !== null && input.origin !== null) {
        registerWorkerRow(input.childRunId, input.origin);
      }
    }),
  );
  return true;
});

const bindReservationFor = Effect.fn("OrchMembership.bindReservation")(function* (input: {
  readonly commandId: string | null;
  readonly taskId: string | null;
  readonly childThreadId: string | null;
  readonly remote: boolean;
  readonly defer: (effect: Deferred) => void;
}) {
  if (input.commandId === null) return;
  const store = yield* OrchStore;
  const reservation = yield* store.reservationByKey(
    input.remote ? "remote_delegate" : "local_delegate",
    input.commandId,
  );
  if (reservation === null || reservation.state === "released") return;
  yield* store.bindReservation(reservation.id, {
    taskId: input.taskId,
    childThreadId: input.childThreadId,
  });
  if (input.childThreadId !== null) {
    yield* store.setMemberIdentity(input.childThreadId, {
      roleSlug: reservation.roleSlug,
      roleSource:
        reservation.roleSlug === null ? null : ((reservation.roleSource as never) ?? null),
      routeJson: reservation.routeJson,
      reservationId: reservation.id,
      reviewSubject: reservation.reviewSubject,
    });
    const childThreadId = input.childThreadId;
    input.defer(Effect.sync(() => setMemberRole(childThreadId, reservation.roleSlug)));
  }
});

const workerTerminal = Effect.fn("OrchMembership.workerTerminal")(function* (
  worker: WorkerOrigin & { readonly childRunId: string },
) {
  const sources = yield* terminalSourcesFromContext;
  const state = yield* resolveWorkerTerminalState(sources, worker);
  if (state.probe === "failed") {
    return yield* new OrchStoreError({
      message: `Could not probe worker run ${worker.childRunId}: ${state.failure ?? "unknown error"}`,
    });
  }
  return state.probe !== "live";
});

const CascadeModes = Schema.Struct({
  runtimeMode: RuntimeMode,
  interactionMode: ProviderInteractionMode,
});
const CascadeAction = Schema.Union([
  Schema.TaggedStruct("Script", {
    runId: Schema.String,
    modes: Schema.NullOr(CascadeModes),
  }),
  Schema.TaggedStruct("Task", {
    taskId: Schema.String,
    ownerThreadId: Schema.String,
    childThreadId: Schema.NullOr(Schema.String),
  }),
  Schema.TaggedStruct("Linked", {
    taskId: Schema.String,
    ownerThreadId: Schema.String,
  }),
]);
const CascadePlan = Schema.Struct({
  effectiveCeiling: CascadeModes,
  actions: Schema.Array(CascadeAction),
  /** Questions open in the subtree when the Stop was journaled; a bound cascade closes only these. */
  questionIds: Schema.optional(Schema.Array(Schema.String)),
});
const CascadeIntent = Schema.Struct({
  ownerThreadId: Schema.String,
  childThreadId: Schema.String,
  taskId: Schema.String,
  plan: Schema.optional(CascadePlan),
  sweepPending: Schema.optional(Schema.Boolean),
  /** The plan is a snapshot taken under the cancel's own barrier; retries never re-scan the subtree for newer work. */
  bound: Schema.optional(Schema.Boolean),
  /** prepared: written before the Stop; active: the Stop committed; settled: the plan ran, the record stays as the marker. */
  state: Schema.optional(Schema.Literals(["prepared", "active", "settled"])),
  stopCommandId: Schema.optional(Schema.String),
  cancelledRunId: Schema.optional(Schema.String),
});
type CascadeIntent = typeof CascadeIntent.Type;
const decodeIntent = Schema.decodeUnknownEffect(Schema.fromJsonString(CascadeIntent));
const encodeIntent = Schema.encodeEffect(Schema.fromJsonString(CascadeIntent));

const cascadeKey = (intent: Pick<CascadeIntent, "childThreadId" | "taskId">) =>
  `${CASCADE_PREFIX}${intent.childThreadId}:${intent.taskId}`;

const mergedQuestionIds = (
  prior: ReadonlyArray<string> | undefined,
  fresh: ReadonlyArray<string> | undefined,
) =>
  prior === undefined && fresh === undefined
    ? {}
    : { questionIds: [...new Set([...(prior ?? []), ...(fresh ?? [])])] };

/** The one journal record of a task's cancel, whatever its state. */
export const readCascade = Effect.fn("OrchMembership.readCascade")(function* (
  store: OrchStore["Service"],
  childThreadId: string,
  taskId: string,
) {
  const raw = yield* store.getMeta(cascadeKey({ childThreadId, taskId }));
  if (raw === null) return undefined;
  return Option.getOrUndefined(yield* decodeIntent(raw).pipe(Effect.option));
});

/** Atomically merges a cascade intent into fork_orch_meta without dropping previously persisted unresolved actions. */
export const recordCascadeIntent = Effect.fn("OrchMembership.recordCascade")(function* (
  store: OrchStore["Service"],
  intent: CascadeIntent,
) {
  const key = cascadeKey(intent);
  const merged = yield* store.transaction(
    Effect.gen(function* () {
      const raw = yield* store.getMeta(key);
      const stored = raw === null ? Option.none() : yield* decodeIntent(raw).pipe(Effect.option);
      const prior = Option.filter(stored, (record) => record.state !== "settled");
      const priorPlan = Option.isSome(prior) ? prior.value.plan : undefined;
      const priorSweep = Option.isSome(prior) ? prior.value.sweepPending === true : false;
      const priorActive = Option.isSome(prior) ? prior.value.state !== "prepared" : false;
      const bound =
        intent.bound === true &&
        (Option.isNone(prior) || prior.value.bound === true || prior.value.plan === undefined);
      const stopCommandId =
        intent.stopCommandId ?? (Option.isSome(prior) ? prior.value.stopCommandId : undefined);
      const cancelledRunId =
        intent.cancelledRunId ?? (Option.isSome(prior) ? prior.value.cancelledRunId : undefined);
      const plan =
        priorPlan === undefined
          ? intent.plan
          : intent.plan === undefined
            ? priorPlan
            : {
                effectiveCeiling: priorPlan.effectiveCeiling,
                actions: mergePlanActions(priorPlan.actions, intent.plan.actions),
                ...mergedQuestionIds(priorPlan.questionIds, intent.plan.questionIds),
              };
      const sweepPending = priorSweep || intent.sweepPending === true;
      const state = priorActive || intent.state !== "prepared" ? "active" : "prepared";
      const next: CascadeIntent = {
        ownerThreadId: intent.ownerThreadId,
        childThreadId: intent.childThreadId,
        taskId: intent.taskId,
        ...(plan === undefined ? {} : { plan }),
        ...(sweepPending ? { sweepPending: true } : {}),
        ...(bound ? { bound: true } : {}),
        ...(state === "prepared" ? { state: "prepared" } : {}),
        ...(stopCommandId === undefined ? {} : { stopCommandId }),
        ...(cancelledRunId === undefined ? {} : { cancelledRunId }),
      };
      yield* store.setMeta(key, yield* encodeIntent(next).pipe(Effect.mapError(storeFailure)));
      return next;
    }),
  );
  return { key, intent: merged };
});

/** Deletes a prepared cancel anchor only if it was never promoted to active. */
export const discardPreparedCascade = Effect.fn("OrchMembership.discardPreparedCascade")(function* (
  store: OrchStore["Service"],
  key: string,
) {
  return yield* store.transaction(
    Effect.gen(function* () {
      const raw = yield* store.getMeta(key);
      if (raw === null) return true;
      const decoded = yield* decodeIntent(raw).pipe(Effect.option);
      if (Option.isNone(decoded) || decoded.value.state === "prepared") {
        yield* store.deleteMeta(key);
        return true;
      }
      return false;
    }),
  );
});

/** Promotes a prepared cancel anchor to active while preserving its original ceiling and actions. */
export const activatePreparedCascade = Effect.fn("OrchMembership.activatePreparedCascade")(
  function* (
    store: OrchStore["Service"],
    key: string,
    stopped?: { readonly cancelledRunId?: string | null | undefined },
  ) {
    return yield* store.transaction(
      Effect.gen(function* () {
        const raw = yield* store.getMeta(key);
        if (raw === null) return false;
        const decoded = yield* decodeIntent(raw).pipe(Effect.option);
        if (Option.isNone(decoded)) {
          yield* store.deleteMeta(key);
          return false;
        }
        const current = decoded.value;
        if (current.state === "settled") return true;
        const cancelledRunId = stopped?.cancelledRunId ?? current.cancelledRunId;
        if (current.state !== "prepared" && cancelledRunId === current.cancelledRunId) return true;
        const active: CascadeIntent = {
          ownerThreadId: current.ownerThreadId,
          childThreadId: current.childThreadId,
          taskId: current.taskId,
          ...(current.plan === undefined ? {} : { plan: current.plan }),
          ...(current.sweepPending ? { sweepPending: true } : {}),
          ...(current.bound === true ? { bound: true } : {}),
          ...(current.stopCommandId === undefined ? {} : { stopCommandId: current.stopCommandId }),
          ...(cancelledRunId == null ? {} : { cancelledRunId }),
        };
        yield* store.setMeta(key, yield* encodeIntent(active).pipe(Effect.mapError(storeFailure)));
        return true;
      }),
    );
  },
);

/** Atomically acknowledges only the resolved actions and deletes the intent only when nothing else remains. */
export const acknowledgeCascadeActions = Effect.fn("OrchMembership.acknowledgeCascade")(function* (
  store: OrchStore["Service"],
  key: string,
  resolvedKeys: ReadonlySet<string>,
  deleteIfEmpty: boolean,
  clearSweep = false,
) {
  return yield* store.transaction(
    Effect.gen(function* () {
      const raw = yield* store.getMeta(key);
      if (raw === null) return 0;
      const decoded = yield* decodeIntent(raw).pipe(Effect.option);
      if (Option.isNone(decoded)) {
        yield* store.deleteMeta(key);
        return 0;
      }
      const current = decoded.value;
      if (current.state === "settled") return 0;
      const sweepPending = clearSweep ? false : current.sweepPending === true;
      // A bound record stays as a settled marker, so a late task event never starts a second cascade.
      const retire = Effect.gen(function* () {
        if (current.bound !== true) return yield* store.deleteMeta(key);
        const settled: CascadeIntent = {
          ownerThreadId: current.ownerThreadId,
          childThreadId: current.childThreadId,
          taskId: current.taskId,
          state: "settled",
          ...(current.cancelledRunId === undefined
            ? {}
            : { cancelledRunId: current.cancelledRunId }),
        };
        yield* store.setMeta(key, yield* encodeIntent(settled).pipe(Effect.mapError(storeFailure)));
      });
      if (current.plan === undefined) {
        if (deleteIfEmpty && !sweepPending) {
          yield* retire;
          return 0;
        }
        return sweepPending ? 1 : 0;
      }
      const remaining = current.plan.actions.filter(
        (action) => !resolvedKeys.has(actionKey(action)),
      );
      if (remaining.length === 0 && deleteIfEmpty && !sweepPending) {
        yield* retire;
        return 0;
      }
      const updated: CascadeIntent = {
        ownerThreadId: current.ownerThreadId,
        childThreadId: current.childThreadId,
        taskId: current.taskId,
        plan: {
          effectiveCeiling: current.plan.effectiveCeiling,
          actions: remaining,
          ...(current.plan.questionIds === undefined
            ? {}
            : { questionIds: current.plan.questionIds }),
        },
        ...(sweepPending ? { sweepPending: true } : {}),
        ...(current.bound === true ? { bound: true } : {}),
        ...(current.state === "prepared" ? { state: "prepared" } : {}),
        ...(current.stopCommandId === undefined ? {} : { stopCommandId: current.stopCommandId }),
        ...(current.cancelledRunId === undefined ? {} : { cancelledRunId: current.cancelledRunId }),
      };
      yield* store.setMeta(key, yield* encodeIntent(updated).pipe(Effect.mapError(storeFailure)));
      return remaining.length + (sweepPending ? 1 : 0);
    }),
  );
});

/** Retry pacing for cascades left unresolved; tests shorten it. */
export const cascadeTuning = { baseMs: 1_000, capMs: 60_000 };

const cascadesPending = Latch.makeUnsafe(false);

export const wakeCascades: Effect.Effect<void> = cascadesPending.open;

/** Runs one persisted cascade using atomic action acknowledgments; never executes a prepared row without durable stop evidence. */
export const runCascade = Effect.fn("OrchMembership.runCascade")(
  function* (key: string, fallback: CascadeIntent) {
    const store = yield* OrchStore;
    const raw = yield* store.getMeta(key);
    if (raw === null) return true;
    const decoded = yield* decodeIntent(raw).pipe(Effect.option);
    const intent = Option.isSome(decoded) ? decoded.value : fallback;
    if (intent.state === "settled") return true;
    const recordPlan = (plan: PersistedCascadePlan) =>
      recordCascadeIntent(store, {
        ownerThreadId: intent.ownerThreadId,
        childThreadId: intent.childThreadId,
        taskId: intent.taskId,
        plan,
        ...(intent.bound === true ? { bound: true } : {}),
      }).pipe(Effect.map((recorded) => recorded.intent.plan ?? plan));
    const acknowledge = (
      resolvedKeys: ReadonlySet<string>,
      deleteIfEmpty: boolean,
      clearSweep = false,
    ) => acknowledgeCascadeActions(store, key, resolvedKeys, deleteIfEmpty, clearSweep);
    return yield* cascadeCancelledChild({
      ownerThreadId: intent.ownerThreadId,
      childThreadId: intent.childThreadId,
      taskId: intent.taskId,
      stopCommandId: intent.stopCommandId,
      prepared: intent.state === "prepared",
      persisted: intent.plan,
      sweepPending: intent.sweepPending,
      bound: intent.bound,
      activate: () => activatePreparedCascade(store, key),
      discard: () => discardPreparedCascade(store, key),
      recordPlan,
      acknowledge,
    });
  },
  (effect, key) =>
    effect.pipe(
      Effect.onInterrupt(() => cascadesPending.open),
      Effect.catchCause((cause) =>
        Cause.hasInterruptsOnly(cause)
          ? Effect.failCause(cause as Cause.Cause<never>)
          : Effect.logWarning("Could not stop the scripts of a cancelled task.", {
              key,
              cause: Cause.pretty(cause),
            }).pipe(Effect.as(false)),
      ),
      Effect.tap((done) => (done ? Effect.void : cascadesPending.open)),
    ),
);

/** Runs every cascade a cancelled task committed and answers how many are still unresolved. */
export const drainPendingCascades = Effect.fn("OrchMembership.drainCascades")(function* () {
  const store = yield* OrchStore;
  let left = 0;
  for (const { key, value } of yield* store.metaWithPrefix(CASCADE_PREFIX)) {
    const intent = yield* decodeIntent(value).pipe(Effect.option);
    if (Option.isNone(intent)) yield* store.deleteMeta(key);
    else if (!(yield* runCascade(key, intent.value))) left += 1;
  }
  return left;
});

/** One fiber: drains at boot, backs off while intents stay unresolved, then sleeps until a cascade fails again. */
export const pumpCascades = Effect.fn("OrchMembership.pumpCascades")(function* () {
  for (let failures = 0; ;) {
    yield* cascadesPending.close;
    const left = yield* drainPendingCascades().pipe(
      Effect.catchCause((cause) =>
        Cause.hasInterruptsOnly(cause)
          ? Effect.failCause(cause as Cause.Cause<never>)
          : Effect.logWarning("Pending orchestration cascades could not be read; retrying.", {
              cause: Cause.pretty(cause),
            }).pipe(Effect.as(1)),
      ),
    );
    if (left === 0) {
      failures = 0;
      yield* cascadesPending.await;
      continue;
    }
    failures += 1;
    yield* Effect.sleep(
      Duration.millis(
        Math.min(cascadeTuning.capMs, cascadeTuning.baseMs * 2 ** Math.min(failures - 1, 16)),
      ),
    );
  }
});

/** The root a thread belonged to, read from the durable rows, so a switched-off root still resolves. */
const durableRootOf = Effect.fn("OrchMembership.durableRoot")(function* (threadId: string) {
  const store = yield* OrchStore;
  const mode = yield* store.getMode(threadId);
  if (mode !== null) return threadId;
  return (yield* store.getMember(threadId))?.rootThreadId;
});

const ACTIVITY_EVENTS: ReadonlySet<string> = new Set([
  "turn-item.updated",
  "provider-turn.updated",
  "message.updated",
  "node.updated",
  "run.updated",
]);

const LIVE_WORK_EVENTS: ReadonlySet<string> = new Set([
  "provider-thread.updated",
  "run.background-work-cancelled",
  "thread.pull-request-link-updated",
]);

const TREE_EVENTS: ReadonlySet<string> = new Set([
  "run.created",
  "run.updated",
  "provider-turn.updated",
  "node.updated",
  "runtime-request.updated",
  "provider-thread.updated",
  "run.background-work-cancelled",
  "plan.updated",
  "thread.model-selection-updated",
  "thread.provider-switched",
  "thread.pull-request-link-updated",
]);
const TREE_ITEMS: ReadonlySet<string> = new Set([
  "user_input_request",
  "approval_request",
  "secret_request",
  "link_request",
  "todo_list",
  "command_execution",
  "dynamic_tool",
  "subagent",
]);
// Card facts and native progress change on these; assistant streaming never pings.
const changesTreeNode = (event: OrchestrationV2DomainEvent): boolean =>
  TREE_EVENTS.has(event.type) ||
  (event.type === "turn-item.updated" && TREE_ITEMS.has(event.payload.type)) ||
  (event.type === "message.updated" &&
    event.payload.role === "user" &&
    event.payload.createdBy === "user");

const treePings = new Map<string, boolean>();

const pingTree = (rootThreadId: string, withSummary: boolean) => {
  treePings.set(rootThreadId, (treePings.get(rootThreadId) ?? false) || withSummary);
};

/** Turns the pings of busy threads into one ops event per root; the follower calls it on a short timer. */
export const flushTreePings = Effect.sync(() => {
  for (const [rootThreadId, withSummary] of treePings) {
    if (withSummary) Bus.publish({ type: "summary", rootThreadId });
    Bus.publish({
      type: "ops",
      rootThreadId,
      sections: withSummary ? ["tree", "summary", "holds"] : ["tree", "holds"],
    });
  }
  treePings.clear();
});

type Deferred = Effect.Effect<
  void,
  never,
  OrchStore | ThreadManagementService.ThreadManagementService
>;

export interface PlanMetadataUpdate {
  readonly rootThreadId: string;
  readonly planId: string;
  readonly nodeId: string;
  readonly threadId: string;
  readonly worktreePath: string | null;
}

export type PlanMetadataListener = (update: PlanMetadataUpdate) => Deferred;

let planMetadataListener: PlanMetadataListener | null = null;

export const setPlanMetadataListener = (listener: PlanMetadataListener | null): void => {
  planMetadataListener = listener;
};

const notePlanThreadEnded = (
  store: OrchStore["Service"],
  rootThreadId: string,
  publish: (message: Parameters<typeof Bus.publish>[0]) => void,
) =>
  Effect.flatMap(store.plans.hasActivePlan(rootThreadId), (active) =>
    active
      ? Effect.sync(() => publish({ type: "ops", rootThreadId, sections: ["plan"] }))
      : Effect.void,
  );

// A queued steer lands when its queued run starts or is dropped, or its message moves into the target run.
const STEER_EVENTS: ReadonlySet<string> = new Set([
  "run.updated",
  "message.updated",
  "thread.deleted",
]);

/** The durable writes of one event; publishes and the script cascade are handed to `defer` to run after the commit. */
const startedMs = (task: { readonly startedAt?: unknown }): number | null =>
  DateTime.isDateTime(task.startedAt) ? DateTime.toEpochMillis(task.startedAt) : null;

/** A live task outranks a settled one, then the later start wins; a tie goes to `next`. */
const laterTask = (
  next: { readonly status: string; readonly startedAt?: unknown },
  held: { readonly status: string; readonly startedAt?: unknown },
): boolean => {
  const live = (task: { readonly status: string }) => !TERMINAL.has(task.status);
  if (live(next) !== live(held)) return live(next);
  const nextMs = startedMs(next);
  const heldMs = startedMs(held);
  return nextMs === null || heldMs === null || nextMs >= heldMs;
};

/** Whether `task` is a later round than `currentTaskId`; a live current task is never replaced. */
const isNewerTask = Effect.fn("OrchMembership.isNewerTask")(function* (
  task: OrchestrationV2Subagent,
  currentTaskId: string | null,
) {
  if (currentTaskId === null) return true;
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const records = yield* threads
    .getThreadRecords(task.threadId, ["subagents"], { subagentIds: [NodeId.make(currentTaskId)] })
    .pipe(
      Effect.catch((error: unknown) =>
        typeof error === "object" &&
        error !== null &&
        "cause" in error &&
        typeof error.cause === "object" &&
        error.cause !== null &&
        "_tag" in error.cause &&
        error.cause._tag === "ProjectionStoreThreadNotFoundError"
          ? Effect.succeed(null)
          : Effect.fail(storeFailure(error)),
      ),
    );
  const current = records?.subagents.find((candidate) => candidate.id === currentTaskId);
  if (current === undefined) return true;
  if (!TERMINAL.has(current.status)) return false;
  const next = startedMs(task);
  const previous = startedMs(current);
  return next === null || previous === null || next > previous;
});

const applyStoredEvent = Effect.fn("OrchMembership.applyEvent")(function* (
  stored: OrchestrationV2StoredEvent,
  defer: (effect: Deferred) => void,
) {
  const store = yield* OrchStore;
  const event = stored.event;
  // Every card fact changes through an event for its thread.
  noteTreeEvent(event);
  noteBurnEvent(event, cachedMembership(event.threadId)?.rootThreadId);
  if (LIVE_WORK_EVENTS.has(event.type) && cachedMembership(event.threadId) !== undefined) {
    noteLiveWorkDirty(event.threadId);
  }
  const at = DateTime.formatIso(event.occurredAt);
  const publish = (message: Parameters<typeof Bus.publish>[0]) =>
    defer(Effect.sync(() => Bus.publish(message)));
  if (STEER_EVENTS.has(event.type) && hasQueuedSteer(event.threadId)) {
    const workflows = yield* Effect.serviceOption(WorkflowsJobStore);
    if (Option.isSome(workflows)) {
      defer(
        reconcileQueuedSteersForThread(event.threadId).pipe(
          Effect.provideService(WorkflowsJobStore, workflows.value),
        ),
      );
    }
  }
  if (event.type === "thread.created") {
    const thread = event.payload;
    const lineage = thread.lineage;
    if (lineage.relationshipToParent === "subagent" && lineage.parentThreadId !== null) {
      const parent = membershipOf(lineage.parentThreadId);
      if (parent === undefined) return false;
      const taskId = thread.forkedFrom?.type === "node" ? thread.forkedFrom.nodeId : null;
      yield* upsertChild({
        threadId: thread.id,
        parent,
        parentThreadId: lineage.parentThreadId,
        kind: "subagent",
        taskId,
        childRunId: null,
        origin: null,
        source: "follower",
        defer,
      });
      yield* bindReservationFor({
        commandId: stored.commandId,
        taskId,
        childThreadId: thread.id,
        remote: false,
        defer,
      });
      publish({ type: "members", rootThreadId: parent.rootThreadId, threadIds: [thread.id] });
      publish({ type: "summary", rootThreadId: parent.rootThreadId });
      return true;
    }
    if (lineage.workflowStep === true && thread.workflowRun !== undefined) {
      const runId = thread.workflowRun.runId;
      const origin = yield* workerOriginAuthoritative(runId);
      if (origin === undefined) return false;
      const parent = membershipOf(origin.callerThreadId);
      if (parent === undefined) return false;
      yield* upsertChild({
        threadId: thread.id,
        parent,
        parentThreadId: origin.callerThreadId,
        kind: "script_worker",
        taskId: null,
        childRunId: runId,
        origin,
        source: "follower",
        defer,
      });
      const reservation = yield* store.reservationByKey(
        "script_attempt",
        `${origin.scriptRunId}/${attemptKeyOf(origin.callName, origin.attempt)}`,
      );
      if (reservation !== null && reservation.roleSlug !== null) {
        yield* store.setMemberIdentity(thread.id, {
          roleSlug: reservation.roleSlug,
          roleSource: "script_opt",
          routeJson: reservation.routeJson,
          reservationId: reservation.id,
        });
      }
      if (yield* workerTerminal({ ...origin, childRunId: runId })) {
        yield* store.markEnded(thread.id, at);
        yield* store.questions.cancelAsked([thread.id], "asker settled", "non_blocking");
        yield* notePlanThreadEnded(store, parent.rootThreadId, publish);
      }
      publish({ type: "members", rootThreadId: parent.rootThreadId, threadIds: [thread.id] });
      publish({ type: "summary", rootThreadId: parent.rootThreadId });
      return true;
    }
    return false;
  }
  if (event.type === "subagent.updated") {
    const task = event.payload;
    const terminal = TERMINAL.has(task.status);
    if (task.origin !== "app_owned") {
      if (!terminal || task.childThreadId === null) return false;
      const child = yield* store.getMember(task.childThreadId);
      if (child === null || child.endedAt !== null || child.deletedAt !== null) return false;
      const marked = yield* store.markEnded(task.childThreadId, at);
      yield* store.questions.cancelAsked(
        [task.childThreadId],
        task.status === "cancelled" ? "asker cancelled" : "asker settled",
        task.status === "cancelled" ? "all" : "non_blocking",
      );
      yield* store.releaseByChild({ taskId: task.id, threadId: task.childThreadId }, "terminal");
      if (marked) {
        publish({
          type: "members",
          rootThreadId: child.rootThreadId,
          threadIds: [task.childThreadId],
        });
        publish({ type: "summary", rootThreadId: child.rootThreadId });
        yield* notePlanThreadEnded(store, child.rootThreadId, publish);
      }
      return marked;
    }
    const owner = membershipOf(task.threadId);
    const rootThreadId =
      owner?.rootThreadId ?? (terminal ? yield* durableRootOf(task.threadId) : undefined);
    if (rootThreadId === undefined) return false;
    const remote = task.remoteChild !== undefined;
    if (owner !== undefined) {
      yield* bindReservationFor({
        commandId: stored.commandId,
        taskId: task.id,
        childThreadId: task.childThreadId,
        remote,
        defer,
      });
    }
    if (!terminal && owner !== undefined && task.childThreadId !== null && !remote) {
      const member = yield* store.getMember(task.childThreadId);
      if (
        member !== null &&
        member.kind === "subagent" &&
        member.deletedAt === null &&
        member.parentThreadId === task.threadId &&
        member.taskId !== task.id &&
        (yield* isNewerTask(task, member.taskId))
      ) {
        yield* store.upsertMember({
          threadId: member.threadId,
          rootThreadId: member.rootThreadId,
          parentThreadId: member.parentThreadId,
          depth: member.depth,
          kind: member.kind,
          taskId: task.id,
          roleSlug: member.roleSlug,
          roleSource: member.roleSource,
          routeJson: member.routeJson,
          reviewSubject: member.reviewSubject,
          source: "follower",
        });
        publish({ type: "members", rootThreadId, threadIds: [member.threadId] });
      }
    }
    if (terminal) {
      const child = task.childThreadId === null ? null : yield* store.getMember(task.childThreadId);
      const superseded =
        child?.taskId != null &&
        child.taskId !== task.id &&
        !(yield* isNewerTask(task, child.taskId));
      if (task.status === "failed" && child !== null && !superseded) {
        yield* enqueueFailoverNote(child, task.id, at);
      }
      if (task.childThreadId !== null && !superseded) {
        yield* store.markEnded(task.childThreadId, at);
        // A blocking question outlives its asker's turn; only a cancel closes it with the task.
        yield* store.questions.cancelAsked(
          [task.childThreadId],
          task.status === "cancelled" ? "asker cancelled" : "asker settled",
          task.status === "cancelled" ? "all" : "non_blocking",
        );
        yield* notePlanThreadEnded(store, rootThreadId, publish);
      }
      if (owner !== undefined) defer(Effect.sync(() => requestBubble(task.threadId)));
      yield* store.releaseByChild(
        {
          taskId: task.id,
          ...(task.childThreadId === null || superseded ? {} : { threadId: task.childThreadId }),
        },
        "terminal",
      );
      if (
        (task.status === "cancelled" || task.cancelledRunId != null) &&
        task.childThreadId !== null &&
        owner !== undefined &&
        !superseded
      ) {
        const existing = yield* readCascade(store, task.childThreadId, task.id);
        const settledHere =
          existing?.state === "settled" &&
          (existing.cancelledRunId === undefined ||
            task.cancelledRunId == null ||
            existing.cancelledRunId === task.cancelledRunId);
        if (!settledHere) {
          const plain = {
            ownerThreadId: task.threadId,
            childThreadId: task.childThreadId,
            taskId: task.id,
          };
          if (existing === undefined || existing.state === "settled") {
            const recorded = yield* recordCascadeIntent(store, plain);
            defer(runCascade(recorded.key, recorded.intent));
          } else {
            // A fork cancel already journaled this Stop; its snapshot is the plan, never a rescan.
            const key = cascadeKey(plain);
            yield* activatePreparedCascade(store, key, task);
            defer(runCascade(key, existing));
          }
        }
      }
    }
    publish({ type: "summary", rootThreadId });
    publish({ type: "ops", rootThreadId, sections: ["tree", "summary"] });
    return true;
  }
  if (ACTIVITY_EVENTS.has(event.type) && cachedMembership(event.threadId) !== undefined) {
    noteActivity(event.threadId, event.occurredAt.epochMilliseconds);
  }
  if (event.type === "turn-item.updated" && event.payload.type === "error") {
    yield* intakeTurnError(
      event.threadId,
      event.payload.failure,
      event.occurredAt.epochMilliseconds,
      defer,
    );
  }
  if (changesTreeNode(event)) {
    const member = cachedMembership(event.threadId);
    if (member !== undefined) pingTree(member.rootThreadId, event.type === "run.updated");
    return false;
  }
  if (event.type === "thread.metadata-updated") {
    const bound = yield* store.plans.findRunningNodeByThread(event.threadId);
    if (bound !== null && planMetadataListener !== null) {
      const listener = planMetadataListener;
      defer(
        listener({
          ...bound,
          worktreePath: event.payload.worktreePath ?? null,
        }),
      );
    }
    const member = cachedMembership(event.threadId);
    if (member !== undefined) pingTree(member.rootThreadId, false);
    return false;
  }
  if (event.type === "thread.deleted") {
    const id = event.threadId;
    const member = membershipOf(id);
    const root = yield* store.getMode(id);
    if (root !== null && root.deletedAt === null) {
      yield* store.deleteRoot(id, at);
      defer(
        Effect.sync(() => {
          const evicted = evictTree(id);
          Bus.publish({ type: "mode", threadId: id, enabled: false });
          Bus.publish({ type: "members", rootThreadId: id, threadIds: evicted });
        }),
      );
    }
    const row = yield* store.softDeleteMember(id, at);
    yield* store.questions.cancelAsked([id], "thread deleted", "all");
    defer(
      retargetQuestionsOf(id).pipe(
        Effect.catch((error) =>
          Effect.logWarning("Could not move the questions of a deleted thread.", {
            message: String(error),
          }),
        ),
      ),
    );
    yield* dropDeletedThread(store, id);
    if (row !== null) {
      yield* store.releaseByChild({ threadId: id }, "terminal");
      defer(Effect.sync(() => evictThread(id)));
      publish({ type: "members", rootThreadId: row.rootThreadId, threadIds: [id] });
      publish({ type: "summary", rootThreadId: row.rootThreadId });
      publish({
        type: "ops",
        rootThreadId: row.rootThreadId,
        sections: ["todos", "holds", "flags"],
      });
      yield* notePlanThreadEnded(store, row.rootThreadId, publish);
    }
    return member !== undefined || root !== null;
  }
  if (event.type === "thread.settled") {
    const id = event.threadId;
    const settled = event.payload.settledOverride === "settled" || event.payload.settledAt !== null;
    if (!settled) return false;
    const member = yield* store.getMember(id);
    if (member === null || member.deletedAt !== null) return false;
    const marked = yield* store.markEnded(id, at);
    yield* store.questions.cancelAsked([id], "asker settled", "non_blocking");
    yield* store.releaseByChild({ threadId: id }, "terminal");
    if (marked) {
      publish({ type: "members", rootThreadId: member.rootThreadId, threadIds: [id] });
      publish({ type: "summary", rootThreadId: member.rootThreadId });
      yield* notePlanThreadEnded(store, member.rootThreadId, publish);
      defer(Effect.sync(() => requestBubble(member.parentThreadId)));
    }
    return marked;
  }
  return false;
});

/** One event's writes in one transaction, with the watermark in it when `cursor` is set; the deferred work runs after the commit. */
const commitStoredEvent = Effect.fn("OrchMembership.commitEvent")(function* (
  stored: OrchestrationV2StoredEvent,
  cursor: boolean,
) {
  const store = yield* OrchStore;
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const after: Array<Deferred> = [];
  const run = store.transaction(
    Effect.gen(function* () {
      const handled = yield* applyStoredEvent(stored, (effect) => void after.push(effect)).pipe(
        Effect.provideService(OrchStore, store),
        Effect.provideService(ThreadManagementService.ThreadManagementService, threads),
      );
      if (handled && cursor) yield* store.setMeta(WATERMARK_KEY, String(stored.sequence));
      return handled;
    }),
  );
  // Lock thread before plan before transaction on root deletion to match the global lock order.
  const relevant =
    stored.event.type === "thread.deleted"
      ? yield* store.withThreadLock(
          stored.event.threadId,
          store.withPlanLock(stored.event.threadId, run),
        )
      : yield* run;
  for (const effect of after) yield* effect;
  return relevant;
});

export const handleStoredEvent = (stored: OrchestrationV2StoredEvent) =>
  commitStoredEvent(stored, false);

const scanRoot = Effect.fn("OrchMembership.scanRoot")(function* (
  rootThreadId: string,
  source: MemberSource,
  runThreads: ReadonlyMap<string, string>,
) {
  const store = yield* OrchStore;
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const workflows = yield* Effect.serviceOption(WorkflowsJobStore);
  const at = DateTime.formatIso(yield* DateTime.now);
  let endedAny = false;
  const queue: Array<{ readonly id: string; readonly depth: number }> = [
    { id: rootThreadId, depth: 0 },
  ];
  const seen = new Set<string>([rootThreadId]);
  while (queue.length > 0) {
    const next = queue.shift()!;
    if (next.depth >= MAX_WALK_HOPS) continue;
    const children = yield* threads
      .listAppOwnedChildThreadIds(ThreadId.make(next.id))
      .pipe(Effect.mapError(storeFailure));
    const records = yield* threads
      .getThreadRecords(ThreadId.make(next.id), ["subagents"])
      .pipe(Effect.mapError(storeFailure));
    const latestOf = new Map<string, (typeof records.subagents)[number]>();
    for (const task of records.subagents) {
      if (task.childThreadId === null) continue;
      const held = latestOf.get(task.childThreadId);
      if (held === undefined || laterTask(task, held)) latestOf.set(task.childThreadId, task);
    }
    for (const child of children) {
      if (seen.has(child)) continue;
      seen.add(child);
      const shell = yield* threads.getThreadShell(child).pipe(Effect.mapError(storeFailure));
      if (shell === null || shell.deletedAt !== null) continue;
      const facts = shellFacts(shell);
      if (facts.relationship !== "subagent") continue;
      yield* store.upsertMember(
        toMemberUpsert(
          {
            threadId: child,
            rootThreadId,
            parentThreadId: next.id,
            depth: next.depth + 1,
            kind: "subagent",
            taskId: latestOf.get(child)?.id ?? facts.nodeId,
            childRunId: null,
            origin: null,
          },
          source,
        ),
      );
      const settled = shell.settledAt !== null || shell.settledOverride === "settled";
      if (
        (settled || TERMINAL.has(latestOf.get(child)?.status ?? "")) &&
        (yield* store.markEnded(child, at))
      ) {
        endedAny = true;
      }
      queue.push({ id: child, depth: next.depth + 1 });
    }
    if (Option.isNone(workflows)) continue;
    const workers = yield* workflows.value
      .workersByCaller(next.id)
      .pipe(Effect.mapError(storeFailure));
    for (const worker of workers) {
      const threadId = runThreads.get(worker.childRunId);
      if (threadId === undefined || seen.has(threadId)) continue;
      seen.add(threadId);
      yield* store.upsertMember(
        toMemberUpsert(
          {
            threadId,
            rootThreadId,
            parentThreadId: next.id,
            depth: next.depth + 1,
            kind: "script_worker",
            taskId: null,
            childRunId: worker.childRunId,
            origin: worker,
          },
          source,
        ),
      );
      if (yield* workerTerminal(worker)) {
        const flipped = yield* store.transaction(
          Effect.gen(function* () {
            const marked = yield* store.markEnded(threadId, at);
            yield* store.questions.cancelAsked([threadId], "asker settled", "non_blocking");
            return marked;
          }),
        );
        if (flipped) endedAny = true;
      }
      queue.push({ id: threadId, depth: next.depth + 1 });
    }
  }
  if (endedAny && (yield* store.plans.hasActivePlan(rootThreadId))) {
    Bus.publish({ type: "ops", rootThreadId, sections: ["plan"] });
  }
});

/** A root whose thread is gone from the projection is switched off before anything walks its tree. */
const rootIsLive = Effect.fn("OrchMembership.rootIsLive")(function* (rootThreadId: string) {
  const store = yield* OrchStore;
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const shell = yield* threads
    .getThreadShell(ThreadId.make(rootThreadId))
    .pipe(Effect.mapError(storeFailure));
  if (shell !== null && shell.deletedAt === null) return true;
  const at = DateTime.formatIso(yield* DateTime.now);
  const deleted = yield* store.withThreadLock(
    rootThreadId,
    store.withPlanLock(rootThreadId, store.transaction(store.deleteRoot(rootThreadId, at))),
  );
  if (deleted) {
    const evicted = evictTree(rootThreadId);
    Bus.publish({ type: "mode", threadId: rootThreadId, enabled: false });
    Bus.publish({ type: "members", rootThreadId, threadIds: evicted });
  }
  return false;
});

export const bootScan = Effect.fn("OrchMembership.bootScan")(function* (
  source: MemberSource = "boot",
  only?: ReadonlyArray<string>,
) {
  const store = yield* OrchStore;
  const allModes = yield* store.listModes();
  const modeById = new Map(allModes.map((mode) => [mode.threadId, mode]));
  for (const binding of yield* store.listAChatBindings()) {
    const mode = modeById.get(binding.rootThreadId);
    if (mode === undefined || mode.deletedAt !== null) {
      yield* revokeDeletedRootAChat(binding.rootThreadId);
    }
  }
  const modes = allModes.filter(
    (mode) =>
      mode.enabled &&
      mode.deletedAt === null &&
      (only === undefined || only.includes(mode.threadId)),
  );
  const runThreads = readRunThreadMap();
  for (const mode of modes) {
    if (yield* rootIsLive(mode.threadId)) yield* scanRoot(mode.threadId, source, runThreads);
  }
  yield* refreshCache();
});

const rootOfThread = (candidate: string): string | null => {
  const seen = new Set<string>();
  let current = candidate;
  for (let hops = 0; hops <= MAX_WALK_HOPS; hops++) {
    if (seen.has(current)) return null;
    seen.add(current);
    const facts = readThreadFacts(current);
    if (facts === undefined || facts.deleted) return null;
    if (isTopLevel(facts)) return current;
    if (facts.workflowStep && facts.runId !== null) {
      const origin = readWorkerOrigin(facts.runId);
      if (origin === undefined) return null;
      current = origin.callerThreadId;
      continue;
    }
    if (facts.relationship === "subagent") {
      if (facts.rootThreadId !== null && facts.rootThreadId !== current) {
        current = facts.rootThreadId;
        continue;
      }
      return null;
    }
    if (facts.sideChat && facts.parent !== null) {
      current = facts.parent;
      continue;
    }
    return null;
  }
  return null;
};

const distinct = (path: string, sqlText: string): ReadonlyArray<string> => {
  let db: NodeSqlite.DatabaseSync | undefined;
  try {
    db = new NodeSqlite.DatabaseSync(path, { readOnly: true });
    return (db.prepare(sqlText).all() as Array<{ thread_id: string }>).map((row) => row.thread_id);
  } catch {
    return [];
  } finally {
    db?.close();
  }
};

/** Once, at the first open of orchestration.sqlite: turns every thread that uses fronts or scripts into a root. */
export const grandfather = Effect.fn("OrchMembership.grandfather")(function* (
  forkDirectory: string,
  join: (...segments: ReadonlyArray<string>) => string,
) {
  const store = yield* OrchStore;
  if ((yield* store.getMeta("grandfathered_at")) !== null) return [] as ReadonlyArray<string>;
  const candidates = new Set<string>([
    ...(yield* store.todos.frontThreads()),
    ...distinct(
      join(forkDirectory, "workflows.sqlite"),
      "SELECT DISTINCT caller_thread_id AS thread_id FROM fork_wf_jobs",
    ),
  ]);
  const roots = new Set<string>();
  for (const candidate of candidates) {
    const root = rootOfThread(candidate);
    if (root !== null) roots.add(root);
  }
  const at = DateTime.formatIso(yield* DateTime.now);
  const created = yield* store.transaction(
    Effect.gen(function* () {
      const made: Array<string> = [];
      for (const root of roots) {
        if ((yield* store.getMode(root)) !== null) continue;
        yield* store.putMode(root, { enabled: true, source: "migration" }, null);
        made.push(root);
      }
      yield* store.setMeta("grandfathered_at", at);
      return made;
    }),
  );
  return created;
});

const latestOrZero = Effect.sync(() => readLatestSequence() ?? 0);

/** Retry pacing for the follower; tests shorten it. */
export const followTuning = {
  retries: EVENT_RETRIES,
  retryBaseMs: RETRY_BASE_MS,
  backoffCapMs: BACKOFF_CAP_MS,
};

/** Follows stored events from the durable watermark; a relevant event commits its writes and the watermark together. */
export const follow = Effect.fn("OrchMembership.follow")(function* (afterSequence: number) {
  const store = yield* OrchStore;
  const threads = yield* ThreadManagementService.ThreadManagementService;
  let seen = afterSequence;
  let flushed = afterSequence;
  const flush = Effect.gen(function* () {
    if (seen === flushed) return;
    const target = seen;
    yield* store.setMeta(WATERMARK_KEY, String(target));
    flushed = target;
  }).pipe(
    Effect.catch((error) =>
      Effect.logWarning("Could not persist the orchestration watermark.", {
        message: error.message,
      }),
    ),
  );
  yield* Effect.forkScoped(
    Effect.forever(Effect.sleep(Duration.millis(FLUSH_EVERY_MS)).pipe(Effect.andThen(flush))),
  );
  yield* Effect.forkScoped(
    Effect.forever(
      Effect.sleep(Duration.millis(TREE_PING_MS)).pipe(Effect.andThen(flushTreePings)),
    ),
  );
  const handle = (stored: OrchestrationV2StoredEvent) =>
    commitStoredEvent(stored, true).pipe(
      Effect.retry({
        times: followTuning.retries,
        schedule: Schedule.exponential(Duration.millis(followTuning.retryBaseMs)),
      }),
    );
  const persistedCursor = store
    .getMeta(WATERMARK_KEY)
    .pipe(Effect.map((value) => (value === null ? afterSequence : Number(value))));
  let failures = 0;
  for (;;) {
    const ended = yield* Effect.gen(function* () {
      resetTreeCache();
      resetBurnCache();
      const cursor = yield* persistedCursor;
      seen = Math.max(seen, cursor);
      flushed = cursor;
      return yield* threads.streamStoredEventsFrom({ afterSequence: cursor }).pipe(
        Stream.runForEach((stored) =>
          Effect.gen(function* () {
            const relevant = yield* handle(stored);
            seen = Math.max(seen, stored.sequence);
            if (relevant) flushed = Math.max(flushed, stored.sequence);
            failures = 0;
            yield* flushFallbackUpserts().pipe(Effect.ignore);
          }),
        ),
      );
    }).pipe(Effect.exit);
    if (ended._tag === "Failure" && Cause.hasInterruptsOnly(ended.cause)) {
      yield* flush;
      return;
    }
    failures += 1;
    const wait = Math.min(
      followTuning.backoffCapMs,
      followTuning.retryBaseMs * 2 ** Math.min(failures, 16),
    );
    yield* Effect.logWarning("The orchestration follower lost its event stream; reconnecting.", {
      retryInMs: wait,
      cause: ended._tag === "Failure" ? Cause.pretty(ended.cause) : "the stream ended",
    });
    yield* flush;
    yield* Effect.sleep(Duration.millis(wait));
  }
});

export const logWarnings = Effect.gen(function* () {
  for (const message of drainWarnings()) yield* Effect.logWarning(message);
});

/** Scoped daemon: cache, fallback handles, grandfathering, boot scan, then the durable follower. */
export const membershipDaemon = Effect.fn("OrchMembership.daemon")(function* () {
  const config = yield* ServerConfig.ServerConfig;
  const path = yield* Path.Path;
  const fileSystem = yield* FileSystem.FileSystem;
  const store = yield* OrchStore;
  const forkDirectory = path.join(config.stateDir, "fork");
  const workflowsPath = path.join(forkDirectory, "workflows.sqlite");
  const close = openFallback({
    projectionPath: config.dbPath,
    workflowsPath: (yield* fileSystem.exists(workflowsPath).pipe(Effect.orElseSucceed(() => false)))
      ? workflowsPath
      : undefined,
  });
  yield* Effect.addFinalizer(() => Effect.sync(close));
  const identity = yield* Effect.serviceOption(ServerEnvironmentIdentity);
  if (Option.isSome(identity)) setEnvironmentId(yield* identity.value.getEnvironmentId);
  holdScriptHooks("membership");
  yield* refreshCache();
  const stored = yield* store.getMeta(WATERMARK_KEY);
  const afterSequence = stored === null ? yield* latestOrZero : Number(stored);
  if (stored === null) yield* store.setMeta(WATERMARK_KEY, String(afterSequence));
  yield* Effect.forkScoped(
    Effect.forever(Effect.sleep(Duration.seconds(30)).pipe(Effect.andThen(logWarnings))),
  );
  const warnOnly = (message: string) =>
    Effect.catch((error: { readonly message?: string }) =>
      Effect.logWarning(message, { message: String(error.message ?? error) }),
    );
  yield* forkParked(
    Effect.gen(function* () {
      yield* grandfather(forkDirectory, path.join).pipe(
        Effect.flatMap((created) => (created.length === 0 ? Effect.void : refreshCache())),
        warnOnly("Orchestration grandfathering failed; it retries at the next start."),
      );
      const grandfathered = (yield* store.listModes())
        .filter((mode) => mode.source === "migration" && mode.enabled)
        .map((mode) => mode.threadId);
      if (grandfathered.length > 0 && (yield* store.getMeta("grandfather_walked_at")) === null) {
        yield* bootScan("grandfather", grandfathered).pipe(
          Effect.andThen(
            store.setMeta("grandfather_walked_at", DateTime.formatIso(yield* DateTime.now)),
          ),
          warnOnly("The grandfather walk failed."),
        );
      }
      yield* openScriptHooksAfter("membership", bootScan("boot"), (cause, failures) =>
        Effect.logWarning("The orchestration boot scan failed; retrying.", {
          cause: Cause.pretty(cause),
          failures,
        }),
      );
      const workflows = yield* Effect.serviceOption(WorkflowsJobStore);
      if (Option.isSome(workflows)) {
        const threads = yield* ThreadManagementService.ThreadManagementService;
        yield* reconcileSteersOnBoot((id) =>
          threads.hasReceipt(CommandId.make(id)).pipe(Effect.orElseSucceed(() => false)),
        ).pipe(Effect.provideService(WorkflowsJobStore, workflows.value));
        yield* Effect.forkScoped(
          watchUnresolvedSteers().pipe(Effect.provideService(WorkflowsJobStore, workflows.value)),
        );
      }
      yield* Effect.forkScoped(awaitCancelRunner.pipe(Effect.andThen(pumpCascades())));
      yield* follow(afterSequence);
    }),
  );
});

export const membershipLayer = Layer.effectDiscard(membershipDaemon());
