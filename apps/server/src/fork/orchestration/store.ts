import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as Semaphore from "effect/Semaphore";
import * as SqlClient from "effect/sql/SqlClient";
import { SqlError } from "effect/sql/SqlError";

import * as ServerConfig from "../../config.ts";
import * as Bus from "./bus.ts";
import { importFronts, type LegacyFronts, retireImportedFronts } from "./cutover.ts";
import { deleteBoundRoot, setBoundRoot } from "./membershipCache.ts";
import { publishRevision } from "./revisionFeed.ts";
import {
  makePlanQueries,
  PLAN_DECISION_PREREQ_MIGRATION,
  PLAN_DECISIONS_V16_MIGRATION,
  PLAN_EXCLUSIVE_RESOURCE_MIGRATION,
  PLAN_MIGRATION,
  PLAN_NODES_V15_MIGRATION,
  PLAN_REVIEW_MIGRATION,
  PLAN_SCALE_V24_MIGRATION,
  PLAN_V2_MIGRATION,
  planOutboxPrefixRange,
  type PlanQueries,
} from "./planStore.ts";
import { DELEGATION_MIGRATION } from "./delegationMigration.ts";
import { makeQuestionQueries, QUESTION_MIGRATION, type QuestionQueries } from "./questionStore.ts";
import { ROLE_CATALOG } from "./roles/catalog.ts";
import {
  GUIDELINES_V1,
  GUIDELINES_V18,
  GUIDELINES_V21,
  GUIDELINES_V22,
  GUIDELINES_V23,
  V17_ROLES,
} from "./roles/shippedDefaults.ts";
import {
  makeTodoQueries,
  TODO_MIGRATION,
  WORKER_BLOAT_MIGRATION,
  type TodoQueries,
} from "./todoStore.ts";
import {
  type CooldownReason,
  MAX_ACTIVE_DEFAULT,
  MAX_DEPTH_DEFAULT,
  QUIET_AFTER_DEFAULT_MS,
} from "./wire.ts";

export class OrchStoreError extends Schema.TaggedError<OrchStoreError>()("OrchStoreError", {
  message: Schema.String,
  cause: Schema.optional(Schema.Defect()),
}) {}

export class OrchStale extends Schema.TaggedError<OrchStale>()("OrchStale", {
  currentRevision: Schema.Int,
}) {}

export class OrchRoleMissing extends Schema.TaggedError<OrchRoleMissing>()("OrchRoleMissing", {
  slug: Schema.String,
}) {}

export class OrchConflict extends Schema.TaggedError<OrchConflict>()("OrchConflict", {
  message: Schema.String,
  rootThreadId: Schema.String,
}) {}

export class OrchModeDisabled extends Schema.TaggedError<OrchModeDisabled>()("OrchModeDisabled", {
  message: Schema.String,
}) {}

export type MemberKindValue = "subagent" | "script_worker";
export type MemberSource = "delegate" | "follower" | "fallback" | "boot" | "grandfather";
export type RoleSource = "delegate_role" | "orch_delegate" | "script_opt";
export type ReservationKind = "local_delegate" | "remote_delegate" | "script_attempt";
export type ReservationState = "reserved" | "bound" | "released";
export type ReleaseReason =
  | "refused"
  | "failed"
  | "interrupted"
  | "replayed"
  | "abandoned"
  | "terminal"
  | "stopped"
  | "held"
  | "lease_expired"
  | "cancelling";
export type OutboxKind =
  | "unpark"
  | "bubble_up"
  | "quiet"
  | "silent_exit"
  | "ancestor_cancel"
  | "failover"
  | "achat"
  | "plan_decision"
  | "parent_question"
  | "question_answer"
  | "mode_enabled"
  | "worker_bloat"
  | "native_subagent";
export type OutboxState = "pending" | "sent" | "abandoned";
export type OutboxDelivery = "started" | "queued" | "steered" | "restarted" | "inline";

export interface ModeRow {
  readonly threadId: string;
  readonly enabled: boolean;
  readonly maxDepth: number;
  readonly maxActive: number;
  readonly scriptsForLeads: boolean;
  readonly unassignedCanDelegate: boolean;
  readonly requireReviewedPlan: boolean;
  readonly quietAfterMs: number;
  readonly source: "owner" | "migration";
  readonly revision: number;
  readonly enabledAt: string | null;
  readonly disabledAt: string | null;
  readonly deletedAt: string | null;
  readonly updatedAt: string;
}

export interface ModePatch {
  readonly enabled: boolean;
  readonly maxDepth?: number | undefined;
  readonly maxActive?: number | undefined;
  readonly scriptsForLeads?: boolean | undefined;
  readonly unassignedCanDelegate?: boolean | undefined;
  readonly requireReviewedPlan?: boolean | undefined;
  readonly quietAfterMs?: number | undefined;
  readonly source: "owner" | "migration";
}

export interface MemberRow {
  readonly threadId: string;
  readonly rootThreadId: string;
  readonly parentThreadId: string;
  readonly depth: number;
  readonly kind: MemberKindValue;
  readonly taskId: string | null;
  readonly scriptRunId: string | null;
  readonly callName: string | null;
  readonly attempt: number | null;
  readonly childRunId: string | null;
  readonly reservationId: string | null;
  readonly roleSlug: string | null;
  readonly roleSource: RoleSource | null;
  readonly routeJson: string | null;
  readonly reviewSubject: string | null;
  readonly source: MemberSource;
  readonly createdAt: string;
  readonly endedAt: string | null;
  readonly deletedAt: string | null;
}

export interface MemberUpsert {
  readonly threadId: string;
  readonly rootThreadId: string;
  readonly parentThreadId: string;
  readonly depth: number;
  readonly kind: MemberKindValue;
  readonly taskId?: string | null | undefined;
  readonly scriptRunId?: string | null | undefined;
  readonly callName?: string | null | undefined;
  readonly attempt?: number | null | undefined;
  readonly childRunId?: string | null | undefined;
  readonly reservationId?: string | null | undefined;
  readonly roleSlug?: string | null | undefined;
  readonly roleSource?: RoleSource | null | undefined;
  readonly routeJson?: string | null | undefined;
  readonly reviewSubject?: string | null | undefined;
  readonly source: MemberSource;
  readonly preserveExistingTask?: boolean | undefined;
  readonly expectedTaskId?: string | null | undefined;
}

export interface ReservationRow {
  readonly id: string;
  readonly rootThreadId: string;
  readonly parentThreadId: string;
  readonly kind: ReservationKind;
  readonly requestKey: string;
  readonly requestNamespace: string | null;
  readonly clientRequestId: string | null;
  readonly environmentId: string | null;
  readonly state: ReservationState;
  readonly leaseUntil: string | null;
  readonly taskId: string | null;
  readonly childThreadId: string | null;
  readonly childRunId: string | null;
  readonly roleSlug: string | null;
  readonly roleSource: string | null;
  readonly routeJson: string | null;
  readonly reviewSubject: string | null;
  readonly exclusiveResource?: string | null | undefined;
  readonly releaseReason: ReleaseReason | null;
  readonly createdAt: string;
  readonly updatedAt: string;
}

/** Who holds an exclusive resource in a tree: a live delegation or a running node of the root's active plan. */
export type ResourceHolder =
  | { readonly kind: "delegate"; readonly threadId: string | null }
  | { readonly kind: "node"; readonly nodeId: string; readonly threadId: string | null };

export interface ReservationInput {
  readonly id: string;
  readonly rootThreadId: string;
  readonly parentThreadId: string;
  readonly kind: ReservationKind;
  readonly requestKey: string;
  readonly requestNamespace?: string | undefined;
  readonly clientRequestId?: string | undefined;
  readonly environmentId?: string | undefined;
  readonly leaseUntil?: string | undefined;
  readonly roleSlug?: string | null | undefined;
  readonly roleSource?: string | null | undefined;
  readonly routeJson?: string | null | undefined;
  readonly reviewSubject?: string | null | undefined;
  readonly exclusiveResource?: string | null | undefined;
  readonly childThreadId?: string | undefined;
}

/** One origin request's dispatch owner: the attempt it is on and whether that attempt's start was refused. */
export interface RequestRoute {
  readonly originCommandId: string;
  readonly rootThreadId: string;
  readonly activeAttempt: number;
  readonly activeClientRequestId: string;
  readonly activeCommandId: string;
  readonly activeReservationId: string;
  readonly targetJson: string;
  readonly routeJson: string;
  readonly state: "dispatching" | "refused";
  readonly failedJson: string;
}

export type RouteClaim = Omit<RequestRoute, "state" | "failedJson">;

export interface OutboxRow {
  readonly commandId: string;
  readonly messageId: string;
  readonly threadId: string;
  readonly kind: OutboxKind;
  readonly dedupeKey: string;
  readonly subjectId: string | null;
  readonly fromRevision: number | null;
  readonly title: string | null;
  readonly text: string;
  readonly createdBy: "user" | "agent";
  readonly state: OutboxState;
  readonly delivery: OutboxDelivery | null;
  readonly lastError: string | null;
  readonly attempts: number;
  readonly nextAt: string;
  readonly bindingRevision: number | null;
}

export interface OutboxInput {
  readonly commandId: string;
  readonly messageId: string;
  readonly threadId: string;
  readonly kind: OutboxKind;
  readonly dedupeKey: string;
  readonly text: string;
  readonly createdBy: "user" | "agent";
  readonly subjectId?: string | undefined;
  readonly fromRevision?: number | undefined;
  readonly title?: string | undefined;
  readonly bindingRevision?: number | null | undefined;
}

export type PromotionState =
  | "stopping"
  | "notified"
  | "pending_passive"
  | "delivered"
  | "abandoned";

export interface PromotionRow {
  readonly rootThreadId: string;
  readonly modeRevision: number;
  readonly state: PromotionState;
  readonly snapshotJson: string | null;
  readonly noteText: string | null;
  readonly stopCommandId: string;
  readonly createdAt: string;
  readonly updatedAt: string;
}

export interface AChatBindingRow {
  readonly rootThreadId: string;
  readonly identity: string;
  readonly listenerEnabled: boolean;
  readonly storageHosts: ReadonlyArray<string>;
  readonly boundBySession: string;
  readonly boundAt: string;
  readonly revision: number;
}

export interface AChatBindingInput {
  readonly rootThreadId: string;
  readonly identity: string;
  readonly listenerEnabled: boolean;
  readonly storageHosts: ReadonlyArray<string>;
  readonly boundBySession: string;
  readonly expectedRevision: number;
  readonly requireEnabledMode?: boolean | undefined;
}

export interface AChatCursorRow {
  readonly identity: string;
  readonly api: string;
  readonly after: string;
  readonly updatedAt: string;
}

export interface AChatPageOutboxTarget {
  readonly targetRootThreadId: string;
  readonly targetBindingRevision: number;
  readonly outbox: OutboxInput;
}

export interface AChatPageCommitInput {
  readonly rootThreadId: string;
  readonly expectedBindingRevision: number;
  readonly identity: string;
  readonly api: string;
  readonly nextCursor: string;
  readonly batchId: string;
  readonly messageIds: ReadonlyArray<string>;
  readonly outbox: OutboxInput | null;
  readonly extraOutbox?: ReadonlyArray<AChatPageOutboxTarget> | undefined;
  readonly lockRootThreadIds?: ReadonlyArray<string> | undefined;
  readonly buildOutbox?:
    | ((freshIds: ReadonlySet<string>) => {
        readonly batchId: string;
        readonly outbox: OutboxInput | null;
        readonly extraOutbox: ReadonlyArray<AChatPageOutboxTarget>;
      })
    | undefined;
}

export type AChatPageCommitResult =
  | { readonly committed: false; readonly reason: "binding_changed" }
  | {
      readonly committed: true;
      readonly outboxRow: OutboxRow | null;
      readonly extraOutboxRows: ReadonlyArray<OutboxRow>;
      readonly freshMessageIds: ReadonlyArray<string>;
    };

export const ACHAT_BINDING_CHANGED = "binding changed";

export type OutboxOutcome =
  | { readonly _tag: "Sent"; readonly delivery: OutboxDelivery }
  | { readonly _tag: "Failed"; readonly error: string; readonly nextAt: string }
  | { readonly _tag: "Abandoned"; readonly reason: string };

export interface RoleRow {
  readonly slug: string;
  readonly label: string;
  readonly kind: "core" | "preset" | "custom";
  readonly glyph: string;
  readonly tint: string;
  readonly inheritsFrom: string | null;
  readonly upstreamRole: string;
  readonly chainJson: string;
  readonly maxConcurrent: number | null;
  readonly poolName: string | null;
  readonly canDelegate: boolean;
  readonly batchCompletions: boolean;
  readonly ownedBy: string | null;
  readonly sortKey: number;
  readonly revision: number;
  readonly updatedAt: string;
}

/** `ownedBy` is shipped data only migrations set; no save can create or move a part. */
export type RoleWrite = Omit<RoleRow, "sortKey" | "revision" | "updatedAt" | "ownedBy">;

/** A `null` chain is a removed override kept as a tombstone so its revision never goes back. */
export interface RootRoleRow {
  readonly rootThreadId: string;
  readonly slug: string;
  readonly chainJson: string | null;
  readonly revision: number;
}

/** `layer` is where the row lives; `slug` is a role slug or `*` for every role; empty `text` is a cleared tombstone. */
export interface RoleGuidelineRow {
  readonly layer: "global" | "root";
  readonly slug: string;
  readonly text: string;
  readonly revision: number;
  readonly updatedAt: string;
}

export interface CooldownRow {
  readonly providerInstanceId: string;
  readonly model: string;
  readonly reason: CooldownReason;
  readonly sourceThreadId: string | null;
  readonly detail: string | null;
  readonly startedAt: string;
  readonly untilAt: string;
}

/** A role or pool cap: live members and reservations of any of `slugs` count toward `limit`. */
export interface RoleCap {
  readonly slugs: ReadonlyArray<string>;
  readonly limit: number;
}

type StoreResult<A> = Effect.Effect<A, OrchStoreError>;

/** Matches the bubble ticker's 24-hour catch-all window. */
const BUBBLE_RECENT_MS = 24 * 60 * 60_000;

/** The smallest string above every string starting with `prefix`, in code point order (SQLite's UTF-8 order); null when none exists. */
const prefixUpperBound = (prefix: string): string | null => {
  const points = Array.from(prefix);
  while (points.length > 0) {
    const last = points.pop()!.codePointAt(0)!;
    if (last < 0x10ffff) {
      points.push(String.fromCodePoint(last === 0xd7ff ? 0xe000 : last + 1));
      return points.join("");
    }
  }
  return null;
};

export class OrchStore extends Context.Service<
  OrchStore,
  {
    readonly getMeta: (key: string) => StoreResult<string | null>;
    readonly setMeta: (key: string, value: string) => StoreResult<void>;
    readonly metaWithPrefix: (
      prefix: string,
    ) => StoreResult<ReadonlyArray<{ readonly key: string; readonly value: string }>>;
    /** The stored value of every present key; absent keys are missing from the map. */
    readonly metaMany: (keys: ReadonlyArray<string>) => StoreResult<ReadonlyMap<string, string>>;
    readonly deleteMeta: (key: string) => StoreResult<void>;
    readonly transaction: <A, E>(
      effect: Effect.Effect<A, E>,
    ) => Effect.Effect<A, Exclude<E, SqlError> | OrchStoreError>;
    readonly withThreadLock: <A, E, R>(
      threadId: string,
      effect: Effect.Effect<A, E, R>,
    ) => Effect.Effect<A, E, R>;
    readonly withRootLock: <A, E, R>(
      rootThreadId: string,
      effect: Effect.Effect<A, E, R>,
    ) => Effect.Effect<A, E, R>;
    /** Serializes one todo's writes against the delivery of its unpark note. */
    readonly withTodoLock: <A, E, R>(
      threadId: string,
      todoId: string,
      effect: Effect.Effect<A, E, R>,
    ) => Effect.Effect<A, E, R>;
    readonly withPlanLock: <A, E, R>(
      rootThreadId: string,
      effect: Effect.Effect<A, E, R>,
    ) => Effect.Effect<A, E, R>;
    readonly todos: TodoQueries;
    readonly plans: PlanQueries;
    readonly questions: QuestionQueries;
    readonly threadRevision: (threadId: string) => StoreResult<number>;
    readonly getMode: (threadId: string) => StoreResult<ModeRow | null>;
    readonly listModes: () => StoreResult<ReadonlyArray<ModeRow>>;
    readonly putMode: (
      threadId: string,
      patch: ModePatch,
      expectedRevision: number | null,
    ) => Effect.Effect<ModeRow, OrchStoreError | OrchStale>;
    /** `putMode`, plus one promotion row in the same transaction when this write switches the mode on; `promotion` is that new row. */
    readonly putModeWithPromotion: (
      threadId: string,
      patch: ModePatch,
      expectedRevision: number | null,
    ) => Effect.Effect<
      { readonly mode: ModeRow; readonly promotion: PromotionRow | null },
      OrchStoreError | OrchStale
    >;
    readonly getPromotion: (rootThreadId: string) => StoreResult<PromotionRow | null>;
    readonly listStoppingPromotions: () => StoreResult<ReadonlyArray<PromotionRow>>;
    readonly listPendingPassivePromotions: () => StoreResult<ReadonlyArray<PromotionRow>>;
    /** Write-once: false when a snapshot is already stored, so a replay never recomputes it. */
    readonly savePromotionSnapshot: (
      rootThreadId: string,
      snapshotJson: string,
    ) => StoreResult<boolean>;
    readonly markPromotionPendingPassive: (
      rootThreadId: string,
      noteText: string,
    ) => StoreResult<boolean>;
    readonly markPromotionDelivered: (rootThreadId: string) => StoreResult<boolean>;
    readonly markPromotionAbandoned: (rootThreadId: string) => StoreResult<boolean>;
    /** Records the `mode_enabled` outbox note and the `notified` state together. */
    readonly notifyPromotion: (
      rootThreadId: string,
      note: OutboxInput,
    ) => StoreResult<OutboxRow | null>;
    readonly deleteRoot: (threadId: string, at: string) => StoreResult<boolean>;
    readonly upsertMember: (input: MemberUpsert) => StoreResult<MemberRow>;
    readonly getMember: (threadId: string) => StoreResult<MemberRow | null>;
    readonly membersOfRoot: (
      rootThreadId: string,
      options?: {
        readonly includeDeleted?: boolean;
        readonly limit?: number;
        /** With a limit: live members and their ancestors are read before any history. */
        readonly liveFirst?: boolean;
        readonly extraLiveThreadIds?: ReadonlyArray<string> | undefined;
      },
    ) => StoreResult<ReadonlyArray<MemberRow>>;
    /** Every undeleted member of an enabled root, ended ones included: the membership cache is built from it. */
    readonly membersOfEnabledRoots: () => StoreResult<ReadonlyArray<MemberRow>>;
    readonly liveCandidateMembersOfEnabledRoots: () => StoreResult<ReadonlyArray<MemberRow>>;
    /** Parents of a live or recently ended child; bubbled markers are not consulted because a reused child's member row can name an older task. */
    readonly bubbleCandidateParents: () => StoreResult<ReadonlyArray<string>>;
    readonly membersByParent: (parentThreadId: string) => StoreResult<ReadonlyArray<MemberRow>>;
    readonly memberByTask: (taskId: string) => StoreResult<MemberRow | null>;
    readonly memberByChildRun: (childRunId: string) => StoreResult<MemberRow | null>;
    readonly markEnded: (
      threadId: string,
      at: string,
      options?: { readonly expectedTaskId?: string | null | undefined },
    ) => StoreResult<boolean>;
    readonly softDeleteMember: (threadId: string, at: string) => StoreResult<MemberRow | null>;
    readonly setMemberIdentity: (
      threadId: string,
      identity: {
        readonly roleSlug: string | null;
        readonly roleSource: RoleSource | null;
        readonly routeJson: string | null;
        readonly reservationId: string | null;
        readonly reviewSubject?: string | null | undefined;
      },
    ) => StoreResult<void>;
    /** One admission for a new key and a revived released one: exclusive resource, tree limit and role or pool cap; a non-script key released as terminal stays released. The tree limit counts agents of non-owned roles only, and a null limit skips it. */
    readonly reserve: (
      input: ReservationInput,
      limit: number | null,
      cap?: RoleCap | null,
    ) => StoreResult<
      | { readonly row: ReservationRow; readonly created: boolean }
      | { readonly resourceHeld: ResourceHolder }
      | "full"
      | "role_full"
    >;
    /** The live reservation or active-plan running node holding `resource` in this tree, skipping one reservation. */
    readonly resourceHolder: (
      rootThreadId: string,
      resource: string,
      excludeReservationId?: string,
    ) => StoreResult<ResourceHolder | null>;
    readonly getReservation: (id: string) => StoreResult<ReservationRow | null>;
    readonly reservationByKey: (
      kind: ReservationKind,
      requestKey: string,
    ) => StoreResult<ReservationRow | null>;
    /** The assigned role of a delegation launched for this exact child, kept after release unless refused. */
    readonly reservedRoleForChild: (childThreadId: string) => StoreResult<ReservationRow | null>;
    /** Every child with a durable assigned role, for the synchronous first lookup after a restart. */
    readonly reservedChildRoles: () => StoreResult<ReadonlyMap<string, string>>;
    readonly bindReservation: (
      id: string,
      fields: {
        readonly taskId?: string | null | undefined;
        readonly childThreadId?: string | null | undefined;
        readonly childRunId?: string | null | undefined;
      },
    ) => StoreResult<ReservationRow | null>;
    readonly releaseReservation: (id: string, reason: ReleaseReason) => StoreResult<boolean>;
    /** Abandons a reservation only while it is still reserved under the `created_at` the caller judged; a revived one is left alone. */
    readonly abandonReservation: (id: string, createdAt: string) => StoreResult<boolean>;
    readonly releaseByChild: (
      child: {
        readonly taskId?: string | undefined;
        readonly threadId?: string | undefined;
        readonly runId?: string | undefined;
      },
      reason: ReleaseReason,
    ) => StoreResult<number>;
    readonly liveReservations: (
      rootThreadId?: string,
    ) => StoreResult<ReadonlyArray<ReservationRow>>;
    /** The roots whose leases expired, so the caller can refresh their counts. */
    readonly expireLeases: (nowIso: string) => StoreResult<ReadonlyArray<string>>;
    readonly pruneReleased: (beforeIso: string) => StoreResult<number>;
    /** Deletes routes whose reservation row is gone; a route to a released reservation stays, since a refused one drives failover and any one replays its request. */
    readonly pruneOrphanRoutes: () => StoreResult<number>;
    /** Every live agent; `treeCapped` leaves out owned worker roles, the count the tree limit applies to. */
    readonly activeCount: (
      rootThreadId: string,
      options?: { readonly treeCapped?: boolean },
    ) => StoreResult<number>;
    readonly getRoute: (originCommandId: string) => StoreResult<RequestRoute | null>;
    /** Takes attempt 0 of a new request, or attempt n+1 strictly after attempt n was refused; false when another call moved first. */
    readonly claimRoute: (claim: RouteClaim, refusedAttempt: number | null) => StoreResult<boolean>;
    /** Marks the dispatching attempt refused with the cumulative failed targets and releases its slot in one write; false when it is not the dispatching attempt. */
    readonly refuseRoute: (
      originCommandId: string,
      attempt: number,
      failedJson: string,
    ) => StoreResult<boolean>;
    /** Releases the slot a refused route's attempt still holds; the root whose count changed, or null. */
    readonly releaseRefusedReservation: (originCommandId: string) => StoreResult<string | null>;
    /** Serializes the calls of one origin request in this process. */
    readonly withRequestLock: <A, E, R>(
      originCommandId: string,
      effect: Effect.Effect<A, E, R>,
    ) => Effect.Effect<A, E, R>;
    readonly enqueueOutbox: (input: OutboxInput) => StoreResult<OutboxRow>;
    readonly getOutbox: (commandId: string) => StoreResult<OutboxRow | null>;
    readonly pendingOutbox: (
      nowIso: string,
      limit: number,
    ) => StoreResult<ReadonlyArray<OutboxRow>>;
    readonly markOutbox: (
      commandId: string,
      outcome: OutboxOutcome,
    ) => StoreResult<OutboxRow | null>;
    readonly listRoles: () => StoreResult<ReadonlyArray<RoleRow>>;
    readonly putRole: (
      write: RoleWrite,
      expectedRevision: number,
    ) => Effect.Effect<RoleRow, OrchStoreError | OrchStale>;
    readonly deleteRole: (slug: string) => StoreResult<boolean>;
    readonly reorderRoles: (slugs: ReadonlyArray<string>) => StoreResult<void>;
    readonly listRootRoles: (rootThreadId: string) => StoreResult<ReadonlyArray<RootRoleRow>>;
    readonly putRootRole: (
      rootThreadId: string,
      slug: string,
      chainJson: string | null,
      expectedRevision: number,
    ) => Effect.Effect<RootRoleRow | null, OrchStoreError | OrchStale>;
    /** Global rows, plus those of `rootThreadId` when given; cleared tombstones included. */
    readonly listRoleGuidelines: (
      rootThreadId: string | null,
    ) => StoreResult<ReadonlyArray<RoleGuidelineRow>>;
    /** Revision-checked write where 0 means absent; null or empty text keeps a tombstone so revisions only grow. */
    readonly putRoleGuideline: (
      rootThreadId: string | null,
      slug: string,
      text: string | null,
      expectedRevision: number,
    ) => Effect.Effect<RoleGuidelineRow | null, OrchStoreError | OrchStale | OrchRoleMissing>;
    readonly listCooldowns: (nowIso: string) => StoreResult<ReadonlyArray<CooldownRow>>;
    /** Extends an existing row to the later `untilAt`; returns the stored row. */
    readonly putCooldown: (row: CooldownRow) => StoreResult<CooldownRow>;
    readonly deleteCooldown: (providerInstanceId: string, model: string) => StoreResult<boolean>;
    readonly pruneCooldowns: (nowIso: string) => StoreResult<number>;
    readonly getAChatBinding: (rootThreadId: string) => StoreResult<AChatBindingRow | null>;
    readonly listAChatBindings: () => StoreResult<ReadonlyArray<AChatBindingRow>>;
    /** Bind, rebind or change a binding; always bumps the revision and abandons the root's pending a-chat notes. */
    readonly putAChatBinding: (
      input: AChatBindingInput,
    ) => Effect.Effect<
      AChatBindingRow,
      OrchStoreError | OrchStale | OrchConflict | OrchModeDisabled
    >;
    readonly deleteAChatBinding: (
      rootThreadId: string,
      expectedRevision: number | null,
      reason?: string,
      onlyIfDeleted?: boolean,
    ) => Effect.Effect<
      { readonly removed: boolean; readonly revision: number },
      OrchStoreError | OrchStale
    >;
    /** Null when the root has no binding or does not match `expected`; an already-off listener is returned unchanged when `expected` is omitted. */
    readonly disableAChatListener: (
      rootThreadId: string,
      reason: string,
      expected?: { readonly identity: string; readonly revision: number },
    ) => StoreResult<AChatBindingRow | null>;
    readonly abandonPendingAChatOutbox: (
      rootThreadId: string,
      reason: string,
    ) => StoreResult<number>;
    readonly abandonPendingPlanDecisionOutbox: (
      planId: string,
      reason: string,
      decisionId?: string,
    ) => StoreResult<number>;
    readonly getAChatCursor: (identity: string) => StoreResult<AChatCursorRow | null>;
    /** Seen rows, cursor and note in one transaction, only while the binding revision still matches. */
    readonly commitAChatPage: (input: AChatPageCommitInput) => StoreResult<AChatPageCommitResult>;
    readonly pruneAChatSeen: (olderThanIso: string) => StoreResult<number>;
    readonly recordAChatSent: (
      identity: string,
      messageId: string,
      rootThreadId: string,
    ) => StoreResult<void>;
    readonly lookupAChatSentRoot: (
      identity: string,
      messageId: string,
    ) => StoreResult<string | null>;
    readonly pruneAChatSent: (olderThanIso: string) => StoreResult<number>;
  }
>()("t3/fork/orchestration/store/OrchStore") {}

const slugList = (values: ReadonlyArray<string>): string => JSON.stringify(values);

const sqlText = (value: string) => `'${value.replaceAll("'", "''")}'`;

const V2_ROLE_SLUGS = new Set([
  "implementer",
  "speccer",
  "reviewer",
  "high-reasoning-implementer",
  "spec-reviewer",
  "researcher",
  "tester",
  "lead",
]);

const V12_GUIDELINE_SLUGS = new Set([
  "*",
  "implementer",
  "tester",
  "speccer",
  "reviewer",
  "lead",
  "researcher",
]);

const V16_ROLE_SLUGS = new Set(["fanout-orchestrator", "mechanical-implementer"]);

export const FANOUT_ROLES_MIGRATION: ReadonlyArray<string> = [
  `ALTER TABLE fork_orch_roles ADD COLUMN batch_completions INTEGER NOT NULL DEFAULT 0 CHECK (batch_completions IN (0,1))`,
  ...V17_ROLES.map(
    (role) =>
      `INSERT INTO fork_orch_roles (slug, label, kind, glyph, tint, inherits_from, upstream_role, chain_json, can_delegate, batch_completions, sort_key, revision, updated_at)
      VALUES (${sqlText(role.slug)}, ${sqlText(role.label)}, '${role.kind}', ${sqlText(role.glyph)}, ${sqlText(role.tint)},
        ${role.base === null ? "NULL" : sqlText(role.base)}, '${role.upstreamRole}', '[]', ${role.canDelegate ? 1 : 0}, ${role.batchCompletions ? 1 : 0},
        (SELECT COALESCE(max(sort_key), -1) + 1 FROM fork_orch_roles), 1, strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
      ON CONFLICT (slug) DO NOTHING`,
  ),
  ...Object.entries(GUIDELINES_V1)
    .filter(([slug]) => V16_ROLE_SLUGS.has(slug))
    .map(
      ([slug, text]) =>
        `INSERT INTO fork_orch_role_guidelines (scope_kind, root_thread_id, slug, text, revision, updated_at)
        VALUES ('global', '', ${sqlText(slug)}, ${sqlText(text)}, 1, strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
        ON CONFLICT (scope_kind, root_thread_id, slug) DO NOTHING`,
    ),
];

const V18_GUIDELINE_SLUGS = ["lead", "speccer", "fanout-orchestrator"] as const;

/** Makes the worker a part of the fan-out; guideline upgrades only replace untouched V1 text. */
export const FANOUT_PARTS_MIGRATION: ReadonlyArray<string> = [
  `ALTER TABLE fork_orch_roles ADD COLUMN owned_by TEXT REFERENCES fork_orch_roles (slug)`,
  `UPDATE fork_orch_roles SET owned_by = 'fanout-orchestrator', can_delegate = 0, batch_completions = 0,
    label = 'Fan-out Worker', tint = 'rose', revision = revision + 1, updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now')
  WHERE slug = 'mechanical-implementer' AND kind = 'preset'
    AND EXISTS (SELECT 1 FROM fork_orch_roles WHERE slug = 'fanout-orchestrator' AND kind = 'preset')`,
  `UPDATE fork_orch_roles SET can_delegate = 1, batch_completions = 1, label = 'Fan-out',
    revision = revision + 1, updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now')
  WHERE slug = 'fanout-orchestrator' AND kind = 'preset'`,
  ...V18_GUIDELINE_SLUGS.map(
    (slug) =>
      `UPDATE fork_orch_role_guidelines SET text = ${sqlText(GUIDELINES_V18[slug])}, revision = revision + 1,
        updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now')
      WHERE scope_kind = 'global' AND root_thread_id = '' AND slug = ${sqlText(slug)}
        AND text = ${sqlText(GUIDELINES_V1[slug])}`,
  ),
];

export const NATIVE_SUBAGENT_MIGRATION: ReadonlyArray<string> = [
  `CREATE TABLE fork_orch_outbox_v20 (
    command_id       TEXT PRIMARY KEY,
    message_id       TEXT NOT NULL,
    thread_id        TEXT NOT NULL,
    kind             TEXT NOT NULL CHECK (kind IN ('unpark','bubble_up','quiet','silent_exit','ancestor_cancel','failover','achat','plan_decision','parent_question','question_answer','mode_enabled','worker_bloat','native_subagent')),
    dedupe_key       TEXT NOT NULL UNIQUE,
    subject_id       TEXT,
    from_revision    INTEGER,
    title            TEXT,
    text             TEXT NOT NULL,
    created_by       TEXT NOT NULL CHECK (created_by IN ('user','agent')),
    state            TEXT NOT NULL CHECK (state IN ('pending','sent','abandoned')),
    delivery         TEXT CHECK (delivery IN ('started','queued','steered','restarted','inline')),
    last_error       TEXT,
    attempts         INTEGER NOT NULL DEFAULT 0,
    next_at          TEXT NOT NULL,
    created_at       TEXT NOT NULL,
    updated_at       TEXT NOT NULL,
    binding_revision INTEGER,
    CHECK (kind <> 'unpark' OR (subject_id IS NOT NULL AND from_revision IS NOT NULL AND title IS NOT NULL)),
    CHECK (kind <> 'plan_decision' OR (subject_id IS NOT NULL AND from_revision IS NOT NULL)),
    CHECK (kind NOT IN ('parent_question','question_answer') OR subject_id IS NOT NULL)
  )`,
  `INSERT INTO fork_orch_outbox_v20 (
    command_id, message_id, thread_id, kind, dedupe_key, subject_id, from_revision, title, text,
    created_by, state, delivery, last_error, attempts, next_at, created_at, updated_at, binding_revision
  ) SELECT
    command_id, message_id, thread_id, kind, dedupe_key, subject_id, from_revision, title, text,
    created_by, state, delivery, last_error, attempts, next_at, created_at, updated_at, binding_revision
  FROM fork_orch_outbox`,
  `DROP TABLE fork_orch_outbox`,
  `ALTER TABLE fork_orch_outbox_v20 RENAME TO fork_orch_outbox`,
  `CREATE INDEX fork_orch_outbox_pending ON fork_orch_outbox (next_at) WHERE state = 'pending'`,
  `CREATE UNIQUE INDEX fork_orch_outbox_unpark ON fork_orch_outbox (thread_id, subject_id, from_revision) WHERE kind = 'unpark'`,
  `CREATE INDEX fork_orch_outbox_achat_pending ON fork_orch_outbox (thread_id) WHERE kind = 'achat' AND state = 'pending'`,
  `CREATE INDEX fork_orch_outbox_plan_pending ON fork_orch_outbox (subject_id) WHERE kind = 'plan_decision' AND state = 'pending'`,
  `CREATE INDEX fork_orch_outbox_question_pending ON fork_orch_outbox (subject_id) WHERE kind IN ('parent_question','question_answer') AND state = 'pending'`,
];

/** The default text each V21 guideline replaces, by role. */
const V21_PREVIOUS = {
  lead: GUIDELINES_V18.lead,
  speccer: GUIDELINES_V18.speccer,
  reviewer: GUIDELINES_V1.reviewer,
} as const;

/** Adds the reviewer reuse limit to the shipped guidelines; only untouched previous defaults are replaced. */
export const REVIEWER_REUSE_MIGRATION: ReadonlyArray<string> = (
  ["lead", "speccer", "reviewer"] as const
).map(
  (slug) =>
    `UPDATE fork_orch_role_guidelines SET text = ${sqlText(GUIDELINES_V21[slug])}, revision = revision + 1,
      updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now')
    WHERE scope_kind = 'global' AND root_thread_id = '' AND slug = ${sqlText(slug)}
      AND text = ${sqlText(V21_PREVIOUS[slug])}`,
);

/** Adds the mid-to-large lead rule to the shipped lead and speccer guidelines; only untouched V21 defaults are replaced. */
export const MID_LARGE_LEAD_MIGRATION: ReadonlyArray<string> = (["lead", "speccer"] as const).map(
  (slug) =>
    `UPDATE fork_orch_role_guidelines SET text = ${sqlText(GUIDELINES_V22[slug])}, revision = revision + 1,
      updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now')
    WHERE scope_kind = 'global' AND root_thread_id = '' AND slug = ${sqlText(slug)}
      AND text = ${sqlText(GUIDELINES_V21[slug])}`,
);

export const MIGRATIONS: ReadonlyArray<readonly [number, ReadonlyArray<string>]> = [
  [
    1,
    [
      `CREATE TABLE fork_orch_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)`,
      `CREATE TABLE fork_orch_threads (thread_id TEXT PRIMARY KEY, revision INTEGER NOT NULL)`,
      `CREATE TABLE fork_orch_modes (
        thread_id        TEXT PRIMARY KEY,
        enabled          INTEGER NOT NULL CHECK (enabled IN (0,1)),
        max_depth        INTEGER NOT NULL DEFAULT 3 CHECK (max_depth BETWEEN 1 AND 4),
        max_active       INTEGER NOT NULL DEFAULT 24 CHECK (max_active BETWEEN 1 AND 64),
        scripts_for_leads INTEGER NOT NULL DEFAULT 1 CHECK (scripts_for_leads IN (0,1)),
        quiet_after_ms   INTEGER NOT NULL DEFAULT 540000 CHECK (quiet_after_ms BETWEEN 300000 AND 1800000),
        source           TEXT NOT NULL CHECK (source IN ('owner','migration')),
        revision         INTEGER NOT NULL,
        enabled_at       TEXT,
        disabled_at      TEXT,
        deleted_at       TEXT,
        updated_at       TEXT NOT NULL
      )`,
      `CREATE INDEX fork_orch_modes_enabled ON fork_orch_modes (thread_id) WHERE enabled = 1`,
      `CREATE TABLE fork_orch_members (
        thread_id        TEXT PRIMARY KEY,
        root_thread_id   TEXT NOT NULL,
        parent_thread_id TEXT NOT NULL,
        depth            INTEGER NOT NULL CHECK (depth BETWEEN 1 AND 64),
        kind             TEXT NOT NULL CHECK (kind IN ('subagent','script_worker')),
        task_id          TEXT,
        script_run_id    TEXT,
        call_name        TEXT,
        attempt          INTEGER,
        child_run_id     TEXT,
        reservation_id   TEXT,
        role_slug        TEXT CHECK (role_slug IS NULL OR (length(role_slug) BETWEEN 2 AND 40 AND role_slug GLOB '[a-z]*' AND role_slug NOT GLOB '*[^a-z0-9-]*')),
        role_source      TEXT CHECK (role_source IN ('delegate_role','orch_delegate','script_opt')),
        route_json       TEXT,
        source           TEXT NOT NULL CHECK (source IN ('delegate','follower','fallback','boot','grandfather')),
        created_at       TEXT NOT NULL,
        ended_at         TEXT,
        deleted_at       TEXT,
        CHECK ((role_slug IS NULL) = (role_source IS NULL)),
        CHECK (deleted_at IS NULL OR ended_at IS NOT NULL),
        CHECK ((kind = 'script_worker') = (script_run_id IS NOT NULL AND call_name IS NOT NULL AND attempt IS NOT NULL))
      )`,
      `CREATE INDEX fork_orch_members_root ON fork_orch_members (root_thread_id)`,
      `CREATE INDEX fork_orch_members_parent ON fork_orch_members (parent_thread_id)`,
      `CREATE UNIQUE INDEX fork_orch_members_task ON fork_orch_members (task_id) WHERE task_id IS NOT NULL`,
      `CREATE INDEX fork_orch_members_child_run ON fork_orch_members (child_run_id) WHERE child_run_id IS NOT NULL`,
      `CREATE TABLE fork_orch_reservations (
        id               TEXT PRIMARY KEY,
        root_thread_id   TEXT NOT NULL,
        parent_thread_id TEXT NOT NULL,
        kind             TEXT NOT NULL CHECK (kind IN ('local_delegate','remote_delegate','script_attempt')),
        request_key      TEXT NOT NULL,
        request_namespace TEXT,
        client_request_id TEXT,
        environment_id   TEXT,
        state            TEXT NOT NULL CHECK (state IN ('reserved','bound','released')),
        lease_until      TEXT,
        task_id          TEXT,
        child_thread_id  TEXT,
        child_run_id     TEXT,
        role_slug        TEXT,
        role_source      TEXT,
        route_json       TEXT,
        release_reason   TEXT CHECK (release_reason IN ('refused','failed','interrupted','replayed','abandoned','terminal','stopped','held','lease_expired','cancelling')),
        created_at       TEXT NOT NULL,
        updated_at       TEXT NOT NULL,
        UNIQUE (kind, request_key),
        CHECK (kind = 'script_attempt' OR (request_namespace IS NOT NULL AND client_request_id IS NOT NULL)),
        CHECK ((kind = 'remote_delegate') = (environment_id IS NOT NULL))
      )`,
      `CREATE INDEX fork_orch_reservations_live ON fork_orch_reservations (root_thread_id) WHERE state <> 'released'`,
      `CREATE TABLE fork_orch_request_routes (
        origin_command_id   TEXT PRIMARY KEY,
        root_thread_id      TEXT NOT NULL,
        active_attempt      INTEGER NOT NULL CHECK (active_attempt BETWEEN 0 AND 5),
        active_client_request_id TEXT NOT NULL,
        active_command_id   TEXT NOT NULL,
        active_reservation_id TEXT NOT NULL,
        target_json         TEXT NOT NULL,
        route_json          TEXT NOT NULL,
        updated_at          TEXT NOT NULL
      )`,
      `CREATE TABLE fork_orch_outbox (
        command_id    TEXT PRIMARY KEY,
        message_id    TEXT NOT NULL,
        thread_id     TEXT NOT NULL,
        kind          TEXT NOT NULL CHECK (kind IN ('unpark','bubble_up','quiet','silent_exit','ancestor_cancel','failover','achat')),
        dedupe_key    TEXT NOT NULL UNIQUE,
        subject_id    TEXT,
        from_revision INTEGER,
        title         TEXT,
        text          TEXT NOT NULL,
        created_by    TEXT NOT NULL CHECK (created_by IN ('user','agent')),
        state         TEXT NOT NULL CHECK (state IN ('pending','sent','abandoned')),
        delivery      TEXT CHECK (delivery IN ('started','queued','steered','restarted')),
        last_error    TEXT,
        attempts      INTEGER NOT NULL DEFAULT 0,
        next_at       TEXT NOT NULL,
        created_at    TEXT NOT NULL,
        updated_at    TEXT NOT NULL,
        CHECK (kind <> 'unpark' OR (subject_id IS NOT NULL AND from_revision IS NOT NULL AND title IS NOT NULL))
      )`,
      `CREATE INDEX fork_orch_outbox_pending ON fork_orch_outbox (next_at) WHERE state = 'pending'`,
      `CREATE UNIQUE INDEX fork_orch_outbox_unpark ON fork_orch_outbox (thread_id, subject_id, from_revision) WHERE kind = 'unpark'`,
    ],
  ],
  [
    2,
    [
      `CREATE TABLE fork_orch_roles (
        slug           TEXT PRIMARY KEY CHECK (length(slug) BETWEEN 2 AND 40 AND slug GLOB '[a-z]*' AND slug NOT GLOB '*[^a-z0-9-]*'),
        label          TEXT NOT NULL CHECK (length(label) BETWEEN 1 AND 40),
        kind           TEXT NOT NULL CHECK (kind IN ('core','preset','custom')),
        glyph          TEXT NOT NULL,
        tint           TEXT NOT NULL,
        inherits_from  TEXT CHECK (inherits_from IN ('implementer','speccer','reviewer')),
        upstream_role  TEXT NOT NULL CHECK (upstream_role IN ('implementation','research','review','design','test','general')),
        chain_json     TEXT NOT NULL DEFAULT '[]',
        max_concurrent INTEGER CHECK (max_concurrent IS NULL OR max_concurrent BETWEEN 1 AND 64),
        pool_name      TEXT CHECK (pool_name IS NULL OR (length(pool_name) BETWEEN 1 AND 32 AND pool_name GLOB '[a-z0-9_-]*' AND pool_name NOT GLOB '*[^a-z0-9_-]*')),
        sort_key       INTEGER NOT NULL,
        revision       INTEGER NOT NULL,
        updated_at     TEXT NOT NULL,
        CHECK (kind = 'custom' OR ((kind = 'core') = (inherits_from IS NULL)))
      )`,
      `CREATE TABLE fork_orch_root_roles (
        root_thread_id TEXT NOT NULL,
        slug           TEXT NOT NULL REFERENCES fork_orch_roles (slug) ON DELETE CASCADE,
        chain_json     TEXT,
        revision       INTEGER NOT NULL,
        updated_at     TEXT NOT NULL,
        PRIMARY KEY (root_thread_id, slug)
      )`,
      `ALTER TABLE fork_orch_request_routes ADD COLUMN state TEXT NOT NULL DEFAULT 'dispatching' CHECK (state IN ('dispatching','refused'))`,
      `ALTER TABLE fork_orch_request_routes ADD COLUMN failed_json TEXT NOT NULL DEFAULT '[]'`,
      `CREATE TABLE fork_orch_cooldowns (
        provider_instance_id TEXT NOT NULL,
        model                TEXT NOT NULL,
        reason               TEXT NOT NULL CHECK (reason IN ('usage_limit','rate_limit','capacity','owner')),
        source_thread_id     TEXT,
        detail               TEXT CHECK (detail IS NULL OR length(detail) <= 300),
        started_at           TEXT NOT NULL,
        until_at             TEXT NOT NULL,
        PRIMARY KEY (provider_instance_id, model)
      )`,
      ...ROLE_CATALOG.filter((role) => V2_ROLE_SLUGS.has(role.slug)).map(
        (role, index) =>
          `INSERT INTO fork_orch_roles (slug, label, kind, glyph, tint, inherits_from, upstream_role, chain_json, sort_key, revision, updated_at)
          VALUES (${sqlText(role.slug)}, ${sqlText(role.label)}, '${role.kind}', ${sqlText(role.glyph)}, ${sqlText(role.tint)},
            ${role.base === null ? "NULL" : sqlText(role.base)}, '${role.upstreamRole}', '[]', ${index}, 1, strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))`,
      ),
    ],
  ],
  [3, TODO_MIGRATION],
  [
    4,
    [
      `CREATE TABLE fork_orch_achat_bindings (
        root_thread_id   TEXT PRIMARY KEY,
        identity         TEXT NOT NULL CHECK (identity GLOB '@*/*'),
        listener_enabled INTEGER NOT NULL DEFAULT 0 CHECK (listener_enabled IN (0,1)),
        storage_hosts    TEXT NOT NULL DEFAULT '[]',
        bound_by_session TEXT NOT NULL,
        bound_at         TEXT NOT NULL,
        revision         INTEGER NOT NULL
      )`,
      `CREATE UNIQUE INDEX fork_orch_achat_one_listener ON fork_orch_achat_bindings (identity) WHERE listener_enabled = 1`,
      `ALTER TABLE fork_orch_outbox ADD COLUMN binding_revision INTEGER`,
      `CREATE INDEX fork_orch_outbox_achat_pending ON fork_orch_outbox (thread_id) WHERE kind = 'achat' AND state = 'pending'`,
      `CREATE TABLE fork_orch_achat_cursors (
        identity   TEXT PRIMARY KEY,
        api        TEXT NOT NULL,
        after      TEXT NOT NULL,
        updated_at TEXT NOT NULL
      )`,
      `CREATE TABLE fork_orch_achat_seen (
        identity   TEXT NOT NULL,
        message_id TEXT NOT NULL,
        batch_id   TEXT NOT NULL,
        seen_at    TEXT NOT NULL,
        PRIMARY KEY (identity, message_id)
      )`,
      `CREATE TABLE fork_orch_achat_sent (
        identity       TEXT NOT NULL,
        message_id     TEXT NOT NULL,
        root_thread_id TEXT NOT NULL,
        sent_at        TEXT NOT NULL,
        PRIMARY KEY (identity, message_id)
      )`,
      `CREATE INDEX fork_orch_achat_sent_at ON fork_orch_achat_sent (sent_at)`,
    ],
  ],
  [5, PLAN_MIGRATION],
  [
    6,
    [
      `CREATE TABLE fork_orch_role_guidelines (
        scope_kind     TEXT NOT NULL CHECK (scope_kind IN ('global','root')),
        root_thread_id TEXT NOT NULL,
        slug           TEXT NOT NULL CHECK (slug = '*' OR (length(slug) BETWEEN 2 AND 40 AND slug GLOB '[a-z]*' AND slug NOT GLOB '*[^a-z0-9-]*')),
        text           TEXT NOT NULL CHECK (length(CAST(text AS BLOB)) <= 4096 AND instr(CAST(text AS BLOB), x'00') = 0),
        revision       INTEGER NOT NULL,
        updated_at     TEXT NOT NULL,
        CHECK ((scope_kind = 'global' AND root_thread_id = '') OR (scope_kind = 'root' AND length(root_thread_id) > 0)),
        PRIMARY KEY (scope_kind, root_thread_id, slug)
      )`,
    ],
  ],
  [
    7,
    [
      `ALTER TABLE fork_orch_plan_nodes ADD COLUMN last_thread_id TEXT`,
      `ALTER TABLE fork_orch_plan_nodes ADD COLUMN last_head TEXT`,
      `ALTER TABLE fork_orch_members ADD COLUMN review_subject TEXT`,
      `ALTER TABLE fork_orch_reservations ADD COLUMN review_subject TEXT`,
    ],
  ],
  [8, QUESTION_MIGRATION],
  [9, DELEGATION_MIGRATION],
  [10, PLAN_V2_MIGRATION],
  [11, WORKER_BLOAT_MIGRATION],
  [
    12,
    Object.entries(GUIDELINES_V1)
      .filter(([slug]) => V12_GUIDELINE_SLUGS.has(slug))
      .map(
        ([slug, text]) =>
          `INSERT INTO fork_orch_role_guidelines (scope_kind, root_thread_id, slug, text, revision, updated_at)
        VALUES ('global', '', ${sqlText(slug)}, ${sqlText(text)}, 1, strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
        ON CONFLICT (scope_kind, root_thread_id, slug) DO NOTHING`,
      ),
  ],
  [13, PLAN_REVIEW_MIGRATION],
  [14, PLAN_DECISION_PREREQ_MIGRATION],
  [15, PLAN_NODES_V15_MIGRATION],
  [16, PLAN_DECISIONS_V16_MIGRATION],
  [17, FANOUT_ROLES_MIGRATION],
  [18, FANOUT_PARTS_MIGRATION],
  [19, PLAN_EXCLUSIVE_RESOURCE_MIGRATION],
  [20, NATIVE_SUBAGENT_MIGRATION],
  [21, REVIEWER_REUSE_MIGRATION],
  [22, MID_LARGE_LEAD_MIGRATION],
  [
    23,
    [
      `ALTER TABLE fork_orch_reservations ADD COLUMN exclusive_resource TEXT
        CHECK (exclusive_resource IS NULL OR (length(exclusive_resource) BETWEEN 1 AND 48 AND exclusive_resource NOT GLOB '*[^a-z0-9._:-]*'))`,
      `CREATE UNIQUE INDEX fork_orch_reservations_live_resource ON fork_orch_reservations (root_thread_id, exclusive_resource)
        WHERE exclusive_resource IS NOT NULL AND state <> 'released'`,
      `UPDATE fork_orch_role_guidelines SET text = ${sqlText(GUIDELINES_V23["fanout-orchestrator"])}, revision = revision + 1,
        updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now')
      WHERE scope_kind = 'global' AND root_thread_id = '' AND slug = 'fanout-orchestrator'
        AND text = ${sqlText(GUIDELINES_V18["fanout-orchestrator"])}`,
    ],
  ],
  [24, PLAN_SCALE_V24_MIGRATION],
  // The asker's task and run when it asked, so a delayed answer joins that task's work, not a later one.
  [
    25,
    [
      `ALTER TABLE fork_orch_questions ADD COLUMN asker_task_id TEXT`,
      `ALTER TABLE fork_orch_questions ADD COLUMN asker_run_id TEXT`,
    ],
  ],
];

export const KNOWN_VERSION = MIGRATIONS.at(-1)![0];

const isSqlError = Schema.is(SqlError);

const storeError = (message: string) => (cause: unknown) => new OrchStoreError({ message, cause });

const bool = (value: number) => value === 1;

interface ModeDb {
  readonly thread_id: string;
  readonly enabled: number;
  readonly max_depth: number;
  readonly max_active: number;
  readonly scripts_for_leads: number;
  readonly unassigned_can_delegate: number;
  readonly require_reviewed_plan: number;
  readonly quiet_after_ms: number;
  readonly source: "owner" | "migration";
  readonly revision: number;
  readonly enabled_at: string | null;
  readonly disabled_at: string | null;
  readonly deleted_at: string | null;
  readonly updated_at: string;
}

const toMode = (row: ModeDb): ModeRow => ({
  threadId: row.thread_id,
  enabled: bool(row.enabled),
  maxDepth: row.max_depth,
  maxActive: row.max_active,
  scriptsForLeads: bool(row.scripts_for_leads),
  unassignedCanDelegate: bool(row.unassigned_can_delegate),
  requireReviewedPlan: bool(row.require_reviewed_plan),
  quietAfterMs: row.quiet_after_ms,
  source: row.source,
  revision: row.revision,
  enabledAt: row.enabled_at,
  disabledAt: row.disabled_at,
  deletedAt: row.deleted_at,
  updatedAt: row.updated_at,
});

interface MemberDb {
  readonly thread_id: string;
  readonly root_thread_id: string;
  readonly parent_thread_id: string;
  readonly depth: number;
  readonly kind: MemberKindValue;
  readonly task_id: string | null;
  readonly script_run_id: string | null;
  readonly call_name: string | null;
  readonly attempt: number | null;
  readonly child_run_id: string | null;
  readonly reservation_id: string | null;
  readonly role_slug: string | null;
  readonly role_source: RoleSource | null;
  readonly route_json: string | null;
  readonly review_subject: string | null;
  readonly source: MemberSource;
  readonly created_at: string;
  readonly ended_at: string | null;
  readonly deleted_at: string | null;
}

const toMember = (row: MemberDb): MemberRow => ({
  threadId: row.thread_id,
  rootThreadId: row.root_thread_id,
  parentThreadId: row.parent_thread_id,
  depth: row.depth,
  kind: row.kind,
  taskId: row.task_id,
  scriptRunId: row.script_run_id,
  callName: row.call_name,
  attempt: row.attempt,
  childRunId: row.child_run_id,
  reservationId: row.reservation_id,
  roleSlug: row.role_slug,
  roleSource: row.role_source,
  routeJson: row.route_json,
  reviewSubject: row.review_subject,
  source: row.source,
  createdAt: row.created_at,
  endedAt: row.ended_at,
  deletedAt: row.deleted_at,
});

interface ReservationDb {
  readonly id: string;
  readonly root_thread_id: string;
  readonly parent_thread_id: string;
  readonly kind: ReservationKind;
  readonly request_key: string;
  readonly request_namespace: string | null;
  readonly client_request_id: string | null;
  readonly environment_id: string | null;
  readonly state: ReservationState;
  readonly lease_until: string | null;
  readonly task_id: string | null;
  readonly child_thread_id: string | null;
  readonly child_run_id: string | null;
  readonly role_slug: string | null;
  readonly role_source: string | null;
  readonly route_json: string | null;
  readonly review_subject: string | null;
  readonly exclusive_resource: string | null;
  readonly release_reason: ReleaseReason | null;
  readonly created_at: string;
  readonly updated_at: string;
}

const toReservation = (row: ReservationDb): ReservationRow => ({
  id: row.id,
  rootThreadId: row.root_thread_id,
  parentThreadId: row.parent_thread_id,
  kind: row.kind,
  requestKey: row.request_key,
  requestNamespace: row.request_namespace,
  clientRequestId: row.client_request_id,
  environmentId: row.environment_id,
  state: row.state,
  leaseUntil: row.lease_until,
  taskId: row.task_id,
  childThreadId: row.child_thread_id,
  childRunId: row.child_run_id,
  roleSlug: row.role_slug,
  roleSource: row.role_source,
  routeJson: row.route_json,
  reviewSubject: row.review_subject,
  exclusiveResource: row.exclusive_resource,
  releaseReason: row.release_reason,
  createdAt: row.created_at,
  updatedAt: row.updated_at,
});

export interface OutboxDb {
  readonly command_id: string;
  readonly message_id: string;
  readonly thread_id: string;
  readonly kind: OutboxKind;
  readonly dedupe_key: string;
  readonly subject_id: string | null;
  readonly from_revision: number | null;
  readonly title: string | null;
  readonly text: string;
  readonly created_by: "user" | "agent";
  readonly state: OutboxState;
  readonly delivery: OutboxDelivery | null;
  readonly last_error: string | null;
  readonly attempts: number;
  readonly next_at: string;
  readonly binding_revision: number | null;
}

const toOutbox = (row: OutboxDb): OutboxRow => ({
  commandId: row.command_id,
  messageId: row.message_id,
  threadId: row.thread_id,
  kind: row.kind,
  dedupeKey: row.dedupe_key,
  subjectId: row.subject_id,
  fromRevision: row.from_revision,
  title: row.title,
  text: row.text,
  createdBy: row.created_by,
  state: row.state,
  delivery: row.delivery,
  lastError: row.last_error,
  attempts: row.attempts,
  nextAt: row.next_at,
  bindingRevision: row.binding_revision ?? null,
});

interface PromotionDb {
  readonly root_thread_id: string;
  readonly mode_revision: number;
  readonly state: PromotionState;
  readonly snapshot_json: string | null;
  readonly note_text: string | null;
  readonly stop_command_id: string;
  readonly created_at: string;
  readonly updated_at: string;
}

const toPromotion = (row: PromotionDb): PromotionRow => ({
  rootThreadId: row.root_thread_id,
  modeRevision: row.mode_revision,
  state: row.state,
  snapshotJson: row.snapshot_json,
  noteText: row.note_text,
  stopCommandId: row.stop_command_id,
  createdAt: row.created_at,
  updatedAt: row.updated_at,
});

export const promotionStopCommandId = (rootThreadId: string, modeRevision: number): string =>
  `umcode-promote:${rootThreadId}:${modeRevision}`;

interface AChatBindingDb {
  readonly root_thread_id: string;
  readonly identity: string;
  readonly listener_enabled: number;
  readonly storage_hosts: string;
  readonly bound_by_session: string;
  readonly bound_at: string;
  readonly revision: number;
}

const parseHosts = (json: string): ReadonlyArray<string> => {
  try {
    const parsed: unknown = JSON.parse(json);
    return Array.isArray(parsed) ? parsed.filter((host) => typeof host === "string") : [];
  } catch {
    return [];
  }
};

const toAChatBinding = (row: AChatBindingDb): AChatBindingRow => ({
  rootThreadId: row.root_thread_id,
  identity: row.identity,
  listenerEnabled: bool(row.listener_enabled),
  storageHosts: parseHosts(row.storage_hosts),
  boundBySession: row.bound_by_session,
  boundAt: row.bound_at,
  revision: row.revision,
});

const achatRevKey = (rootThreadId: string) => `achat_rev:${rootThreadId}`;

interface RouteDb {
  readonly origin_command_id: string;
  readonly root_thread_id: string;
  readonly active_attempt: number;
  readonly active_client_request_id: string;
  readonly active_command_id: string;
  readonly active_reservation_id: string;
  readonly target_json: string;
  readonly route_json: string;
  readonly state: RequestRoute["state"];
  readonly failed_json: string;
}

interface RoleDb {
  readonly slug: string;
  readonly label: string;
  readonly kind: RoleRow["kind"];
  readonly glyph: string;
  readonly tint: string;
  readonly inherits_from: string | null;
  readonly upstream_role: string;
  readonly chain_json: string;
  readonly max_concurrent: number | null;
  readonly pool_name: string | null;
  readonly can_delegate: number;
  readonly batch_completions: number;
  readonly owned_by: string | null;
  readonly sort_key: number;
  readonly revision: number;
  readonly updated_at: string;
}

const toRole = (row: RoleDb): RoleRow => ({
  slug: row.slug,
  label: row.label,
  kind: row.kind,
  glyph: row.glyph,
  tint: row.tint,
  inheritsFrom: row.inherits_from,
  upstreamRole: row.upstream_role,
  chainJson: row.chain_json,
  maxConcurrent: row.max_concurrent,
  poolName: row.pool_name,
  canDelegate: bool(row.can_delegate),
  batchCompletions: bool(row.batch_completions),
  ownedBy: row.owned_by,
  sortKey: row.sort_key,
  revision: row.revision,
  updatedAt: row.updated_at,
});

interface CooldownDb {
  readonly provider_instance_id: string;
  readonly model: string;
  readonly reason: CooldownReason;
  readonly source_thread_id: string | null;
  readonly detail: string | null;
  readonly started_at: string;
  readonly until_at: string;
}

const toCooldown = (row: CooldownDb): CooldownRow => ({
  providerInstanceId: row.provider_instance_id,
  model: row.model,
  reason: row.reason,
  sourceThreadId: row.source_thread_id,
  detail: row.detail,
  startedAt: row.started_at,
  untilAt: row.until_at,
});

export interface StoreOptions {
  readonly legacyFronts?: LegacyFronts | undefined;
}

const make = Effect.fn("OrchStore.make")(function* (options: StoreOptions) {
  const sql = yield* SqlClient.SqlClient;
  const locks = new Map<string, { readonly semaphore: Semaphore.Semaphore; users: number }>();
  const now = Effect.map(DateTime.now, DateTime.formatIso);

  yield* Effect.gen(function* () {
    yield* sql.unsafe("PRAGMA busy_timeout = 5000");
    yield* sql.unsafe("PRAGMA journal_mode = WAL");
    yield* sql.unsafe("PRAGMA synchronous = NORMAL");
    yield* sql.unsafe("PRAGMA temp_store = MEMORY");
    yield* sql.unsafe("PRAGMA foreign_keys = ON");
    yield* sql.unsafe("PRAGMA recursive_triggers = ON");
    const [fk] = yield* sql.unsafe<{ readonly foreign_keys: number }>("PRAGMA foreign_keys");
    const [rt] = yield* sql.unsafe<{ readonly recursive_triggers: number }>(
      "PRAGMA recursive_triggers",
    );
    if (fk?.foreign_keys !== 1 || rt?.recursive_triggers !== 1) {
      return yield* new OrchStoreError({
        message: "orchestration.sqlite opened without foreign_keys/recursive_triggers",
      });
    }
  }).pipe(
    Effect.mapError((error) =>
      error._tag === "OrchStoreError"
        ? error
        : storeError("orchestration.sqlite opened without foreign_keys/recursive_triggers")(error),
    ),
  );

  const [initialVersionRow] = yield* sql
    .unsafe<{ readonly user_version: number }>("PRAGMA user_version")
    .pipe(Effect.mapError(storeError("Could not read orchestration.sqlite schema version.")));
  const initialVersion = initialVersionRow?.user_version ?? 0;
  if (initialVersion > KNOWN_VERSION) {
    return yield* new OrchStoreError({
      message: `orchestration.sqlite is from a newer build (user_version ${initialVersion}, this build knows ${KNOWN_VERSION}).`,
    });
  }
  if (initialVersion < KNOWN_VERSION) {
    yield* Effect.gen(function* () {
      yield* sql.unsafe("PRAGMA foreign_keys = OFF");
      yield* sql.withTransaction(
        Effect.gen(function* () {
          const [row] = yield* sql.unsafe<{ readonly user_version: number }>("PRAGMA user_version");
          const current = row?.user_version ?? 0;
          if (current > KNOWN_VERSION) {
            return yield* new OrchStoreError({
              message: `orchestration.sqlite is from a newer build (user_version ${current}, this build knows ${KNOWN_VERSION}).`,
            });
          }
          for (const [version, statements] of MIGRATIONS) {
            if (version <= current) continue;
            for (const statement of statements) yield* sql.unsafe(statement);
            if (version === 3) yield* importFronts(sql, options.legacyFronts, yield* now);
            yield* sql.unsafe(`PRAGMA user_version = ${version}`);
          }
          const fkViolations = yield* sql.unsafe<Record<string, unknown>>(
            "PRAGMA foreign_key_check",
          );
          if (fkViolations.length > 0) {
            return yield* new OrchStoreError({
              message: `orchestration.sqlite failed foreign_key_check after migration (${fkViolations.length} violation(s)).`,
            });
          }
        }),
      );
    }).pipe(
      Effect.ensuring(sql.unsafe("PRAGMA foreign_keys = ON").pipe(Effect.ignore)),
      Effect.mapError((error) =>
        error._tag === "OrchStoreError"
          ? error
          : storeError("Could not migrate orchestration.sqlite.")(error),
      ),
    );
    const [fkAfter] = yield* sql
      .unsafe<{ readonly foreign_keys: number }>("PRAGMA foreign_keys")
      .pipe(Effect.mapError(storeError("Could not verify foreign_keys after migration.")));
    if (fkAfter?.foreign_keys !== 1) {
      return yield* new OrchStoreError({
        message: "orchestration.sqlite failed to restore foreign_keys after migration",
      });
    }
  }
  yield* retireImportedFronts(sql, options.legacyFronts);

  const guard = <A, E>(
    message: string,
    effect: Effect.Effect<A, E>,
  ): Effect.Effect<A, Exclude<E, SqlError> | OrchStoreError> =>
    effect.pipe(
      Effect.mapError((error: E | SqlError): Exclude<E, SqlError> | OrchStoreError =>
        isSqlError(error) ? storeError(message)(error) : (error as Exclude<E, SqlError>),
      ),
    );

  const query = <A>(message: string, effect: Effect.Effect<A, SqlError>): StoreResult<A> =>
    guard(message, effect);

  const withLock = <A, E, R>(key: string, effect: Effect.Effect<A, E, R>): Effect.Effect<A, E, R> =>
    Effect.acquireUseRelease(
      Effect.sync(() => {
        const entry = locks.get(key) ?? { semaphore: Semaphore.makeUnsafe(1), users: 0 };
        locks.set(key, entry);
        entry.users++;
        return entry;
      }),
      (entry) => entry.semaphore.withPermits(1)(effect),
      (entry) =>
        Effect.sync(() => {
          if (--entry.users === 0) locks.delete(key);
        }),
    );

  const withThreadLock: OrchStore["Service"]["withThreadLock"] = (threadId, effect) =>
    withLock(`thread\u0000${threadId}`, effect);

  const withRootLock: OrchStore["Service"]["withRootLock"] = (rootThreadId, effect) =>
    withLock(`root\u0000${rootThreadId}`, effect);

  const withTodoLock: OrchStore["Service"]["withTodoLock"] = (threadId, todoId, effect) =>
    withLock(`todo\u0000${threadId}\u0000${todoId}`, effect);

  const withPlanLock: OrchStore["Service"]["withPlanLock"] = (rootThreadId, effect) =>
    withLock(`plan\u0000${rootThreadId}`, effect);

  const transaction: OrchStore["Service"]["transaction"] = (effect) =>
    guard("The orchestration store failed.", sql.withTransaction(effect));

  const bump = (threadId: string) =>
    sql<{
      readonly revision: number;
    }>`INSERT INTO fork_orch_threads (thread_id, revision) VALUES (${threadId}, 1)
      ON CONFLICT (thread_id) DO UPDATE SET revision = revision + 1
      RETURNING revision`.pipe(
      Effect.map((rows) => rows[0]!.revision),
      Effect.tap((revision) =>
        sql.afterCommit(Effect.sync(() => publishRevision(threadId, revision))),
      ),
    );

  const readMode = (threadId: string) =>
    sql<ModeDb>`SELECT * FROM fork_orch_modes WHERE thread_id = ${threadId}`.pipe(
      Effect.map((rows) => (rows[0] === undefined ? null : toMode(rows[0]))),
    );

  const readMember = (threadId: string) =>
    sql<MemberDb>`SELECT * FROM fork_orch_members WHERE thread_id = ${threadId}`.pipe(
      Effect.map((rows) => (rows[0] === undefined ? null : toMember(rows[0]))),
    );

  const readReservation = (id: string) =>
    sql<ReservationDb>`SELECT * FROM fork_orch_reservations WHERE id = ${id}`.pipe(
      Effect.map((rows) => (rows[0] === undefined ? null : toReservation(rows[0]))),
    );

  const readOutbox = (commandId: string) =>
    sql<OutboxDb>`SELECT * FROM fork_orch_outbox WHERE command_id = ${commandId}`.pipe(
      Effect.map((rows) => (rows[0] === undefined ? null : toOutbox(rows[0]))),
    );

  const readAChatBinding = (rootThreadId: string) =>
    sql<AChatBindingDb>`SELECT * FROM fork_orch_achat_bindings WHERE root_thread_id = ${rootThreadId}`.pipe(
      Effect.map((rows) => (rows[0] === undefined ? null : toAChatBinding(rows[0]))),
    );

  const nextAChatRevision = Effect.fn("OrchStore.nextAChatRevision")(function* (
    rootThreadId: string,
    existing: AChatBindingRow | null,
  ) {
    const [stored] = yield* sql<{
      readonly value: string;
    }>`SELECT value FROM fork_orch_meta WHERE key = ${achatRevKey(rootThreadId)}`;
    const persisted = Number(stored?.value ?? 0);
    const revision =
      Math.max(existing?.revision ?? 0, Number.isFinite(persisted) ? persisted : 0) + 1;
    yield* sql`INSERT INTO fork_orch_meta (key, value) VALUES (${achatRevKey(rootThreadId)}, ${String(revision)})
        ON CONFLICT (key) DO UPDATE SET value = excluded.value`;
    return revision;
  });

  const abandonAChat = (rootThreadId: string, reason: string, at: string) =>
    sql<{
      readonly command_id: string;
    }>`UPDATE fork_orch_outbox SET state = 'abandoned', last_error = ${reason}, updated_at = ${at}
      WHERE thread_id = ${rootThreadId} AND kind = 'achat' AND state = 'pending'
      RETURNING command_id`.pipe(Effect.map((rows) => rows.length));

  const insertOutbox = Effect.fn("OrchStore.insertOutbox")(function* (
    input: OutboxInput,
    at: string,
  ) {
    if (
      input.kind === "achat" &&
      (input.bindingRevision === undefined || input.bindingRevision === null)
    ) {
      return yield* new OrchStoreError({
        message: "An a-chat note needs the binding revision it was read under.",
      });
    }
    yield* sql`INSERT INTO fork_orch_outbox (
          command_id, message_id, thread_id, kind, dedupe_key, subject_id, from_revision, title,
          text, created_by, state, attempts, next_at, created_at, updated_at, binding_revision
        ) VALUES (
          ${input.commandId}, ${input.messageId}, ${input.threadId}, ${input.kind}, ${input.dedupeKey},
          ${input.subjectId ?? null}, ${input.fromRevision ?? null}, ${input.title ?? null},
          ${input.text}, ${input.createdBy}, 'pending', 0, ${at}, ${at}, ${at}, ${input.bindingRevision ?? null}
        ) ON CONFLICT (dedupe_key) DO NOTHING`;
    const rows =
      yield* sql<OutboxDb>`SELECT * FROM fork_orch_outbox WHERE dedupe_key = ${input.dedupeKey}`;
    return toOutbox(rows[0]!);
  });

  const questions = makeQuestionQueries({ sql, now, query, insertOutbox, guard });

  const countActive = (rootThreadId: string, treeCapped = false) => {
    const capped = treeCapped ? 1 : 0;
    return sql<{ readonly n: number }>`
      SELECT
        (SELECT count(*) FROM fork_orch_members
          WHERE root_thread_id = ${rootThreadId} AND ended_at IS NULL AND deleted_at IS NULL
            AND (${capped} = 0 OR role_slug IS NULL
              OR role_slug NOT IN (SELECT slug FROM fork_orch_roles WHERE owned_by IS NOT NULL)))
        + (SELECT count(*) FROM fork_orch_reservations r
            WHERE r.root_thread_id = ${rootThreadId} AND r.state <> 'released' AND r.state = 'reserved'
              AND (${capped} = 0 OR r.role_slug IS NULL
                OR r.role_slug NOT IN (SELECT slug FROM fork_orch_roles WHERE owned_by IS NOT NULL)))
        + (SELECT count(*) FROM fork_orch_reservations r
            WHERE r.root_thread_id = ${rootThreadId} AND r.state <> 'released' AND r.state = 'bound' AND r.kind = 'remote_delegate'
              AND (${capped} = 0 OR r.role_slug IS NULL
                OR r.role_slug NOT IN (SELECT slug FROM fork_orch_roles WHERE owned_by IS NOT NULL)))
        + (SELECT count(*) FROM fork_orch_reservations r
            WHERE r.root_thread_id = ${rootThreadId} AND r.state <> 'released' AND r.state = 'bound' AND r.kind = 'local_delegate'
              AND NOT EXISTS (SELECT 1 FROM fork_orch_members m WHERE m.thread_id = r.child_thread_id)
              AND (${capped} = 0 OR r.role_slug IS NULL
                OR r.role_slug NOT IN (SELECT slug FROM fork_orch_roles WHERE owned_by IS NOT NULL)))
        + (SELECT count(*) FROM fork_orch_reservations r
            WHERE r.root_thread_id = ${rootThreadId} AND r.state <> 'released' AND r.state = 'bound' AND r.kind = 'script_attempt'
              AND NOT EXISTS (SELECT 1 FROM fork_orch_members m WHERE m.child_run_id = r.child_run_id)
              AND (${capped} = 0 OR r.role_slug IS NULL
                OR r.role_slug NOT IN (SELECT slug FROM fork_orch_roles WHERE owned_by IS NOT NULL)))
        AS n`.pipe(Effect.map((rows) => rows[0]!.n));
  };

  const countRole = (slugs: ReadonlyArray<string>) => {
    const set = slugList(slugs);
    return sql<{ readonly n: number }>`
      SELECT
        (SELECT count(*) FROM fork_orch_members
          WHERE ended_at IS NULL AND deleted_at IS NULL
            AND role_slug IN (SELECT value FROM json_each(${set})))
        + (SELECT count(*) FROM fork_orch_reservations r
            WHERE r.role_slug IN (SELECT value FROM json_each(${set})) AND (
              r.state = 'reserved'
              OR (r.state = 'bound' AND r.kind = 'remote_delegate')
              OR (r.state = 'bound' AND r.kind = 'local_delegate'
                AND NOT EXISTS (SELECT 1 FROM fork_orch_members m WHERE m.thread_id = r.child_thread_id))
              OR (r.state = 'bound' AND r.kind = 'script_attempt'
                AND NOT EXISTS (SELECT 1 FROM fork_orch_members m WHERE m.child_run_id = r.child_run_id))))
        AS n`.pipe(Effect.map((rows) => rows[0]!.n));
  };

  const readRole = (slug: string) =>
    sql<RoleDb>`SELECT * FROM fork_orch_roles WHERE slug = ${slug}`.pipe(
      Effect.map((rows) => (rows[0] === undefined ? null : toRole(rows[0]))),
    );

  const readRootRole = (rootThreadId: string, slug: string) =>
    sql<{
      readonly chain_json: string | null;
      readonly revision: number;
    }>`SELECT chain_json, revision FROM fork_orch_root_roles
      WHERE root_thread_id = ${rootThreadId} AND slug = ${slug}`.pipe(
      Effect.map((rows) =>
        rows[0] === undefined
          ? null
          : { rootThreadId, slug, chainJson: rows[0].chain_json, revision: rows[0].revision },
      ),
    );

  const getMeta: OrchStore["Service"]["getMeta"] = (key) =>
    query(
      "Could not read orchestration metadata.",
      sql<{
        readonly value: string;
      }>`SELECT value FROM fork_orch_meta WHERE key = ${key}`.pipe(
        Effect.map((rows) => rows[0]?.value ?? null),
      ),
    );

  const setMeta: OrchStore["Service"]["setMeta"] = (key, value) =>
    query(
      "Could not write orchestration metadata.",
      sql`INSERT INTO fork_orch_meta (key, value) VALUES (${key}, ${value})
        ON CONFLICT (key) DO UPDATE SET value = excluded.value`.pipe(Effect.asVoid),
    );

  const metaWithPrefix: OrchStore["Service"]["metaWithPrefix"] = (prefix) => {
    const upper = prefixUpperBound(prefix);
    return query(
      "Could not read orchestration metadata.",
      upper === null
        ? sql<{
            readonly key: string;
            readonly value: string;
          }>`SELECT key, value FROM fork_orch_meta
            WHERE key >= ${prefix} ORDER BY key`
        : sql<{
            readonly key: string;
            readonly value: string;
          }>`SELECT key, value FROM fork_orch_meta
            WHERE key >= ${prefix} AND key < ${upper} ORDER BY key`,
    );
  };

  const metaMany: OrchStore["Service"]["metaMany"] = (keys) =>
    keys.length === 0
      ? Effect.succeed(new Map<string, string>())
      : query(
          "Could not read orchestration metadata.",
          sql<{
            readonly key: string;
            readonly value: string;
          }>`SELECT key, value FROM fork_orch_meta
            WHERE key IN (SELECT value FROM json_each(${JSON.stringify(keys)}))`.pipe(
            Effect.map((rows) => new Map(rows.map((row) => [row.key, row.value]))),
          ),
        );

  const deleteMeta: OrchStore["Service"]["deleteMeta"] = (key) =>
    query(
      "Could not delete orchestration metadata.",
      sql`DELETE FROM fork_orch_meta WHERE key = ${key}`.pipe(Effect.asVoid),
    );

  const threadRevision: OrchStore["Service"]["threadRevision"] = (threadId) =>
    query(
      "Could not read the orchestration revision.",
      sql<{
        readonly revision: number;
      }>`SELECT revision FROM fork_orch_threads WHERE thread_id = ${threadId}`.pipe(
        Effect.map((rows) => rows[0]?.revision ?? 0),
      ),
    );

  const getMode: OrchStore["Service"]["getMode"] = (threadId) =>
    query("Could not read the mode.", readMode(threadId));

  const listModes: OrchStore["Service"]["listModes"] = () =>
    query(
      "Could not list modes.",
      sql<ModeDb>`SELECT * FROM fork_orch_modes ORDER BY thread_id`.pipe(
        Effect.map((rows) => rows.map(toMode)),
      ),
    );

  const revokeOnSwitchOff = Effect.fn("OrchStore.revokeOnSwitchOff")(function* (
    rootThreadId: string,
    at: string,
  ) {
    const binding = yield* readAChatBinding(rootThreadId);
    if (binding === null) return;
    const revision = yield* nextAChatRevision(rootThreadId, binding);
    yield* sql`UPDATE fork_orch_achat_bindings SET listener_enabled = 0, revision = ${revision}
        WHERE root_thread_id = ${rootThreadId}`;
    yield* abandonAChat(rootThreadId, ACHAT_BINDING_CHANGED, at);
    yield* sql.afterCommit(
      Effect.sync(() => {
        deleteBoundRoot(rootThreadId);
        Bus.publish({ type: "achat_revoked", rootThreadId, revision, reason: "mode_disabled" });
        Bus.publish({ type: "ops", rootThreadId, sections: ["achat", "summary"] });
      }),
    );
  });

  const writeMode = Effect.fn("OrchStore.writeMode")(function* (
    threadId: string,
    patch: ModePatch,
    expectedRevision: number | null,
  ) {
    const current = yield* readMode(threadId);
    const currentRevision = current?.revision ?? 0;
    if (expectedRevision !== null && expectedRevision !== currentRevision) {
      return yield* new OrchStale({ currentRevision });
    }
    const at = yield* now;
    const next: ModeRow = {
      threadId,
      enabled: patch.enabled,
      maxDepth: patch.maxDepth ?? current?.maxDepth ?? MAX_DEPTH_DEFAULT,
      maxActive: patch.maxActive ?? current?.maxActive ?? MAX_ACTIVE_DEFAULT,
      scriptsForLeads: patch.scriptsForLeads ?? current?.scriptsForLeads ?? true,
      unassignedCanDelegate: patch.unassignedCanDelegate ?? current?.unassignedCanDelegate ?? false,
      requireReviewedPlan: patch.requireReviewedPlan ?? current?.requireReviewedPlan ?? false,
      quietAfterMs: patch.quietAfterMs ?? current?.quietAfterMs ?? QUIET_AFTER_DEFAULT_MS,
      source: patch.source,
      revision: currentRevision + 1,
      enabledAt: patch.enabled
        ? current?.enabled
          ? current.enabledAt
          : at
        : (current?.enabledAt ?? null),
      disabledAt: patch.enabled ? null : current?.enabled === false ? current.disabledAt : at,
      deletedAt: current?.deletedAt ?? null,
      updatedAt: at,
    };
    yield* sql`INSERT INTO fork_orch_modes (
                thread_id, enabled, max_depth, max_active, scripts_for_leads, unassigned_can_delegate,
                require_reviewed_plan, quiet_after_ms, source, revision, enabled_at, disabled_at, deleted_at, updated_at
              ) VALUES (
                ${threadId}, ${next.enabled ? 1 : 0}, ${next.maxDepth}, ${next.maxActive},
                ${next.scriptsForLeads ? 1 : 0}, ${next.unassignedCanDelegate ? 1 : 0},
                ${next.requireReviewedPlan ? 1 : 0}, ${next.quietAfterMs}, ${next.source}, ${next.revision},
                ${next.enabledAt}, ${next.disabledAt}, ${next.deletedAt}, ${at}
              ) ON CONFLICT (thread_id) DO UPDATE SET
                enabled = excluded.enabled, max_depth = excluded.max_depth,
                max_active = excluded.max_active, scripts_for_leads = excluded.scripts_for_leads,
                unassigned_can_delegate = excluded.unassigned_can_delegate,
                require_reviewed_plan = excluded.require_reviewed_plan,
                quiet_after_ms = excluded.quiet_after_ms, source = excluded.source,
                revision = excluded.revision, enabled_at = excluded.enabled_at,
                disabled_at = excluded.disabled_at, updated_at = excluded.updated_at`;
    yield* bump(threadId);
    if (current?.enabled === true && !next.enabled) {
      yield* revokeOnSwitchOff(threadId, at);
      yield* questions.cancelForRootRaw(threadId, "mode disabled", at);
    }
    return next;
  });

  const putMode: OrchStore["Service"]["putMode"] = (threadId, patch, expectedRevision) =>
    withLock(
      `thread\u0000${threadId}`,
      guard(
        "Could not write the mode.",
        sql.withTransaction(writeMode(threadId, patch, expectedRevision)),
      ),
    );

  const readPromotion = (rootThreadId: string) =>
    sql<PromotionDb>`SELECT * FROM fork_orch_promotions WHERE root_thread_id = ${rootThreadId}`.pipe(
      Effect.map((rows) => (rows[0] === undefined ? null : toPromotion(rows[0]))),
    );

  const putModeWithPromotion: OrchStore["Service"]["putModeWithPromotion"] = (
    threadId,
    patch,
    expectedRevision,
  ) =>
    withLock(
      `thread\u0000${threadId}`,
      guard(
        "Could not write the mode.",
        sql.withTransaction(
          Effect.gen(function* () {
            const current = yield* readMode(threadId);
            const mode = yield* writeMode(threadId, patch, expectedRevision);
            const switchesOn =
              mode.enabled && (current === null || !current.enabled || current.deletedAt !== null);
            if (!switchesOn) return { mode, promotion: null };
            const at = mode.updatedAt;
            const inserted = yield* sql<PromotionDb>`INSERT INTO fork_orch_promotions (
                root_thread_id, mode_revision, state, snapshot_json, note_text, stop_command_id,
                created_at, updated_at
              ) VALUES (
                ${threadId}, ${mode.revision}, 'stopping', NULL, NULL,
                ${promotionStopCommandId(threadId, mode.revision)}, ${at}, ${at}
              ) ON CONFLICT (root_thread_id) DO NOTHING RETURNING *`;
            return {
              mode,
              promotion: inserted[0] === undefined ? null : toPromotion(inserted[0]),
            };
          }),
        ),
      ),
    );

  const getPromotion: OrchStore["Service"]["getPromotion"] = (rootThreadId) =>
    query("Could not read the promotion.", readPromotion(rootThreadId));

  const promotionsIn = (state: PromotionState) =>
    query(
      "Could not list promotions.",
      sql<PromotionDb>`SELECT * FROM fork_orch_promotions WHERE state = ${state} ORDER BY created_at, root_thread_id`.pipe(
        Effect.map((rows) => rows.map(toPromotion)),
      ),
    );

  const listStoppingPromotions: OrchStore["Service"]["listStoppingPromotions"] = () =>
    promotionsIn("stopping");

  const listPendingPassivePromotions: OrchStore["Service"]["listPendingPassivePromotions"] = () =>
    promotionsIn("pending_passive");

  const savePromotionSnapshot: OrchStore["Service"]["savePromotionSnapshot"] = (
    rootThreadId,
    snapshotJson,
  ) =>
    query(
      "Could not save the promotion snapshot.",
      Effect.gen(function* () {
        const at = yield* now;
        const rows = yield* sql<{
          readonly root_thread_id: string;
        }>`UPDATE fork_orch_promotions SET snapshot_json = ${snapshotJson}, updated_at = ${at}
          WHERE root_thread_id = ${rootThreadId} AND state = 'stopping' AND snapshot_json IS NULL
          RETURNING root_thread_id`;
        return rows.length > 0;
      }),
    );

  const markPromotionPendingPassive: OrchStore["Service"]["markPromotionPendingPassive"] = (
    rootThreadId,
    noteText,
  ) =>
    query(
      "Could not update the promotion.",
      Effect.gen(function* () {
        const at = yield* now;
        const rows = yield* sql<{
          readonly root_thread_id: string;
        }>`UPDATE fork_orch_promotions SET state = 'pending_passive', note_text = ${noteText}, updated_at = ${at}
          WHERE root_thread_id = ${rootThreadId} AND state = 'stopping'
          RETURNING root_thread_id`;
        return rows.length > 0;
      }),
    );

  const markPromotionDelivered: OrchStore["Service"]["markPromotionDelivered"] = (rootThreadId) =>
    query(
      "Could not update the promotion.",
      Effect.gen(function* () {
        const at = yield* now;
        const rows = yield* sql<{
          readonly root_thread_id: string;
        }>`UPDATE fork_orch_promotions SET state = 'delivered', updated_at = ${at}
          WHERE root_thread_id = ${rootThreadId} AND state = 'pending_passive'
          RETURNING root_thread_id`;
        return rows.length > 0;
      }),
    );

  const markPromotionAbandoned: OrchStore["Service"]["markPromotionAbandoned"] = (rootThreadId) =>
    query(
      "Could not update the promotion.",
      Effect.gen(function* () {
        const at = yield* now;
        const rows = yield* sql<{
          readonly root_thread_id: string;
        }>`UPDATE fork_orch_promotions SET state = 'abandoned', updated_at = ${at}
          WHERE root_thread_id = ${rootThreadId} AND state IN ('stopping', 'pending_passive', 'notified')
          RETURNING root_thread_id`;
        return rows.length > 0;
      }),
    );

  const notifyPromotion: OrchStore["Service"]["notifyPromotion"] = (rootThreadId, note) =>
    guard(
      "Could not record the promotion note.",
      sql.withTransaction(
        Effect.gen(function* () {
          const at = yield* now;
          const moved = yield* sql<{
            readonly root_thread_id: string;
          }>`UPDATE fork_orch_promotions SET state = 'notified', updated_at = ${at}
            WHERE root_thread_id = ${rootThreadId} AND state = 'stopping'
            RETURNING root_thread_id`;
          return moved.length === 0 ? null : yield* insertOutbox(note, at);
        }),
      ),
    );

  const deleteRoot: OrchStore["Service"]["deleteRoot"] = (threadId, at) =>
    query(
      "Could not disable the deleted root.",
      Effect.gen(function* () {
        yield* sql`UPDATE fork_orch_modes SET enabled = 0, disabled_at = COALESCE(disabled_at, ${at}),
            deleted_at = ${at}, revision = revision + 1, updated_at = ${at}
          WHERE thread_id = ${threadId} AND deleted_at IS NULL`;
        const [count] = yield* sql<{
          readonly n: number;
        }>`SELECT count(*) AS n FROM fork_orch_modes WHERE thread_id = ${threadId} AND deleted_at = ${at}`;
        yield* sql`DELETE FROM fork_orch_request_routes WHERE root_thread_id = ${threadId}`;
        yield* abandonAChat(threadId, ACHAT_BINDING_CHANGED, at);
        yield* questions.cancelForRootRaw(threadId, "root deleted", at);
        yield* sql`UPDATE fork_orch_promotions SET state = 'abandoned', updated_at = ${at}
          WHERE root_thread_id = ${threadId} AND state IN ('stopping', 'pending_passive')`;
        const [modeDeleted] = yield* sql<{
          readonly n: number;
        }>`SELECT count(*) AS n FROM fork_orch_modes WHERE thread_id = ${threadId} AND deleted_at IS NOT NULL`;
        const [activePlan] = yield* sql<{
          readonly plan_id: string;
        }>`SELECT plan_id FROM fork_orch_plans WHERE root_thread_id = ${threadId} AND state = 'active'`;
        if (activePlan !== undefined && (modeDeleted?.n ?? 0) > 0) {
          yield* sql`UPDATE fork_orch_plans
            SET state = 'archived', archive_reason = 'root_deleted', archived_at = ${at},
              revision = revision + 1, updated_at = ${at}
            WHERE plan_id = ${activePlan.plan_id} AND state = 'active'`;
          const range = planOutboxPrefixRange(activePlan.plan_id);
          yield* sql`UPDATE fork_orch_outbox
            SET state = 'abandoned', last_error = 'root deleted', updated_at = ${at}
            WHERE kind = 'plan_decision' AND state = 'pending'
              AND subject_id >= ${range.low} AND subject_id < ${range.high}`;
          yield* sql.afterCommit(
            Effect.sync(() => {
              Bus.publish({ type: "ops", rootThreadId: threadId, sections: ["plan"] });
              Bus.publish({ type: "ops", rootThreadId: threadId, sections: ["holds", "summary"] });
              Bus.publish({ type: "summary", rootThreadId: threadId });
            }),
          );
        }
        const binding = yield* readAChatBinding(threadId);
        if (binding !== null) {
          const revision = yield* nextAChatRevision(threadId, binding);
          yield* sql`DELETE FROM fork_orch_achat_bindings WHERE root_thread_id = ${threadId}`;
          yield* sql.afterCommit(
            Effect.sync(() => {
              deleteBoundRoot(threadId);
              Bus.publish({
                type: "achat_revoked",
                rootThreadId: threadId,
                revision,
                reason: "thread_deleted",
              });
              Bus.publish({ type: "ops", rootThreadId: threadId, sections: ["achat", "summary"] });
              Bus.publish({ type: "summary", rootThreadId: threadId });
            }),
          );
        }
        return count!.n > 0;
      }),
    );

  const upsertMember: OrchStore["Service"]["upsertMember"] = (input) =>
    query(
      "Could not write the member.",
      Effect.gen(function* () {
        const at = yield* now;
        const preserveTask =
          input.source === "fallback" || input.preserveExistingTask === true ? 1 : 0;
        const checkExpectedTask = input.expectedTaskId !== undefined ? 1 : 0;
        const expectedTask = input.expectedTaskId ?? null;
        yield* sql`INSERT INTO fork_orch_members (
            thread_id, root_thread_id, parent_thread_id, depth, kind, task_id, script_run_id, call_name,
            attempt, child_run_id, reservation_id, role_slug, role_source, route_json, review_subject, source, created_at
          ) VALUES (
            ${input.threadId}, ${input.rootThreadId}, ${input.parentThreadId}, ${input.depth}, ${input.kind},
            ${input.taskId ?? null}, ${input.scriptRunId ?? null}, ${input.callName ?? null},
            ${input.attempt ?? null}, ${input.childRunId ?? null}, ${input.reservationId ?? null},
            ${input.roleSlug ?? null}, ${input.roleSource ?? null}, ${input.routeJson ?? null},
            ${input.reviewSubject ?? null}, ${input.source}, ${at}
          ) ON CONFLICT (thread_id) DO UPDATE SET
            root_thread_id = excluded.root_thread_id,
            parent_thread_id = excluded.parent_thread_id,
            depth = MAX(fork_orch_members.depth, excluded.depth),
            ended_at = CASE WHEN ${preserveTask} = 0
              AND (${checkExpectedTask} = 0 OR fork_orch_members.task_id IS ${expectedTask})
              AND excluded.task_id IS NOT NULL AND excluded.task_id IS NOT fork_orch_members.task_id
              THEN NULL ELSE fork_orch_members.ended_at END,
            task_id = CASE WHEN ${preserveTask} = 0
              AND (${checkExpectedTask} = 0 OR fork_orch_members.task_id IS ${expectedTask})
              THEN COALESCE(excluded.task_id, fork_orch_members.task_id)
              ELSE COALESCE(fork_orch_members.task_id, excluded.task_id) END,
            review_subject = COALESCE(fork_orch_members.review_subject, excluded.review_subject),
            role_source = CASE WHEN fork_orch_members.role_slug IS NULL
              THEN excluded.role_source ELSE fork_orch_members.role_source END,
            route_json = CASE WHEN fork_orch_members.role_slug IS NULL
              THEN excluded.route_json ELSE fork_orch_members.route_json END,
            role_slug = COALESCE(fork_orch_members.role_slug, excluded.role_slug),
            reservation_id = COALESCE(fork_orch_members.reservation_id, excluded.reservation_id),
            child_run_id = COALESCE(fork_orch_members.child_run_id, excluded.child_run_id)`;
        return (yield* readMember(input.threadId))!;
      }),
    );

  const getMember: OrchStore["Service"]["getMember"] = (threadId) =>
    query("Could not read the member.", readMember(threadId));

  const membersOfRoot: OrchStore["Service"]["membersOfRoot"] = (rootThreadId, options) => {
    const extraLiveJson = JSON.stringify(
      options?.liveFirst === true && (options.extraLiveThreadIds?.length ?? 0) > 0
        ? [...new Set(options.extraLiveThreadIds)]
        : [],
    );
    return query(
      "Could not list members.",
      (options?.liveFirst === true
        ? sql<MemberDb>`WITH RECURSIVE keep(thread_id, parent_thread_id) AS (
            SELECT thread_id, parent_thread_id FROM fork_orch_members
              WHERE root_thread_id = ${rootThreadId}
                AND deleted_at IS NULL
                AND (
                  ended_at IS NULL
                  OR thread_id IN (SELECT value FROM json_each(${extraLiveJson}))
                )
            UNION
            SELECT p.thread_id, p.parent_thread_id FROM fork_orch_members p
              JOIN keep k ON p.thread_id = k.parent_thread_id
              WHERE p.root_thread_id = ${rootThreadId}
          )
          SELECT * FROM fork_orch_members
          WHERE root_thread_id = ${rootThreadId}
            AND (${options.includeDeleted === true ? 1 : 0} = 1 OR deleted_at IS NULL)
          ORDER BY thread_id IN (SELECT thread_id FROM keep) DESC, created_at DESC, thread_id
          LIMIT ${options.limit ?? 10_000}`
        : sql<MemberDb>`SELECT * FROM fork_orch_members
          WHERE root_thread_id = ${rootThreadId}
            AND (${options?.includeDeleted === true ? 1 : 0} = 1 OR deleted_at IS NULL)
          ORDER BY created_at DESC, thread_id
          LIMIT ${options?.limit ?? 10_000}`
      ).pipe(Effect.map((rows) => rows.map(toMember))),
    );
  };

  const membersOfEnabledRoots: OrchStore["Service"]["membersOfEnabledRoots"] = () =>
    query(
      "Could not list members of enabled roots.",
      sql<MemberDb>`SELECT m.* FROM fork_orch_members m
        JOIN fork_orch_modes o ON o.thread_id = m.root_thread_id
        WHERE o.enabled = 1 AND o.deleted_at IS NULL AND m.deleted_at IS NULL`.pipe(
        Effect.map((rows) => rows.map(toMember)),
      ),
    );

  const liveCandidateMembersOfEnabledRoots: OrchStore["Service"]["liveCandidateMembersOfEnabledRoots"] =
    () =>
      query(
        "Could not list live members.",
        sql<MemberDb>`SELECT m.* FROM fork_orch_members m
          JOIN fork_orch_modes o ON o.thread_id = m.root_thread_id
          WHERE o.enabled = 1 AND o.deleted_at IS NULL AND m.deleted_at IS NULL
            AND m.ended_at IS NULL`.pipe(Effect.map((rows) => rows.map(toMember))),
      );

  const bubbleCandidateParents: OrchStore["Service"]["bubbleCandidateParents"] = () =>
    query(
      "Could not list bubble candidates.",
      Effect.gen(function* () {
        const since = DateTime.formatIso(
          DateTime.subtract(yield* DateTime.now, { milliseconds: BUBBLE_RECENT_MS }),
        );
        const rows = yield* sql<{
          readonly parent_thread_id: string;
        }>`SELECT DISTINCT m.parent_thread_id FROM fork_orch_members m
          JOIN fork_orch_modes o ON o.thread_id = m.root_thread_id
          WHERE o.enabled = 1 AND o.deleted_at IS NULL AND m.deleted_at IS NULL
            AND (m.ended_at IS NULL OR m.ended_at >= ${since})`;
        return rows.map((row) => row.parent_thread_id);
      }),
    );

  const membersByParent: OrchStore["Service"]["membersByParent"] = (parentThreadId) =>
    query(
      "Could not list child members.",
      sql<MemberDb>`SELECT * FROM fork_orch_members
        WHERE parent_thread_id = ${parentThreadId} AND deleted_at IS NULL`.pipe(
        Effect.map((rows) => rows.map(toMember)),
      ),
    );

  const memberByTask: OrchStore["Service"]["memberByTask"] = (taskId) =>
    query(
      "Could not read the member by task.",
      sql<MemberDb>`SELECT * FROM fork_orch_members WHERE task_id = ${taskId} AND deleted_at IS NULL`.pipe(
        Effect.map((rows) => (rows[0] === undefined ? null : toMember(rows[0]))),
      ),
    );

  const memberByChildRun: OrchStore["Service"]["memberByChildRun"] = (childRunId) =>
    query(
      "Could not read the member by run.",
      sql<MemberDb>`SELECT * FROM fork_orch_members WHERE child_run_id = ${childRunId}`.pipe(
        Effect.map((rows) => (rows[0] === undefined ? null : toMember(rows[0]))),
      ),
    );

  const markEnded: OrchStore["Service"]["markEnded"] = (threadId, at, options) =>
    query(
      "Could not mark the member ended.",
      (options?.expectedTaskId !== undefined
        ? sql<{
            readonly thread_id: string;
          }>`UPDATE fork_orch_members SET ended_at = ${at}
            WHERE thread_id = ${threadId} AND ended_at IS NULL
              AND task_id IS ${options.expectedTaskId}
            RETURNING thread_id`
        : sql<{
            readonly thread_id: string;
          }>`UPDATE fork_orch_members SET ended_at = ${at}
            WHERE thread_id = ${threadId} AND ended_at IS NULL RETURNING thread_id`
      ).pipe(Effect.map((rows) => rows.length > 0)),
    );

  const softDeleteMember: OrchStore["Service"]["softDeleteMember"] = (threadId, at) =>
    query(
      "Could not delete the member.",
      Effect.gen(function* () {
        yield* sql`UPDATE fork_orch_members
          SET deleted_at = COALESCE(deleted_at, ${at}), ended_at = COALESCE(ended_at, ${at})
          WHERE thread_id = ${threadId}`;
        return yield* readMember(threadId);
      }),
    );

  const setMemberIdentity: OrchStore["Service"]["setMemberIdentity"] = (threadId, identity) =>
    query(
      "Could not record the member role.",
      sql`UPDATE fork_orch_members SET
          role_slug = COALESCE(role_slug, ${identity.roleSlug}),
          role_source = CASE WHEN role_slug IS NULL THEN ${identity.roleSource} ELSE role_source END,
          route_json = COALESCE(route_json, ${identity.routeJson}),
          review_subject = COALESCE(review_subject, ${identity.reviewSubject ?? null}),
          reservation_id = COALESCE(reservation_id, ${identity.reservationId})
        WHERE thread_id = ${threadId}`.pipe(Effect.asVoid),
    );

  const admits = Effect.fn("OrchStore.admits")(function* (
    rootThreadId: string,
    limit: number | null,
    cap: RoleCap | null | undefined,
  ) {
    if (limit !== null && (yield* countActive(rootThreadId, true)) >= limit) return "full" as const;
    if (cap != null && (yield* countRole(cap.slugs)) >= cap.limit) return "role_full" as const;
    return "ok" as const;
  });

  const findResourceHolder = Effect.fn("OrchStore.findResourceHolder")(function* (
    rootThreadId: string,
    resource: string,
    excludeReservationId: string | null,
  ) {
    const [reservation] = yield* sql<{ readonly child_thread_id: string | null }>`
      SELECT child_thread_id FROM fork_orch_reservations
      WHERE root_thread_id = ${rootThreadId} AND exclusive_resource = ${resource}
        AND state <> 'released' AND (${excludeReservationId} IS NULL OR id <> ${excludeReservationId})
      ORDER BY created_at LIMIT 1`;
    if (reservation !== undefined) {
      return { kind: "delegate", threadId: reservation.child_thread_id } satisfies ResourceHolder;
    }
    const [node] = yield* sql<{ readonly node_id: string; readonly thread_id: string | null }>`
      SELECT n.node_id, n.thread_id FROM fork_orch_plan_nodes n
      JOIN fork_orch_plans p ON p.plan_id = n.plan_id
      WHERE p.root_thread_id = ${rootThreadId} AND p.state = 'active'
        AND n.status = 'running' AND n.exclusive_resource = ${resource}
      ORDER BY n.sort_key LIMIT 1`;
    if (node !== undefined) {
      return {
        kind: "node",
        nodeId: node.node_id,
        threadId: node.thread_id,
      } satisfies ResourceHolder;
    }
    return null;
  });

  const isLiveResourceViolation = (error: SqlError): boolean => {
    if (error.reason._tag !== "UniqueViolation") return false;
    const raw = error.reason.cause;
    const text = `${error.reason.constraint ?? ""} ${raw instanceof Error ? raw.message : String(raw ?? "")}`;
    return text.includes("exclusive_resource");
  };

  const reserve: OrchStore["Service"]["reserve"] = (input, limit, cap) =>
    query(
      "Could not reserve a slot.",
      sql.withTransaction(
        Effect.gen(function* () {
          const [existing] = yield* sql<ReservationDb>`SELECT * FROM fork_orch_reservations
            WHERE kind = ${input.kind} AND request_key = ${input.requestKey}`;
          const terminal =
            existing?.kind !== "script_attempt" && existing?.release_reason === "terminal";
          if (existing !== undefined && (existing.state !== "released" || terminal)) {
            return { row: toReservation(existing), created: false } as const;
          }
          const rootThreadId = existing?.root_thread_id ?? input.rootThreadId;
          const resource = input.exclusiveResource ?? null;
          const heldBy = () =>
            resource === null
              ? Effect.succeed(null)
              : findResourceHolder(rootThreadId, resource, existing?.id ?? null);
          const holder = yield* heldBy();
          if (holder !== null) return { resourceHeld: holder } as const;
          const verdict = yield* admits(rootThreadId, limit, cap);
          if (verdict !== "ok") return verdict;
          const at = yield* now;
          const write =
            existing !== undefined
              ? sql`UPDATE fork_orch_reservations SET state = 'reserved', release_reason = NULL,
                  task_id = NULL, child_thread_id = ${input.childThreadId ?? null}, child_run_id = NULL,
                  role_slug = ${input.roleSlug ?? null}, role_source = ${input.roleSource ?? null},
                  route_json = ${input.routeJson ?? null}, exclusive_resource = ${resource},
                  lease_until = ${input.leaseUntil ?? null}, created_at = ${at}, updated_at = ${at}
                WHERE id = ${existing.id} AND state = 'released'`
              : sql`INSERT INTO fork_orch_reservations (
                  id, root_thread_id, parent_thread_id, kind, request_key, request_namespace,
                  client_request_id, environment_id, state, lease_until, role_slug, role_source,
                  route_json, review_subject, exclusive_resource, child_thread_id, created_at, updated_at
                ) VALUES (
                  ${input.id}, ${input.rootThreadId}, ${input.parentThreadId}, ${input.kind},
                  ${input.requestKey}, ${input.requestNamespace ?? null}, ${input.clientRequestId ?? null},
                  ${input.environmentId ?? null}, 'reserved', ${input.leaseUntil ?? null},
                  ${input.roleSlug ?? null}, ${input.roleSource ?? null}, ${input.routeJson ?? null},
                  ${input.reviewSubject ?? null}, ${resource}, ${input.childThreadId ?? null}, ${at}, ${at}
                )`;
          const raced = yield* write.pipe(
            Effect.as(null),
            Effect.catchIf(isLiveResourceViolation, (error) =>
              heldBy().pipe(
                Effect.filterOrFail(
                  (racer): racer is ResourceHolder => racer !== null,
                  () => error,
                ),
              ),
            ),
          );
          if (raced !== null) return { resourceHeld: raced } as const;
          return {
            row: (yield* readReservation(existing?.id ?? input.id))!,
            created: true,
          } as const;
        }),
      ),
    );

  const resourceHolder: OrchStore["Service"]["resourceHolder"] = (
    rootThreadId,
    resource,
    excludeReservationId,
  ) =>
    query(
      "Could not read the resource holder.",
      findResourceHolder(rootThreadId, resource, excludeReservationId ?? null),
    );

  const getReservation: OrchStore["Service"]["getReservation"] = (id) =>
    query("Could not read the reservation.", readReservation(id));

  const reservationByKey: OrchStore["Service"]["reservationByKey"] = (kind, requestKey) =>
    query(
      "Could not read the reservation.",
      sql<ReservationDb>`SELECT * FROM fork_orch_reservations
        WHERE kind = ${kind} AND request_key = ${requestKey}`.pipe(
        Effect.map((rows) => (rows[0] === undefined ? null : toReservation(rows[0]))),
      ),
    );

  const reservedRoleForChild: OrchStore["Service"]["reservedRoleForChild"] = (childThreadId) =>
    query(
      "Could not read the reservation.",
      sql<ReservationDb>`SELECT * FROM fork_orch_reservations
        WHERE child_thread_id = ${childThreadId} AND role_slug IS NOT NULL
          AND (release_reason IS NULL OR release_reason <> 'refused')
        ORDER BY updated_at DESC LIMIT 1`.pipe(
        Effect.map((rows) => (rows[0] === undefined ? null : toReservation(rows[0]))),
      ),
    );

  const reservedChildRoles: OrchStore["Service"]["reservedChildRoles"] = () =>
    query(
      "Could not read the reservations.",
      sql<{ readonly child_thread_id: string; readonly role_slug: string }>`
        SELECT child_thread_id, role_slug FROM fork_orch_reservations
        WHERE child_thread_id IS NOT NULL AND role_slug IS NOT NULL
          AND (release_reason IS NULL OR release_reason <> 'refused')
        ORDER BY updated_at`.pipe(
        Effect.map(
          (rows) =>
            new Map(
              rows.map((row) => [row.child_thread_id, row.role_slug] as const),
            ) as ReadonlyMap<string, string>,
        ),
      ),
    );

  const bindReservation: OrchStore["Service"]["bindReservation"] = (id, fields) =>
    query(
      "Could not bind the reservation.",
      Effect.gen(function* () {
        const at = yield* now;
        yield* sql`UPDATE fork_orch_reservations SET state = 'bound',
            task_id = COALESCE(${fields.taskId ?? null}, task_id),
            child_thread_id = COALESCE(${fields.childThreadId ?? null}, child_thread_id),
            child_run_id = COALESCE(${fields.childRunId ?? null}, child_run_id),
            lease_until = NULL, updated_at = ${at}
          WHERE id = ${id} AND state <> 'released'`;
        return yield* readReservation(id);
      }),
    );

  const releaseReservation: OrchStore["Service"]["releaseReservation"] = (id, reason) =>
    query(
      "Could not release the reservation.",
      Effect.gen(function* () {
        const at = yield* now;
        const rows = yield* sql<{
          readonly id: string;
        }>`UPDATE fork_orch_reservations SET state = 'released', release_reason = ${reason}, updated_at = ${at}
          WHERE id = ${id} AND state <> 'released' RETURNING id`;
        return rows.length > 0;
      }),
    );

  const abandonReservation: OrchStore["Service"]["abandonReservation"] = (id, createdAt) =>
    query(
      "Could not abandon the reservation.",
      Effect.gen(function* () {
        const at = yield* now;
        const rows = yield* sql<{
          readonly id: string;
        }>`UPDATE fork_orch_reservations SET state = 'released', release_reason = 'abandoned', updated_at = ${at}
          WHERE id = ${id} AND state = 'reserved' AND created_at = ${createdAt} RETURNING id`;
        return rows.length > 0;
      }),
    );

  const releaseByChild: OrchStore["Service"]["releaseByChild"] = (child, reason) =>
    query(
      "Could not release the reservation.",
      Effect.gen(function* () {
        const at = yield* now;
        const rows = yield* sql<{
          readonly id: string;
        }>`UPDATE fork_orch_reservations SET state = 'released', release_reason = ${reason}, updated_at = ${at}
          WHERE state <> 'released' AND (
            (${child.taskId ?? null} IS NOT NULL AND task_id = ${child.taskId ?? null})
            OR (${child.threadId ?? null} IS NOT NULL AND child_thread_id = ${child.threadId ?? null})
            OR (${child.runId ?? null} IS NOT NULL AND child_run_id = ${child.runId ?? null})
          ) RETURNING id`;
        return rows.length;
      }),
    );

  const liveReservations: OrchStore["Service"]["liveReservations"] = (rootThreadId) =>
    query(
      "Could not list reservations.",
      sql<ReservationDb>`SELECT * FROM fork_orch_reservations
        WHERE state <> 'released' AND (${rootThreadId ?? null} IS NULL OR root_thread_id = ${rootThreadId ?? null})
        ORDER BY created_at`.pipe(Effect.map((rows) => rows.map(toReservation))),
    );

  const expireLeases: OrchStore["Service"]["expireLeases"] = (nowIso) =>
    query(
      "Could not expire reservation leases.",
      sql<{
        readonly root_thread_id: string;
      }>`UPDATE fork_orch_reservations SET state = 'released', release_reason = 'lease_expired', updated_at = ${nowIso}
        WHERE state = 'reserved' AND kind = 'remote_delegate' AND lease_until IS NOT NULL AND lease_until <= ${nowIso}
        RETURNING root_thread_id`.pipe(
        Effect.map((rows) => [...new Set(rows.map((row) => row.root_thread_id))]),
      ),
    );

  const pruneReleased: OrchStore["Service"]["pruneReleased"] = (beforeIso) =>
    query(
      "Could not prune reservations.",
      sql<{
        readonly id: string;
      }>`DELETE FROM fork_orch_reservations WHERE state = 'released' AND updated_at < ${beforeIso} RETURNING id`.pipe(
        Effect.map((rows) => rows.length),
      ),
    );

  const pruneOrphanRoutes: OrchStore["Service"]["pruneOrphanRoutes"] = () =>
    query(
      "Could not prune request routes.",
      sql<{
        readonly origin_command_id: string;
      }>`DELETE FROM fork_orch_request_routes
        WHERE NOT EXISTS (SELECT 1 FROM fork_orch_reservations r WHERE r.id = active_reservation_id)
        RETURNING origin_command_id`.pipe(Effect.map((rows) => rows.length)),
    );

  const activeCount: OrchStore["Service"]["activeCount"] = (rootThreadId, options) =>
    query(
      "Could not count active agents.",
      countActive(rootThreadId, options?.treeCapped === true),
    );

  const getRoute: OrchStore["Service"]["getRoute"] = (originCommandId) =>
    query(
      "Could not read the request route.",
      sql<RouteDb>`SELECT * FROM fork_orch_request_routes WHERE origin_command_id = ${originCommandId}`.pipe(
        Effect.map((rows) => {
          const row = rows[0];
          return row === undefined
            ? null
            : {
                originCommandId: row.origin_command_id,
                rootThreadId: row.root_thread_id,
                activeAttempt: row.active_attempt,
                activeClientRequestId: row.active_client_request_id,
                activeCommandId: row.active_command_id,
                activeReservationId: row.active_reservation_id,
                targetJson: row.target_json,
                routeJson: row.route_json,
                state: row.state,
                failedJson: row.failed_json,
              };
        }),
      ),
    );

  const claimRoute: OrchStore["Service"]["claimRoute"] = (claim, refusedAttempt) =>
    query(
      "Could not claim the request route.",
      Effect.gen(function* () {
        const at = yield* now;
        const rows =
          refusedAttempt === null
            ? yield* sql<{
                readonly origin_command_id: string;
              }>`INSERT INTO fork_orch_request_routes (
                  origin_command_id, root_thread_id, active_attempt, active_client_request_id,
                  active_command_id, active_reservation_id, target_json, route_json, updated_at
                ) VALUES (
                  ${claim.originCommandId}, ${claim.rootThreadId}, ${claim.activeAttempt},
                  ${claim.activeClientRequestId}, ${claim.activeCommandId}, ${claim.activeReservationId},
                  ${claim.targetJson}, ${claim.routeJson}, ${at}
                ) ON CONFLICT (origin_command_id) DO NOTHING RETURNING origin_command_id`
            : yield* sql<{ readonly origin_command_id: string }>`UPDATE fork_orch_request_routes SET
                  active_attempt = ${claim.activeAttempt},
                  active_client_request_id = ${claim.activeClientRequestId},
                  active_command_id = ${claim.activeCommandId},
                  active_reservation_id = ${claim.activeReservationId},
                  target_json = ${claim.targetJson}, route_json = ${claim.routeJson},
                  state = 'dispatching', updated_at = ${at}
                WHERE origin_command_id = ${claim.originCommandId} AND state = 'refused'
                  AND active_attempt = ${refusedAttempt} AND ${claim.activeAttempt} = ${refusedAttempt} + 1
                RETURNING origin_command_id`;
        return rows.length > 0;
      }),
    );

  const releaseRefused = (originCommandId: string, at: string) =>
    sql<{
      readonly root_thread_id: string;
    }>`UPDATE fork_orch_reservations SET state = 'released', release_reason = 'refused', updated_at = ${at}
      WHERE state <> 'released' AND id = (SELECT active_reservation_id FROM fork_orch_request_routes
        WHERE origin_command_id = ${originCommandId} AND state = 'refused')
      RETURNING root_thread_id`.pipe(Effect.map((rows) => rows[0]?.root_thread_id ?? null));

  const refuseRoute: OrchStore["Service"]["refuseRoute"] = (originCommandId, attempt, failedJson) =>
    query(
      "Could not record the refused attempt.",
      sql.withTransaction(
        Effect.gen(function* () {
          const at = yield* now;
          const rows = yield* sql<{
            readonly origin_command_id: string;
          }>`UPDATE fork_orch_request_routes SET state = 'refused', failed_json = ${failedJson}, updated_at = ${at}
            WHERE origin_command_id = ${originCommandId} AND active_attempt = ${attempt} AND state = 'dispatching'
            RETURNING origin_command_id`;
          if (rows.length === 0) return false;
          yield* releaseRefused(originCommandId, at);
          return true;
        }),
      ),
    );

  const releaseRefusedReservation: OrchStore["Service"]["releaseRefusedReservation"] = (
    originCommandId,
  ) =>
    query(
      "Could not release the refused attempt.",
      Effect.flatMap(now, (at) => releaseRefused(originCommandId, at)),
    );

  const withRequestLock: OrchStore["Service"]["withRequestLock"] = (originCommandId, effect) =>
    withLock(`request\u0000${originCommandId}`, effect);

  const enqueueOutbox: OrchStore["Service"]["enqueueOutbox"] = (input) =>
    guard(
      "Could not queue the note.",
      Effect.flatMap(now, (at) => insertOutbox(input, at)),
    );

  const getOutbox: OrchStore["Service"]["getOutbox"] = (commandId) =>
    query("Could not read the note.", readOutbox(commandId));

  const pendingOutbox: OrchStore["Service"]["pendingOutbox"] = (nowIso, limit) =>
    query(
      "Could not list pending notes.",
      sql<OutboxDb>`SELECT * FROM fork_orch_outbox
        WHERE state = 'pending' AND next_at <= ${nowIso} ORDER BY next_at LIMIT ${limit}`.pipe(
        Effect.map((rows) => rows.map(toOutbox)),
      ),
    );

  const markOutbox: OrchStore["Service"]["markOutbox"] = (commandId, outcome) =>
    query(
      "Could not update the note.",
      sql.withTransaction(
        Effect.gen(function* () {
          const at = yield* now;
          const before = yield* readOutbox(commandId);
          if (before === null || before.state !== "pending") return before;
          if (outcome._tag === "Sent") {
            yield* sql`UPDATE fork_orch_outbox SET state = 'sent', delivery = ${outcome.delivery},
              last_error = NULL, attempts = attempts + 1, updated_at = ${at}
            WHERE command_id = ${commandId} AND state = 'pending'`;
          } else if (outcome._tag === "Failed") {
            yield* sql`UPDATE fork_orch_outbox SET last_error = ${outcome.error}, attempts = attempts + 1,
              next_at = ${outcome.nextAt}, updated_at = ${at}
            WHERE command_id = ${commandId} AND state = 'pending'`;
          } else {
            yield* sql`UPDATE fork_orch_outbox SET state = 'abandoned', last_error = ${outcome.reason},
              updated_at = ${at}
            WHERE command_id = ${commandId} AND state = 'pending'`;
            if (before.kind === "mode_enabled") {
              yield* sql`UPDATE fork_orch_promotions SET state = 'abandoned', updated_at = ${at}
                WHERE root_thread_id = ${before.threadId} AND state = 'notified'`;
            }
          }
          if (before.kind === "unpark") yield* bump(before.threadId);
          return yield* readOutbox(commandId);
        }),
      ),
    );

  const listRoles: OrchStore["Service"]["listRoles"] = () =>
    query(
      "Could not list roles.",
      sql<RoleDb>`SELECT * FROM fork_orch_roles ORDER BY sort_key, slug`.pipe(
        Effect.map((rows) => rows.map(toRole)),
      ),
    );

  const putRole: OrchStore["Service"]["putRole"] = (write, expectedRevision) =>
    guard(
      "Could not save the role.",
      sql.withTransaction(
        Effect.gen(function* () {
          const current = yield* readRole(write.slug);
          const revision = current?.revision ?? 0;
          if (revision !== expectedRevision) {
            return yield* new OrchStale({ currentRevision: revision });
          }
          const at = yield* now;
          if (current === null) {
            yield* sql`INSERT INTO fork_orch_roles (
                slug, label, kind, glyph, tint, inherits_from, upstream_role, chain_json,
                max_concurrent, pool_name, can_delegate, batch_completions, sort_key, revision, updated_at
              ) VALUES (
                ${write.slug}, ${write.label}, ${write.kind}, ${write.glyph}, ${write.tint},
                ${write.inheritsFrom}, ${write.upstreamRole}, ${write.chainJson},
                ${write.maxConcurrent}, ${write.poolName}, ${write.canDelegate ? 1 : 0}, ${write.batchCompletions ? 1 : 0},
                (SELECT COALESCE(max(sort_key), -1) + 1 FROM fork_orch_roles), 1, ${at}
              )`;
          } else {
            yield* sql`UPDATE fork_orch_roles SET label = ${write.label}, glyph = ${write.glyph},
                tint = ${write.tint}, inherits_from = ${write.inheritsFrom},
                upstream_role = ${write.upstreamRole}, chain_json = ${write.chainJson},
                max_concurrent = ${write.maxConcurrent}, pool_name = ${write.poolName},
                can_delegate = ${write.canDelegate ? 1 : 0}, batch_completions = ${write.batchCompletions ? 1 : 0},
                revision = revision + 1, updated_at = ${at}
              WHERE slug = ${write.slug}`;
          }
          return (yield* readRole(write.slug))!;
        }),
      ),
    );

  const deleteRole: OrchStore["Service"]["deleteRole"] = (slug) =>
    query(
      "Could not delete the role.",
      sql.withTransaction(
        Effect.gen(function* () {
          const rows = yield* sql<{
            readonly slug: string;
          }>`DELETE FROM fork_orch_roles WHERE slug = ${slug} AND kind = 'custom' RETURNING slug`;
          if (rows.length === 0) return false;
          yield* sql`DELETE FROM fork_orch_root_roles WHERE slug = ${slug}`;
          const at = yield* now;
          yield* sql`UPDATE fork_orch_role_guidelines SET text = '', revision = revision + 1, updated_at = ${at}
            WHERE slug = ${slug} AND text <> ''`;
          return true;
        }),
      ),
    );

  const reorderRoles: OrchStore["Service"]["reorderRoles"] = (slugs) =>
    query(
      "Could not reorder roles.",
      sql.withTransaction(
        Effect.gen(function* () {
          const order = slugList(slugs);
          yield* sql`UPDATE fork_orch_roles SET sort_key = COALESCE(
              (SELECT CAST(key AS INTEGER) FROM json_each(${order}) WHERE value = slug),
              ${slugs.length} + sort_key)`;
          const rows = yield* sql<{
            readonly slug: string;
          }>`SELECT slug FROM fork_orch_roles ORDER BY sort_key, slug`;
          for (const [index, row] of rows.entries()) {
            yield* sql`UPDATE fork_orch_roles SET sort_key = ${index} WHERE slug = ${row.slug}`;
          }
        }),
      ),
    );

  const listRootRoles: OrchStore["Service"]["listRootRoles"] = (rootThreadId) =>
    query(
      "Could not list role overrides.",
      sql<{
        readonly slug: string;
        readonly chain_json: string | null;
        readonly revision: number;
      }>`SELECT slug, chain_json, revision FROM fork_orch_root_roles
        WHERE root_thread_id = ${rootThreadId}`.pipe(
        Effect.map((rows) =>
          rows.map((row) => ({
            rootThreadId,
            slug: row.slug,
            chainJson: row.chain_json,
            revision: row.revision,
          })),
        ),
      ),
    );

  const putRootRole: OrchStore["Service"]["putRootRole"] = (
    rootThreadId,
    slug,
    chainJson,
    expectedRevision,
  ) =>
    guard(
      "Could not save the role override.",
      sql.withTransaction(
        Effect.gen(function* () {
          const current = yield* readRootRole(rootThreadId, slug);
          const revision = current?.revision ?? 0;
          if (revision !== expectedRevision) {
            return yield* new OrchStale({ currentRevision: revision });
          }
          if (chainJson === null && current === null) return null;
          const at = yield* now;
          yield* sql`INSERT INTO fork_orch_root_roles (root_thread_id, slug, chain_json, revision, updated_at)
            VALUES (${rootThreadId}, ${slug}, ${chainJson}, ${revision + 1}, ${at})
            ON CONFLICT (root_thread_id, slug) DO UPDATE SET chain_json = excluded.chain_json,
              revision = excluded.revision, updated_at = excluded.updated_at`;
          return yield* readRootRole(rootThreadId, slug);
        }),
      ),
    );

  const listRoleGuidelines: OrchStore["Service"]["listRoleGuidelines"] = (rootThreadId) =>
    query(
      "Could not list role guidelines.",
      sql<{
        readonly scope_kind: "global" | "root";
        readonly slug: string;
        readonly text: string;
        readonly revision: number;
        readonly updated_at: string;
      }>`SELECT scope_kind, slug, text, revision, updated_at FROM fork_orch_role_guidelines
        WHERE scope_kind = 'global' OR (scope_kind = 'root' AND root_thread_id = ${rootThreadId ?? ""})
        ORDER BY scope_kind, slug`.pipe(
        Effect.map((rows) =>
          rows.map((row) => ({
            layer: row.scope_kind,
            slug: row.slug,
            text: row.text,
            revision: row.revision,
            updatedAt: row.updated_at,
          })),
        ),
      ),
    );

  const putRoleGuideline: OrchStore["Service"]["putRoleGuideline"] = (
    rootThreadId,
    slug,
    text,
    expectedRevision,
  ) => {
    const layer = rootThreadId === null ? "global" : "root";
    const rootKey = rootThreadId ?? "";
    return guard(
      "Could not save the role guideline.",
      sql.withTransaction(
        Effect.gen(function* () {
          if (slug !== "*") {
            const [role] = yield* sql<{
              readonly slug: string;
            }>`SELECT slug FROM fork_orch_roles WHERE slug = ${slug}`;
            if (role === undefined) return yield* new OrchRoleMissing({ slug });
          }
          const [current] = yield* sql<{
            readonly text: string;
            readonly revision: number;
            readonly updated_at: string;
          }>`SELECT text, revision, updated_at FROM fork_orch_role_guidelines
            WHERE scope_kind = ${layer} AND root_thread_id = ${rootKey} AND slug = ${slug}`;
          const revision = current?.revision ?? 0;
          if (revision !== expectedRevision) {
            return yield* new OrchStale({ currentRevision: revision });
          }
          const next = text ?? "";
          if (next === "" && (current === undefined || current.text === "")) {
            return current === undefined
              ? null
              : { layer, slug, text: "", revision, updatedAt: current.updated_at };
          }
          const at = yield* now;
          yield* sql`INSERT INTO fork_orch_role_guidelines (scope_kind, root_thread_id, slug, text, revision, updated_at)
            VALUES (${layer}, ${rootKey}, ${slug}, ${next}, ${revision + 1}, ${at})
            ON CONFLICT (scope_kind, root_thread_id, slug) DO UPDATE SET text = excluded.text,
              revision = excluded.revision, updated_at = excluded.updated_at`;
          return { layer, slug, text: next, revision: revision + 1, updatedAt: at };
        }),
      ),
    );
  };

  const listCooldowns: OrchStore["Service"]["listCooldowns"] = (nowIso) =>
    query(
      "Could not list cooldowns.",
      sql<CooldownDb>`SELECT * FROM fork_orch_cooldowns WHERE until_at > ${nowIso}
        ORDER BY provider_instance_id, model`.pipe(Effect.map((rows) => rows.map(toCooldown))),
    );

  const putCooldown: OrchStore["Service"]["putCooldown"] = (row) =>
    query(
      "Could not save the cooldown.",
      Effect.gen(function* () {
        const rows = yield* sql<CooldownDb>`INSERT INTO fork_orch_cooldowns (
            provider_instance_id, model, reason, source_thread_id, detail, started_at, until_at
          ) VALUES (
            ${row.providerInstanceId}, ${row.model}, ${row.reason}, ${row.sourceThreadId},
            ${row.detail === null ? null : row.detail.slice(0, 300)}, ${row.startedAt}, ${row.untilAt}
          ) ON CONFLICT (provider_instance_id, model) DO UPDATE SET
            reason = CASE WHEN excluded.until_at >= until_at OR until_at <= excluded.started_at
              THEN excluded.reason ELSE reason END,
            source_thread_id = CASE WHEN excluded.until_at >= until_at OR until_at <= excluded.started_at
              THEN excluded.source_thread_id ELSE source_thread_id END,
            detail = CASE WHEN excluded.until_at >= until_at OR until_at <= excluded.started_at
              THEN excluded.detail ELSE detail END,
            started_at = CASE WHEN until_at <= excluded.started_at THEN excluded.started_at ELSE started_at END,
            until_at = CASE WHEN until_at <= excluded.started_at THEN excluded.until_at
              ELSE max(until_at, excluded.until_at) END
          RETURNING *`;
        return toCooldown(rows[0]!);
      }),
    );

  const deleteCooldown: OrchStore["Service"]["deleteCooldown"] = (providerInstanceId, model) =>
    query(
      "Could not clear the cooldown.",
      sql<{ readonly model: string }>`DELETE FROM fork_orch_cooldowns
        WHERE provider_instance_id = ${providerInstanceId} AND model = ${model} RETURNING model`.pipe(
        Effect.map((rows) => rows.length > 0),
      ),
    );

  const pruneCooldowns: OrchStore["Service"]["pruneCooldowns"] = (nowIso) =>
    query(
      "Could not prune cooldowns.",
      sql<{ readonly model: string }>`DELETE FROM fork_orch_cooldowns WHERE until_at <= ${nowIso}
        RETURNING model`.pipe(Effect.map((rows) => rows.length)),
    );

  const getAChatBinding: OrchStore["Service"]["getAChatBinding"] = (rootThreadId) =>
    query("Could not read the a-chat binding.", readAChatBinding(rootThreadId));

  const listAChatBindings: OrchStore["Service"]["listAChatBindings"] = () =>
    query(
      "Could not list a-chat bindings.",
      sql<AChatBindingDb>`SELECT * FROM fork_orch_achat_bindings ORDER BY root_thread_id`.pipe(
        Effect.map((rows) => rows.map(toAChatBinding)),
      ),
    );

  const putAChatBinding: OrchStore["Service"]["putAChatBinding"] = (input) =>
    withThreadLock(
      input.rootThreadId,
      guard(
        "Could not save the a-chat binding.",
        sql.withTransaction(
          Effect.gen(function* () {
            if (input.requireEnabledMode === true) {
              const mode = yield* readMode(input.rootThreadId);
              if (mode?.enabled !== true || mode.deletedAt !== null) {
                return yield* new OrchModeDisabled({
                  message: "That thread is not in an orchestration.",
                });
              }
            }
            const existing = yield* readAChatBinding(input.rootThreadId);
            const currentRevision = existing?.revision ?? 0;
            if (input.expectedRevision !== currentRevision) {
              return yield* new OrchStale({ currentRevision });
            }
            if (input.listenerEnabled) {
              const [other] = yield* sql<{
                readonly root_thread_id: string;
              }>`SELECT root_thread_id FROM fork_orch_achat_bindings
                WHERE identity = ${input.identity} AND listener_enabled = 1
                  AND root_thread_id <> ${input.rootThreadId}`;
              if (other !== undefined) {
                return yield* new OrchConflict({
                  message: `${input.identity} already has a listener on another thread.`,
                  rootThreadId: other.root_thread_id,
                });
              }
            }
            const at = yield* now;
            const revision = yield* nextAChatRevision(input.rootThreadId, existing);
            const boundAt =
              existing !== null && existing.identity === input.identity ? existing.boundAt : at;
            yield* sql`INSERT INTO fork_orch_achat_bindings (
                root_thread_id, identity, listener_enabled, storage_hosts, bound_by_session, bound_at, revision
              ) VALUES (
                ${input.rootThreadId}, ${input.identity}, ${input.listenerEnabled ? 1 : 0},
                ${slugList(input.storageHosts)}, ${input.boundBySession}, ${boundAt}, ${revision}
              ) ON CONFLICT (root_thread_id) DO UPDATE SET
                identity = excluded.identity, listener_enabled = excluded.listener_enabled,
                storage_hosts = excluded.storage_hosts, bound_by_session = excluded.bound_by_session,
                bound_at = excluded.bound_at, revision = excluded.revision`;
            yield* abandonAChat(input.rootThreadId, ACHAT_BINDING_CHANGED, at);
            const row = (yield* readAChatBinding(input.rootThreadId))!;
            yield* sql.afterCommit(
              Effect.sync(() =>
                setBoundRoot(row.rootThreadId, { identity: row.identity, revision: row.revision }),
              ),
            );
            return row;
          }),
        ),
      ),
    );

  const deleteAChatBinding: OrchStore["Service"]["deleteAChatBinding"] = (
    rootThreadId,
    expectedRevision,
    reason = ACHAT_BINDING_CHANGED,
    onlyIfDeleted = false,
  ) =>
    withThreadLock(
      rootThreadId,
      guard(
        "Could not remove the a-chat binding.",
        sql.withTransaction(
          Effect.gen(function* () {
            const existing = yield* readAChatBinding(rootThreadId);
            const currentRevision = existing?.revision ?? 0;
            if (onlyIfDeleted) {
              const mode = yield* readMode(rootThreadId);
              if (mode !== null && mode.deletedAt === null) {
                return { removed: false, revision: currentRevision };
              }
            }
            if (expectedRevision !== null && expectedRevision !== currentRevision) {
              return yield* new OrchStale({ currentRevision });
            }
            const at = yield* now;
            yield* abandonAChat(rootThreadId, reason, at);
            if (existing === null) return { removed: false, revision: currentRevision };
            const revision = yield* nextAChatRevision(rootThreadId, existing);
            yield* sql`DELETE FROM fork_orch_achat_bindings WHERE root_thread_id = ${rootThreadId}`;
            yield* sql.afterCommit(Effect.sync(() => deleteBoundRoot(rootThreadId)));
            return { removed: true, revision };
          }),
        ),
      ),
    );

  const disableAChatListener: OrchStore["Service"]["disableAChatListener"] = (
    rootThreadId,
    reason,
    expected,
  ) =>
    withThreadLock(
      rootThreadId,
      query(
        "Could not switch the a-chat listener off.",
        sql.withTransaction(
          Effect.gen(function* () {
            const existing = yield* readAChatBinding(rootThreadId);
            if (
              existing === null ||
              !existing.listenerEnabled ||
              (expected !== undefined &&
                (existing.identity !== expected.identity ||
                  existing.revision !== expected.revision))
            ) {
              return expected === undefined ? existing : null;
            }
            const at = yield* now;
            const revision = yield* nextAChatRevision(rootThreadId, existing);
            yield* sql`UPDATE fork_orch_achat_bindings SET listener_enabled = 0, revision = ${revision}
              WHERE root_thread_id = ${rootThreadId}`;
            yield* abandonAChat(rootThreadId, reason, at);
            yield* sql.afterCommit(
              Effect.sync(() =>
                setBoundRoot(rootThreadId, { identity: existing.identity, revision }),
              ),
            );
            return { ...existing, listenerEnabled: false, revision };
          }),
        ),
      ),
    );

  const abandonPendingAChatOutbox: OrchStore["Service"]["abandonPendingAChatOutbox"] = (
    rootThreadId,
    reason,
  ) =>
    query(
      "Could not abandon the a-chat notes.",
      Effect.flatMap(now, (at) => abandonAChat(rootThreadId, reason, at)),
    );

  const getAChatCursor: OrchStore["Service"]["getAChatCursor"] = (identity) =>
    query(
      "Could not read the a-chat cursor.",
      sql<{
        readonly identity: string;
        readonly api: string;
        readonly after: string;
        readonly updated_at: string;
      }>`SELECT * FROM fork_orch_achat_cursors WHERE identity = ${identity}`.pipe(
        Effect.map((rows) =>
          rows[0] === undefined
            ? null
            : {
                identity: rows[0].identity,
                api: rows[0].api,
                after: rows[0].after,
                updatedAt: rows[0].updated_at,
              },
        ),
      ),
    );

  const withSortedThreadLocks = <A, E, R>(
    threadIds: ReadonlyArray<string>,
    effect: Effect.Effect<A, E, R>,
  ): Effect.Effect<A, E, R> => {
    const unique = [...new Set(threadIds)].toSorted();
    return unique.reduceRight((acc, id) => withThreadLock(id, acc), effect);
  };

  const commitAChatPage: OrchStore["Service"]["commitAChatPage"] = (input) => {
    const extra = input.extraOutbox ?? [];
    const lockIds = [
      input.rootThreadId,
      ...extra.map((item) => item.targetRootThreadId),
      ...(input.lockRootThreadIds ?? []),
    ];
    return withSortedThreadLocks(
      lockIds,
      guard(
        "Could not commit the a-chat page.",
        sql.withTransaction(
          Effect.gen(function* () {
            const binding = yield* readAChatBinding(input.rootThreadId);
            const mode = yield* readMode(input.rootThreadId);
            if (
              binding === null ||
              binding.revision !== input.expectedBindingRevision ||
              binding.identity !== input.identity ||
              !binding.listenerEnabled ||
              mode?.enabled !== true
            ) {
              return { committed: false, reason: "binding_changed" } as const;
            }
            const ids = [...new Set(input.messageIds)];
            const seen = yield* sql<{
              readonly message_id: string;
            }>`SELECT message_id FROM fork_orch_achat_seen WHERE identity = ${input.identity}
              AND message_id IN (SELECT value FROM json_each(${slugList(ids)}))`;
            const known = new Set(seen.map((row) => row.message_id));
            const fresh = ids.filter((id) => !known.has(id));
            const built =
              input.buildOutbox === undefined || fresh.length === 0
                ? { batchId: input.batchId, outbox: input.outbox, extraOutbox: extra }
                : input.buildOutbox(new Set(fresh));
            const at = yield* now;
            for (const id of fresh) {
              yield* sql`INSERT INTO fork_orch_achat_seen (identity, message_id, batch_id, seen_at)
                VALUES (${input.identity}, ${id}, ${built.batchId}, ${at})`;
            }
            yield* sql`INSERT INTO fork_orch_achat_cursors (identity, api, after, updated_at)
              VALUES (${input.identity}, ${input.api}, ${input.nextCursor}, ${at})
              ON CONFLICT (identity) DO UPDATE SET api = excluded.api, after = excluded.after,
                updated_at = excluded.updated_at`;
            const outboxRow =
              built.outbox === null || fresh.length === 0
                ? null
                : yield* insertOutbox(
                    {
                      ...built.outbox,
                      kind: "achat",
                      threadId: input.rootThreadId,
                      bindingRevision: input.expectedBindingRevision,
                    },
                    at,
                  );
            const extraOutboxRows: Array<OutboxRow> = [];
            if (fresh.length > 0) {
              for (const item of built.extraOutbox) {
                const targetBinding = yield* readAChatBinding(item.targetRootThreadId);
                const targetMode = yield* readMode(item.targetRootThreadId);
                const targetOk =
                  targetBinding !== null &&
                  targetBinding.identity === input.identity &&
                  targetBinding.revision === item.targetBindingRevision &&
                  targetMode?.enabled === true;
                const row = yield* insertOutbox(
                  targetOk
                    ? {
                        ...item.outbox,
                        kind: "achat",
                        threadId: item.targetRootThreadId,
                        bindingRevision: targetBinding.revision,
                        subjectId: "reply_affinity",
                      }
                    : {
                        ...item.outbox,
                        kind: "achat",
                        threadId: input.rootThreadId,
                        bindingRevision: input.expectedBindingRevision,
                      },
                  at,
                );
                extraOutboxRows.push(row);
              }
            }
            return { committed: true, outboxRow, extraOutboxRows, freshMessageIds: fresh } as const;
          }),
        ),
      ),
    );
  };

  const pruneAChatSeen: OrchStore["Service"]["pruneAChatSeen"] = (olderThanIso) =>
    query(
      "Could not prune seen a-chat messages.",
      sql<{
        readonly message_id: string;
      }>`DELETE FROM fork_orch_achat_seen WHERE seen_at < ${olderThanIso} RETURNING message_id`.pipe(
        Effect.map((rows) => rows.length),
      ),
    );

  const recordAChatSent: OrchStore["Service"]["recordAChatSent"] = (
    identity,
    messageId,
    rootThreadId,
  ) =>
    query(
      "Could not record the sent a-chat message.",
      Effect.flatMap(
        now,
        (at) => sql`INSERT INTO fork_orch_achat_sent (identity, message_id, root_thread_id, sent_at)
          VALUES (${identity}, ${messageId}, ${rootThreadId}, ${at})
          ON CONFLICT (identity, message_id) DO UPDATE SET root_thread_id = excluded.root_thread_id,
            sent_at = excluded.sent_at`,
      ).pipe(Effect.asVoid),
    );

  const lookupAChatSentRoot: OrchStore["Service"]["lookupAChatSentRoot"] = (identity, messageId) =>
    query(
      "Could not read the sent a-chat message.",
      sql<{
        readonly root_thread_id: string;
      }>`SELECT root_thread_id FROM fork_orch_achat_sent
        WHERE identity = ${identity} AND message_id = ${messageId}`.pipe(
        Effect.map((rows) => rows[0]?.root_thread_id ?? null),
      ),
    );

  const pruneAChatSent: OrchStore["Service"]["pruneAChatSent"] = (olderThanIso) =>
    query(
      "Could not prune sent a-chat messages.",
      sql<{
        readonly message_id: string;
      }>`DELETE FROM fork_orch_achat_sent WHERE sent_at < ${olderThanIso} RETURNING message_id`.pipe(
        Effect.map((rows) => rows.length),
      ),
    );

  const todos = makeTodoQueries({ sql, now, bump, query, toOutbox });
  const plans = makePlanQueries({
    sql,
    now,
    query,
    guard,
    makeError: (message, cause) =>
      new OrchStoreError({ message, ...(cause === undefined ? {} : { cause }) }),
  });
  const abandonPendingPlanDecisionOutbox: OrchStore["Service"]["abandonPendingPlanDecisionOutbox"] =
    (planId, reason, decisionId) => plans.abandonDecisionOutbox(planId, reason, decisionId);

  return OrchStore.of({
    todos,
    plans,
    questions,
    withTodoLock,
    withPlanLock,
    getMeta,
    setMeta,
    metaWithPrefix,
    metaMany,
    deleteMeta,
    transaction,
    withThreadLock,
    withRootLock,
    threadRevision,
    getMode,
    listModes,
    putMode,
    putModeWithPromotion,
    getPromotion,
    listStoppingPromotions,
    listPendingPassivePromotions,
    savePromotionSnapshot,
    markPromotionPendingPassive,
    markPromotionDelivered,
    markPromotionAbandoned,
    notifyPromotion,
    deleteRoot,
    upsertMember,
    getMember,
    membersOfRoot,
    membersOfEnabledRoots,
    liveCandidateMembersOfEnabledRoots,
    bubbleCandidateParents,
    membersByParent,
    memberByTask,
    memberByChildRun,
    markEnded,
    softDeleteMember,
    setMemberIdentity,
    reserve,
    resourceHolder,
    getReservation,
    reservationByKey,
    reservedRoleForChild,
    reservedChildRoles,
    bindReservation,
    releaseReservation,
    abandonReservation,
    releaseByChild,
    liveReservations,
    expireLeases,
    pruneReleased,
    pruneOrphanRoutes,
    activeCount,
    getRoute,
    claimRoute,
    refuseRoute,
    releaseRefusedReservation,
    withRequestLock,
    enqueueOutbox,
    getOutbox,
    pendingOutbox,
    markOutbox,
    listRoles,
    putRole,
    deleteRole,
    reorderRoles,
    listRootRoles,
    putRootRole,
    listRoleGuidelines,
    putRoleGuideline,
    listCooldowns,
    putCooldown,
    deleteCooldown,
    pruneCooldowns,
    getAChatBinding,
    listAChatBindings,
    putAChatBinding,
    deleteAChatBinding,
    disableAChatListener,
    abandonPendingAChatOutbox,
    abandonPendingPlanDecisionOutbox,
    getAChatCursor,
    commitAChatPage,
    pruneAChatSeen,
    recordAChatSent,
    lookupAChatSentRoot,
    pruneAChatSent,
  });
});

export const layerFromSql = (options: StoreOptions = {}) => Layer.effect(OrchStore, make(options));

export const layerFile = (filename: string, options: StoreOptions = {}) =>
  layerFromSql(options).pipe(
    Layer.provide(
      NodeSqliteClient.layer({ filename, spanAttributes: { "db.name": "orchestration" } }),
    ),
  );

export const layerMemory = layerFile(":memory:");

const orchestrationDbPath = (stateDir: string, path: Path.Path) =>
  path.join(stateDir, "fork", "orchestration.sqlite");

/** One constant, so the MCP layer, the routes and the daemons share one store and one connection. */
export const storeLayer = Layer.unwrap(
  Effect.gen(function* () {
    const config = yield* ServerConfig.ServerConfig;
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    yield* fileSystem.makeDirectory(path.join(config.stateDir, "fork"), { recursive: true });
    return layerFile(orchestrationDbPath(config.stateDir, path), {
      legacyFronts: { path: path.join(config.stateDir, "fork", "fronts.sqlite"), fileSystem },
    });
  }),
).pipe(Layer.orDie);
