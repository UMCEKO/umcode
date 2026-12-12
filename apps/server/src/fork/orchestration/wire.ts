import {
  NodeId,
  OrchestratorMcpClientRequestId,
  OrchestratorMcpThreadSendInput,
  ThreadId,
  TrimmedNonEmptyString,
} from "@t3tools/contracts";
import * as Schema from "effect/Schema";
import * as Struct from "effect/Struct";

import { DecisionPrerequisite, PlanConflictReason, PlanNodeId, PlanView } from "./planWire.ts";
import { ROLE_GLYPH_KEYS, ROLE_TINT_KEYS } from "./roles/catalog.ts";

export const ORCH_API_VERSION = 1;
export const ORCH_ROUTE = "/api/fork/orchestration";
export const MODES_MEMBER_LIMIT = 2000;
export const TREE_NODE_LIMIT = 200;
export const MAX_DEPTH_DEFAULT = 3;
export const MAX_ACTIVE_DEFAULT = 24;
export const QUIET_AFTER_DEFAULT_MS = 540_000;

export const RoleGlyphKeySchema = Schema.Literals(ROLE_GLYPH_KEYS);
export const RoleTintKeySchema = Schema.Literals(ROLE_TINT_KEYS);

export const RoleView = Schema.Struct({
  slug: Schema.String,
  label: Schema.String,
  kind: Schema.Literals(["core", "preset", "custom"]),
  glyph: RoleGlyphKeySchema,
  tint: RoleTintKeySchema,
});
export type RoleView = typeof RoleView.Type;

export const AChatListenerState = Schema.Literals(["off", "on", "blocked"]);
export type AChatListenerState = typeof AChatListenerState.Type;

export const Summary = Schema.Struct({
  active: Schema.Int,
  activeScripts: Schema.Int,
  holds: Schema.optionalKey(Schema.Int),
  listener: Schema.optionalKey(AChatListenerState),
});
export type Summary = typeof Summary.Type;

export const AChatBindingInfo = Schema.Struct({
  identity: Schema.String,
  api: Schema.NullOr(Schema.String),
  listenerEnabled: Schema.Boolean,
  listenerState: AChatListenerState,
  blockedDetail: Schema.NullOr(Schema.String),
  storageHosts: Schema.Array(Schema.String),
  revision: Schema.Int,
  boundAt: Schema.String,
});
export type AChatBindingInfo = typeof AChatBindingInfo.Type;

export const PutAChatBindingRequest = Schema.Struct({
  identity: Schema.NullOr(Schema.String),
  listenerEnabled: Schema.Boolean,
  storageHosts: Schema.Array(Schema.String),
  expectedRevision: Schema.Int,
});
export type PutAChatBindingRequest = typeof PutAChatBindingRequest.Type;

export const PutAChatBindingResponse = Schema.Struct({
  version: Schema.Literal(ORCH_API_VERSION),
  achat: Schema.NullOr(AChatBindingInfo),
  revision: Schema.Int,
});
export type PutAChatBindingResponse = typeof PutAChatBindingResponse.Type;

export const TODO_OPEN_LIMIT = 200;
const TODO_CHECKLIST_LIMIT = 20;
export const TODO_CHECKLIST_TEXT_LIMIT = 200;
export const TODO_JOURNAL_LIMIT = 5;
export const TODO_ID_PATTERN = /^[a-z0-9][a-z0-9-]{0,47}$/;

export const TodoId = Schema.String.check(Schema.isPattern(TODO_ID_PATTERN));
export const TodoStatus = Schema.Literals(["pending", "in_progress", "done", "dropped"]);
export type TodoStatus = typeof TodoStatus.Type;
export const TodoFrontState = Schema.Literals(["parked", "needs_owner"]);
export type TodoFrontState = typeof TodoFrontState.Type;
const TodoActor = Schema.Literals(["agent", "owner", "system"]);
export type TodoActor = typeof TodoActor.Type;

export const TodoChecklistItem = Schema.Struct({
  id: Schema.String,
  text: Schema.String,
  done: Schema.Boolean,
});
export type TodoChecklistItem = typeof TodoChecklistItem.Type;

export const TodoJournalEntry = Schema.Struct({
  at: Schema.String,
  by: TodoActor,
  text: Schema.String,
});
export type TodoJournalEntry = typeof TodoJournalEntry.Type;

export const TodoFront = Schema.Struct({
  state: TodoFrontState,
  why: Schema.String,
  unparkCondition: Schema.String,
});
export type TodoFront = typeof TodoFront.Type;

export const TodoItem = Schema.Struct({
  threadId: ThreadId,
  id: TodoId,
  title: Schema.String,
  status: TodoStatus,
  front: Schema.NullOr(TodoFront),
  doneCondition: Schema.NullOr(Schema.String),
  ref: Schema.NullOr(Schema.String),
  ownerThreadId: Schema.NullOr(ThreadId),
  originThreadId: ThreadId,
  checklist: Schema.Array(TodoChecklistItem),
  journal: Schema.Array(TodoJournalEntry),
  sortKey: Schema.Int,
  revision: Schema.Int,
  createdAt: Schema.String,
  updatedAt: Schema.String,
  closedAt: Schema.NullOr(Schema.String),
  closedBy: Schema.NullOr(TodoActor),
  handedUpFrom: Schema.NullOr(ThreadId),
  needsRecheck: Schema.optionalKey(Schema.Literal(true)),
});
export type TodoItem = typeof TodoItem.Type;

export const FlagKind = Schema.Literals(["silent_exit", "quiet", "needs_recheck", "worker_bloat"]);
export type FlagKind = typeof FlagKind.Type;

export const TreeFlag = Schema.Struct({
  kind: FlagKind,
  sinceMs: Schema.optionalKey(Schema.Number),
  bgUnknown: Schema.optionalKey(Schema.Literal(true)),
  tokens: Schema.optionalKey(Schema.Int),
  items: Schema.optionalKey(Schema.Int),
});
export type TreeFlag = typeof TreeFlag.Type;

export const FlagView = Schema.Struct({
  threadId: ThreadId,
  kind: FlagKind,
  episode: Schema.String,
  detail: Schema.Struct({
    sinceMs: Schema.optionalKey(Schema.Number),
    bgUnknown: Schema.optionalKey(Schema.Literal(true)),
    count: Schema.optionalKey(Schema.Int),
    todoId: Schema.optionalKey(Schema.String),
    message: Schema.optionalKey(Schema.String),
    tokens: Schema.optionalKey(Schema.Int),
    items: Schema.optionalKey(Schema.Int),
  }),
  raisedAt: Schema.String,
});
export type FlagView = typeof FlagView.Type;

const HOLD_KINDS = [
  "descendant_working",
  "script_run",
  "background_task",
  "remote_delegate",
  "pending_request",
  "watched_pr",
  "todo",
  "front",
  "script_paused",
  "script_held",
  "flag",
  "plan_decision",
] as const;
export const HoldKind = Schema.Literals(HOLD_KINDS);
export type HoldKind = typeof HoldKind.Type;

export const HoldItem = Schema.Struct({
  id: Schema.String,
  section: Schema.Literals(["running", "waiting"]),
  kind: HoldKind,
  title: Schema.String,
  detail: Schema.NullOr(Schema.String),
  threadId: Schema.NullOr(ThreadId),
  scriptRunId: Schema.optionalKey(Schema.String),
  url: Schema.optionalKey(Schema.String),
  todoId: Schema.optionalKey(Schema.String),
  planDecisionId: Schema.optionalKey(Schema.String),
  flagKind: Schema.optionalKey(FlagKind),
  flagEpisode: Schema.optionalKey(Schema.String),
  needsRecheck: Schema.optionalKey(Schema.Literal(true)),
});
export type HoldItem = typeof HoldItem.Type;

export const HoldsView = Schema.Struct({
  total: Schema.Int,
  running: Schema.Array(HoldItem),
  waiting: Schema.Array(HoldItem),
});
export type HoldsView = typeof HoldsView.Type;

export const TodoActionRequest = Schema.Struct({
  action: Schema.Literals(["unpark", "retire", "reopen", "done"]),
  expectedRevision: Schema.Int,
  notify: Schema.optionalKey(Schema.Boolean),
});
export type TodoActionRequest = typeof TodoActionRequest.Type;

export const NotifyStatus = Schema.Struct({
  state: Schema.Literals(["pending", "sent", "abandoned"]),
  delivery: Schema.optionalKey(Schema.Literals(["started", "queued", "steered", "restarted"])),
  error: Schema.optionalKey(Schema.String),
});
export type NotifyStatus = typeof NotifyStatus.Type;

export const TodoActionResponse = Schema.Struct({
  version: Schema.Literal(ORCH_API_VERSION),
  todo: TodoItem,
  replayed: Schema.Boolean,
  notify: Schema.optionalKey(NotifyStatus),
});
export type TodoActionResponse = typeof TodoActionResponse.Type;

export const UndeliveredUnpark = Schema.Struct({
  threadId: ThreadId,
  todoId: TodoId,
  title: Schema.String,
  fromRevision: Schema.Int,
  attempts: Schema.Int,
  error: Schema.NullOr(Schema.String),
});
export type UndeliveredUnpark = typeof UndeliveredUnpark.Type;

export const FlagDismissResponse = Schema.Struct({
  version: Schema.Literal(ORCH_API_VERSION),
  dismissed: Schema.Boolean,
});
export type FlagDismissResponse = typeof FlagDismissResponse.Type;

const todoText = (max: number) => TrimmedNonEmptyString.check(Schema.isMaxLength(max));

const todoChecklistText = Schema.String.check(Schema.isMaxLength(TODO_CHECKLIST_TEXT_LIMIT)).pipe(
  Schema.decodeTo(TrimmedNonEmptyString.check(Schema.isMaxLength(TODO_CHECKLIST_TEXT_LIMIT))),
);

export const TodosToolInput = Schema.Struct({
  action: Schema.Literals(["list", "upsert", "status", "front", "assign", "log"]),
  id: Schema.optionalKey(TodoId),
  title: Schema.optionalKey(todoText(120)),
  doneCondition: Schema.optionalKey(Schema.NullOr(todoText(300))),
  ref: Schema.optionalKey(Schema.NullOr(todoText(300))),
  checklist: Schema.optionalKey(
    Schema.Array(
      Schema.Struct({
        id: Schema.optionalKey(Schema.String.check(Schema.isMaxLength(48))),
        text: todoChecklistText,
        done: Schema.Boolean,
      }),
    ).check(Schema.isMaxLength(TODO_CHECKLIST_LIMIT)),
  ),
  status: Schema.optionalKey(TodoStatus),
  front: Schema.optionalKey(
    Schema.NullOr(
      Schema.Struct({ state: TodoFrontState, why: todoText(500), unparkCondition: todoText(300) }),
    ),
  ),
  owner: Schema.optionalKey(
    Schema.NullOr(
      Schema.Struct({ taskId: Schema.optionalKey(NodeId), threadId: Schema.optionalKey(ThreadId) }),
    ),
  ),
  line: Schema.optionalKey(todoText(300)),
  threadId: Schema.optionalKey(ThreadId),
});
export type TodosToolInput = typeof TodosToolInput.Type;

export const TodoOpenCount = Schema.Struct({
  total: Schema.Int,
  runningDelegates: Schema.Int,
  watchedPullRequests: Schema.Int,
  parked: Schema.Int,
  needsOwner: Schema.Int,
  pending: Schema.Int,
  inProgress: Schema.Int,
});
export type TodoOpenCount = typeof TodoOpenCount.Type;

export const TodosToolResult = Schema.Struct({
  items: Schema.optionalKey(Schema.Array(TodoItem)),
  open: TodoOpenCount,
  changed: Schema.optionalKey(TodoItem),
});
export type TodosToolResult = typeof TodosToolResult.Type;

export const MemberKind = Schema.Literals(["root", "subagent", "script_worker"]);

export const ModeView = Schema.Struct({
  threadId: ThreadId,
  enabled: Schema.Boolean,
  maxDepth: Schema.Int,
  maxActive: Schema.Int,
  scriptsForLeads: Schema.Boolean,
  unassignedCanDelegate: Schema.Boolean,
  requireReviewedPlan: Schema.Boolean,
  quietAfterMs: Schema.Int,
  source: Schema.Literals(["owner", "migration"]),
  revision: Schema.Int,
});
export type ModeView = typeof ModeView.Type;

export const ModesResponse = Schema.Struct({
  version: Schema.Literal(ORCH_API_VERSION),
  roots: Schema.Array(
    Schema.Struct({
      threadId: ThreadId,
      maxDepth: Schema.Int,
      maxActive: Schema.Int,
      revision: Schema.Int,
      summary: Summary,
    }),
  ),
  members: Schema.Array(
    Schema.Struct({
      threadId: ThreadId,
      rootThreadId: ThreadId,
      roleSlug: Schema.NullOr(Schema.String),
    }),
  ),
  roles: Schema.Array(RoleView),
  truncated: Schema.Boolean,
});
export type ModesResponse = typeof ModesResponse.Type;

export const MemberResponse = Schema.Struct({
  version: Schema.Literal(ORCH_API_VERSION),
  threadId: ThreadId,
  rootThreadId: ThreadId,
  depth: Schema.Int,
  kind: MemberKind,
  role: Schema.NullOr(RoleView),
});
export type MemberResponse = typeof MemberResponse.Type;

export const SetModeRequest = Schema.Struct({
  enabled: Schema.Boolean,
  expectedRevision: Schema.Int,
  maxDepth: Schema.optionalKey(Schema.Int.check(Schema.isBetween({ minimum: 1, maximum: 4 }))),
  maxActive: Schema.optionalKey(Schema.Int.check(Schema.isBetween({ minimum: 1, maximum: 64 }))),
  quietAfterMs: Schema.optionalKey(
    Schema.Int.check(Schema.isBetween({ minimum: 300_000, maximum: 1_800_000 })),
  ),
  scriptsForLeads: Schema.optionalKey(Schema.Boolean),
  unassignedCanDelegate: Schema.optionalKey(Schema.Boolean),
  requireReviewedPlan: Schema.optionalKey(Schema.Boolean),
});
export type SetModeRequest = typeof SetModeRequest.Type;

export const PromotionState = Schema.Literals([
  "stopping",
  "notified",
  "pending_passive",
  "delivered",
  "abandoned",
]);
export type PromotionState = typeof PromotionState.Type;

export const PromotionView = Schema.Struct({
  state: PromotionState,
  updatedAt: Schema.String,
});
export type PromotionView = typeof PromotionView.Type;

export const ModeResponse = Schema.Struct({
  version: Schema.Literal(ORCH_API_VERSION),
  mode: ModeView,
  promotion: Schema.optionalKey(PromotionView),
});
export type ModeResponse = typeof ModeResponse.Type;

export const RoleOption = Schema.Struct({
  id: Schema.String,
  value: Schema.Union([Schema.String, Schema.Number, Schema.Boolean]),
});
export type RoleOption = typeof RoleOption.Type;

export const ROLE_CHAIN_LIMIT = 6;
export const ROLE_OPTION_LIMIT = 8;
export const EXCLUDE_MODELS_LIMIT = 8;

export const RoleChainEntry = Schema.Struct({
  providerInstanceId: Schema.String,
  model: Schema.String,
  options: Schema.optionalKey(Schema.Array(RoleOption)),
  disabled: Schema.optionalKey(Schema.Literal(true)),
});
export type RoleChainEntry = typeof RoleChainEntry.Type;

const SKIP_REASONS = [
  "disabled_entry",
  "instance_missing",
  "not_orchestration_capable",
  "instance_disabled",
  "project_disabled",
  "not_ready",
  "model_missing",
  "options_invalid",
  "usage_exhausted",
  "cooldown",
  "excluded_by_caller",
  "start_refused",
] as const;
export const SkipReason = Schema.Literals(SKIP_REASONS);
export type SkipReason = typeof SkipReason.Type;

export const RoleTarget = Schema.Struct({
  providerInstanceId: Schema.String,
  model: Schema.String,
  options: Schema.optionalKey(Schema.Array(RoleOption)),
  effort: Schema.optionalKey(Schema.NullOr(Schema.String)),
});
export type RoleTarget = typeof RoleTarget.Type;

export const RoleSkip = Schema.Struct({
  entry: RoleTarget,
  from: Schema.String,
  reason: SkipReason,
  until: Schema.optionalKey(Schema.String),
  detail: Schema.optionalKey(Schema.String),
});
export type RoleSkip = typeof RoleSkip.Type;

export const RoleRoute = Schema.Struct({
  roleSlug: Schema.String,
  via: Schema.String,
  entryIndex: Schema.Int,
  target: Schema.NullOr(RoleTarget),
  skipped: Schema.Array(RoleSkip),
  freshReview: Schema.optionalKey(Schema.Struct({ reason: Schema.String })),
});
export type RoleRoute = typeof RoleRoute.Type;

export const EffectiveChainEntry = Schema.Struct({
  entry: RoleChainEntry,
  from: Schema.String,
  inherited: Schema.Boolean,
});
export type EffectiveChainEntry = typeof EffectiveChainEntry.Type;

export const BASE_ROLE_SLUGS = ["implementer", "speccer", "reviewer"] as const;
export type BaseRoleSlug = (typeof BASE_ROLE_SLUGS)[number];

export const UPSTREAM_ROLES = [
  "implementation",
  "research",
  "review",
  "design",
  "test",
  "general",
] as const;
export type UpstreamRole = (typeof UPSTREAM_ROLES)[number];

export const GuidelineLayer = Schema.Literals(["repo", "global", "root"]);
export type GuidelineLayer = typeof GuidelineLayer.Type;

export const GuidelineStatus = Schema.Literals([
  "ok",
  "missing",
  "too_large",
  "symlink",
  "outside_root",
  "unreadable",
  "not_utf8",
  "remote",
  "no_checkout",
  "duplicate",
  "dropped",
  "truncated",
]);
export type GuidelineStatus = typeof GuidelineStatus.Type;

export const GuidelinesSummary = Schema.Struct({
  bytes: Schema.Int,
  sources: Schema.Array(GuidelineLayer),
});
export type GuidelinesSummary = typeof GuidelinesSummary.Type;

/** The roles list's per-role view; `revision` sums the rows behind it, so any edit moves it even at equal size. */
export const RoleGuidelinesState = Schema.Struct({
  ...GuidelinesSummary.fields,
  revision: Schema.Int,
});
export type RoleGuidelinesState = typeof RoleGuidelinesState.Type;

/** What a delegation attached; `skipped` lists layers that were left out for a reason other than being absent. */
export const GuidelinesDelivery = Schema.Struct({
  ...GuidelinesSummary.fields,
  skipped: Schema.optionalKey(
    Schema.Array(Schema.Struct({ source: GuidelineLayer, status: GuidelineStatus })),
  ),
});
export type GuidelinesDelivery = typeof GuidelinesDelivery.Type;

export const GuidelineSection = Schema.Struct({
  layer: GuidelineLayer,
  applies: Schema.String,
  inherited: Schema.Boolean,
  path: Schema.NullOr(Schema.String),
  status: GuidelineStatus,
  bytes: Schema.Int,
  text: Schema.NullOr(Schema.String),
  revision: Schema.Int,
});
export type GuidelineSection = typeof GuidelineSection.Type;

export const RoleGuidelinesPreview = Schema.Struct({
  slug: Schema.String,
  checkoutRoot: Schema.NullOr(Schema.String),
  sections: Schema.Array(GuidelineSection),
  rendered: Schema.String,
  bytes: Schema.Int,
  approxTokens: Schema.Int,
  budget: Schema.Int,
  defaultText: Schema.optionalKey(Schema.NullOr(Schema.String)),
});
export type RoleGuidelinesPreview = typeof RoleGuidelinesPreview.Type;

export const RoleGuidelinesSaveRequest = Schema.Struct({
  text: Schema.String,
  expectedRevision: Schema.Int,
});
export type RoleGuidelinesSaveRequest = typeof RoleGuidelinesSaveRequest.Type;

export const RoleGuidelinesPreviewResponse = Schema.Struct({
  version: Schema.Literal(1),
  preview: RoleGuidelinesPreview,
});
export type RoleGuidelinesPreviewResponse = typeof RoleGuidelinesPreviewResponse.Type;

export const RoleGuidelinesSaveResponse = Schema.Struct({
  version: Schema.Literal(1),
  revision: Schema.Int,
  bytes: Schema.Int,
});
export type RoleGuidelinesSaveResponse = typeof RoleGuidelinesSaveResponse.Type;

export const SharedGuideline = Schema.Struct({ bytes: Schema.Int, revision: Schema.Int });
export type SharedGuideline = typeof SharedGuideline.Type;

export const RoleConfigView = Schema.Struct({
  slug: Schema.String,
  label: Schema.String,
  kind: Schema.Literals(["core", "preset", "custom"]),
  glyph: RoleGlyphKeySchema,
  tint: RoleTintKeySchema,
  inheritsFrom: Schema.NullOr(Schema.Literals(BASE_ROLE_SLUGS)),
  upstreamRole: Schema.Literals(UPSTREAM_ROLES),
  chain: Schema.Array(RoleChainEntry),
  effectiveChain: Schema.Array(EffectiveChainEntry),
  overridden: Schema.Boolean,
  rootChain: Schema.NullOr(Schema.Array(RoleChainEntry)),
  rootRevision: Schema.Int,
  maxConcurrent: Schema.NullOr(Schema.Int),
  poolName: Schema.NullOr(Schema.String),
  canDelegate: Schema.Boolean,
  batchCompletions: Schema.Boolean,
  ownedBy: Schema.NullOr(Schema.String),
  sortKey: Schema.Number,
  revision: Schema.Int,
  guidelines: RoleGuidelinesState,
});
export type RoleConfigView = typeof RoleConfigView.Type;

const COOLDOWN_REASONS = ["usage_limit", "rate_limit", "capacity", "owner"] as const;
export type CooldownReason = (typeof COOLDOWN_REASONS)[number];

export const CooldownView = Schema.Struct({
  providerInstanceId: Schema.String,
  model: Schema.String,
  reason: Schema.Literals(COOLDOWN_REASONS),
  sourceThreadId: Schema.NullOr(Schema.String),
  detail: Schema.NullOr(Schema.String),
  startedAt: Schema.String,
  until: Schema.String,
});
export type CooldownView = typeof CooldownView.Type;

export const SharedRepoGuideline = Schema.Struct({
  bytes: Schema.Int,
  fingerprint: Schema.NullOr(Schema.String),
});
export type SharedRepoGuideline = typeof SharedRepoGuideline.Type;

export const RootRoles = Schema.Struct({
  roles: Schema.Array(RoleConfigView),
  routes: Schema.Record(Schema.String, RoleRoute),
  cooldowns: Schema.Array(CooldownView),
  shared: Schema.Struct({
    global: SharedGuideline,
    root: SharedGuideline,
    repo: Schema.optionalKey(SharedRepoGuideline),
  }),
});
export type RootRoles = typeof RootRoles.Type;

export const TreeBurn = Schema.Struct({
  version: Schema.Literal(1),
  computedAt: Schema.String,
  total: Schema.Struct({
    tokens: Schema.Number,
    unknownThreads: Schema.Number,
    threads: Schema.Number,
  }),
  byModel: Schema.Array(
    Schema.Struct({
      providerInstanceId: Schema.NullOr(Schema.String),
      driver: Schema.NullOr(Schema.String),
      model: Schema.NullOr(Schema.String),
      tokens: Schema.Number,
      threads: Schema.Number,
      unknown: Schema.Boolean,
    }),
  ),
  byRole: Schema.Array(
    Schema.Struct({
      roleSlug: Schema.NullOr(Schema.String),
      isRoot: Schema.Boolean,
      tokens: Schema.Number,
      threads: Schema.Number,
      unknown: Schema.Boolean,
    }),
  ),
  scripts: Schema.Struct({
    tokens: Schema.Number,
    unknown: Schema.Boolean,
    threads: Schema.Number,
  }),
});
export type TreeBurn = typeof TreeBurn.Type;

export const RoleSaveRequest = Schema.Struct({
  label: Schema.optionalKey(Schema.String),
  glyph: Schema.optionalKey(RoleGlyphKeySchema),
  tint: Schema.optionalKey(RoleTintKeySchema),
  inheritsFrom: Schema.optionalKey(Schema.NullOr(Schema.Literals(BASE_ROLE_SLUGS))),
  upstreamRole: Schema.optionalKey(Schema.Literals(UPSTREAM_ROLES)),
  chain: Schema.Array(RoleChainEntry),
  maxConcurrent: Schema.optionalKey(Schema.NullOr(Schema.Int)),
  poolName: Schema.optionalKey(Schema.NullOr(Schema.String)),
  canDelegate: Schema.optionalKey(Schema.Boolean),
  batchCompletions: Schema.optionalKey(Schema.Boolean),
  expectedRevision: Schema.Int,
});
export type RoleSaveRequest = typeof RoleSaveRequest.Type;

export const RoleOrderRequest = Schema.Struct({ slugs: Schema.Array(Schema.String) });

export const RootOverrideRequest = Schema.Struct({
  chain: Schema.NullOr(Schema.Array(RoleChainEntry)),
  expectedRevision: Schema.Int,
});
export type RootOverrideRequest = typeof RootOverrideRequest.Type;

const COOLDOWN_DURATIONS = ["15m", "1h", "until_reset"] as const;
export type CooldownDuration = (typeof COOLDOWN_DURATIONS)[number];

export const CooldownRequest = Schema.Struct({
  providerInstanceId: Schema.String,
  model: Schema.String,
  for: Schema.Literals(COOLDOWN_DURATIONS),
});
export type CooldownRequest = typeof CooldownRequest.Type;

export const NodeStatus = Schema.Literals([
  "starting",
  "working",
  "waiting",
  "input",
  "idle",
  "completed",
  "failed",
  "cancelled",
  "interrupted",
]);
export type NodeStatus = typeof NodeStatus.Type;

export const QUESTION_INLINE_WAIT_MS = 40_000;
export const QUESTION_OPEN_PER_ASKER = 3;
export const QUESTION_OPEN_PER_ROOT = 50;
export const QUESTION_PREVIEW_CHARS = 200;

export const QuestionOption = Schema.Struct({
  label: Schema.String.check(Schema.isMaxLength(80)),
  detail: Schema.optionalKey(Schema.String.check(Schema.isMaxLength(300))),
});
export type QuestionOption = typeof QuestionOption.Type;

export const QuestionStatus = Schema.Literals(["open", "answered", "cancelled", "unanswerable"]);
export type QuestionStatus = typeof QuestionStatus.Type;

export const OrchSendInput = OrchestratorMcpThreadSendInput.mapFields(
  Struct.omit(["environmentId", "outputSchema"]),
);
export type OrchSendInput = typeof OrchSendInput.Type;

export const AskParentInput = Schema.Struct({
  question: Schema.optionalKey(
    Schema.String.check(Schema.isMinLength(1), Schema.isMaxLength(2000)),
  ),
  context: Schema.optionalKey(Schema.String.check(Schema.isMaxLength(4000))),
  options: Schema.optionalKey(Schema.Array(QuestionOption).check(Schema.isMaxLength(5))),
  blocking: Schema.optionalKey(Schema.Boolean),
  clientRequestId: Schema.optionalKey(OrchestratorMcpClientRequestId),
});
export type AskParentInput = typeof AskParentInput.Type;

export const QuestionToolInput = Schema.Struct({
  action: Schema.Literals(["answer", "escalate", "list"]),
  questionId: Schema.optionalKey(Schema.String),
  answer: Schema.optionalKey(Schema.String.check(Schema.isMinLength(1), Schema.isMaxLength(4000))),
  context: Schema.optionalKey(Schema.String.check(Schema.isMaxLength(4000))),
  clientRequestId: Schema.optionalKey(
    OrchestratorMcpClientRequestId.annotate({ description: "Unused; kept for compatibility." }),
  ),
});
export type QuestionToolInput = typeof QuestionToolInput.Type;

/** What a question list and the ops snapshot carry: previews only, never the context or the answer. */
export const QuestionView = Schema.Struct({
  questionId: Schema.String,
  askerThreadId: ThreadId,
  targetThreadId: ThreadId,
  depth: Schema.Int,
  blocking: Schema.Boolean,
  escalatedAs: Schema.NullOr(Schema.String),
  createdAt: Schema.String,
  preview: Schema.String,
});
export type QuestionView = typeof QuestionView.Type;

export const QuestionToolResult = Schema.Union([
  Schema.Struct({
    questionId: Schema.String,
    status: Schema.Literals(["answered", "pending", "cancelled", "unanswerable"]),
    answer: Schema.NullOr(Schema.String),
    answeredBy: Schema.NullOr(Schema.String),
    next: Schema.optionalKey(Schema.String),
  }),
  Schema.Struct({
    questionId: Schema.String,
    status: Schema.Literal("answered"),
    delivered: Schema.Literals(["inline", "message"]),
    cascaded: Schema.Int,
  }),
  Schema.Struct({ questionId: Schema.String, escalatedAs: Schema.String, to: Schema.String }),
  Schema.Struct({ asked: Schema.Array(QuestionView), toAnswer: Schema.Array(QuestionView) }),
]);
export type QuestionToolResult = typeof QuestionToolResult.Type;

export const QuestionDetail = Schema.Struct({
  ...QuestionView.fields,
  rootThreadId: ThreadId,
  status: QuestionStatus,
  question: Schema.String,
  context: Schema.NullOr(Schema.String),
  options: Schema.Array(QuestionOption),
  escalatedFrom: Schema.NullOr(Schema.String),
  answer: Schema.NullOr(Schema.String),
  answeredBy: Schema.NullOr(Schema.String),
  closeReason: Schema.NullOr(Schema.String),
  closedAt: Schema.NullOr(Schema.String),
});
export type QuestionDetail = typeof QuestionDetail.Type;

export const QuestionDetailResponse = Schema.Struct({
  version: Schema.Literal(ORCH_API_VERSION),
  question: QuestionDetail,
});
export type QuestionDetailResponse = typeof QuestionDetailResponse.Type;

export const PendingRequestKind = Schema.Literals(["user_input", "approval"]);
export type PendingRequestKind = typeof PendingRequestKind.Type;

export const TreeOpenQuestion = Schema.Struct({
  questionId: Schema.String,
  toThreadId: ThreadId,
  blocking: Schema.Boolean,
  createdAt: Schema.String,
});
export type TreeOpenQuestion = typeof TreeOpenQuestion.Type;

export const TreeNode = Schema.Struct({
  threadId: ThreadId,
  taskId: Schema.NullOr(Schema.String),
  parentThreadId: Schema.NullOr(ThreadId),
  depth: Schema.Int,
  kind: MemberKind,
  title: Schema.String,
  link: Schema.String,
  status: NodeStatus,
  providerInstanceId: Schema.String,
  model: Schema.NullOr(Schema.String),
  effort: Schema.NullOr(Schema.String),
  tokens: Schema.Struct({ total: Schema.Number, unknown: Schema.Boolean }),
  role: Schema.NullOr(
    Schema.Struct({
      slug: Schema.String,
      label: Schema.String,
      glyph: RoleGlyphKeySchema,
      tint: RoleTintKeySchema,
    }),
  ),
  failedOver: Schema.Boolean,
  route: Schema.optionalKey(Schema.NullOr(RoleRoute)),
  todo: Schema.NullOr(
    Schema.Struct({ id: Schema.String, title: Schema.String, status: Schema.String }),
  ),
  flags: Schema.Array(TreeFlag),
  activeBackground: Schema.Int,
  pendingQuestion: Schema.Boolean,
  pendingRequestKind: Schema.NullOr(PendingRequestKind),
  openQuestion: Schema.NullOr(TreeOpenQuestion),
  questionsToAnswer: Schema.Int,
  scriptRunId: Schema.optionalKey(Schema.String),
  callName: Schema.optionalKey(Schema.String),
  attempt: Schema.optionalKey(Schema.Int),
  label: Schema.optionalKey(Schema.String),
  startedAt: Schema.NullOr(Schema.String),
  endedAt: Schema.NullOr(Schema.String),
});
export type TreeNode = typeof TreeNode.Type;

export const TreeProgress = Schema.Struct({
  done: Schema.Int,
  total: Schema.Int,
  ownDone: Schema.Int,
  ownTotal: Schema.Int,
  childrenDone: Schema.Int,
  childrenTotal: Schema.Int,
});
export type TreeProgress = typeof TreeProgress.Type;

/** The ops tree node; the MCP tree keeps the plain TreeNode. */
export const OpsTreeNode = Schema.Struct({
  ...TreeNode.fields,
  progress: Schema.optionalKey(Schema.NullOr(TreeProgress)),
});
export type OpsTreeNode = typeof OpsTreeNode.Type;

export const OpsResponse = Schema.Struct({
  version: Schema.Literal(ORCH_API_VERSION),
  mode: ModeView,
  promotion: Schema.optionalKey(PromotionView),
  summary: Summary,
  tree: Schema.Array(OpsTreeNode),
  roles: Schema.optionalKey(RootRoles),
  burn: Schema.optionalKey(TreeBurn),
  todos: Schema.optionalKey(Schema.Array(TodoItem)),
  undelivered: Schema.optionalKey(Schema.Array(UndeliveredUnpark)),
  holds: Schema.optionalKey(HoldsView),
  flags: Schema.optionalKey(Schema.Array(FlagView)),
  achat: Schema.optionalKey(Schema.NullOr(AChatBindingInfo)),
  plan: Schema.optionalKey(PlanView),
  questions: Schema.optionalKey(Schema.Array(QuestionView)),
});
export type OpsResponse = typeof OpsResponse.Type;

export const OpsPartialResponse = Schema.Struct({
  version: Schema.Literal(ORCH_API_VERSION),
  mode: Schema.optionalKey(ModeView),
  promotion: Schema.optionalKey(PromotionView),
  summary: Schema.optionalKey(Summary),
  tree: Schema.optionalKey(Schema.Array(OpsTreeNode)),
  roles: Schema.optionalKey(RootRoles),
  burn: Schema.optionalKey(TreeBurn),
  todos: Schema.optionalKey(Schema.Array(TodoItem)),
  undelivered: Schema.optionalKey(Schema.Array(UndeliveredUnpark)),
  holds: Schema.optionalKey(HoldsView),
  flags: Schema.optionalKey(Schema.Array(FlagView)),
  achat: Schema.optionalKey(Schema.NullOr(AChatBindingInfo)),
  plan: Schema.optionalKey(PlanView),
  questions: Schema.optionalKey(Schema.Array(QuestionView)),
});
export type OpsPartialResponse = typeof OpsPartialResponse.Type;

export const OpsSection = Schema.Literals([
  "mode",
  "summary",
  "tree",
  "roles",
  "burn",
  "todos",
  "holds",
  "flags",
  "achat",
  "plan",
  "questions",
]);

export const ModesEvent = Schema.Union([
  Schema.Struct({ type: Schema.Literal("ready") }),
  Schema.Struct({ type: Schema.Literal("changed"), threadId: ThreadId, enabled: Schema.Boolean }),
  Schema.Struct({
    type: Schema.Literal("members"),
    rootThreadId: ThreadId,
    threadIds: Schema.Array(ThreadId),
  }),
  Schema.Struct({ type: Schema.Literal("summary"), threadId: ThreadId, summary: Summary }),
  Schema.Struct({ type: Schema.Literal("roles") }),
]);
export type ModesEvent = typeof ModesEvent.Type;

export const OpsEvent = Schema.Union([
  Schema.Struct({ type: Schema.Literal("ready") }),
  Schema.Struct({ type: Schema.Literal("changed"), sections: Schema.Array(OpsSection) }),
]);
export type OpsEvent = typeof OpsEvent.Type;

export const OrchErrorCode = Schema.Literals([
  "unauthorized",
  "forbidden",
  "insufficient_scope",
  "conflict",
  "thread_not_found",
  "member_not_found",
  "not_top_level",
  "stale",
  "irreversible_mode",
  "limit_reached",
  "not_found",
  "bad_request",
  "too_large",
  "unsupported_media_type",
  "internal",
]);

export const ResumeConflictReason = Schema.Literals([
  "already_running",
  "pending_request",
  "not_resumable",
]);
export type ResumeConflictReason = typeof ResumeConflictReason.Type;

export const ResumeRequest = Schema.Struct({ clientRequestId: Schema.String });
export type ResumeRequest = typeof ResumeRequest.Type;

export const ResumeResponse = Schema.Struct({
  version: Schema.Literal(ORCH_API_VERSION),
  ok: Schema.Literal(true),
});
export type ResumeResponse = typeof ResumeResponse.Type;

export const StopAllRequest = Schema.Struct({ clientRequestId: Schema.String });
export type StopAllRequest = typeof StopAllRequest.Type;

export const StopAllResponse = Schema.Struct({
  version: Schema.Literal(ORCH_API_VERSION),
  ok: Schema.Literal(true),
  replay: Schema.Boolean,
  scriptsCancelled: Schema.Int,
  scriptsLeft: Schema.NullOr(Schema.Int),
  linkedStopping: Schema.Int,
  overflow: Schema.Boolean,
});
export type StopAllResponse = typeof StopAllResponse.Type;

export const OrchErrorResponse = Schema.Struct({
  error: OrchErrorCode,
  message: Schema.String,
  currentRevision: Schema.optionalKey(Schema.Int),
  currentPlanId: Schema.optionalKey(Schema.NullOr(Schema.String)),
  reason: Schema.optionalKey(Schema.Union([PlanConflictReason, ResumeConflictReason])),
  affected: Schema.optionalKey(Schema.Array(PlanNodeId)),
  prerequisites: Schema.optionalKey(Schema.Array(DecisionPrerequisite)),
});
export type OrchErrorResponse = typeof OrchErrorResponse.Type;

export const OrchTreeInput = Schema.Struct({
  focus: Schema.optionalKey(Schema.Literals(["all", "leads", "subtree"])),
  threadId: Schema.optionalKey(ThreadId),
  includeEnded: Schema.optionalKey(Schema.Boolean),
});
export type OrchTreeInput = typeof OrchTreeInput.Type;

export const OrchTreeResult = Schema.Struct({
  rootThreadId: ThreadId,
  maxDepth: Schema.Int,
  maxActive: Schema.Int,
  active: Schema.Int,
  nodes: Schema.Array(TreeNode),
  truncated: Schema.Boolean,
});
export type OrchTreeResult = typeof OrchTreeResult.Type;
