import * as Effect from "effect/Effect";

import { ownerSetPlanReview } from "./planReview.ts";
import {
  PLAN_DECISIONS_V16_MIGRATION,
  PLAN_MIGRATION,
  PLAN_NODES_V15_MIGRATION,
  PLAN_V2_MIGRATION,
} from "./planStore.ts";
import {
  GUIDELINES_V1,
  GUIDELINES_V18,
  GUIDELINES_V21,
  GUIDELINES_V22,
  GUIDELINES_V23,
} from "./roles/shippedDefaults.ts";
import { OrchStore } from "./store.ts";

const V9_TRIGGERS = [
  "fork_orch_plan_nodes_tn7",
  "fork_orch_plan_nodes_tn8",
  "fork_orch_plan_stamps_ts2",
].map(
  (name) =>
    PLAN_MIGRATION.find((statement) => statement.startsWith(`CREATE TRIGGER ${name} `)) ??
    `missing ${name}`,
);

const V10_TRIGGERS = [
  "fork_orch_plan_nodes_tn7",
  "fork_orch_plan_nodes_tn8",
  "fork_orch_plan_nodes_tn12",
  "fork_orch_plan_nodes_tn13",
  "fork_orch_plan_nodes_tn14_ins",
  "fork_orch_plan_nodes_tn14_upd",
  "fork_orch_plan_nodes_tn15",
  "fork_orch_plan_nodes_tn16",
  "fork_orch_plan_nodes_tn17_ins",
  "fork_orch_plan_nodes_tn17_upd",
  "fork_orch_plan_stamps_ts2",
];

export const V13_DROP_STATEMENTS: ReadonlyArray<string> = [
  "DROP TRIGGER fork_orch_plans_review_ins",
  "DROP TRIGGER fork_orch_plans_review_upd",
  ...[
    "structural_revision",
    "review_state",
    "review_revision",
    "review_generation",
    "reviewer_thread_id",
    "review_reason",
    "review_note",
    "reviewed_at",
  ].map((column) => `ALTER TABLE fork_orch_plans DROP COLUMN ${column}`),
  "ALTER TABLE fork_orch_modes DROP COLUMN require_reviewed_plan",
];

export const V10_DROP_STATEMENTS: ReadonlyArray<string> = [
  ...V13_DROP_STATEMENTS,
  ...V10_TRIGGERS.map((name) => `DROP TRIGGER ${name}`),
  "DROP INDEX fork_orch_plan_nodes_running_slot",
  "DROP TABLE fork_orch_plan_attempts",
  ...["done_via", "attested_sha", "review_slot", "reuse_thread_id", "base_tree"].map(
    (column) => `ALTER TABLE fork_orch_plan_nodes DROP COLUMN ${column}`,
  ),
  ...["evidence_kind", "base_tree", "verified_commit_sha"].map(
    (column) => `ALTER TABLE fork_orch_plan_stamps DROP COLUMN ${column}`,
  ),
  ...["workspace_path", "workspace_common_dir", "ambient_json"].map(
    (column) => `ALTER TABLE fork_orch_plans DROP COLUMN ${column}`,
  ),
];

export const V9_RESTORE_STATEMENTS: ReadonlyArray<string> = [
  ...V9_TRIGGERS,
  "PRAGMA user_version = 9",
];

export const V10_TO_V9_STATEMENTS: ReadonlyArray<string> = [
  ...V10_DROP_STATEMENTS,
  ...V9_RESTORE_STATEMENTS,
];

const V13_TD6_TRIGGER =
  PLAN_MIGRATION.find((statement) =>
    statement.startsWith("CREATE TRIGGER fork_orch_plan_decisions_td6 "),
  ) ?? "missing fork_orch_plan_decisions_td6";

const V13_TN15_TRIGGER =
  PLAN_V2_MIGRATION.find((statement) =>
    statement.startsWith("CREATE TRIGGER fork_orch_plan_nodes_tn15 "),
  ) ?? "missing fork_orch_plan_nodes_tn15";

export const V14_TO_V13_STATEMENTS: ReadonlyArray<string> = [
  "DROP TRIGGER IF EXISTS fork_orch_plan_nodes_tn15",
  "DROP TRIGGER IF EXISTS fork_orch_plan_decisions_td6",
  V13_TD6_TRIGGER,
  V13_TN15_TRIGGER,
  "PRAGMA user_version = 13",
];

const V14_TN9_TRIGGER =
  PLAN_MIGRATION.find((statement) =>
    statement.startsWith("CREATE TRIGGER fork_orch_plan_nodes_tn9 "),
  ) ?? "missing fork_orch_plan_nodes_tn9";

export const V15_TO_V14_STATEMENTS: ReadonlyArray<string> = [
  "PRAGMA foreign_keys = OFF",
  ...PLAN_NODES_V15_MIGRATION.map((statement) =>
    statement
      .replaceAll("fork_orch_plan_nodes_v15", "fork_orch_plan_nodes_v14")
      .replace("CHECK (length(produces_json) <= 6000)", "CHECK (length(produces_json) <= 1400)")
      .replace("CHECK (length(consumes_json) <= 6000)", "CHECK (length(consumes_json) <= 1400)"),
  ),
  V14_TN9_TRIGGER,
  "PRAGMA user_version = 14",
  "PRAGMA foreign_keys = ON",
];

const sqlText = (value: string) => `'${value.replaceAll("'", "''")}'`;

const V16_TN8_TRIGGER =
  PLAN_DECISIONS_V16_MIGRATION.find((statement) =>
    statement.startsWith("CREATE TRIGGER fork_orch_plan_nodes_tn8 "),
  ) ?? "missing fork_orch_plan_nodes_tn8";

export const V25_TO_V24_STATEMENTS: ReadonlyArray<string> = [
  "ALTER TABLE fork_orch_questions DROP COLUMN asker_task_id",
  "ALTER TABLE fork_orch_questions DROP COLUMN asker_run_id",
  "PRAGMA user_version = 24",
];

const V24_TO_V23_STATEMENTS: ReadonlyArray<string> = [
  ...V25_TO_V24_STATEMENTS,
  "DROP TABLE IF EXISTS fork_orch_plan_landed_interfaces",
  "DROP INDEX IF EXISTS fork_orch_plan_findings_active",
  "DROP INDEX IF EXISTS fork_orch_plan_findings_closed_node",
  "DROP TRIGGER IF EXISTS fork_orch_plan_nodes_tn21",
  "ALTER TABLE fork_orch_plans DROP COLUMN compacted_count",
  "PRAGMA user_version = 23",
];

const V23_TO_V22_STATEMENTS: ReadonlyArray<string> = [
  ...V24_TO_V23_STATEMENTS,
  "DROP INDEX fork_orch_reservations_live_resource",
  "ALTER TABLE fork_orch_reservations DROP COLUMN exclusive_resource",
  `UPDATE fork_orch_role_guidelines SET text = ${sqlText(GUIDELINES_V18["fanout-orchestrator"])}, revision = revision - 1
      WHERE scope_kind = 'global' AND root_thread_id = '' AND slug = 'fanout-orchestrator' AND text = ${sqlText(GUIDELINES_V23["fanout-orchestrator"])}`,
  "PRAGMA user_version = 22",
];

/** Spreads `V23_TO_V22_STATEMENTS` first so a fresh latest file lands at v21. */
export const V22_TO_V21_STATEMENTS: ReadonlyArray<string> = [
  ...V23_TO_V22_STATEMENTS,
  ...(["lead", "speccer"] as const).map(
    (slug) =>
      `UPDATE fork_orch_role_guidelines SET text = ${sqlText(GUIDELINES_V21[slug])}, revision = revision - 1
      WHERE scope_kind = 'global' AND root_thread_id = '' AND slug = ${sqlText(slug)} AND text = ${sqlText(GUIDELINES_V22[slug])}`,
  ),
  "PRAGMA user_version = 21",
];

/** Spreads `V22_TO_V21_STATEMENTS` first so a fresh latest file lands at v20. */
export const V21_TO_V20_STATEMENTS: ReadonlyArray<string> = [
  ...V22_TO_V21_STATEMENTS,
  ...(["lead", "speccer"] as const).map(
    (slug) =>
      `UPDATE fork_orch_role_guidelines SET text = ${sqlText(GUIDELINES_V18[slug])}, revision = revision - 1
      WHERE scope_kind = 'global' AND root_thread_id = '' AND slug = ${sqlText(slug)} AND text = ${sqlText(GUIDELINES_V21[slug])}`,
  ),
  `UPDATE fork_orch_role_guidelines SET text = ${sqlText(GUIDELINES_V1.reviewer)}, revision = revision - 1
      WHERE scope_kind = 'global' AND root_thread_id = '' AND slug = 'reviewer' AND text = ${sqlText(GUIDELINES_V21.reviewer)}`,
  "PRAGMA user_version = 20",
];

/** Spreads `V21_TO_V20_STATEMENTS` first so a fresh latest file lands at v18. */
export const V19_TO_V18_STATEMENTS: ReadonlyArray<string> = [
  ...V21_TO_V20_STATEMENTS,
  "DROP TRIGGER IF EXISTS fork_orch_plan_nodes_tn18_ins",
  "DROP TRIGGER IF EXISTS fork_orch_plan_nodes_tn18_upd",
  "DROP TRIGGER IF EXISTS fork_orch_plan_nodes_tn8",
  "DROP INDEX IF EXISTS fork_orch_plan_nodes_running_resource",
  "ALTER TABLE fork_orch_plan_nodes DROP COLUMN exclusive_resource",
  V16_TN8_TRIGGER,
  "PRAGMA user_version = 18",
];

/** Spreads `V19_TO_V18_STATEMENTS` first so a fresh latest file lands at v17. */
export const V18_TO_V17_STATEMENTS: ReadonlyArray<string> = [
  ...V19_TO_V18_STATEMENTS,
  "ALTER TABLE fork_orch_roles DROP COLUMN owned_by",
  "UPDATE fork_orch_roles SET label = 'Mechanical Implementer', tint = 'lime', revision = revision - 1 WHERE slug = 'mechanical-implementer' AND kind = 'preset'",
  "UPDATE fork_orch_roles SET label = 'Fan-out Orchestrator', revision = revision - 1 WHERE slug = 'fanout-orchestrator' AND kind = 'preset'",
  ...(["lead", "speccer", "fanout-orchestrator"] as const).map(
    (slug) =>
      `UPDATE fork_orch_role_guidelines SET text = ${sqlText(GUIDELINES_V1[slug])}, revision = revision - 1
      WHERE scope_kind = 'global' AND root_thread_id = '' AND slug = ${sqlText(slug)} AND text = ${sqlText(GUIDELINES_V18[slug])}`,
  ),
  "PRAGMA user_version = 17",
];

/** Spreads `V18_TO_V17_STATEMENTS` first so a fresh latest file lands at v16. */
export const V17_TO_V16_STATEMENTS: ReadonlyArray<string> = [
  ...V18_TO_V17_STATEMENTS,
  "DELETE FROM fork_orch_role_guidelines WHERE scope_kind = 'global' AND root_thread_id = '' AND slug IN ('fanout-orchestrator', 'mechanical-implementer')",
  "DELETE FROM fork_orch_roles WHERE slug IN ('fanout-orchestrator', 'mechanical-implementer')",
  "ALTER TABLE fork_orch_roles DROP COLUMN batch_completions",
  "PRAGMA user_version = 16",
];

/** Owner-approves the plan at its current structural revision so launches pass the review gate. */
export const approvePlanForTest = (rootThreadId: string, planId: string) =>
  Effect.gen(function* () {
    const store = yield* OrchStore;
    const plan = (yield* store.plans.get(planId))!;
    return yield* ownerSetPlanReview({
      rootThreadId,
      planId,
      action: "approve",
      structuralRevision: plan.structuralRevision,
      reviewGeneration: plan.reviewGeneration,
    });
  });
