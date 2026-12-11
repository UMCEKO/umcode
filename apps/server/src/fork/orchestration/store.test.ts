// @effect-diagnostics-next-line nodeBuiltinImport:off -- a synchronous hash pins shipped migration SQL in a plain test.
import * as NodeCrypto from "node:crypto";
import * as NodeSqlite from "node:sqlite";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";
import * as TestClock from "effect/testing/TestClock";
import { vi } from "vite-plus/test";

import { DELEGATION_MIGRATION } from "./delegationMigration.ts";
import { DEFAULT_ROLE_GUIDELINES } from "./roles/catalog.ts";
import {
  GUIDELINES_V1,
  GUIDELINES_V18,
  GUIDELINES_V21,
  GUIDELINES_V22,
  GUIDELINES_V23,
  V17_ROLES,
} from "./roles/shippedDefaults.ts";
import {
  buildPlanView,
  isNodeApproved,
  PLAN_MIGRATION,
  PLAN_SCALE_V24_MIGRATION,
  PLAN_V2_MIGRATION,
  REVIEW_EXEMPT_KINDS,
} from "./planStore.ts";
import { PLAN_LIMITS, PLAN_VIEW_MAX_BYTES, PlanView } from "./planWire.ts";
import {
  V10_DROP_STATEMENTS,
  V10_TO_V9_STATEMENTS,
  V13_DROP_STATEMENTS,
  V14_TO_V13_STATEMENTS,
  V15_TO_V14_STATEMENTS,
  V17_TO_V16_STATEMENTS,
  V18_TO_V17_STATEMENTS,
  V21_TO_V20_STATEMENTS,
  V22_TO_V21_STATEMENTS,
  V25_TO_V24_STATEMENTS,
  V9_RESTORE_STATEMENTS,
} from "./planV9.testkit.ts";
import { QUESTION_MIGRATION } from "./questionStore.ts";
import {
  FANOUT_PARTS_MIGRATION,
  FANOUT_ROLES_MIGRATION,
  KNOWN_VERSION,
  layerFile,
  layerFromSql,
  layerMemory,
  MIGRATIONS,
  OrchConflict,
  OrchStale,
  OrchStore,
  MID_LARGE_LEAD_MIGRATION,
  REVIEWER_REUSE_MIGRATION,
  OrchStoreError,
  type AChatBindingInput,
  type OutboxInput,
} from "./store.ts";
import { layerMemoryBare } from "./testkit.ts";
import { TODO_MIGRATION } from "./todoStore.ts";

const inMemory = <A, E>(body: Effect.Effect<A, E, OrchStore>) =>
  body.pipe(Effect.provide(layerMemory));

const inBare = <A, E>(body: Effect.Effect<A, E, OrchStore>) =>
  body.pipe(Effect.provide(layerMemoryBare));

const reservation = (
  key: string,
  over: Partial<Parameters<OrchStore["Service"]["reserve"]>[0]> = {},
) => ({
  id: `id-${key}`,
  rootThreadId: "root",
  parentThreadId: "root",
  kind: "local_delegate" as const,
  requestKey: key,
  requestNamespace: "ns",
  clientRequestId: key,
  ...over,
});

const tempFile = Effect.gen(function* () {
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const directory = yield* fileSystem.makeTempDirectoryScoped({ prefix: "fork-orch-store-" });
  return path.join(directory, "orchestration.sqlite");
});

it.effect("migrates a fresh file to the latest version and reopens it", () =>
  Effect.gen(function* () {
    const filename = yield* tempFile;
    yield* Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.putMode("root", { enabled: true, source: "owner" }, null);
    }).pipe(Effect.provide(layerFile(filename)));
    const seen = yield* Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const store = yield* OrchStore;
      const [version] = yield* sql.unsafe<{ readonly user_version: number }>("PRAGMA user_version");
      return { version: version?.user_version, mode: yield* store.getMode("root") };
    }).pipe(
      Effect.provide(Layer.mergeAll(layerFile(filename), NodeSqliteClient.layer({ filename }))),
    );
    expect(seen.version).toBe(KNOWN_VERSION);
    expect(KNOWN_VERSION).toBe(25);
    expect(seen.mode).toMatchObject({ enabled: true, maxDepth: 3, maxActive: 24, revision: 1 });
  }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
);

it.effect(
  "migrates v24 questions to v25 and keeps the asker's task and run through ask and escalate",
  () =>
    Effect.gen(function* () {
      const filename = yield* tempFile;
      yield* Effect.asVoid(OrchStore).pipe(Effect.provide(layerFile(filename)));
      execRaw(
        filename,
        ...V25_TO_V24_STATEMENTS,
        `INSERT INTO fork_orch_questions (question_id, root_thread_id, asker_thread_id, asker_depth,
        target_thread_id, question, blocking, status, revision, created_at)
        VALUES ('q-legacy', 'root', 'thread:asker', 2, 'thread:lead', 'Old?', 1, 'open', 1, 'x')`,
      );
      expect(
        readRows<{ user_version: number }>(filename, "PRAGMA user_version")[0]?.user_version,
      ).toBe(24);
      const rows = yield* Effect.gen(function* () {
        const store = yield* OrchStore;
        yield* store.putMode("root", { enabled: true, source: "owner" }, null);
        const legacy = yield* store.questions.get("q-legacy");
        yield* store.questions.ask({
          questionId: "q-new",
          rootThreadId: "root",
          askerThreadId: "thread:asker",
          askerTaskId: "node:task-1",
          askerRunId: "run:asker-1",
          askerDepth: 2,
          targetThreadId: "thread:lead",
          question: "New?",
          context: null,
          options: [],
          blocking: true,
          requestNamespace: "provider:thread:asker",
          clientRequestId: undefined,
          noteText: "note",
        });
        yield* store.questions.escalate({
          questionId: "q-new",
          by: "thread:lead",
          byTaskId: "node:lead-task",
          byRunId: "run:lead-1",
          byDepth: 1,
          newQuestionId: "q-up",
          targetThreadId: "root",
          requestNamespace: "provider:thread:lead",
          build: (origin) => ({
            question: origin.question,
            context: null,
            noteText: "note",
            noticeText: null,
          }),
        });
        return {
          legacy,
          asked: yield* store.questions.get("q-new"),
          escalated: yield* store.questions.get("q-up"),
        };
      }).pipe(Effect.provide(layerFile(filename)));
      expect(rows.legacy).toMatchObject({
        questionId: "q-legacy",
        askerTaskId: null,
        askerRunId: null,
      });
      expect(rows.asked).toMatchObject({
        askerThreadId: "thread:asker",
        askerTaskId: "node:task-1",
        askerRunId: "run:asker-1",
      });
      expect(rows.escalated).toMatchObject({
        askerThreadId: "thread:lead",
        askerTaskId: "node:lead-task",
        askerRunId: "run:lead-1",
      });
      expect(
        readRows<{ user_version: number }>(filename, "PRAGMA user_version")[0]?.user_version,
      ).toBe(KNOWN_VERSION);
    }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
);

it.effect("refuses a file from a newer build", () =>
  Effect.gen(function* () {
    const filename = yield* tempFile;
    yield* Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      yield* sql.unsafe("CREATE TABLE x (a)");
      yield* sql.unsafe(`PRAGMA user_version = ${KNOWN_VERSION + 1}`);
    }).pipe(Effect.provide(NodeSqliteClient.layer({ filename })));
    const outcome = yield* Effect.asVoid(OrchStore).pipe(
      Effect.provide(layerFile(filename)),
      Effect.result,
    );
    expect(outcome._tag).toBe("Failure");
    expect(JSON.stringify(outcome)).toContain("newer build");
  }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
);

it.effect("enforces the schema CHECKs", () =>
  Effect.gen(function* () {
    const filename = yield* tempFile;
    yield* Effect.asVoid(OrchStore).pipe(Effect.provide(layerFile(filename)));
    const bad = (statement: string) =>
      Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        return yield* sql.unsafe(statement).pipe(Effect.result);
      }).pipe(Effect.provide(NodeSqliteClient.layer({ filename })));
    const results = yield* Effect.all([
      bad(
        `INSERT INTO fork_orch_modes (thread_id, enabled, max_depth, source, revision, updated_at) VALUES ('a', 1, 9, 'owner', 1, 'x')`,
      ),
      bad(
        `INSERT INTO fork_orch_modes (thread_id, enabled, quiet_after_ms, source, revision, updated_at) VALUES ('b', 1, 10, 'owner', 1, 'x')`,
      ),
      bad(
        `INSERT INTO fork_orch_members (thread_id, root_thread_id, parent_thread_id, depth, kind, source, created_at) VALUES ('c', 'r', 'r', 65, 'subagent', 'delegate', 'x')`,
      ),
      bad(
        `INSERT INTO fork_orch_members (thread_id, root_thread_id, parent_thread_id, depth, kind, role_slug, source, created_at) VALUES ('d', 'r', 'r', 1, 'subagent', 'reviewer', 'delegate', 'x')`,
      ),
      bad(
        `INSERT INTO fork_orch_members (thread_id, root_thread_id, parent_thread_id, depth, kind, source, created_at) VALUES ('e', 'r', 'r', 1, 'script_worker', 'delegate', 'x')`,
      ),
      bad(
        `INSERT INTO fork_orch_members (thread_id, root_thread_id, parent_thread_id, depth, kind, source, created_at, deleted_at) VALUES ('f', 'r', 'r', 1, 'subagent', 'delegate', 'x', 'y')`,
      ),
      bad(
        `INSERT INTO fork_orch_reservations (id, root_thread_id, parent_thread_id, kind, request_key, state, created_at, updated_at) VALUES ('g', 'r', 'r', 'local_delegate', 'k', 'reserved', 'x', 'x')`,
      ),
      bad(
        `INSERT INTO fork_orch_outbox (command_id, message_id, thread_id, kind, dedupe_key, text, created_by, state, next_at, created_at, updated_at) VALUES ('h', 'm', 't', 'unpark', 'd', 't', 'user', 'pending', 'x', 'x', 'x')`,
      ),
    ]);
    expect(results.map((result) => result._tag)).toEqual(Array(8).fill("Failure"));
  }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
);

it.effect("rejects a stale mode revision and keeps the first write", () =>
  inMemory(
    Effect.gen(function* () {
      const store = yield* OrchStore;
      const first = yield* store.putMode("root", { enabled: true, source: "owner" }, 0);
      const stale = yield* store
        .putMode("root", { enabled: false, source: "owner" }, 0)
        .pipe(Effect.flip);
      expect(first.revision).toBe(1);
      expect(stale).toBeInstanceOf(OrchStale);
      expect(stale).toMatchObject({ currentRevision: 1 });
      const next = yield* store.putMode(
        "root",
        { enabled: false, source: "owner", maxDepth: 2 },
        1,
      );
      expect(next).toMatchObject({ enabled: false, maxDepth: 2, revision: 2 });
      expect(next.enabledAt).toBe(first.enabledAt);
    }),
  ),
);

it.effect("creates one promotion row only when a write switches the mode on", () =>
  inMemory(
    Effect.gen(function* () {
      const store = yield* OrchStore;
      const first = yield* store.putModeWithPromotion(
        "root",
        { enabled: true, source: "owner" },
        0,
      );
      expect(first.promotion).toMatchObject({
        rootThreadId: "root",
        modeRevision: 1,
        state: "stopping",
        snapshotJson: null,
        noteText: null,
        stopCommandId: "umcode-promote:root:1",
      });
      const tuned = yield* store.putModeWithPromotion(
        "root",
        { enabled: true, maxDepth: 2, source: "owner" },
        1,
      );
      expect(tuned.promotion).toBeNull();
      expect(tuned.mode.revision).toBe(2);
      const stale = yield* store
        .putModeWithPromotion("root", { enabled: true, source: "owner" }, 1)
        .pipe(Effect.flip);
      expect(stale).toBeInstanceOf(OrchStale);
      expect((yield* store.getPromotion("root"))?.modeRevision).toBe(1);
      yield* store.putMode("root", { enabled: false, source: "owner" }, 2);
      const again = yield* store.putModeWithPromotion(
        "root",
        { enabled: true, source: "owner" },
        3,
      );
      expect(again.promotion).toBeNull();
      expect((yield* store.getPromotion("root"))?.modeRevision).toBe(1);
      const plain = yield* store.putModeWithPromotion(
        "plain",
        { enabled: false, source: "owner" },
        0,
      );
      expect(plain.promotion).toBeNull();
      expect(yield* store.getPromotion("plain")).toBeNull();
    }),
  ),
);

it.effect("moves a promotion through its states and writes the snapshot once", () =>
  inMemory(
    Effect.gen(function* () {
      const store = yield* OrchStore;
      for (const root of ["a", "b", "c", "d"]) {
        yield* store.putModeWithPromotion(root, { enabled: true, source: "owner" }, 0);
      }
      expect((yield* store.listStoppingPromotions()).map((row) => row.rootThreadId)).toEqual([
        "a",
        "b",
        "c",
        "d",
      ]);
      expect(yield* store.savePromotionSnapshot("a", '{"first":true}')).toBe(true);
      expect(yield* store.savePromotionSnapshot("a", '{"second":true}')).toBe(false);
      expect((yield* store.getPromotion("a"))?.snapshotJson).toBe('{"first":true}');
      expect(yield* store.markPromotionPendingPassive("b", "note")).toBe(true);
      expect(yield* store.markPromotionPendingPassive("b", "again")).toBe(false);
      expect((yield* store.listPendingPassivePromotions()).map((row) => row.noteText)).toEqual([
        "note",
      ]);
      expect(yield* store.markPromotionDelivered("a")).toBe(false);
      expect(yield* store.markPromotionDelivered("b")).toBe(true);
      expect((yield* store.getPromotion("b"))?.state).toBe("delivered");
      const note: OutboxInput = {
        commandId: "cmd-promo",
        messageId: "msg-promo",
        threadId: "c",
        kind: "mode_enabled",
        dedupeKey: "mode_enabled:c:1",
        text: "stopped",
        createdBy: "agent",
      };
      expect((yield* store.notifyPromotion("c", note))?.kind).toBe("mode_enabled");
      expect((yield* store.getPromotion("c"))?.state).toBe("notified");
      expect(yield* store.notifyPromotion("c", { ...note, commandId: "cmd-other" })).toBeNull();
      expect(yield* store.getOutbox("cmd-other")).toBeNull();
      expect(yield* store.markPromotionAbandoned("d")).toBe(true);
      expect(yield* store.savePromotionSnapshot("d", "{}")).toBe(false);
      expect(yield* store.markPromotionPendingPassive("d", "late")).toBe(false);
      expect((yield* store.listStoppingPromotions()).map((row) => row.rootThreadId)).toEqual(["a"]);
    }),
  ),
);

it.effect("abandons a waiting promotion when its root is deleted", () =>
  inMemory(
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.putModeWithPromotion("gone", { enabled: true, source: "owner" }, 0);
      yield* store.deleteRoot("gone", "2026-12-06T00:00:00.000Z");
      expect((yield* store.getPromotion("gone"))?.state).toBe("abandoned");
    }),
  ),
);

it.effect("keeps role and reservation when a scan upserts a member again", () =>
  inMemory(
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.upsertMember({
        threadId: "c1",
        rootThreadId: "root",
        parentThreadId: "root",
        depth: 1,
        kind: "subagent",
        taskId: "task-1",
        roleSlug: "reviewer",
        roleSource: "delegate_role",
        reservationId: "res-1",
        source: "delegate",
      });
      const again = yield* store.upsertMember({
        threadId: "c1",
        rootThreadId: "root",
        parentThreadId: "root",
        depth: 3,
        kind: "subagent",
        source: "boot",
      });
      expect(again).toMatchObject({
        depth: 3,
        taskId: "task-1",
        roleSlug: "reviewer",
        reservationId: "res-1",
        source: "delegate",
      });
    }),
  ),
);

it.effect("soft-deletes a member, ending it and keeping the row", () =>
  inMemory(
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.upsertMember({
        threadId: "c1",
        rootThreadId: "root",
        parentThreadId: "root",
        depth: 1,
        kind: "subagent",
        source: "delegate",
      });
      const row = yield* store.softDeleteMember("c1", "2026-01-01T00:00:00.000Z");
      expect(row).toMatchObject({
        deletedAt: "2026-01-01T00:00:00.000Z",
        endedAt: "2026-01-01T00:00:00.000Z",
      });
      expect(yield* store.membersOfRoot("root")).toHaveLength(0);
      expect(yield* store.membersOfRoot("root", { includeDeleted: true })).toHaveLength(1);
    }),
  ),
);

it.effect("reserves up to the limit, replays a key and revives a released one", () =>
  inMemory(
    Effect.gen(function* () {
      const store = yield* OrchStore;
      const a = yield* store.reserve(reservation("a"), 2);
      const replay = yield* store.reserve(reservation("a"), 2);
      yield* store.reserve(reservation("b"), 2);
      const full = yield* store.reserve(reservation("c"), 2);
      expect(a).toMatchObject({ created: true });
      expect(replay).toMatchObject({ created: false });
      expect(full).toBe("full");
      expect(yield* store.activeCount("root")).toBe(2);
      yield* store.releaseReservation("id-a", "refused");
      expect(yield* store.reserve(reservation("a"), 2)).toMatchObject({
        created: true,
        row: { id: "id-a", state: "reserved", releaseReason: null },
      });
    }),
  ),
);

it.effect("holds an ad-hoc exclusive resource per tree until its reservation is released", () =>
  inMemory(
    Effect.gen(function* () {
      const store = yield* OrchStore;
      const gpu = { exclusiveResource: "gpu-0" };
      const a = yield* store.reserve(reservation("a", gpu), 24);
      expect(a).toMatchObject({ created: true, row: { exclusiveResource: "gpu-0" } });
      expect(yield* store.reserve(reservation("a", gpu), 24)).toMatchObject({ created: false });
      expect(yield* store.reserve(reservation("b", gpu), 24)).toEqual({
        resourceHeld: { kind: "delegate", threadId: null },
      });
      expect(yield* store.getReservation("id-b")).toBeNull();
      yield* store.bindReservation("id-a", { taskId: "t-a", childThreadId: "child-a" });
      expect(yield* store.resourceHolder("root", "gpu-0")).toEqual({
        kind: "delegate",
        threadId: "child-a",
      });
      expect(yield* store.resourceHolder("root", "gpu-0", "id-a")).toBeNull();
      expect(
        yield* store.reserve(reservation("c", { exclusiveResource: "db.main" }), 24),
      ).toMatchObject({ created: true, row: { exclusiveResource: "db.main" } });
      expect(
        yield* store.reserve(reservation("d", { ...gpu, rootThreadId: "other-root" }), 24),
      ).toMatchObject({ created: true });
      expect(yield* store.reserve(reservation("e"), 24)).toMatchObject({
        created: true,
        row: { exclusiveResource: null },
      });
      yield* store.releaseByChild({ threadId: "child-a" }, "terminal");
      expect(yield* store.resourceHolder("root", "gpu-0")).toBeNull();
      expect(yield* store.reserve(reservation("b", gpu), 24)).toMatchObject({
        created: true,
        row: { id: "id-b", exclusiveResource: "gpu-0" },
      });
    }),
  ),
);

it.effect("revives a released key under the exclusive resource it now asks for", () =>
  inMemory(
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.reserve(reservation("a", { exclusiveResource: "gpu-0" }), 24);
      yield* store.releaseReservation("id-a", "refused");
      yield* store.reserve(reservation("b", { exclusiveResource: "gpu-1" }), 24);
      expect(
        yield* store.reserve(reservation("a", { exclusiveResource: "gpu-1" }), 24),
      ).toMatchObject({ resourceHeld: { kind: "delegate" } });
      expect(
        yield* store.reserve(reservation("a", { exclusiveResource: "gpu-0" }), 24),
      ).toMatchObject({ created: true, row: { id: "id-a", exclusiveResource: "gpu-0" } });
      yield* store.releaseReservation("id-a", "refused");
      expect(yield* store.reserve(reservation("a"), 24)).toMatchObject({
        created: true,
        row: { exclusiveResource: null },
      });
      expect(yield* store.resourceHolder("root", "gpu-0")).toBeNull();
    }),
  ),
);

it.effect("rejects an exclusive resource outside the plan-node pattern", () =>
  inMemory(
    Effect.gen(function* () {
      const store = yield* OrchStore;
      for (const bad of ["GPU", "gpu 0", "", "x".repeat(49)]) {
        const exit = yield* Effect.exit(
          store.reserve(reservation(`bad-${bad.length}`, { exclusiveResource: bad }), 24),
        );
        expect(exit._tag).toBe("Failure");
      }
      expect(
        yield* store.reserve(reservation("ok", { exclusiveResource: "a.b_c:d-9" }), 24),
      ).toMatchObject({ created: true });
    }),
  ),
);

it.effect("treats a running node of the root's active plan as the resource holder", () =>
  inMemory(
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.putMode("root", { enabled: true, source: "owner" }, null);
      yield* store.plans.init({
        planId: "plan_res",
        rootThreadId: "root",
        title: "Resource plan",
        createdBy: "root",
        nodes: [{ nodeId: "bench", title: "Bench", kind: "lane", exclusiveResource: "gpu-0" }],
      });
      expect(yield* store.resourceHolder("root", "gpu-0")).toBeNull();
      yield* store.plans.claimNode("plan_res", "bench", {
        launchAttemptId: "la_bench",
        dispatchCommandId: "cmd-bench",
        clientRequestAlias: null,
        claimRootHead: null,
      });
      expect(yield* store.resourceHolder("root", "gpu-0")).toEqual({
        kind: "node",
        nodeId: "bench",
        threadId: null,
      });
      yield* store.plans.bindNodeExecution("plan_res", "bench", {
        launchAttemptId: "la_bench",
        threadId: "bench-thread",
        taskId: null,
      });
      expect(yield* store.reserve(reservation("a", { exclusiveResource: "gpu-0" }), 24)).toEqual({
        resourceHeld: { kind: "node", nodeId: "bench", threadId: "bench-thread" },
      });
      expect(yield* store.resourceHolder("other-root", "gpu-0")).toBeNull();
      expect(yield* store.resourceHolder("root", "gpu-1")).toBeNull();
      yield* store.plans.transitionNodeStatus("plan_res", "bench", { status: "failed" });
      expect(yield* store.resourceHolder("root", "gpu-0")).toBeNull();
      expect(
        yield* store.reserve(reservation("a", { exclusiveResource: "gpu-0" }), 24),
      ).toMatchObject({ created: true });
    }),
  ),
);

it.effect("lets the index admit one live holder per tree resource beneath the reserve check", () =>
  Effect.gen(function* () {
    const store = yield* OrchStore;
    const sql = yield* SqlClient.SqlClient;
    yield* sql`INSERT INTO fork_orch_reservations (
          id, root_thread_id, parent_thread_id, kind, request_key, request_namespace,
          client_request_id, state, exclusive_resource, child_thread_id, created_at, updated_at
        ) VALUES ('racer', 'root', 'root', 'local_delegate', 'racer', 'ns', 'racer', 'reserved',
          'gpu-0', 'racer-thread', '2026-01-01T00:00:00.000Z', '2026-01-01T00:00:00.000Z')`;
    const exit = yield* Effect.exit(
      sql`INSERT INTO fork_orch_reservations (
            id, root_thread_id, parent_thread_id, kind, request_key, request_namespace,
            client_request_id, state, exclusive_resource, created_at, updated_at
          ) VALUES ('dup', 'root', 'root', 'local_delegate', 'dup', 'ns', 'dup', 'bound',
            'gpu-0', '2026-01-01T00:00:00.000Z', '2026-01-01T00:00:00.000Z')`,
    );
    expect(exit._tag).toBe("Failure");
    expect(yield* store.reserve(reservation("b", { exclusiveResource: "gpu-0" }), 24)).toEqual({
      resourceHeld: { kind: "delegate", threadId: "racer-thread" },
    });
  }).pipe(
    Effect.provide(
      Layer.provideMerge(layerFromSql(), NodeSqliteClient.layer({ filename: ":memory:" })),
    ),
  ),
);

const WORKER = { roleSlug: "mechanical-implementer", roleSource: "delegate_role" } as const;

it.effect("admits owned worker reservations past the tree limit without spending its slots", () =>
  inMemory(
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.reserve(reservation("a"), 2);
      yield* store.reserve(reservation("b"), 2);
      expect(yield* store.reserve(reservation("c"), 2)).toBe("full");
      for (let index = 0; index < 10; index++) {
        expect(yield* store.reserve(reservation(`w${index}`, WORKER), null)).toMatchObject({
          created: true,
        });
      }
      expect(yield* store.activeCount("root")).toBe(12);
      expect(yield* store.activeCount("root", { treeCapped: true })).toBe(2);
      expect(yield* store.reserve(reservation("c"), 2)).toBe("full");
      yield* store.releaseReservation("id-a", "refused");
      expect(yield* store.reserve(reservation("c"), 2)).toMatchObject({ created: true });
    }),
  ),
);

it.effect("keeps owned workers from taking tree slots from other roles", () =>
  inMemory(
    Effect.gen(function* () {
      const store = yield* OrchStore;
      for (let index = 0; index < 10; index++) {
        yield* store.reserve(reservation(`w${index}`, WORKER), null);
      }
      yield* store.bindReservation("id-w0", { taskId: "t", childThreadId: "wc" });
      yield* store.upsertMember({
        threadId: "wc",
        rootThreadId: "root",
        parentThreadId: "root",
        depth: 1,
        kind: "subagent",
        taskId: "t",
        roleSlug: "mechanical-implementer",
        roleSource: "delegate_role",
        source: "delegate",
      });
      for (const key of ["lead", "implementer", "reviewer"]) {
        expect(
          yield* store.reserve(reservation(key, { roleSlug: key, roleSource: "delegate_role" }), 3),
        ).toMatchObject({ created: true });
      }
      expect(
        yield* store.reserve(
          reservation("extra", { roleSlug: "implementer", roleSource: "delegate_role" }),
          3,
        ),
      ).toBe("full");
      expect(yield* store.activeCount("root")).toBe(13);
      expect(yield* store.activeCount("root", { treeCapped: true })).toBe(3);
    }),
  ),
);

it.effect("still enforces a role or pool cap on an owned worker that skips the tree limit", () =>
  inMemory(
    Effect.gen(function* () {
      const store = yield* OrchStore;
      const cap = { slugs: ["mechanical-implementer"], limit: 3 };
      for (let index = 0; index < 3; index++) {
        expect(yield* store.reserve(reservation(`w${index}`, WORKER), null, cap)).toMatchObject({
          created: true,
        });
      }
      expect(yield* store.reserve(reservation("w3", WORKER), null, cap)).toBe("role_full");
      yield* store.releaseReservation("id-w0", "refused");
      expect(yield* store.reserve(reservation("w3", WORKER), null, cap)).toMatchObject({
        created: true,
      });
      const pool = { slugs: ["mechanical-implementer", "tester"], limit: 4 };
      expect(
        yield* store.reserve(
          reservation("t0", { roleSlug: "tester", roleSource: "delegate_role" }),
          null,
          pool,
        ),
      ).toMatchObject({ created: true });
      expect(yield* store.reserve(reservation("w4", WORKER), null, pool)).toBe("role_full");
    }),
  ),
);

it.effect("counts a bound reservation through its child, not twice", () =>
  inMemory(
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.reserve(reservation("a"), 5);
      yield* store.bindReservation("id-a", { taskId: "t", childThreadId: "c1" });
      yield* store.upsertMember({
        threadId: "c1",
        rootThreadId: "root",
        parentThreadId: "root",
        depth: 1,
        kind: "subagent",
        taskId: "t",
        source: "delegate",
      });
      expect(yield* store.activeCount("root")).toBe(1);
      yield* store.markEnded("c1", "2026-01-01T00:00:00.000Z");
      yield* store.releaseByChild({ threadId: "c1" }, "terminal");
      expect(yield* store.activeCount("root")).toBe(0);
    }),
  ),
);

it.effect("expires only unbound remote leases", () =>
  inMemory(
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.reserve(
        reservation("r1", {
          kind: "remote_delegate",
          environmentId: "environment:peer",
          leaseUntil: "2026-01-01T00:00:00.000Z",
        }),
        5,
      );
      yield* store.reserve(
        reservation("r2", {
          kind: "remote_delegate",
          environmentId: "environment:peer",
          leaseUntil: "2026-01-01T00:00:00.000Z",
        }),
        5,
      );
      yield* store.bindReservation("id-r2", { taskId: "t" });
      expect(yield* store.expireLeases("2026-06-01T00:00:00.000Z")).toEqual(["root"]);
      expect((yield* store.getReservation("id-r1"))?.releaseReason).toBe("lease_expired");
      expect((yield* store.getReservation("id-r2"))?.state).toBe("bound");
    }),
  ),
);

it.effect("reads pending unpark notes of many threads in one query", () =>
  inMemory(
    Effect.gen(function* () {
      const store = yield* OrchStore;
      const unpark = (threadId: string, todoId: string) =>
        store.enqueueOutbox({
          commandId: `cmd-${threadId}-${todoId}`,
          messageId: `msg-${threadId}-${todoId}`,
          threadId,
          kind: "unpark",
          dedupeKey: `unpark:${threadId}:${todoId}:1`,
          subjectId: todoId,
          fromRevision: 1,
          title: todoId,
          text: "unpark",
          createdBy: "user",
        });
      yield* unpark("a", "x");
      yield* unpark("b", "y");
      yield* unpark("c", "z");
      yield* store.markOutbox("cmd-b-y", { _tag: "Sent", delivery: "queued" });
      const rows = yield* store.todos.pendingUnparksForThreads(["a", "b", "c"]);
      expect(rows.map((row) => [row.threadId, row.subjectId])).toEqual([
        ["a", "x"],
        ["c", "z"],
      ]);
      expect(yield* store.todos.pendingUnparksForThreads([])).toEqual([]);
      expect(yield* store.todos.pendingUnparks("a")).toEqual([rows[0]]);
    }),
  ),
);

it.effect("dedupes an outbox note by its key and marks delivery", () =>
  inMemory(
    Effect.gen(function* () {
      const store = yield* OrchStore;
      const input = {
        commandId: "cmd-1",
        messageId: "msg-1",
        threadId: "owner",
        kind: "ancestor_cancel" as const,
        dedupeKey: "ancestor_cancel:t",
        text: "note",
        createdBy: "agent" as const,
      };
      const first = yield* store.enqueueOutbox(input);
      const second = yield* store.enqueueOutbox({
        ...input,
        commandId: "cmd-2",
        messageId: "msg-2",
      });
      expect(second.commandId).toBe(first.commandId);
      yield* store.markOutbox("cmd-1", { _tag: "Sent", delivery: "queued" });
      expect(yield* store.pendingOutbox("2999-01-01T00:00:00.000Z", 10)).toHaveLength(0);
    }),
  ),
);

const binding = (over: Partial<AChatBindingInput> = {}): AChatBindingInput => ({
  rootThreadId: "root",
  identity: "@umcode/main",
  listenerEnabled: true,
  storageHosts: ["files.example.test"],
  boundBySession: "session-1",
  expectedRevision: 0,
  ...over,
});

const achatNote = (key: string, over: Partial<OutboxInput> = {}): OutboxInput => ({
  commandId: `cmd-${key}`,
  messageId: `msg-${key}`,
  threadId: "root",
  kind: "achat",
  dedupeKey: `achat:@umcode/main:${key}`,
  text: "[a-chat] note",
  createdBy: "agent",
  ...over,
});

it.effect("migrates a version 3 file to version 10 and keeps its notes", () =>
  Effect.gen(function* () {
    const filename = yield* tempFile;
    yield* Effect.asVoid(OrchStore).pipe(Effect.provide(layerFile(filename)));
    yield* Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      for (const statement of [
        ...V17_TO_V16_STATEMENTS,
        ...V10_TO_V9_STATEMENTS,
        "ALTER TABLE fork_orch_members DROP COLUMN review_subject",
        "ALTER TABLE fork_orch_reservations DROP COLUMN review_subject",
        "DROP TABLE fork_orch_role_guidelines",
        "DROP TABLE fork_orch_plan_findings",
        "DROP TABLE fork_orch_plan_decisions",
        "DROP TABLE fork_orch_plan_edges",
        "DROP TABLE fork_orch_plan_nodes",
        "DROP TABLE fork_orch_plan_stamps",
        "DROP TABLE fork_orch_plans",
        "DROP INDEX fork_orch_outbox_plan_pending",
        "DROP INDEX fork_orch_outbox_achat_pending",
        "ALTER TABLE fork_orch_outbox DROP COLUMN binding_revision",
        "DROP TABLE fork_orch_achat_bindings",
        "DROP TABLE fork_orch_achat_cursors",
        "DROP TABLE fork_orch_achat_seen",
        "DROP TABLE fork_orch_achat_sent",
        `INSERT INTO fork_orch_outbox (command_id, message_id, thread_id, kind, dedupe_key, text, created_by, state, next_at, created_at, updated_at)
          VALUES ('old', 'old-m', 'root', 'quiet', 'quiet:old', 'x', 'agent', 'pending', 'x', 'x', 'x')`,
        "DROP INDEX fork_orch_outbox_question_pending",
        "DROP TABLE fork_orch_questions",
        "ALTER TABLE fork_orch_roles DROP COLUMN can_delegate",
        "ALTER TABLE fork_orch_modes DROP COLUMN unassigned_can_delegate",
        "DROP TABLE fork_orch_promotions",
        "PRAGMA user_version = 3",
      ]) {
        yield* sql.unsafe(statement);
      }
    }).pipe(Effect.provide(NodeSqliteClient.layer({ filename })));
    const seen = yield* Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const store = yield* OrchStore;
      const [version] = yield* sql.unsafe<{ readonly user_version: number }>("PRAGMA user_version");
      return {
        version: version?.user_version,
        old: yield* store.getOutbox("old"),
        bindings: yield* store.listAChatBindings(),
      };
    }).pipe(
      Effect.provide(Layer.mergeAll(layerFile(filename), NodeSqliteClient.layer({ filename }))),
    );
    expect(seen.version).toBe(KNOWN_VERSION);
    expect(seen.old).toMatchObject({ kind: "quiet", bindingRevision: null });
    expect(seen.bindings).toEqual([]);
  }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
);

it.effect("enforces the a-chat CHECKs and one listener per identity", () =>
  Effect.gen(function* () {
    const filename = yield* tempFile;
    yield* Effect.asVoid(OrchStore).pipe(Effect.provide(layerFile(filename)));
    const run = (statement: string) =>
      Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        return yield* sql.unsafe(statement).pipe(Effect.result);
      }).pipe(Effect.provide(NodeSqliteClient.layer({ filename })));
    const row = (root: string, identity: string, listener: number) =>
      `INSERT INTO fork_orch_achat_bindings (root_thread_id, identity, listener_enabled, bound_by_session, bound_at, revision)
        VALUES ('${root}', '${identity}', ${listener}, 's', 'x', 1)`;
    const results = yield* Effect.all([
      run(row("a", "no-at-sign", 0)),
      run(row("b", "@ns/x", 2)),
      run(row("c", "@ns/one", 1)),
      run(row("d", "@ns/one", 1)),
      run(row("e", "@ns/one", 0)),
    ]);
    expect(results.map((result) => result._tag)).toEqual([
      "Failure",
      "Failure",
      "Success",
      "Failure",
      "Success",
    ]);
  }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
);

it.effect("refuses an a-chat note without the binding revision it was read under", () =>
  inMemory(
    Effect.gen(function* () {
      const store = yield* OrchStore;
      const missing = yield* store.enqueueOutbox(achatNote("a")).pipe(Effect.flip);
      const nulled = yield* store
        .enqueueOutbox(achatNote("b", { bindingRevision: null }))
        .pipe(Effect.flip);
      expect(missing).toBeInstanceOf(OrchStoreError);
      expect(nulled).toBeInstanceOf(OrchStoreError);
      expect(yield* store.pendingOutbox("2999-01-01T00:00:00.000Z", 10)).toEqual([]);
      const stamped = yield* store.enqueueOutbox(achatNote("c", { bindingRevision: 3 }));
      expect(stamped).toMatchObject({ kind: "achat", bindingRevision: 3, state: "pending" });
    }),
  ),
);

it.effect("never reuses a binding revision across unbind and rebind", () =>
  inMemory(
    Effect.gen(function* () {
      const store = yield* OrchStore;
      const first = yield* store.putAChatBinding(binding());
      expect(first).toMatchObject({
        revision: 1,
        listenerEnabled: true,
        storageHosts: ["files.example.test"],
      });
      const stale = yield* store.putAChatBinding(binding()).pipe(Effect.flip);
      expect(stale).toBeInstanceOf(OrchStale);
      expect(stale).toMatchObject({ currentRevision: 1 });
      const removed = yield* store.deleteAChatBinding("root", 1);
      expect(removed).toEqual({ removed: true, revision: 2 });
      expect(yield* store.getAChatBinding("root")).toBeNull();
      const again = yield* store.putAChatBinding(binding({ expectedRevision: 0 }));
      expect(again.revision).toBe(3);
      expect(yield* store.deleteAChatBinding("root", 1).pipe(Effect.flip)).toBeInstanceOf(
        OrchStale,
      );
      const off = yield* store.disableAChatListener("root", "external listener");
      expect(off).toMatchObject({ listenerEnabled: false, revision: 4 });
      expect(yield* store.disableAChatListener("root", "external listener")).toMatchObject({
        revision: 4,
      });
    }),
  ),
);

it.effect("allows one listening root per identity", () =>
  inMemory(
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.putAChatBinding(binding());
      const clash = yield* store
        .putAChatBinding(binding({ rootThreadId: "other" }))
        .pipe(Effect.flip);
      expect(clash).toBeInstanceOf(OrchConflict);
      expect(clash).toMatchObject({ rootThreadId: "root" });
      const quiet = yield* store.putAChatBinding(
        binding({ rootThreadId: "other", listenerEnabled: false }),
      );
      expect(quiet).toMatchObject({ rootThreadId: "other", listenerEnabled: false });
    }),
  ),
);

it.effect("abandons the root's pending a-chat notes on every binding change", () =>
  inMemory(
    Effect.gen(function* () {
      const store = yield* OrchStore;
      const bound = yield* store.putAChatBinding(binding());
      yield* store.enqueueOutbox(achatNote("a", { bindingRevision: bound.revision }));
      yield* store.enqueueOutbox(
        achatNote("other", { threadId: "elsewhere", bindingRevision: bound.revision }),
      );
      yield* store.putAChatBinding(binding({ expectedRevision: 1, storageHosts: [] }));
      expect(yield* store.getOutbox("cmd-a")).toMatchObject({
        state: "abandoned",
        lastError: "binding changed",
      });
      expect((yield* store.getOutbox("cmd-other"))?.state).toBe("pending");
      yield* store.enqueueOutbox(achatNote("b", { bindingRevision: 2 }));
      yield* store.disableAChatListener("root", "listener stopped");
      expect(yield* store.getOutbox("cmd-b")).toMatchObject({
        state: "abandoned",
        lastError: "listener stopped",
      });
      yield* store.enqueueOutbox(achatNote("c", { bindingRevision: 3 }));
      yield* store.deleteAChatBinding("root", null, "unbound");
      expect(yield* store.getOutbox("cmd-c")).toMatchObject({
        state: "abandoned",
        lastError: "unbound",
      });
      yield* store.enqueueOutbox(achatNote("d", { bindingRevision: 4 }));
      expect(yield* store.abandonPendingAChatOutbox("root", "manual")).toBe(1);
    }),
  ),
);

it.effect("switching a root off stops its listener and abandons its pending notes", () =>
  inMemory(
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.putMode("root", { enabled: true, source: "owner" }, null);
      yield* store.putAChatBinding(binding());
      yield* store.enqueueOutbox(achatNote("a", { bindingRevision: 1 }));
      yield* store.putMode("root", { enabled: false, source: "owner" }, null);
      expect(yield* store.getAChatBinding("root")).toMatchObject({
        listenerEnabled: false,
        revision: 2,
      });
      expect((yield* store.getOutbox("cmd-a"))?.state).toBe("abandoned");
      yield* store.putMode("root", { enabled: false, source: "owner" }, null);
      expect((yield* store.getAChatBinding("root"))?.revision).toBe(2);
    }),
  ),
);

const page = (over: Partial<Parameters<OrchStore["Service"]["commitAChatPage"]>[0]> = {}) => ({
  rootThreadId: "root",
  expectedBindingRevision: 1,
  identity: "@umcode/main",
  api: "https://chat.example.test",
  nextCursor: "c-1",
  batchId: "batch-1",
  messageIds: ["m1", "m2"],
  outbox: achatNote("batch-1"),
  ...over,
});

it.effect("commits seen rows, cursor and note together, once per message", () =>
  inMemory(
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.putMode("root", { enabled: true, source: "owner" }, null);
      yield* store.putAChatBinding(binding());
      const first = yield* store.commitAChatPage(page());
      expect(first).toMatchObject({
        committed: true,
        freshMessageIds: ["m1", "m2"],
        outboxRow: { kind: "achat", bindingRevision: 1, threadId: "root", state: "pending" },
      });
      expect(yield* store.getAChatCursor("@umcode/main")).toMatchObject({ after: "c-1" });
      const replay = yield* store.commitAChatPage(
        page({
          nextCursor: "c-2",
          batchId: "batch-2",
          messageIds: ["m2", "m1"],
          outbox: achatNote("batch-2"),
        }),
      );
      expect(replay).toMatchObject({ committed: true, freshMessageIds: [], outboxRow: null });
      expect(yield* store.getAChatCursor("@umcode/main")).toMatchObject({ after: "c-2" });
      expect(yield* store.getOutbox("cmd-batch-2")).toBeNull();
    }),
  ),
);

it.effect("writes nothing from a page whose binding changed or whose write failed", () =>
  inMemory(
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.putMode("root", { enabled: true, source: "owner" }, null);
      yield* store.putAChatBinding(binding());
      yield* store.putAChatBinding(binding({ expectedRevision: 1 }));
      expect(yield* store.commitAChatPage(page())).toEqual({
        committed: false,
        reason: "binding_changed",
      });
      expect(yield* store.getAChatCursor("@umcode/main")).toBeNull();
      expect(yield* store.getOutbox("cmd-batch-1")).toBeNull();
      const broken = yield* store
        .commitAChatPage(
          page({
            expectedBindingRevision: 2,
            outbox: achatNote("batch-1", { createdBy: "nobody" as never }),
          }),
        )
        .pipe(Effect.flip);
      expect(broken).toBeInstanceOf(OrchStoreError);
      expect(yield* store.getAChatCursor("@umcode/main")).toBeNull();
      const retried = yield* store.commitAChatPage(page({ expectedBindingRevision: 2 }));
      expect(retried).toMatchObject({ committed: true, freshMessageIds: ["m1", "m2"] });
      yield* store.disableAChatListener("root", "off");
      expect(
        (yield* store.commitAChatPage(page({ expectedBindingRevision: 3, batchId: "b3" })))
          .committed,
      ).toBe(false);
      yield* store.putAChatBinding(binding({ expectedRevision: 3 }));
      yield* store.putMode("root", { enabled: false, source: "owner" }, null);
      expect(
        (yield* store.commitAChatPage(page({ expectedBindingRevision: 4, batchId: "b4" })))
          .committed,
      ).toBe(false);
    }),
  ),
);

it.effect("remembers which root sent a message for 14 days and seen ids for 7", () =>
  inMemory(
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.putMode("root", { enabled: true, source: "owner" }, null);
      yield* store.putAChatBinding(binding());
      yield* store.commitAChatPage(page());
      yield* store.recordAChatSent("@umcode/main", "sent-1", "root");
      expect(yield* store.lookupAChatSentRoot("@umcode/main", "sent-1")).toBe("root");
      expect(yield* store.lookupAChatSentRoot("@umcode/other", "sent-1")).toBeNull();
      const now = yield* DateTime.now;
      const past = DateTime.formatIso(DateTime.subtract(now, { days: 1 }));
      const future = DateTime.formatIso(DateTime.add(now, { days: 1 }));
      expect(yield* store.pruneAChatSent(past)).toBe(0);
      expect(yield* store.pruneAChatSeen(past)).toBe(0);
      expect(yield* store.pruneAChatSent(future)).toBe(1);
      expect(yield* store.pruneAChatSeen(future)).toBe(2);
      expect(yield* store.lookupAChatSentRoot("@umcode/main", "sent-1")).toBeNull();
    }),
  ),
);

it.effect(
  "deleteRoot atomically removes a-chat binding and abandons pending notes; disableAChatListener checks expected revision; putAChatBinding rejects disabled root when required",
  () =>
    inMemory(
      Effect.gen(function* () {
        const store = yield* OrchStore;
        yield* store.putMode("root", { enabled: true, source: "owner" }, null);
        yield* store.putMode("other", { enabled: true, source: "owner" }, null);
        const bound = yield* store.putAChatBinding(binding({ requireEnabledMode: true }));
        const note = yield* store.enqueueOutbox(
          achatNote("del-1", { bindingRevision: bound.revision }),
        );

        const wrongRev = yield* store.disableAChatListener("root", "stale", {
          identity: "@umcode/main",
          revision: 99,
        });
        expect(wrongRev).toBeNull();
        expect((yield* store.getAChatBinding("root"))?.listenerEnabled).toBe(true);

        const deleted = yield* store.transaction(
          store.deleteRoot("root", "2026-12-04T12:00:00.000Z"),
        );
        expect(deleted).toBe(true);
        expect(yield* store.getAChatBinding("root")).toBeNull();
        expect(yield* store.getOutbox(note.commandId)).toMatchObject({ state: "abandoned" });

        const freed = yield* store.putAChatBinding(
          binding({ rootThreadId: "other", requireEnabledMode: true }),
        );
        expect(freed.listenerEnabled).toBe(true);

        const disabledErr = yield* store
          .putAChatBinding(binding({ rootThreadId: "root", requireEnabledMode: true }))
          .pipe(Effect.flip);
        expect(disabledErr._tag).toBe("OrchModeDisabled");
      }),
    ),
);

it.effect(
  "deleteRoot archives the active plan and abandons its pending plan_decision outbox notes atomically",
  () =>
    inMemory(
      Effect.gen(function* () {
        const store = yield* OrchStore;
        yield* store.putMode("root", { enabled: true, source: "owner" }, null);
        yield* store.putMode("other", { enabled: true, source: "owner" }, null);
        yield* store.plans.init({
          planId: "plan_root_del",
          rootThreadId: "root",
          title: "Root Plan",
          createdBy: "root",
        });
        yield* store.plans.init({
          planId: "plan_other_live",
          rootThreadId: "other",
          title: "Other Plan",
          createdBy: "other",
        });
        const rootNote = yield* store.enqueueOutbox({
          commandId: "cmd-plan-root",
          messageId: "msg-plan-root",
          threadId: "root",
          kind: "plan_decision",
          dedupeKey: "plan_decision:plan_root_del:D1:2:root",
          subjectId: "plan_root_del/D1",
          fromRevision: 2,
          text: "Decision resolved",
          createdBy: "user",
        });
        const otherNote = yield* store.enqueueOutbox({
          commandId: "cmd-plan-other",
          messageId: "msg-plan-other",
          threadId: "other",
          kind: "plan_decision",
          dedupeKey: "plan_decision:plan_other_live:D1:2:root",
          subjectId: "plan_other_live/D1",
          fromRevision: 2,
          text: "Other resolved",
          createdBy: "user",
        });

        const deleted = yield* store.withThreadLock(
          "root",
          store.withPlanLock(
            "root",
            store.transaction(store.deleteRoot("root", "2026-12-05T00:00:00.000Z")),
          ),
        );
        expect(deleted).toBe(true);
        expect(yield* store.plans.getActive("root")).toBeNull();
        expect(yield* store.plans.get("plan_root_del")).toMatchObject({
          state: "archived",
          archiveReason: "root_deleted",
          archivedAt: "2026-12-05T00:00:00.000Z",
        });
        expect(yield* store.getOutbox(rootNote.commandId)).toMatchObject({
          state: "abandoned",
          lastError: "root deleted",
        });
        expect((yield* store.plans.getActive("other"))?.planId).toBe("plan_other_live");
        expect((yield* store.getOutbox(otherNote.commandId))?.state).toBe("pending");
      }),
    ),
);

it.effect("adds the role guidelines table at migration 6 and keeps an older file's data", () =>
  Effect.gen(function* () {
    const filename = yield* tempFile;
    yield* Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.putMode("root", { enabled: true, source: "owner" }, null);
    }).pipe(Effect.provide(layerFile(filename)));
    yield* Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      for (const statement of [
        ...V17_TO_V16_STATEMENTS,
        ...V10_TO_V9_STATEMENTS,
        "ALTER TABLE fork_orch_plan_nodes DROP COLUMN last_thread_id",
        "ALTER TABLE fork_orch_plan_nodes DROP COLUMN last_head",
        "ALTER TABLE fork_orch_members DROP COLUMN review_subject",
        "ALTER TABLE fork_orch_reservations DROP COLUMN review_subject",
        "DROP TABLE fork_orch_role_guidelines",
        "DROP INDEX fork_orch_outbox_question_pending",
        "DROP TABLE fork_orch_questions",
        "ALTER TABLE fork_orch_roles DROP COLUMN can_delegate",
        "ALTER TABLE fork_orch_modes DROP COLUMN unassigned_can_delegate",
        "DROP TABLE fork_orch_promotions",
        "PRAGMA user_version = 5",
      ]) {
        yield* sql.unsafe(statement);
      }
    }).pipe(Effect.provide(NodeSqliteClient.layer({ filename })));
    const seen = yield* Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const store = yield* OrchStore;
      yield* store.putRoleGuideline(null, "*", "Be brief.", 1);
      const [version] = yield* sql.unsafe<{ readonly user_version: number }>("PRAGMA user_version");
      return {
        version: version?.user_version,
        mode: yield* store.getMode("root"),
        rows: yield* store.listRoleGuidelines(null),
      };
    }).pipe(
      Effect.provide(Layer.mergeAll(layerFile(filename), NodeSqliteClient.layer({ filename }))),
    );
    expect(seen.version).toBe(KNOWN_VERSION);
    expect(seen.mode).toMatchObject({ enabled: true });
    expect(seen.rows.map((row) => row.slug).sort()).toEqual(
      Object.keys(DEFAULT_ROLE_GUIDELINES).sort(),
    );
    expect(seen.rows.find((row) => row.slug === "*")).toMatchObject({
      layer: "global",
      text: "Be brief.",
      revision: 2,
    });
    expect(seen.rows.find((row) => row.slug === "tester")).toMatchObject({ revision: 1 });
  }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
);

it.effect("enforces the role guideline CHECKs", () =>
  Effect.gen(function* () {
    const filename = yield* tempFile;
    yield* Effect.asVoid(OrchStore).pipe(Effect.provide(layerFile(filename)));
    const insert = (kind: string, root: string, slug: string, text: string) =>
      Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        return yield* sql
          .unsafe(
            `INSERT INTO fork_orch_role_guidelines (scope_kind, root_thread_id, slug, text, revision, updated_at) VALUES (?, ?, ?, ?, 1, 'x')`,
            [kind, root, slug, text],
          )
          .pipe(Effect.result);
      }).pipe(Effect.provide(NodeSqliteClient.layer({ filename })));
    const results = yield* Effect.all([
      insert("global", "", "spec-reviewer", "a".repeat(4097)),
      insert("global", "", "spec-reviewer", "é".repeat(2049)),
      insert("global", "", "spec-reviewer", "a\u0000b"),
      insert("global", "root-1", "*", "x"),
      insert("root", "", "tester", "x"),
      insert("other", "", "tester", "x"),
      insert("root", "root-1", "Tester", "x"),
      insert("root", "root-1", "t", "x"),
      insert("root", "root-1", "a_b", "x"),
    ]);
    expect(results.map((result) => result._tag)).toEqual(Array(9).fill("Failure"));
    const ok = yield* Effect.all([
      insert("global", "", "spec-reviewer", "a".repeat(4096)),
      insert("global", "", "high-reasoning-implementer", ""),
      insert("root", "root-1", "tester", "é".repeat(2048)),
      insert("root", "global", "tester", "x"),
      insert("root", "r".repeat(500), "tester", "x"),
    ]);
    expect(ok.map((result) => result._tag)).toEqual(Array(5).fill("Success"));
  }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
);

it.effect("checks the guideline revision, keeps tombstones and scopes its reads", () =>
  inBare(
    Effect.gen(function* () {
      const store = yield* OrchStore;
      const created = yield* store.putRoleGuideline(null, "tester", "one", 0);
      expect(created).toMatchObject({ layer: "global", revision: 1, text: "one" });
      const updated = yield* store.putRoleGuideline(null, "tester", "two", 1);
      expect(updated).toMatchObject({ revision: 2, text: "two" });
      const stale = yield* Effect.flip(store.putRoleGuideline(null, "tester", "three", 1));
      expect(stale).toBeInstanceOf(OrchStale);
      expect(stale).toMatchObject({ currentRevision: 2 });
      const staleCreate = yield* Effect.flip(store.putRoleGuideline("root-1", "tester", "x", 3));
      expect(staleCreate).toMatchObject({ currentRevision: 0 });
      yield* store.putRoleGuideline("root-1", "*", "mine", 0);
      yield* store.putRoleGuideline("root-2", "*", "theirs", 0);
      expect(
        (yield* store.listRoleGuidelines("root-1")).map((row) => `${row.layer}:${row.slug}`),
      ).toEqual(["global:tester", "root:*"]);
      expect(
        (yield* store.listRoleGuidelines(null)).map((row) => `${row.layer}:${row.slug}`),
      ).toEqual(["global:tester"]);
      const cleared = yield* store.putRoleGuideline(null, "tester", null, 2);
      expect(cleared).toMatchObject({ text: "", revision: 3 });
      expect(yield* store.listRoleGuidelines(null)).toMatchObject([{ text: "", revision: 3 }]);
      expect(yield* store.putRoleGuideline(null, "tester", "", 3)).toMatchObject({ revision: 3 });
      expect(yield* store.putRoleGuideline(null, "tester", "", 0).pipe(Effect.flip)).toMatchObject({
        currentRevision: 3,
      });
      expect(yield* store.putRoleGuideline(null, "*", "", 0)).toBeNull();
      expect(yield* store.putRoleGuideline("root-1", "*", "", 1)).toMatchObject({ revision: 2 });
      const reborn = yield* store.putRoleGuideline(null, "tester", "again", 3);
      expect(reborn).toMatchObject({ revision: 4 });
      const missing = yield* Effect.flip(store.putRoleGuideline(null, "ghost", "x", 0));
      expect(missing).toMatchObject({ _tag: "OrchRoleMissing", slug: "ghost" });
    }),
  ),
);

it.effect("keeps a root named global apart from the global row and has no thread id cap", () =>
  inBare(
    Effect.gen(function* () {
      const store = yield* OrchStore;
      const long = "t".repeat(300);
      yield* store.putRoleGuideline(null, "*", "GLOBAL", 0);
      yield* store.putRoleGuideline("global", "*", "ROOT-NAMED-GLOBAL", 0);
      yield* store.putRoleGuideline(long, "*", "LONG-ROOT", 0);
      const rows = (root: string | null) =>
        store
          .listRoleGuidelines(root)
          .pipe(Effect.map((list) => list.map((row) => `${row.layer}:${row.text}`)));
      expect(yield* rows(null)).toEqual(["global:GLOBAL"]);
      expect(yield* rows("global")).toEqual(["global:GLOBAL", "root:ROOT-NAMED-GLOBAL"]);
      expect(yield* rows(long)).toEqual(["global:GLOBAL", "root:LONG-ROOT"]);
      const edited = yield* store.putRoleGuideline("global", "*", "EDITED", 1);
      expect(edited).toMatchObject({ layer: "root", revision: 2 });
      expect(yield* rows(null)).toEqual(["global:GLOBAL"]);
    }),
  ),
);

it.effect("adds the review columns at migration 7 and keeps an older file's data", () =>
  Effect.gen(function* () {
    const filename = yield* tempFile;
    yield* Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.putMode("root", { enabled: true, source: "owner" }, null);
      yield* store.upsertMember({
        threadId: "kid",
        rootThreadId: "root",
        parentThreadId: "root",
        depth: 1,
        kind: "subagent",
        taskId: "task-kid",
        roleSlug: "reviewer",
        roleSource: "orch_delegate",
        source: "delegate",
      });
    }).pipe(Effect.provide(layerFile(filename)));
    yield* Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      for (const statement of [
        ...V17_TO_V16_STATEMENTS,
        ...V10_TO_V9_STATEMENTS,
        "ALTER TABLE fork_orch_plan_nodes DROP COLUMN last_thread_id",
        "ALTER TABLE fork_orch_plan_nodes DROP COLUMN last_head",
        "ALTER TABLE fork_orch_members DROP COLUMN review_subject",
        "ALTER TABLE fork_orch_reservations DROP COLUMN review_subject",
        "DROP INDEX fork_orch_outbox_question_pending",
        "DROP TABLE fork_orch_questions",
        "ALTER TABLE fork_orch_roles DROP COLUMN can_delegate",
        "ALTER TABLE fork_orch_modes DROP COLUMN unassigned_can_delegate",
        "DROP TABLE fork_orch_promotions",
        "PRAGMA user_version = 6",
      ]) {
        yield* sql.unsafe(statement);
      }
    }).pipe(Effect.provide(NodeSqliteClient.layer({ filename })));
    const seen = yield* Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const store = yield* OrchStore;
      const names = (table: string) =>
        sql
          .unsafe<{ readonly name: string }>(`SELECT name FROM pragma_table_info('${table}')`)
          .pipe(Effect.map((rows) => rows.map((row) => row.name)));
      return {
        version: (yield* sql.unsafe<{ readonly user_version: number }>("PRAGMA user_version"))[0]
          ?.user_version,
        kid: yield* store.getMember("kid"),
        members: yield* names("fork_orch_members"),
        reservations: yield* names("fork_orch_reservations"),
        nodes: yield* names("fork_orch_plan_nodes"),
      };
    }).pipe(
      Effect.provide(Layer.mergeAll(layerFile(filename), NodeSqliteClient.layer({ filename }))),
    );
    expect(seen.version).toBe(KNOWN_VERSION);
    expect(seen.kid).toMatchObject({ roleSlug: "reviewer", reviewSubject: null });
    expect(seen.members).toContain("review_subject");
    expect(seen.reservations).toContain("review_subject");
    expect(seen.nodes).toEqual(expect.arrayContaining(["last_thread_id", "last_head"]));
  }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
);

it.effect("keeps a member's review subject when a follow-up task reopens it", () =>
  inMemory(
    Effect.gen(function* () {
      const store = yield* OrchStore;
      const base = {
        threadId: "kid",
        rootThreadId: "root",
        parentThreadId: "root",
        depth: 1,
        kind: "subagent" as const,
        roleSlug: "reviewer",
        roleSource: "orch_delegate" as const,
        source: "delegate" as const,
      };
      yield* store.upsertMember({ ...base, taskId: "task-1", reviewSubject: "pr-1" });
      yield* store.markEnded("kid", "2026-01-01T00:00:00.000Z");
      const reopened = yield* store.upsertMember({
        ...base,
        taskId: "task-2",
        source: "follower",
        reviewSubject: null,
      });
      expect(reopened).toMatchObject({
        reviewSubject: "pr-1",
        taskId: "task-2",
        endedAt: null,
        roleSlug: "reviewer",
        roleSource: "orch_delegate",
      });
      const again = yield* store.upsertMember({
        ...base,
        taskId: "task-2",
        reviewSubject: "other",
      });
      expect(again.reviewSubject).toBe("pr-1");
    }),
  ),
);

it.effect("stores a reservation's review subject and hands it to the member identity", () =>
  inMemory(
    Effect.gen(function* () {
      const store = yield* OrchStore;
      const reserved = yield* store.reserve(
        reservation("k1", {
          roleSlug: "reviewer",
          roleSource: "orch_delegate",
          reviewSubject: "pr-9",
        }),
        5,
      );
      expect(reserved).toMatchObject({ row: { reviewSubject: "pr-9" }, created: true });
      yield* store.upsertMember({
        threadId: "kid",
        rootThreadId: "root",
        parentThreadId: "root",
        depth: 1,
        kind: "subagent",
        source: "follower",
      });
      yield* store.setMemberIdentity("kid", {
        roleSlug: "reviewer",
        roleSource: "orch_delegate",
        routeJson: null,
        reservationId: "id-k1",
        reviewSubject: "pr-9",
      });
      expect(yield* store.getMember("kid")).toMatchObject({
        roleSlug: "reviewer",
        reviewSubject: "pr-9",
      });
    }),
  ),
);

it.effect(
  "migration 8 keeps outbox rows, admits the question kinds and enforces the question CHECKs",
  () =>
    Effect.gen(function* () {
      const filename = yield* tempFile;
      yield* Effect.asVoid(OrchStore).pipe(Effect.provide(layerFile(filename)));
      const run = (statement: string) =>
        Effect.gen(function* () {
          const sql = yield* SqlClient.SqlClient;
          return yield* sql.unsafe(statement).pipe(Effect.result);
        }).pipe(Effect.provide(NodeSqliteClient.layer({ filename })));
      const outbox = (id: string, kind: string, subject: string) =>
        `INSERT INTO fork_orch_outbox (command_id, message_id, thread_id, kind, dedupe_key, subject_id, text, created_by, state, next_at, created_at, updated_at)
        VALUES ('${id}', '${id}-m', 'root', '${kind}', '${kind}:${id}', ${subject}, 'x', 'agent', 'pending', 'x', 'x', 'x')`;
      const question = (id: string, status: string, answer: string, blocking = 1) =>
        `INSERT INTO fork_orch_questions (question_id, root_thread_id, asker_thread_id, asker_depth, target_thread_id, question, blocking, status, answer, revision, created_at)
        VALUES ('${id}', 'root', 'kid', 1, 'root', 'q', ${blocking}, '${status}', ${answer}, 1, 'x')`;
      const results = yield* Effect.all([
        run(outbox("a", "parent_question", "'q-1'")),
        run(outbox("b", "question_answer", "'q-1'")),
        run(outbox("c", "parent_question", "NULL")),
        run(outbox("d", "unknown_kind", "'q-1'")),
        run(question("q-1", "open", "NULL")),
        run(question("q-2", "answered", "NULL")),
        run(question("q-3", "open", "'oops'")),
        run(question("q-4", "open", "NULL", 2)),
      ]);
      expect(results.map((result) => result._tag)).toEqual([
        "Success",
        "Success",
        "Failure",
        "Failure",
        "Success",
        "Failure",
        "Failure",
        "Failure",
      ]);
    }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
);

it.effect("migrates a version 8 file to 10, keeping outbox rows and seeding who can delegate", () =>
  Effect.gen(function* () {
    const filename = yield* tempFile;
    yield* Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.putMode("root", { enabled: true, source: "owner" }, null);
    }).pipe(Effect.provide(layerFile(filename)));
    const v8Outbox = QUESTION_MIGRATION.find((statement) =>
      statement.includes("CREATE TABLE fork_orch_outbox_v8"),
    )!.replace("fork_orch_outbox_v8", "fork_orch_outbox");
    const insertRow = (kind: string, id: string) =>
      `INSERT INTO fork_orch_outbox (command_id, message_id, thread_id, kind, dedupe_key, subject_id, from_revision, title, text, created_by, state, next_at, created_at, updated_at)
        VALUES ('${id}', 'm-${id}', 'root', '${kind}', 'd-${id}', 's-${id}', 1, 't', 'body ${id}', 'agent', 'pending', 'x', 'x', 'x')`;
    yield* Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      for (const statement of [
        ...V17_TO_V16_STATEMENTS,
        ...V10_TO_V9_STATEMENTS,
        "ALTER TABLE fork_orch_roles DROP COLUMN can_delegate",
        "ALTER TABLE fork_orch_modes DROP COLUMN unassigned_can_delegate",
        "DROP TABLE fork_orch_promotions",
        "DROP TABLE fork_orch_outbox",
        v8Outbox,
        insertRow("question_answer", "qa"),
        insertRow("plan_decision", "pd"),
        insertRow("unpark", "up"),
        "PRAGMA user_version = 8",
      ]) {
        yield* sql.unsafe(statement);
      }
      const refused = yield* sql.unsafe(insertRow("mode_enabled", "me")).pipe(Effect.result);
      expect(refused._tag).toBe("Failure");
    }).pipe(Effect.provide(NodeSqliteClient.layer({ filename })));
    const seen = yield* Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const store = yield* OrchStore;
      const [version] = yield* sql.unsafe<{ readonly user_version: number }>("PRAGMA user_version");
      const accepted = yield* sql.unsafe(insertRow("mode_enabled", "me")).pipe(Effect.result);
      const promotions = yield* sql.unsafe<{ readonly n: number }>(
        "SELECT count(*) AS n FROM fork_orch_promotions",
      );
      const indexes = yield* sql.unsafe<{ readonly name: string }>(
        "SELECT name FROM sqlite_master WHERE type = 'index' AND tbl_name = 'fork_orch_outbox' AND name LIKE 'fork_orch_outbox_%'",
      );
      return {
        version: version?.user_version,
        accepted: accepted._tag,
        promotions: promotions[0]?.n,
        indexes: indexes.map((row) => row.name).sort(),
        rows: [
          yield* store.getOutbox("qa"),
          yield* store.getOutbox("pd"),
          yield* store.getOutbox("up"),
        ],
        roles: new Map((yield* store.listRoles()).map((role) => [role.slug, role.canDelegate])),
        mode: yield* store.getMode("root"),
      };
    }).pipe(
      Effect.provide(Layer.mergeAll(layerFile(filename), NodeSqliteClient.layer({ filename }))),
    );
    expect(seen.version).toBe(KNOWN_VERSION);
    expect(seen.accepted).toBe("Success");
    expect(seen.promotions).toBe(0);
    expect(seen.indexes).toEqual([
      "fork_orch_outbox_achat_pending",
      "fork_orch_outbox_pending",
      "fork_orch_outbox_plan_pending",
      "fork_orch_outbox_question_pending",
      "fork_orch_outbox_unpark",
    ]);
    expect(seen.rows.map((row) => [row?.kind, row?.text])).toEqual([
      ["question_answer", "body qa"],
      ["plan_decision", "body pd"],
      ["unpark", "body up"],
    ]);
    expect(seen.roles.get("lead")).toBe(true);
    expect([...seen.roles].filter(([, canDelegate]) => canDelegate).map(([slug]) => slug)).toEqual([
      "lead",
      "fanout-orchestrator",
    ]);
    expect(seen.mode?.unassignedCanDelegate).toBe(false);
  }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
);

it.effect("migrates a v10 file keeping flag and outbox rows and accepting worker_bloat", () =>
  Effect.gen(function* () {
    const filename = yield* tempFile;
    yield* Effect.asVoid(OrchStore).pipe(Effect.provide(layerFile(filename)));
    const v10Flags = TODO_MIGRATION.find((statement) =>
      statement.startsWith("CREATE TABLE fork_orch_flags"),
    )!;
    const v10FlagIndex = TODO_MIGRATION.find((statement) =>
      statement.startsWith("CREATE INDEX fork_orch_flags_open"),
    )!;
    const v10Outbox = DELEGATION_MIGRATION.find((statement) =>
      statement.includes("CREATE TABLE fork_orch_outbox_v9"),
    )!.replace("fork_orch_outbox_v9", "fork_orch_outbox");
    const v10OutboxIndexes = DELEGATION_MIGRATION.filter((statement) =>
      /^CREATE (UNIQUE )?INDEX fork_orch_outbox_/.test(statement),
    );
    const insertFlag = (kind: string) =>
      `INSERT INTO fork_orch_flags (thread_id, kind, episode, detail_json, raised_at) VALUES ('t', '${kind}', 'e-${kind}', '{}', 'x')`;
    const insertOutbox = (kind: string) =>
      `INSERT INTO fork_orch_outbox (command_id, message_id, thread_id, kind, dedupe_key, text, created_by, state, next_at, created_at, updated_at)
        VALUES ('c-${kind}', 'm-${kind}', 'root', '${kind}', 'd-${kind}', 'body', 'agent', 'pending', 'x', 'x', 'x')`;
    yield* Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      for (const statement of [
        ...V17_TO_V16_STATEMENTS,
        ...V13_DROP_STATEMENTS,
        "DROP TABLE fork_orch_flags",
        v10Flags,
        v10FlagIndex,
        insertFlag("quiet"),
        "DROP TABLE fork_orch_outbox",
        v10Outbox,
        ...v10OutboxIndexes,
        insertOutbox("quiet"),
        "PRAGMA user_version = 10",
      ]) {
        yield* sql.unsafe(statement);
      }
      expect((yield* sql.unsafe(insertFlag("worker_bloat")).pipe(Effect.result))._tag).toBe(
        "Failure",
      );
      expect((yield* sql.unsafe(insertOutbox("worker_bloat")).pipe(Effect.result))._tag).toBe(
        "Failure",
      );
    }).pipe(Effect.provide(NodeSqliteClient.layer({ filename })));
    const seen = yield* Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const [version] = yield* sql.unsafe<{ readonly user_version: number }>("PRAGMA user_version");
      const flagRows = yield* sql.unsafe<{ readonly kind: string }>(
        "SELECT kind FROM fork_orch_flags ORDER BY kind",
      );
      const outboxRows = yield* sql.unsafe<{ readonly kind: string }>(
        "SELECT kind FROM fork_orch_outbox ORDER BY kind",
      );
      const indexes = yield* sql.unsafe<{ readonly name: string }>(
        "SELECT name FROM sqlite_master WHERE type = 'index' AND name LIKE 'fork_orch_flags_%' OR type = 'index' AND name LIKE 'fork_orch_outbox_%'",
      );
      const flag = yield* sql.unsafe(insertFlag("worker_bloat")).pipe(Effect.result);
      const outbox = yield* sql.unsafe(insertOutbox("worker_bloat")).pipe(Effect.result);
      return {
        version: version?.user_version,
        flagRows: flagRows.map((row) => row.kind),
        outboxRows: outboxRows.map((row) => row.kind),
        indexes: indexes.map((row) => row.name).sort(),
        accepted: [flag._tag, outbox._tag],
      };
    }).pipe(
      Effect.provide(Layer.mergeAll(layerFile(filename), NodeSqliteClient.layer({ filename }))),
    );
    expect(seen.version).toBe(KNOWN_VERSION);
    expect(seen.flagRows).toEqual(["quiet"]);
    expect(seen.outboxRows).toEqual(["quiet"]);
    expect(seen.indexes).toEqual([
      "fork_orch_flags_open",
      "fork_orch_outbox_achat_pending",
      "fork_orch_outbox_pending",
      "fork_orch_outbox_plan_pending",
      "fork_orch_outbox_question_pending",
      "fork_orch_outbox_unpark",
    ]);
    expect(seen.accepted).toEqual(["Success", "Success"]);
  }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
);

it.effect("round-trips who can delegate through roles and modes", () =>
  inMemory(
    Effect.gen(function* () {
      const store = yield* OrchStore;
      const write = {
        slug: "scout",
        label: "Scout",
        kind: "custom" as const,
        glyph: "bot",
        tint: "slate",
        inheritsFrom: null,
        upstreamRole: "general",
        chainJson: "[]",
        maxConcurrent: null,
        poolName: null,
        canDelegate: true,
        batchCompletions: true,
      };
      const created = yield* store.putRole(write, 0);
      expect(created.canDelegate).toBe(true);
      expect(created.batchCompletions).toBe(true);
      const cleared = yield* store.putRole(
        { ...write, canDelegate: false, batchCompletions: false },
        created.revision,
      );
      expect(cleared.canDelegate).toBe(false);
      expect(cleared.batchCompletions).toBe(false);
      expect((yield* store.listRoles()).find((role) => role.slug === "scout")).toMatchObject({
        canDelegate: false,
        batchCompletions: false,
      });
      const first = yield* store.putMode("root", { enabled: true, source: "owner" }, null);
      expect(first.unassignedCanDelegate).toBe(false);
      const on = yield* store.putMode(
        "root",
        { enabled: true, unassignedCanDelegate: true, source: "owner" },
        first.revision,
      );
      expect(on.unassignedCanDelegate).toBe(true);
      const kept = yield* store.putMode(
        "root",
        { enabled: true, maxDepth: 2, source: "owner" },
        on.revision,
      );
      expect(kept.unassignedCanDelegate).toBe(true);
      expect((yield* store.getMode("root"))?.unassignedCanDelegate).toBe(true);
    }),
  ),
);

const V9_SHA_A = "1".repeat(40);
const V9_SHA_B = "2".repeat(40);
const V9_HASH = "3".repeat(64);

const buildV9PlanFixture = (filename: string) => {
  const db = new NodeSqlite.DatabaseSync(filename);
  try {
    db.exec("PRAGMA foreign_keys = ON");
    for (const statement of [...V17_TO_V16_STATEMENTS, ...V10_DROP_STATEMENTS]) db.exec(statement);
    let sort = 0;
    const plan = (planId: string, root: string) =>
      db.exec(
        `INSERT INTO fork_orch_plans (plan_id, root_thread_id, title, state, revision, created_by, created_at, updated_at)
        VALUES ('${planId}', '${root}', 'Plan', 'active', 1, 'root', 'x', 'x')`,
      );
    const node = (planId: string, nodeId: string, kind: string, owned = "[]") =>
      db.exec(
        `INSERT INTO fork_orch_plan_nodes (plan_id, node_id, title, kind, status, owned_json, sort_key, revision, created_at, updated_at)
        VALUES ('${planId}', '${nodeId}', 'T', '${kind}', 'pending', '${owned}', ${sort++}, 1, 'x', 'x')`,
      );
    const update = (planId: string, nodeId: string, set: string) =>
      db.exec(
        `UPDATE fork_orch_plan_nodes SET ${set} WHERE plan_id = '${planId}' AND node_id = '${nodeId}'`,
      );
    const claimed = (attempt: string, at: string) =>
      `status = 'running', launch_attempt_id = '${attempt}', launch_count = 1, claimed_at = '${at}', started_at = '${at}'`;
    const doneNodes = (planId: string) => {
      node(planId, "reported", "review");
      update(planId, "reported", "status = 'done', finished_at = 'x'");
      node(planId, "verified", "lane", '["src/v.ts"]');
      db.exec(
        `INSERT INTO fork_orch_plan_stamps (plan_id, node_id, stamp_id, launch_attempt_id, worktree_path, base_commit_sha, verified_head_sha, diff_hash, policy_revision, changed_count, stats_json, verified_by, verified_at)
        VALUES ('${planId}', 'verified', 1, 'la_v', '/wt/v', '${V9_SHA_A}', '${V9_SHA_B}', '${V9_HASH}', 1, 1, '{}', 'root', 'x')`,
      );
      update(
        planId,
        "verified",
        `status = 'done', launch_attempt_id = 'la_v', launch_count = 1, claimed_at = 'x', worktree_path = '/wt/v', base_commit_sha = '${V9_SHA_A}', base_source = 'manual', stamp_id = 1, verified_head_sha = '${V9_SHA_B}', finished_at = 'x'`,
      );
    };

    plan("plan_old", "root-old");
    doneNodes("plan_old");
    db.exec(
      `UPDATE fork_orch_plans SET state = 'archived', archive_reason = 'owner_archive', archived_at = 'x' WHERE plan_id = 'plan_old'`,
    );

    plan("plan_a", "root-a");
    doneNodes("plan_a");
    node("plan_a", "decided", "decision");
    db.exec(
      `INSERT INTO fork_orch_plan_decisions (plan_id, decision_id, node_id, question, status, created_by, revision, created_at, updated_at)
      VALUES ('plan_a', 'D1', 'decided', 'Q?', 'pending', 'root', 1, 'x', 'x')`,
    );
    db.exec(
      `UPDATE fork_orch_plan_decisions SET status = 'resolved', answer = 'yes', resolved_by = 'owner', resolved_at = 'x' WHERE plan_id = 'plan_a'`,
    );
    update("plan_a", "decided", "status = 'done', finished_at = 'x'");
    node("plan_a", "reuse-unbound", "review");
    update(
      "plan_a",
      "reuse-unbound",
      `${claimed("la_ru", "2026-02-01T00:00:00.000Z")}, dispatch_command_id = 'plan-reuse:plan_a:reuse-unbound:la_ru', last_thread_id = 'thr-last'`,
    );
    node("plan_a", "reuse-bound", "review");
    update(
      "plan_a",
      "reuse-bound",
      `${claimed("la_rb", "2026-02-02T00:00:00.000Z")}, dispatch_command_id = 'plan-reuse:plan_a:reuse-bound:la_rb', thread_id = 'thr-bound', last_thread_id = 'thr-old'`,
    );
    node("plan_a", "plain", "lane", '["src/p.ts"]');
    update(
      "plan_a",
      "plain",
      `${claimed("la_pl", "2026-03-01T00:00:00.000Z")}, dispatch_command_id = 'cmd-plain', thread_id = 'thr-plain', last_thread_id = 'thr-prev', worktree_path = '/wt/p'`,
    );
    node("plan_a", "idle", "lane", '["src/i.ts"]');

    for (const statement of V9_RESTORE_STATEMENTS) db.exec(statement);
  } finally {
    db.close();
  }
};

const readRows = <A>(filename: string, statement: string): ReadonlyArray<A> => {
  const db = new NodeSqlite.DatabaseSync(filename);
  try {
    return db.prepare(statement).all() as unknown as ReadonlyArray<A>;
  } finally {
    db.close();
  }
};

const migrateV9Fixture = Effect.gen(function* () {
  const filename = yield* tempFile;
  yield* Effect.asVoid(OrchStore).pipe(Effect.provide(layerFile(filename)));
  buildV9PlanFixture(filename);
  yield* Effect.asVoid(OrchStore).pipe(Effect.provide(layerFile(filename)));
  return filename;
});

it.effect("migrates a v9 file whose archived plan holds done nodes and keeps T-C1 intact", () =>
  Effect.gen(function* () {
    const filename = yield* migrateV9Fixture;
    expect(
      readRows<{ user_version: number }>(filename, "PRAGMA user_version")[0]?.user_version,
    ).toBe(KNOWN_VERSION);
    expect(
      readRows<{ node_id: string; status: string; done_via: string | null }>(
        filename,
        "SELECT node_id, status, done_via FROM fork_orch_plan_nodes WHERE plan_id = 'plan_old' ORDER BY node_id",
      ),
    ).toEqual([
      { node_id: "reported", status: "done", done_via: "report" },
      { node_id: "verified", status: "done", done_via: "verify" },
    ]);
    const original = PLAN_MIGRATION.find((statement) =>
      statement.startsWith("CREATE TRIGGER fork_orch_plan_nodes_tc1_upd "),
    );
    expect(
      readRows<{ sql: string }>(
        filename,
        "SELECT sql FROM sqlite_master WHERE type = 'trigger' AND name = 'fork_orch_plan_nodes_tc1_upd'",
      ),
    ).toEqual([{ sql: original }]);
    const db = new NodeSqlite.DatabaseSync(filename);
    try {
      expect(() =>
        db.exec("UPDATE fork_orch_plan_nodes SET notes = 'x' WHERE plan_id = 'plan_old'"),
      ).toThrow("T-C1");
    } finally {
      db.close();
    }
    expect(
      readRows(filename, "SELECT 1 FROM fork_orch_plan_attempts WHERE plan_id = 'plan_old'"),
    ).toEqual([]);
  }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
);

it.effect("backfills done_via, in-flight reuse claims and running attempts from a v9 file", () =>
  Effect.gen(function* () {
    const filename = yield* migrateV9Fixture;
    expect(
      readRows<{ node_id: string; done_via: string | null; reuse_thread_id: string | null }>(
        filename,
        "SELECT node_id, done_via, reuse_thread_id FROM fork_orch_plan_nodes WHERE plan_id = 'plan_a' ORDER BY node_id",
      ),
    ).toEqual([
      { node_id: "decided", done_via: "decision", reuse_thread_id: null },
      { node_id: "idle", done_via: null, reuse_thread_id: null },
      { node_id: "plain", done_via: null, reuse_thread_id: null },
      { node_id: "reported", done_via: "report", reuse_thread_id: null },
      { node_id: "reuse-bound", done_via: null, reuse_thread_id: "thr-bound" },
      { node_id: "reuse-unbound", done_via: null, reuse_thread_id: "thr-last" },
      { node_id: "verified", done_via: "verify", reuse_thread_id: null },
    ]);
    expect(
      readRows(
        filename,
        "SELECT node_id, launch_attempt_id, owned_json, started_at, ended_at FROM fork_orch_plan_attempts ORDER BY node_id",
      ),
    ).toEqual([
      {
        node_id: "plain",
        launch_attempt_id: "la_pl",
        owned_json: '["src/p.ts"]',
        started_at: "2026-03-01T00:00:00.000Z",
        ended_at: null,
      },
      {
        node_id: "reuse-bound",
        launch_attempt_id: "la_rb",
        owned_json: "[]",
        started_at: "2026-02-02T00:00:00.000Z",
        ended_at: null,
      },
      {
        node_id: "reuse-unbound",
        launch_attempt_id: "la_ru",
        owned_json: "[]",
        started_at: "2026-02-01T00:00:00.000Z",
        ended_at: null,
      },
    ]);
    expect(
      readRows<{ workspace_path: string | null; ambient_json: string }>(
        filename,
        "SELECT workspace_path, ambient_json FROM fork_orch_plans WHERE plan_id = 'plan_a'",
      ),
    ).toEqual([{ workspace_path: null, ambient_json: "[]" }]);
    expect(
      readRows<{ evidence_kind: string; base_tree: string | null }>(
        filename,
        "SELECT evidence_kind, base_tree FROM fork_orch_plan_stamps WHERE plan_id = 'plan_a'",
      ),
    ).toEqual([{ evidence_kind: "commit", base_tree: null }]);
  }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
);

const decodePlanViewSync = Schema.decodeSync(PlanView);

const buildNearBudgetV9Fixture = (filename: string) => {
  const db = new NodeSqlite.DatabaseSync(filename);
  try {
    db.exec("PRAGMA foreign_keys = ON");
    for (const statement of [...V17_TO_V16_STATEMENTS, ...V10_DROP_STATEMENTS]) db.exec(statement);
    db.exec(
      `INSERT INTO fork_orch_plans (plan_id, root_thread_id, title, state, revision, created_by, created_at, updated_at)
      VALUES ('plan_b', 'root-b', 'Budget', 'active', 1, 'root', 'x', 'x')`,
    );
    const maxId = PLAN_LIMITS.maxThreadIdBytes;
    const bound = Math.floor(PLAN_LIMITS.maxPlanNodeThreadIdBytesTotal / maxId) - 1;
    const remainder = PLAN_LIMITS.maxPlanNodeThreadIdBytesTotal - (bound + 1) * maxId;
    for (let i = 0; i < 100; i++) {
      db.exec(
        `INSERT INTO fork_orch_plan_nodes (plan_id, node_id, title, kind, status, owned_json, sort_key, revision, created_at, updated_at)
        VALUES ('plan_b', 'n${i}', 'T', 'review', 'pending', '[]', ${i}, 1, 'x', 'x')`,
      );
    }
    const run = (index: number, set: string) =>
      db.exec(
        `UPDATE fork_orch_plan_nodes SET status = 'running', launch_attempt_id = 'la_${index}', launch_count = 1,
          claimed_at = '2026-02-01T00:00:00.000Z', started_at = '2026-02-01T00:00:00.000Z',
          dispatch_command_id = 'plan-reuse:plan_b:n${index}:la_${index}', ${set}
        WHERE plan_id = 'plan_b' AND node_id = 'n${index}'`,
      );
    for (let i = 0; i < bound; i++) {
      run(i, `thread_id = '${"r".repeat(maxId)}', last_thread_id = 'older-${i}'`);
    }
    run(bound, `last_thread_id = '${"u".repeat(maxId)}'`);
    run(bound + 1, `thread_id = '${"s".repeat(remainder)}', last_thread_id = 'older-last'`);
    for (const statement of V9_RESTORE_STATEMENTS) db.exec(statement);
  } finally {
    db.close();
  }
};

it.effect("keeps a near-budget v9 plan's migrated view under the thread-id and size bounds", () =>
  Effect.gen(function* () {
    const filename = yield* tempFile;
    yield* Effect.asVoid(OrchStore).pipe(Effect.provide(layerFile(filename)));
    buildNearBudgetV9Fixture(filename);
    const view = yield* Effect.gen(function* () {
      const store = yield* OrchStore;
      const snapshot = (yield* store.plans.getSnapshot("plan_b"))!;
      return buildPlanView(snapshot);
    }).pipe(Effect.provide(layerFile(filename)));

    const reserved = view.nodes.filter((node) => node.reuseThreadId !== undefined);
    expect(reserved).toHaveLength(1);
    expect(reserved[0]).toMatchObject({ threadId: null });
    expect(reserved[0]?.reuseThreadId).toBe("u".repeat(PLAN_LIMITS.maxThreadIdBytes));

    const counted = view.nodes.reduce(
      (sum, node) => sum + (node.threadId?.length ?? 0) + (node.reuseThreadId?.length ?? 0),
      0,
    );
    expect(counted).toBe(PLAN_LIMITS.maxPlanNodeThreadIdBytesTotal);
    expect(() => decodePlanViewSync(view)).not.toThrow();
    expect(Buffer.byteLength(JSON.stringify(view), "utf8")).toBeLessThan(PLAN_VIEW_MAX_BYTES);
  }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
);

const guidelineRows = (filename: string) =>
  readRows<{ scope_kind: string; slug: string; text: string; revision: number }>(
    filename,
    "SELECT scope_kind, slug, text, revision FROM fork_orch_role_guidelines ORDER BY scope_kind, root_thread_id, slug",
  );

const execRaw = (filename: string, ...statements: ReadonlyArray<string>) => {
  const db = new NodeSqlite.DatabaseSync(filename);
  try {
    for (const statement of statements) db.exec(statement);
  } finally {
    db.close();
  }
};

const SEEDED_REVISION: Readonly<Record<string, number>> = {
  lead: 4,
  speccer: 4,
  reviewer: 2,
  "fanout-orchestrator": 3,
};

it.effect(
  "seeds every default role guideline on a fresh file, at the revision its migrations reached",
  () =>
    Effect.gen(function* () {
      const filename = yield* tempFile;
      yield* Effect.asVoid(OrchStore).pipe(Effect.provide(layerFile(filename)));
      const rows = guidelineRows(filename);
      expect(rows.map((row) => row.scope_kind)).toEqual(Array(rows.length).fill("global"));
      expect(rows.map((row) => [row.slug, row.text, row.revision])).toEqual(
        Object.entries(DEFAULT_ROLE_GUIDELINES)
          .toSorted(([a], [b]) => (a < b ? -1 : 1))
          .map(([slug, text]) => [slug, text, SEEDED_REVISION[slug] ?? 1]),
      );
      expect(rows).toHaveLength(9);
      expect(rows.find((row) => row.slug === "reviewer")!.text).toContain("don't invent");
      expect(rows.find((row) => row.slug === "lead")!.text).toContain("lane's worker");
      const listed = yield* Effect.gen(function* () {
        const store = yield* OrchStore;
        return yield* store.listRoleGuidelines("root-1");
      }).pipe(Effect.provide(layerFile(filename)));
      expect(listed.map((row) => row.layer)).toEqual(Array(9).fill("global"));
    }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
);

it.effect("seeds only the missing defaults when upgrading a v11 file", () =>
  Effect.gen(function* () {
    const filename = yield* tempFile;
    yield* Effect.asVoid(OrchStore).pipe(Effect.provide(layerFile(filename)));
    execRaw(
      filename,
      ...V17_TO_V16_STATEMENTS,
      ...V13_DROP_STATEMENTS,
      "DELETE FROM fork_orch_role_guidelines",
      `INSERT INTO fork_orch_role_guidelines (scope_kind, root_thread_id, slug, text, revision, updated_at)
        VALUES ('global', '', 'tester', 'my tester rules', 4, 'edited')`,
      `INSERT INTO fork_orch_role_guidelines (scope_kind, root_thread_id, slug, text, revision, updated_at)
        VALUES ('global', '', 'reviewer', '', 2, 'cleared')`,
      "PRAGMA user_version = 11",
    );
    yield* Effect.asVoid(OrchStore).pipe(Effect.provide(layerFile(filename)));
    const rows = guidelineRows(filename);
    expect(rows.find((row) => row.slug === "tester")).toMatchObject({
      text: "my tester rules",
      revision: 4,
    });
    expect(rows.find((row) => row.slug === "reviewer")).toMatchObject({ text: "", revision: 2 });
    const seeded = rows.filter((row) => row.slug !== "tester" && row.slug !== "reviewer");
    expect(seeded.map((row) => [row.slug, row.text, row.revision])).toEqual(
      Object.entries(DEFAULT_ROLE_GUIDELINES)
        .filter(([slug]) => slug !== "tester" && slug !== "reviewer")
        .toSorted(([a], [b]) => (a < b ? -1 : 1))
        .map(([slug, text]) => [slug, text, SEEDED_REVISION[slug] ?? 1]),
    );
    expect(seeded).toHaveLength(7);
    expect(
      readRows<{ user_version: number }>(filename, "PRAGMA user_version")[0]?.user_version,
    ).toBe(KNOWN_VERSION);
  }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
);

it.effect("keeps a cleared default cleared when the file is reopened or migration 12 re-runs", () =>
  Effect.gen(function* () {
    const filename = yield* tempFile;
    yield* Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.putRoleGuideline(null, "lead", null, 4);
    }).pipe(Effect.provide(layerFile(filename)));
    const cleared = guidelineRows(filename);
    expect(cleared.find((row) => row.slug === "lead")).toMatchObject({ text: "", revision: 5 });
    yield* Effect.asVoid(OrchStore).pipe(Effect.provide(layerFile(filename)));
    expect(guidelineRows(filename)).toEqual(cleared);
    execRaw(filename, ...V17_TO_V16_STATEMENTS, ...V13_DROP_STATEMENTS, "PRAGMA user_version = 11");
    yield* Effect.asVoid(OrchStore).pipe(Effect.provide(layerFile(filename)));
    expect(guidelineRows(filename)).toEqual(cleared);
  }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
);

it.effect("checks the revision when a seeded default is edited", () =>
  inMemory(
    Effect.gen(function* () {
      const store = yield* OrchStore;
      const stale = yield* Effect.flip(store.putRoleGuideline(null, "tester", "mine", 0));
      expect(stale).toBeInstanceOf(OrchStale);
      expect(stale).toMatchObject({ currentRevision: 1 });
      expect(yield* store.putRoleGuideline(null, "tester", "mine", 1)).toMatchObject({
        text: "mine",
        revision: 2,
      });
    }),
  ),
);

it.effect("opens file-backed orchestration.sqlite in WAL mode with busy_timeout", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const directory = yield* fileSystem.makeTempDirectoryScoped({ prefix: "fork-orch-wal-" });
    const filename = path.join(directory, "orchestration.sqlite");

    const settings = yield* Effect.gen(function* () {
      yield* OrchStore;
      const sql = yield* SqlClient.SqlClient;
      const [mode] = yield* sql.unsafe<{ readonly journal_mode: string }>("PRAGMA journal_mode");
      const [timeout] = yield* sql.unsafe<{ readonly timeout: number }>("PRAGMA busy_timeout");
      return {
        journalMode: mode?.journal_mode?.toLowerCase(),
        busyTimeout: timeout?.timeout,
      };
    }).pipe(
      Effect.provide(Layer.provideMerge(layerFromSql(), NodeSqliteClient.layer({ filename }))),
    );

    expect(settings).toEqual({ journalMode: "wal", busyTimeout: 5000 });
  }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
);

it.effect("migrates a v13 file to v14, dropping T-D6 and enforcing transitive T-N15", () =>
  Effect.gen(function* () {
    const filename = yield* tempFile;
    yield* Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.putMode("root-v14", { enabled: true, source: "owner" }, null);
      yield* store.plans.init({
        planId: "plan_v14",
        rootThreadId: "root-v14",
        title: "Upgrade v14",
        createdBy: "root-v14",
        nodes: [
          { nodeId: "sl-perf", title: "Perf", kind: "review" },
          { nodeId: "release", title: "Release", kind: "review" },
        ],
      });
      yield* store.plans.claimNode("plan_v14", "sl-perf", {
        launchAttemptId: "la_perf",
        dispatchCommandId: "cmd-perf",
        clientRequestAlias: null,
        claimRootHead: null,
      });
      yield* store.plans.addDecision("plan_v14", {
        nodeId: "decision-d1",
        title: "Tag release?",
        question: "Tag v0.1.3?",
        dependsOn: ["sl-perf"],
        gates: ["release"],
        createdBy: "root-v14",
      });
    }).pipe(Effect.provide(layerFile(filename)));

    execRaw(filename, ...V17_TO_V16_STATEMENTS, ...V14_TO_V13_STATEMENTS);
    expect(
      readRows<{ user_version: number }>(filename, "PRAGMA user_version")[0]?.user_version,
    ).toBe(13);
    const v13Db = new NodeSqlite.DatabaseSync(filename);
    try {
      expect(() =>
        v13Db.exec(
          `UPDATE fork_orch_plan_decisions SET status = 'resolved', answer = 'Yes', resolved_by = 'owner', resolved_at = 'x' WHERE plan_id = 'plan_v14' AND decision_id = 'D1'`,
        ),
      ).toThrow("T-D6");
    } finally {
      v13Db.close();
    }

    yield* Effect.gen(function* () {
      const store = yield* OrchStore;
      const resolved = yield* store.plans.resolveDecision("plan_v14", "D1", {
        answer: "Tag v0.1.3",
        optionId: null,
        deferredFindingIds: [],
        resolvedBy: "owner",
      });
      expect(resolved?.decision.status).toBe("resolved");
      expect(resolved?.node.status).toBe("done");
      expect(resolved?.node.doneVia).toBe("decision");
      const blocked = yield* Effect.flip(
        store.plans.transitionNodeStatus("plan_v14", "release", {
          status: "done",
          doneVia: "direct",
        }),
      );
      expect(blocked._tag).toBe("OrchStoreError");
      const v14Db = new NodeSqlite.DatabaseSync(filename);
      try {
        expect(() =>
          v14Db.exec(
            `UPDATE fork_orch_plan_nodes SET status = 'done', done_via = 'direct' WHERE plan_id = 'plan_v14' AND node_id = 'release'`,
          ),
        ).toThrow("T-N15");
      } finally {
        v14Db.close();
      }
      yield* store.plans.transitionNodeStatus("plan_v14", "sl-perf", {
        status: "done",
        doneVia: "report",
      });
      const completed = yield* store.plans.transitionNodeStatus("plan_v14", "release", {
        status: "done",
        doneVia: "direct",
      });
      expect(completed?.status).toBe("done");
    }).pipe(Effect.provide(layerFile(filename)));

    expect(
      readRows<{ user_version: number }>(filename, "PRAGMA user_version")[0]?.user_version,
    ).toBe(KNOWN_VERSION);
    expect(
      readRows<{ name: string }>(
        filename,
        "SELECT name FROM sqlite_master WHERE type = 'trigger' AND name = 'fork_orch_plan_decisions_td6'",
      ),
    ).toEqual([]);
  }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
);

it.effect("migrates a v14 file to v15, widening produces/consumes CHECK and dropping T-N9", () =>
  Effect.gen(function* () {
    const filename = yield* tempFile;
    yield* Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.putMode("root-v15", { enabled: true, source: "owner" }, null);
      yield* store.plans.init({
        planId: "plan_v15",
        rootThreadId: "root-v15",
        title: "Upgrade v15",
        createdBy: "root-v15",
        nodes: [{ nodeId: "work", title: "Work", kind: "build" }],
      });
      yield* store.plans.claimNode("plan_v15", "work", {
        launchAttemptId: "la_v15",
        dispatchCommandId: "cmd-v15",
        clientRequestAlias: null,
        claimRootHead: null,
      });
    }).pipe(Effect.provide(layerFile(filename)));

    execRaw(filename, ...V17_TO_V16_STATEMENTS, ...V15_TO_V14_STATEMENTS);
    expect(
      readRows<{ user_version: number }>(filename, "PRAGMA user_version")[0]?.user_version,
    ).toBe(14);

    const ifaces64 = Array.from({ length: 64 }, (_, i) => `I${String(i).padStart(79, "z")}`);
    yield* Effect.gen(function* () {
      const store = yield* OrchStore;
      const blocked = yield* store.plans.transitionNodeStatus("plan_v15", "work", {
        status: "blocked",
        notes: "thread finished",
      });
      expect(blocked?.status).toBe("blocked");
      const updated = yield* store.plans.updateNode("plan_v15", "work", {
        produces: ifaces64,
        consumes: ifaces64,
      });
      expect(updated?.produces).toEqual(ifaces64);
      expect(updated?.consumes).toEqual(ifaces64);
    }).pipe(Effect.provide(layerFile(filename)));

    expect(
      readRows<{ user_version: number }>(filename, "PRAGMA user_version")[0]?.user_version,
    ).toBe(KNOWN_VERSION);
    expect(
      readRows<{ name: string }>(
        filename,
        "SELECT name FROM sqlite_master WHERE type = 'trigger' AND name = 'fork_orch_plan_nodes_tn9'",
      ),
    ).toEqual([]);
  }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
);

it.effect(
  "migrates a populated v15 file to v16, rebuilding decisions and backfilling node spec across active and archived plans",
  () =>
    Effect.gen(function* () {
      const filename = yield* tempFile;
      yield* Effect.asVoid(OrchStore).pipe(Effect.provide(layerFile(filename)));

      const ddl = (migration: ReadonlyArray<string>, prefix: string) => {
        const found = migration.find((statement) => statement.startsWith(prefix));
        if (found === undefined) throw new Error(`Missing DDL ${prefix}`);
        return found;
      };
      const crossTriggers = [
        "fork_orch_plans_tp4",
        "fork_orch_plan_nodes_tn4",
        "fork_orch_plan_edges_te1",
        "fork_orch_plan_edges_te4_ins",
        "fork_orch_plan_edges_te4_del",
        "fork_orch_plan_findings_tf5",
      ];
      execRaw(
        filename,
        "PRAGMA foreign_keys = OFF",
        ...V17_TO_V16_STATEMENTS,
        ...crossTriggers.map((name) => `DROP TRIGGER IF EXISTS ${name}`),
        "DROP TABLE fork_orch_plan_decisions",
        ddl(PLAN_MIGRATION, "CREATE TABLE fork_orch_plan_decisions "),
        ddl(PLAN_MIGRATION, "CREATE INDEX fork_orch_plan_decisions_pending "),
        ddl(PLAN_MIGRATION, "CREATE TRIGGER fork_orch_plan_decisions_td1 "),
        ddl(PLAN_MIGRATION, "CREATE TRIGGER fork_orch_plan_decisions_td2 "),
        ddl(PLAN_MIGRATION, "CREATE TRIGGER fork_orch_plan_decisions_td3 "),
        ddl(PLAN_MIGRATION, "CREATE TRIGGER fork_orch_plan_decisions_td4 "),
        ddl(PLAN_MIGRATION, "CREATE TRIGGER fork_orch_plan_decisions_td5 "),
        ddl(PLAN_MIGRATION, "CREATE TRIGGER fork_orch_plan_decisions_tc4_ins "),
        ddl(PLAN_MIGRATION, "CREATE TRIGGER fork_orch_plan_decisions_tc4_upd "),
        ddl(PLAN_MIGRATION, "CREATE TRIGGER fork_orch_plan_decisions_tc4_del "),
        ...crossTriggers.map((name) => ddl(PLAN_MIGRATION, `CREATE TRIGGER ${name} `)),
        "DROP TRIGGER IF EXISTS fork_orch_plan_nodes_tn8",
        "ALTER TABLE fork_orch_plan_nodes DROP COLUMN spec",
        ddl(PLAN_V2_MIGRATION, "CREATE TRIGGER fork_orch_plan_nodes_tn8 "),
        "PRAGMA user_version = 15",
        "PRAGMA foreign_keys = ON",
      );

      const v15Db = new NodeSqlite.DatabaseSync(filename);
      try {
        v15Db.exec("PRAGMA foreign_keys = ON");
        for (const root of ["root-v16-act", "root-v16-arch"]) {
          v15Db.exec(
            `INSERT INTO fork_orch_modes (thread_id, enabled, source, revision, updated_at)
              VALUES ('${root}', 1, 'owner', 1, 'x')`,
          );
        }
        v15Db.exec(
          `INSERT INTO fork_orch_plans (plan_id, root_thread_id, title, state, next_decision, revision, created_by, created_at, updated_at)
            VALUES ('plan_v16_act', 'root-v16-act', 'Active', 'active', 2, 1, 'root-v16-act', 'x', 'x')`,
        );
        v15Db.exec(
          `INSERT INTO fork_orch_plans (plan_id, root_thread_id, title, state, revision, created_by, created_at, updated_at)
            VALUES ('plan_v16_arch', 'root-v16-arch', 'Archived', 'active', 1, 'root-v16-arch', 'x', 'x')`,
        );
        const insertNode = (
          planId: string,
          nodeId: string,
          kind: string,
          notesSql: string,
          sortKey: number,
        ) =>
          v15Db.exec(
            `INSERT INTO fork_orch_plan_nodes (plan_id, node_id, title, kind, status, notes, sort_key, revision, created_at, updated_at)
              VALUES ('${planId}', '${nodeId}', '${nodeId}', '${kind}', 'pending', ${notesSql}, ${sortKey}, 1, 'x', 'x')`,
          );
        insertNode("plan_v16_act", "n-pend", "build", "'pending spec'", 0);
        insertNode("plan_v16_act", "n-run0", "build", "'unlaunched running spec'", 1);
        v15Db.exec(
          `UPDATE fork_orch_plan_nodes SET status = 'running', launch_attempt_id = 'la_run0', claimed_at = 'x'
            WHERE plan_id = 'plan_v16_act' AND node_id = 'n-run0'`,
        );
        insertNode("plan_v16_act", "n-pend-launched", "build", "'after retry'", 2);
        v15Db.exec(
          `UPDATE fork_orch_plan_nodes SET launch_count = 1
            WHERE plan_id = 'plan_v16_act' AND node_id = 'n-pend-launched'`,
        );
        insertNode("plan_v16_act", "n-run1", "build", "'launched running note'", 3);
        v15Db.exec(
          `UPDATE fork_orch_plan_nodes SET status = 'running', launch_attempt_id = 'la_run1', launch_count = 1, claimed_at = 'x'
            WHERE plan_id = 'plan_v16_act' AND node_id = 'n-run1'`,
        );
        insertNode("plan_v16_act", "n-fail", "build", "'failed note'", 4);
        v15Db.exec(
          `UPDATE fork_orch_plan_nodes SET status = 'failed', launch_count = 1
            WHERE plan_id = 'plan_v16_act' AND node_id = 'n-fail'`,
        );
        insertNode("plan_v16_act", "n-block", "build", "'blocked note'", 5);
        v15Db.exec(
          `UPDATE fork_orch_plan_nodes SET status = 'blocked'
            WHERE plan_id = 'plan_v16_act' AND node_id = 'n-block'`,
        );
        insertNode("plan_v16_act", "n-done", "build", "'done evidence'", 6);
        v15Db.exec(
          `UPDATE fork_orch_plan_nodes SET status = 'done', done_via = 'direct', finished_at = 'x'
            WHERE plan_id = 'plan_v16_act' AND node_id = 'n-done'`,
        );
        insertNode("plan_v16_act", "n-null", "build", "NULL", 7);
        insertNode("plan_v16_act", "decision-d1", "decision", "NULL", 8);
        v15Db.exec(
          `INSERT INTO fork_orch_plan_decisions (plan_id, decision_id, node_id, question, status, created_by, revision, created_at, updated_at)
            VALUES ('plan_v16_act', 'D1', 'decision-d1', 'Existing v15 decision?', 'pending', 'root-v16-act', 1, 'x', 'x')`,
        );

        insertNode("plan_v16_arch", "a-pend", "build", "'archived pending spec'", 0);
        insertNode("plan_v16_arch", "a-done", "build", "'archived done note'", 1);
        v15Db.exec(
          `UPDATE fork_orch_plan_nodes SET status = 'done', done_via = 'direct', finished_at = 'x'
            WHERE plan_id = 'plan_v16_arch' AND node_id = 'a-done'`,
        );
        v15Db.exec(
          `UPDATE fork_orch_plans SET state = 'archived', archive_reason = 'owner_archive', archived_at = 'x'
            WHERE plan_id = 'plan_v16_arch'`,
        );
        v15Db.exec("BEGIN");
        try {
          v15Db.exec(
            `INSERT INTO fork_orch_plan_nodes (plan_id, node_id, title, kind, status, sort_key, revision, created_at, updated_at)
              VALUES ('plan_v16_act', 'dec-too-long', 'D', 'decision', 'pending', 9, 1, 'x', 'x')`,
          );
          expect(() =>
            v15Db.exec(
              `INSERT INTO fork_orch_plan_decisions (plan_id, decision_id, node_id, question, status, created_by, revision, created_at, updated_at)
                VALUES ('plan_v16_act', 'D9', 'dec-too-long', '${"q".repeat(800)}', 'pending', 'root-v16-act', 1, 'x', 'x')`,
            ),
          ).toThrow("CHECK constraint failed");
        } finally {
          v15Db.exec("ROLLBACK");
        }
      } finally {
        v15Db.close();
      }

      const escapedOptions = Array.from({ length: PLAN_LIMITS.maxDecisionOptions }, (_, idx) => ({
        id: `opt-${idx}-${"a".repeat(PLAN_LIMITS.maxDecisionOptionId - 6)}`,
        label: "\u001f".repeat(PLAN_LIMITS.maxDecisionOptionLabel),
      }));
      expect(JSON.stringify(escapedOptions).length).toBeGreaterThan(3200);
      expect(JSON.stringify(escapedOptions).length).toBeLessThanOrEqual(6400);

      yield* Effect.gen(function* () {
        const store = yield* OrchStore;
        const actNodes = yield* store.plans.listNodes("plan_v16_act");
        const byId = new Map(actNodes.map((node) => [node.nodeId, node]));
        expect(byId.get("n-pend")).toMatchObject({ spec: "pending spec", notes: null });
        expect(byId.get("n-run0")).toMatchObject({ spec: "unlaunched running spec", notes: null });
        expect(byId.get("n-pend-launched")).toMatchObject({
          spec: "after retry",
          notes: "after retry",
        });
        expect(byId.get("n-run1")).toMatchObject({
          spec: "launched running note",
          notes: "launched running note",
        });
        expect(byId.get("n-fail")).toMatchObject({ spec: "failed note", notes: "failed note" });
        expect(byId.get("n-block")).toMatchObject({ spec: "blocked note", notes: "blocked note" });
        expect(byId.get("n-done")).toMatchObject({ spec: "done evidence", notes: "done evidence" });
        expect(byId.get("n-null")).toMatchObject({ spec: null, notes: null });

        const archNodes = yield* store.plans.listNodes("plan_v16_arch");
        const archById = new Map(archNodes.map((node) => [node.nodeId, node]));
        expect(archById.get("a-pend")).toMatchObject({
          spec: "archived pending spec",
          notes: null,
        });
        expect(archById.get("a-done")).toMatchObject({
          spec: "archived done note",
          notes: "archived done note",
        });

        const existingDec = yield* store.plans.getDecision("plan_v16_act", "D1");
        expect(existingDec).toMatchObject({
          decisionId: "D1",
          question: "Existing v15 decision?",
          context: null,
          supersedesDecisionId: null,
        });

        const created = yield* store.plans.addDecision("plan_v16_act", {
          nodeId: "decision-d2",
          title: "Follow-up",
          question: "q".repeat(800),
          context: "c".repeat(1200),
          supersedesDecisionId: "D1",
          options: escapedOptions,
          createdBy: "root-v16-act",
        });
        expect(created.decision).toMatchObject({
          decisionId: "D2",
          question: "q".repeat(800),
          context: "c".repeat(1200),
          supersedesDecisionId: "D1",
          options: escapedOptions,
        });
      }).pipe(Effect.provide(layerFile(filename)));

      const postDb = new NodeSqlite.DatabaseSync(filename);
      try {
        postDb.exec("PRAGMA foreign_keys = ON");
        expect(postDb.prepare("PRAGMA foreign_key_check").all()).toEqual([]);
        expect(
          (postDb.prepare("PRAGMA user_version").get() as { user_version: number }).user_version,
        ).toBe(KNOWN_VERSION);
        expect(
          postDb
            .prepare(
              "SELECT name FROM sqlite_master WHERE type = 'trigger' AND name = 'fork_orch_plan_decisions_td6'",
            )
            .all(),
        ).toEqual([]);
        expect(() =>
          postDb.exec(
            `UPDATE fork_orch_plan_nodes SET spec = 'mutated' WHERE plan_id = 'plan_v16_act' AND node_id = 'n-done'`,
          ),
        ).toThrow("T-N8");
        postDb.exec(
          `UPDATE fork_orch_plan_nodes SET notes = 'post-done runtime note' WHERE plan_id = 'plan_v16_act' AND node_id = 'n-done'`,
        );
        expect(() =>
          postDb.exec(
            `UPDATE fork_orch_plan_nodes SET notes = 'blocked' WHERE plan_id = 'plan_v16_arch' AND node_id = 'a-pend'`,
          ),
        ).toThrow("T-C1");
        expect(() =>
          postDb.exec(
            `UPDATE fork_orch_plan_decisions SET context = 'changed' WHERE plan_id = 'plan_v16_act' AND decision_id = 'D2'`,
          ),
        ).toThrow("T-D1");
        expect(() =>
          postDb.exec(
            `UPDATE fork_orch_plan_decisions SET supersedes_decision_id = NULL WHERE plan_id = 'plan_v16_act' AND decision_id = 'D2'`,
          ),
        ).toThrow("T-D1");
        postDb.exec(
          `INSERT INTO fork_orch_plan_nodes (plan_id, node_id, title, kind, status, sort_key, revision, created_at, updated_at)
            VALUES ('plan_v16_act', 'decision-bad', 'Bad', 'decision', 'pending', 20, 1, 'x', 'x')`,
        );
        expect(() =>
          postDb.exec(
            `INSERT INTO fork_orch_plan_decisions (plan_id, decision_id, node_id, question, status, created_by, revision, created_at, updated_at, supersedes_decision_id)
              VALUES ('plan_v16_act', 'D3', 'decision-bad', 'Self?', 'pending', 'root-v16-act', 1, 'x', 'x', 'D3')`,
          ),
        ).toThrow("CHECK constraint failed");
        expect(() =>
          postDb.exec(
            `INSERT INTO fork_orch_plan_decisions (plan_id, decision_id, node_id, question, status, created_by, revision, created_at, updated_at, supersedes_decision_id)
              VALUES ('plan_v16_act', 'D3', 'decision-bad', 'Missing?', 'pending', 'root-v16-act', 1, 'x', 'x', 'D99')`,
          ),
        ).toThrow("FOREIGN KEY constraint failed");
        expect(() =>
          postDb.exec(
            `INSERT INTO fork_orch_plan_decisions (plan_id, decision_id, node_id, question, status, created_by, revision, created_at, updated_at, context)
              VALUES ('plan_v16_act', 'D3', 'decision-bad', 'Long ctx?', 'pending', 'root-v16-act', 1, 'x', 'x', '${"c".repeat(1201)}')`,
          ),
        ).toThrow("CHECK constraint failed");
      } finally {
        postDb.close();
      }
    }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
);

it.effect(
  "migrates v16 to v18, seeding fanout roles, sort keys, guidelines, and preserving a colliding custom role",
  () =>
    Effect.gen(function* () {
      const freshFile = yield* tempFile;
      yield* Effect.asVoid(OrchStore).pipe(Effect.provide(layerFile(freshFile)));
      execRaw(
        freshFile,
        ...V17_TO_V16_STATEMENTS,
        `INSERT INTO fork_orch_roles (slug, label, kind, glyph, tint, inherits_from, upstream_role, chain_json, can_delegate, sort_key, revision, updated_at)
          VALUES ('custom-helper', 'Custom Helper', 'custom', 'bot', 'slate', NULL, 'general', '[]', 0, 8, 1, 'x')`,
      );
      expect(
        readRows<{ user_version: number }>(freshFile, "PRAGMA user_version")[0]?.user_version,
      ).toBe(16);

      const migratedRoles = yield* Effect.gen(function* () {
        const store = yield* OrchStore;
        return yield* store.listRoles();
      }).pipe(Effect.provide(layerFile(freshFile)));
      expect(
        readRows<{ user_version: number }>(freshFile, "PRAGMA user_version")[0]?.user_version,
      ).toBe(KNOWN_VERSION);
      expect(migratedRoles.find((role) => role.slug === "fanout-orchestrator")).toMatchObject({
        label: "Fan-out",
        kind: "preset",
        inheritsFrom: "speccer",
        upstreamRole: "general",
        glyph: "rocket",
        tint: "rose",
        canDelegate: true,
        batchCompletions: true,
        ownedBy: null,
        sortKey: 9,
        revision: 2,
      });
      expect(migratedRoles.find((role) => role.slug === "mechanical-implementer")).toMatchObject({
        label: "Fan-out Worker",
        kind: "preset",
        inheritsFrom: "implementer",
        upstreamRole: "implementation",
        glyph: "wrench",
        tint: "rose",
        canDelegate: false,
        batchCompletions: false,
        ownedBy: "fanout-orchestrator",
        sortKey: 10,
        revision: 2,
      });
      expect(
        migratedRoles
          .filter((role) => role.slug !== "fanout-orchestrator")
          .every((role) => role.batchCompletions === false),
      ).toBe(true);
      const freshGuidelines = guidelineRows(freshFile);
      expect(freshGuidelines.find((row) => row.slug === "fanout-orchestrator")).toEqual({
        scope_kind: "global",
        slug: "fanout-orchestrator",
        text: DEFAULT_ROLE_GUIDELINES["fanout-orchestrator"],
        revision: 3,
      });
      expect(freshGuidelines.find((row) => row.slug === "mechanical-implementer")).toEqual({
        scope_kind: "global",
        slug: "mechanical-implementer",
        text: DEFAULT_ROLE_GUIDELINES["mechanical-implementer"],
        revision: 1,
      });
      const badCheck = new NodeSqlite.DatabaseSync(freshFile);
      try {
        expect(() =>
          badCheck.exec(
            "UPDATE fork_orch_roles SET batch_completions = 2 WHERE slug = 'fanout-orchestrator'",
          ),
        ).toThrow("CHECK constraint failed");
      } finally {
        badCheck.close();
      }

      const collisionFile = yield* tempFile;
      yield* Effect.asVoid(OrchStore).pipe(Effect.provide(layerFile(collisionFile)));
      execRaw(
        collisionFile,
        ...V17_TO_V16_STATEMENTS,
        `INSERT INTO fork_orch_roles (slug, label, kind, glyph, tint, inherits_from, upstream_role, chain_json, can_delegate, sort_key, revision, updated_at)
          VALUES ('fanout-orchestrator', 'My Custom Fanout', 'custom', 'bot', 'cyan', NULL, 'general', '[]', 0, 8, 3, 'kept')`,
        `INSERT INTO fork_orch_role_guidelines (scope_kind, root_thread_id, slug, text, revision, updated_at)
          VALUES ('global', '', 'fanout-orchestrator', 'keep my custom rules', 2, 'kept')`,
      );
      const collidedRoles = yield* Effect.gen(function* () {
        const store = yield* OrchStore;
        return yield* store.listRoles();
      }).pipe(Effect.provide(layerFile(collisionFile)));
      expect(
        readRows<{ user_version: number }>(collisionFile, "PRAGMA user_version")[0]?.user_version,
      ).toBe(KNOWN_VERSION);
      expect(collidedRoles.find((role) => role.slug === "fanout-orchestrator")).toMatchObject({
        label: "My Custom Fanout",
        kind: "custom",
        glyph: "bot",
        tint: "cyan",
        canDelegate: false,
        batchCompletions: false,
        sortKey: 8,
        revision: 3,
      });
      expect(collidedRoles.find((role) => role.slug === "mechanical-implementer")).toMatchObject({
        label: "Mechanical Implementer",
        tint: "lime",
        kind: "preset",
        canDelegate: false,
        batchCompletions: false,
        ownedBy: null,
        sortKey: 9,
        revision: 1,
      });
      expect(
        guidelineRows(collisionFile).find((row) => row.slug === "fanout-orchestrator"),
      ).toEqual({
        scope_kind: "global",
        slug: "fanout-orchestrator",
        text: "keep my custom rules",
        revision: 2,
      });
    }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
);

const sha256 = (text: string) => NodeCrypto.createHash("sha256").update(text).digest("hex");

const roleDbRows = (filename: string) =>
  readRows<{
    slug: string;
    label: string;
    kind: string;
    tint: string;
    chain_json: string;
    can_delegate: number;
    batch_completions: number;
    owned_by: string | null;
    revision: number;
  }>(
    filename,
    "SELECT slug, label, kind, tint, chain_json, can_delegate, batch_completions, owned_by, revision FROM fork_orch_roles ORDER BY slug",
  );

const allGuidelineRows = (filename: string) =>
  readRows<{
    scope_kind: string;
    root_thread_id: string;
    slug: string;
    text: string;
    revision: number;
  }>(
    filename,
    "SELECT scope_kind, root_thread_id, slug, text, revision FROM fork_orch_role_guidelines ORDER BY scope_kind, root_thread_id, slug",
  );

it("keeps the SQL of shipped migrations 12 and 17 byte-identical", () => {
  const v12Slugs = ["*", "implementer", "tester", "speccer", "reviewer", "lead", "researcher"];
  expect(
    sha256(
      JSON.stringify(Object.entries(GUIDELINES_V1).filter(([slug]) => v12Slugs.includes(slug))),
    ),
  ).toBe("d633941e1c2e22aa152e91f0824df9a233b63d01c729dad8af5f1039cf2a2d98");
  expect(sha256(JSON.stringify(V17_ROLES))).toBe(
    "b9ad13e97c3ed649fc3735b5db966882ff931d7bcd9c4d0f1e48ba6b16da84ac",
  );
  expect(sha256(FANOUT_ROLES_MIGRATION.join("\n;\n"))).toBe(
    "826f81d786e55288b35dac506516731074e13203c2b5df9215945ad2a486455e",
  );
});

it("keeps every v18 guideline under the provider and SQLite byte limits", () => {
  for (const [slug, text] of Object.entries(GUIDELINES_V18)) {
    expect(Buffer.byteLength(text, "utf8"), slug).toBeLessThan(4000);
    expect(text.startsWith(GUIDELINES_V1[slug as keyof typeof GUIDELINES_V1]), slug).toBe(
      slug !== "fanout-orchestrator",
    );
  }
  expect(FANOUT_PARTS_MIGRATION.join("\n")).toContain("AND text = ");
});

it("keeps every v21 guideline under the byte limit and replaces only untouched previous defaults", () => {
  for (const [slug, text] of Object.entries(GUIDELINES_V21)) {
    expect(Buffer.byteLength(text, "utf8"), slug).toBeLessThan(4000);
  }
  expect(REVIEWER_REUSE_MIGRATION).toHaveLength(3);
  for (const statement of REVIEWER_REUSE_MIGRATION) expect(statement).toContain("AND text = ");
});

it.effect("upgrades untouched v20 reviewer guidelines and keeps owner edits and root rows", () =>
  Effect.gen(function* () {
    const filename = yield* tempFile;
    yield* Effect.asVoid(OrchStore).pipe(Effect.provide(layerFile(filename)));
    execRaw(
      filename,
      ...V21_TO_V20_STATEMENTS,
      `UPDATE fork_orch_role_guidelines SET text = 'my speccer rules', revision = 7 WHERE slug = 'speccer'`,
      `INSERT INTO fork_orch_role_guidelines (scope_kind, root_thread_id, slug, text, revision, updated_at)
        VALUES ('root', 'root-1', 'reviewer', '${GUIDELINES_V1.reviewer.replaceAll("'", "''")}', 3, 'kept')`,
    );
    const before = allGuidelineRows(filename);
    expect(before.find((row) => row.scope_kind === "global" && row.slug === "lead")).toMatchObject({
      text: GUIDELINES_V18.lead,
      revision: 2,
    });
    expect(
      before.find((row) => row.scope_kind === "global" && row.slug === "reviewer"),
    ).toMatchObject({ text: GUIDELINES_V1.reviewer, revision: 1 });
    expect(
      readRows<{ user_version: number }>(filename, "PRAGMA user_version")[0]?.user_version,
    ).toBe(20);

    yield* Effect.asVoid(OrchStore).pipe(Effect.provide(layerFile(filename)));
    const after = allGuidelineRows(filename);
    const global = (slug: string) =>
      after.find((row) => row.scope_kind === "global" && row.slug === slug);
    expect(global("lead")).toMatchObject({ text: GUIDELINES_V22.lead, revision: 4 });
    expect(global("reviewer")).toMatchObject({ text: GUIDELINES_V21.reviewer, revision: 2 });
    expect(global("speccer")).toMatchObject({ text: "my speccer rules", revision: 7 });
    expect(after.filter((row) => row.scope_kind === "root")).toEqual(
      before.filter((row) => row.scope_kind === "root"),
    );
    expect(
      readRows<{ user_version: number }>(filename, "PRAGMA user_version")[0]?.user_version,
    ).toBe(KNOWN_VERSION);
  }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
);

it("keeps every v22 guideline under the byte limit and replaces only untouched v21 defaults", () => {
  for (const [slug, text] of Object.entries(GUIDELINES_V22)) {
    expect(Buffer.byteLength(text, "utf8"), slug).toBeLessThan(4000);
  }
  expect(MID_LARGE_LEAD_MIGRATION).toHaveLength(2);
  for (const statement of MID_LARGE_LEAD_MIGRATION) expect(statement).toContain("AND text = ");
});

it.effect("upgrades untouched v21 lead guidelines and keeps owner edits and root rows", () =>
  Effect.gen(function* () {
    const filename = yield* tempFile;
    yield* Effect.asVoid(OrchStore).pipe(Effect.provide(layerFile(filename)));
    execRaw(
      filename,
      ...V22_TO_V21_STATEMENTS,
      `UPDATE fork_orch_role_guidelines SET text = 'my speccer rules', revision = 9 WHERE slug = 'speccer'`,
      `INSERT INTO fork_orch_role_guidelines (scope_kind, root_thread_id, slug, text, revision, updated_at)
        VALUES ('root', 'root-1', 'lead', '${GUIDELINES_V21.lead.replaceAll("'", "''")}', 3, 'kept')`,
    );
    const before = allGuidelineRows(filename);
    expect(before.find((row) => row.scope_kind === "global" && row.slug === "lead")).toMatchObject({
      text: GUIDELINES_V21.lead,
      revision: 3,
    });
    expect(
      readRows<{ user_version: number }>(filename, "PRAGMA user_version")[0]?.user_version,
    ).toBe(21);

    yield* Effect.asVoid(OrchStore).pipe(Effect.provide(layerFile(filename)));
    const after = allGuidelineRows(filename);
    const global = (slug: string) =>
      after.find((row) => row.scope_kind === "global" && row.slug === slug);
    expect(global("lead")).toMatchObject({ text: GUIDELINES_V22.lead, revision: 4 });
    expect(global("speccer")).toMatchObject({ text: "my speccer rules", revision: 9 });
    expect(global("reviewer")).toMatchObject({ text: GUIDELINES_V21.reviewer, revision: 2 });
    expect(after.filter((row) => row.scope_kind === "root")).toEqual(
      before.filter((row) => row.scope_kind === "root"),
    );
    expect(
      readRows<{ user_version: number }>(filename, "PRAGMA user_version")[0]?.user_version,
    ).toBe(KNOWN_VERSION);
  }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
);

it("keeps the v23 fanout guideline under the byte limit and replaces only the untouched v18 default", () => {
  expect(Buffer.byteLength(GUIDELINES_V23["fanout-orchestrator"], "utf8")).toBeLessThan(4000);
  expect(GUIDELINES_V23["fanout-orchestrator"]).not.toBe(GUIDELINES_V18["fanout-orchestrator"]);
});

it.effect(
  "upgrades the untouched v18 fanout guideline at v23 and keeps owner edits and root rows",
  () =>
    Effect.gen(function* () {
      const untouchedFile = yield* tempFile;
      yield* Effect.asVoid(OrchStore).pipe(Effect.provide(layerFile(untouchedFile)));
      execRaw(
        untouchedFile,
        ...V22_TO_V21_STATEMENTS,
        `INSERT INTO fork_orch_role_guidelines (scope_kind, root_thread_id, slug, text, revision, updated_at)
          VALUES ('root', 'root-1', 'fanout-orchestrator', '${GUIDELINES_V18["fanout-orchestrator"].replaceAll("'", "''")}', 3, 'kept')`,
      );
      const before = allGuidelineRows(untouchedFile);
      const globalBefore = before.find(
        (row) => row.scope_kind === "global" && row.slug === "fanout-orchestrator",
      );
      expect(globalBefore).toMatchObject({
        text: GUIDELINES_V18["fanout-orchestrator"],
        revision: 2,
      });

      yield* Effect.asVoid(OrchStore).pipe(Effect.provide(layerFile(untouchedFile)));
      const after = allGuidelineRows(untouchedFile);
      expect(
        after.find((row) => row.scope_kind === "global" && row.slug === "fanout-orchestrator"),
      ).toMatchObject({
        text: GUIDELINES_V23["fanout-orchestrator"],
        revision: globalBefore!.revision + 1,
      });
      expect(after.filter((row) => row.scope_kind === "root")).toEqual(
        before.filter((row) => row.scope_kind === "root"),
      );
      expect(
        readRows<{ user_version: number }>(untouchedFile, "PRAGMA user_version")[0]?.user_version,
      ).toBe(KNOWN_VERSION);

      const editedFile = yield* tempFile;
      yield* Effect.asVoid(OrchStore).pipe(Effect.provide(layerFile(editedFile)));
      execRaw(
        editedFile,
        ...V22_TO_V21_STATEMENTS,
        `UPDATE fork_orch_role_guidelines SET text = 'my fanout rules', revision = 9
          WHERE scope_kind = 'global' AND slug = 'fanout-orchestrator'`,
      );
      yield* Effect.asVoid(OrchStore).pipe(Effect.provide(layerFile(editedFile)));
      expect(
        allGuidelineRows(editedFile).find(
          (row) => row.scope_kind === "global" && row.slug === "fanout-orchestrator",
        ),
      ).toMatchObject({ text: "my fanout rules", revision: 9 });
    }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
);

it.effect("migrates a fresh file to v18 with the worker part, labels, flags and guidelines", () =>
  Effect.gen(function* () {
    const filename = yield* tempFile;
    yield* Effect.asVoid(OrchStore).pipe(Effect.provide(layerFile(filename)));
    const roles = roleDbRows(filename);
    expect(roles.find((row) => row.slug === "fanout-orchestrator")).toMatchObject({
      label: "Fan-out",
      tint: "rose",
      can_delegate: 1,
      batch_completions: 1,
      owned_by: null,
      revision: 2,
    });
    expect(roles.find((row) => row.slug === "mechanical-implementer")).toMatchObject({
      label: "Fan-out Worker",
      tint: "rose",
      can_delegate: 0,
      batch_completions: 0,
      owned_by: "fanout-orchestrator",
      revision: 2,
    });
    expect(roles.filter((row) => row.owned_by !== null).map((row) => row.slug)).toEqual([
      "mechanical-implementer",
    ]);
    const guidelines = guidelineRows(filename);
    expect(guidelines.find((row) => row.slug === "fanout-orchestrator")).toMatchObject({
      text: GUIDELINES_V23["fanout-orchestrator"],
      revision: 3,
    });
    for (const slug of ["lead", "speccer"] as const) {
      expect(guidelines.find((row) => row.slug === slug)).toMatchObject({
        text: GUIDELINES_V22[slug],
        revision: 4,
      });
    }
    expect(guidelines.find((row) => row.slug === "mechanical-implementer")).toMatchObject({
      text: GUIDELINES_V1["mechanical-implementer"],
      revision: 1,
    });
    const listed = yield* Effect.gen(function* () {
      const store = yield* OrchStore;
      return yield* store.listRoles();
    }).pipe(Effect.provide(layerFile(filename)));
    expect(listed.find((role) => role.slug === "mechanical-implementer")?.ownedBy).toBe(
      "fanout-orchestrator",
    );
    expect(listed.find((role) => role.slug === "lead")?.ownedBy).toBeNull();
    const db = new NodeSqlite.DatabaseSync(filename);
    try {
      expect(() =>
        db.exec("UPDATE fork_orch_roles SET owned_by = 'no-such-role' WHERE slug = 'tester'"),
      ).toThrow("FOREIGN KEY constraint failed");
    } finally {
      db.close();
    }
  }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
);

it.effect(
  "upgrades untouched v17 defaults and keeps owner edits, root guidelines, chains and cooldowns",
  () =>
    Effect.gen(function* () {
      const filename = yield* tempFile;
      yield* Effect.asVoid(OrchStore).pipe(Effect.provide(layerFile(filename)));
      const chain = JSON.stringify([
        {
          providerInstanceId: "codex",
          model: "gpt-5",
          options: [{ id: "reasoningEffort", value: "high" }],
        },
      ]);
      execRaw(
        filename,
        ...V18_TO_V17_STATEMENTS,
        `UPDATE fork_orch_role_guidelines SET text = 'my speccer rules', revision = 5 WHERE slug = 'speccer'`,
        `INSERT INTO fork_orch_role_guidelines (scope_kind, root_thread_id, slug, text, revision, updated_at)
          VALUES ('root', 'root-1', 'lead', '${GUIDELINES_V1.lead.replaceAll("'", "''")}', 3, 'kept')`,
        `INSERT INTO fork_orch_role_guidelines (scope_kind, root_thread_id, slug, text, revision, updated_at)
          VALUES ('root', 'root-1', 'fanout-orchestrator', 'root fanout rules', 4, 'kept')`,
        `UPDATE fork_orch_roles SET chain_json = '${chain}', revision = 7 WHERE slug = 'mechanical-implementer'`,
        `UPDATE fork_orch_roles SET chain_json = '${chain}' WHERE slug = 'fanout-orchestrator'`,
        `INSERT INTO fork_orch_cooldowns (provider_instance_id, model, reason, source_thread_id, detail, started_at, until_at)
          VALUES ('codex', 'gpt-5', 'owner', NULL, 'kept', '2026-12-01T00:00:00.000Z', '2099-01-01T00:00:00.000Z')`,
      );
      expect(
        readRows<{ user_version: number }>(filename, "PRAGMA user_version")[0]?.user_version,
      ).toBe(17);
      const before = allGuidelineRows(filename);
      expect(
        before.find((row) => row.slug === "lead" && row.scope_kind === "global"),
      ).toMatchObject({
        text: GUIDELINES_V1.lead,
        revision: 1,
      });

      yield* Effect.asVoid(OrchStore).pipe(Effect.provide(layerFile(filename)));
      expect(
        readRows<{ user_version: number }>(filename, "PRAGMA user_version")[0]?.user_version,
      ).toBe(KNOWN_VERSION);
      const after = allGuidelineRows(filename);
      const global = (slug: string) =>
        after.find((row) => row.scope_kind === "global" && row.slug === slug);
      expect(global("lead")).toMatchObject({ text: GUIDELINES_V22.lead, revision: 4 });
      expect(global("fanout-orchestrator")).toMatchObject({
        text: GUIDELINES_V23["fanout-orchestrator"],
        revision: 3,
      });
      expect(global("speccer")).toMatchObject({ text: "my speccer rules", revision: 5 });
      expect(after.filter((row) => row.scope_kind === "root")).toEqual(
        before.filter((row) => row.scope_kind === "root"),
      );
      expect(after.filter((row) => row.scope_kind === "root")).toHaveLength(2);
      expect(
        after.filter(
          (row) =>
            row.scope_kind === "global" &&
            !["lead", "speccer", "fanout-orchestrator", "reviewer"].includes(row.slug),
        ),
      ).toEqual(
        before.filter(
          (row) =>
            row.scope_kind === "global" &&
            !["lead", "speccer", "fanout-orchestrator", "reviewer"].includes(row.slug),
        ),
      );
      const roles = roleDbRows(filename);
      expect(roles.find((row) => row.slug === "mechanical-implementer")).toMatchObject({
        chain_json: chain,
        owned_by: "fanout-orchestrator",
        label: "Fan-out Worker",
        revision: 8,
      });
      expect(roles.find((row) => row.slug === "fanout-orchestrator")).toMatchObject({
        chain_json: chain,
        label: "Fan-out",
        revision: 2,
      });
      expect(
        readRows<{ model: string; detail: string }>(
          filename,
          "SELECT model, detail FROM fork_orch_cooldowns",
        ),
      ).toEqual([{ model: "gpt-5", detail: "kept" }]);
    }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
);

it.effect("leaves custom roles that clash with the fan-out slugs untouched", () =>
  Effect.gen(function* () {
    const filename = yield* tempFile;
    yield* Effect.asVoid(OrchStore).pipe(Effect.provide(layerFile(filename)));
    execRaw(
      filename,
      ...V17_TO_V16_STATEMENTS,
      `INSERT INTO fork_orch_roles (slug, label, kind, glyph, tint, inherits_from, upstream_role, chain_json, can_delegate, sort_key, revision, updated_at)
        VALUES ('mechanical-implementer', 'My Mech', 'custom', 'bot', 'cyan', NULL, 'general', '[]', 1, 8, 3, 'kept')`,
    );
    yield* Effect.asVoid(OrchStore).pipe(Effect.provide(layerFile(filename)));
    const roles = roleDbRows(filename);
    expect(roles.find((row) => row.slug === "mechanical-implementer")).toMatchObject({
      label: "My Mech",
      kind: "custom",
      tint: "cyan",
      can_delegate: 1,
      batch_completions: 0,
      owned_by: null,
      revision: 3,
    });
    expect(roles.find((row) => row.slug === "fanout-orchestrator")).toMatchObject({
      label: "Fan-out",
      kind: "preset",
      can_delegate: 1,
      batch_completions: 1,
      revision: 2,
    });
    expect(roles.filter((row) => row.owned_by !== null)).toEqual([]);
  }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
);

const planDetails = (filename: string, statement: string) => {
  const db = new NodeSqlite.DatabaseSync(filename);
  try {
    const params = Array.from({ length: statement.split("?").length - 1 }, () => "root");
    return db
      .prepare(`EXPLAIN QUERY PLAN ${statement}`)
      .all(...params)
      .map((row) => String(row.detail));
  } finally {
    db.close();
  }
};

const preparedWhile = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
  Effect.gen(function* () {
    const spy = vi.spyOn(NodeSqlite.DatabaseSync.prototype, "prepare");
    try {
      yield* effect;
      return spy.mock.calls.map(([statement]) => String(statement));
    } finally {
      spy.mockRestore();
    }
  });

const member = (
  threadId: string,
  over: Partial<Parameters<OrchStore["Service"]["upsertMember"]>[0]> = {},
) => ({
  threadId,
  rootThreadId: "root",
  parentThreadId: "root",
  depth: 1,
  kind: "subagent" as const,
  source: "delegate" as const,
  ...over,
});

it.effect("keeps ended members in membersOfEnabledRoots but not in the live candidates", () =>
  inMemory(
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.putMode("root", { enabled: true, source: "owner" }, null);
      yield* store.putMode("off", { enabled: false, source: "owner" }, null);
      yield* store.upsertMember(member("live"));
      yield* store.upsertMember(member("ended"));
      yield* store.upsertMember(member("deleted"));
      yield* store.upsertMember(
        member("elsewhere", { rootThreadId: "off", parentThreadId: "off" }),
      );
      yield* store.markEnded("ended", "2026-12-01T00:00:00.000Z");
      yield* store.softDeleteMember("deleted", "2026-12-01T00:00:00.000Z");
      const ids = (rows: ReadonlyArray<{ readonly threadId: string }>) =>
        rows.map((row) => row.threadId).toSorted();
      expect(ids(yield* store.membersOfEnabledRoots())).toEqual(["ended", "live"]);
      expect(ids(yield* store.liveCandidateMembersOfEnabledRoots())).toEqual(["live"]);
    }),
  ),
);

it.effect("reads many meta keys at once and leaves missing keys out", () =>
  inMemory(
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.setMeta("a", "1");
      yield* store.setMeta("b", "2");
      const found = yield* store.metaMany(["a", "missing", "b", "a"]);
      expect([...found]).toEqual([
        ["a", "1"],
        ["b", "2"],
      ]);
      expect((yield* store.metaMany([])).size).toBe(0);
      const many = Array.from({ length: 5_000 }, (_, index) => `k${index}`);
      yield* store.setMeta("k4999", "last");
      expect([...(yield* store.metaMany(many))]).toEqual([["k4999", "last"]]);
    }),
  ),
);

it.effect("returns exactly the keys under a prefix, at the range boundaries", () =>
  inMemory(
    Effect.gen(function* () {
      const store = yield* OrchStore;
      const keys = [
        "cascad",
        "cascade9",
        "cascade:",
        "cascade:a",
        "cascade:\u{10FFFF}",
        "cascade;",
        "cascadf",
        "z\u{10FFFF}",
        "z\u{10FFFF}x",
        "{",
        "a\u{1F600}",
        "a\u{1F600}x",
        "a\u{1F601}",
        "a\uFFFF",
      ];
      for (const key of keys) yield* store.setMeta(key, key.length.toString());
      const under = (prefix: string) =>
        store.metaWithPrefix(prefix).pipe(Effect.map((rows) => rows.map((row) => row.key)));
      expect(yield* under("cascade:")).toEqual(["cascade:", "cascade:a", "cascade:\u{10FFFF}"]);
      expect(yield* under("z\u{10FFFF}")).toEqual(["z\u{10FFFF}", "z\u{10FFFF}x"]);
      expect(yield* under("a\u{1F600}")).toEqual(["a\u{1F600}", "a\u{1F600}x"]);
      expect(yield* under("none:")).toEqual([]);
      expect(yield* under("")).toEqual(expect.arrayContaining(keys));
    }),
  ),
);

it.effect("plans metaWithPrefix and countActive as index searches", () =>
  Effect.gen(function* () {
    const filename = yield* tempFile;
    const statements = yield* Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.putMode("root", { enabled: true, source: "owner" }, null);
      return yield* preparedWhile(
        Effect.gen(function* () {
          yield* store.metaWithPrefix("cascade:");
          yield* store.activeCount("root", { treeCapped: true });
        }),
      );
    }).pipe(Effect.provide(layerFile(filename)));
    const find = (needle: string) => statements.find((statement) => statement.includes(needle))!;
    const prefixPlan = planDetails(filename, find("FROM fork_orch_meta"));
    expect(prefixPlan.join("\n")).toMatch(/SEARCH fork_orch_meta USING .*key>\? AND key<\?/);
    expect(prefixPlan.some((detail) => detail.startsWith("SCAN"))).toBe(false);
    const countPlan = planDetails(filename, find("AS n")).join("\n");
    expect(countPlan).toContain("fork_orch_reservations_live");
    expect(countPlan).not.toMatch(/SCAN r\b/);
  }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
);

it.effect("lists parents of live or recently ended children, bubbled markers notwithstanding", () =>
  inMemory(
    Effect.gen(function* () {
      yield* TestClock.setTime(Date.parse("2026-12-09T12:00:00.000Z"));
      const store = yield* OrchStore;
      yield* store.putMode("root", { enabled: true, source: "owner" }, null);
      yield* store.putMode("off", { enabled: false, source: "owner" }, null);
      const child = (
        threadId: string,
        parent: string,
        endedAt: string | null,
        over: Partial<Parameters<OrchStore["Service"]["upsertMember"]>[0]> = {},
      ) =>
        Effect.gen(function* () {
          yield* store.upsertMember(
            member(threadId, { parentThreadId: parent, taskId: `task-${threadId}`, ...over }),
          );
          if (endedAt !== null) yield* store.markEnded(threadId, endedAt);
        });
      const recent = "2026-12-09T11:00:00.000Z";
      yield* child("c-live", "p-live", null);
      yield* child("c-new", "p-new", recent);
      // The member row's task already bubbled, but a later task on the reused child may not have.
      yield* child("c-reused", "p-reused", recent);
      yield* store.setMeta("bubbled:c-reused:task-c-reused", recent);
      yield* child("c-old", "p-old", "2026-12-01T00:00:00.000Z");
      yield* child("c-gone", "p-gone", recent);
      yield* store.softDeleteMember("c-gone", recent);
      yield* child("w-done", "p-wdone", recent, {
        kind: "script_worker",
        taskId: null,
        scriptRunId: "run",
        callName: "call",
        attempt: 2,
      });
      yield* store.setMeta("bubbled:run:call~a2", recent);
      yield* child("c-off", "p-off", null, { rootThreadId: "off" });
      expect((yield* store.bubbleCandidateParents()).toSorted()).toEqual([
        "p-live",
        "p-new",
        "p-reused",
        "p-wdone",
      ]);
    }),
  ),
);

it.effect("prunes only routes whose reservation row is gone", () =>
  Effect.gen(function* () {
    const filename = yield* tempFile;
    yield* Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.putMode("root", { enabled: true, source: "owner" }, null);
      const claim = (origin: string, reservationId: string) => ({
        originCommandId: origin,
        rootThreadId: "root",
        activeAttempt: 0,
        activeClientRequestId: origin,
        activeCommandId: origin,
        activeReservationId: reservationId,
        targetJson: "null",
        routeJson: "{}",
      });
      yield* store.reserve(reservation("live"), null);
      yield* store.reserve(reservation("released"), null);
      yield* store.releaseReservation("id-released", "terminal");
      yield* store.claimRoute(claim("o-live", "id-live"), null);
      yield* store.claimRoute(claim("o-released", "id-released"), null);
      yield* store.claimRoute(claim("o-missing", "id-missing"), null);
      expect(yield* store.pruneOrphanRoutes()).toBe(1);
      expect(yield* store.getRoute("o-missing")).toBeNull();
      expect(yield* store.getRoute("o-live")).not.toBeNull();
      expect(yield* store.getRoute("o-released")).not.toBeNull();
      expect(yield* store.pruneOrphanRoutes()).toBe(0);
    }).pipe(Effect.provide(layerFile(filename)));
  }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
);

it.effect(
  "preserves an existing task_id and ended_at on fallback or preserveExistingTask upserts",
  () =>
    inMemory(
      Effect.gen(function* () {
        const store = yield* OrchStore;
        const base = {
          threadId: "c1",
          rootThreadId: "root",
          parentThreadId: "root",
          depth: 1,
          kind: "subagent" as const,
        };
        yield* store.upsertMember({ ...base, taskId: null, source: "delegate" });
        yield* store.markEnded("c1", "2026-01-01T00:00:00.000Z");
        const backfilled = yield* store.upsertMember({
          ...base,
          taskId: "task-1",
          source: "fallback",
        });
        expect(backfilled.taskId).toBe("task-1");
        expect(backfilled.endedAt).toBe("2026-01-01T00:00:00.000Z");

        const advanced = yield* store.upsertMember({
          ...base,
          taskId: "task-2",
          source: "follower",
        });
        expect(advanced.taskId).toBe("task-2");
        expect(advanced.endedAt).toBeNull();

        const afterFallbackRunning = yield* store.upsertMember({
          ...base,
          taskId: "task-1",
          source: "fallback",
        });
        expect(afterFallbackRunning.taskId).toBe("task-2");
        expect(afterFallbackRunning.endedAt).toBeNull();

        const afterPreserveRunning = yield* store.upsertMember({
          ...base,
          taskId: "task-1",
          source: "follower",
          preserveExistingTask: true,
        });
        expect(afterPreserveRunning.taskId).toBe("task-2");
        expect(afterPreserveRunning.endedAt).toBeNull();

        yield* store.markEnded("c1", "2026-01-02T00:00:00.000Z");
        const afterFallbackEnded = yield* store.upsertMember({
          ...base,
          taskId: "task-1",
          source: "fallback",
        });
        expect(afterFallbackEnded.taskId).toBe("task-2");
        expect(afterFallbackEnded.endedAt).toBe("2026-01-02T00:00:00.000Z");

        const afterPreserveEnded = yield* store.upsertMember({
          ...base,
          taskId: "task-1",
          source: "boot",
          preserveExistingTask: true,
        });
        expect(afterPreserveEnded.taskId).toBe("task-2");
        expect(afterPreserveEnded.endedAt).toBe("2026-01-02T00:00:00.000Z");

        yield* store.upsertMember({ ...base, taskId: "task-3", source: "follower" });
        expect(
          yield* store.markEnded("c1", "2026-01-03T00:00:00.000Z", { expectedTaskId: "task-2" }),
        ).toBe(false);
        expect((yield* store.getMember("c1"))?.endedAt).toBeNull();
        expect(
          yield* store.markEnded("c1", "2026-01-03T00:00:00.000Z", { expectedTaskId: "task-3" }),
        ).toBe(true);
        expect((yield* store.getMember("c1"))?.endedAt).toBe("2026-01-03T00:00:00.000Z");
      }),
    ),
);

interface SchemaObject {
  readonly type: string;
  readonly name: string;
  readonly tbl_name: string;
  readonly sql: string | null;
}

const schemaObjects = (db: NodeSqlite.DatabaseSync): ReadonlyArray<SchemaObject> =>
  db
    .prepare(
      "SELECT type, name, tbl_name, sql FROM sqlite_master WHERE type IN ('trigger', 'index') ORDER BY name",
    )
    .all() as unknown as ReadonlyArray<SchemaObject>;

const V24_NEW_OBJECTS = [
  "fork_orch_plan_findings_active",
  "fork_orch_plan_findings_closed_node",
  "fork_orch_plan_nodes_live",
  "fork_orch_plan_nodes_milestone",
  "fork_orch_plan_nodes_tn19",
  "fork_orch_plan_nodes_tn20",
  "fork_orch_plan_nodes_tn21",
  "sqlite_autoindex_fork_orch_plan_landed_interfaces_1",
];

const openV23Fixture = (filename: string): NodeSqlite.DatabaseSync => {
  const db = new NodeSqlite.DatabaseSync(filename);
  db.exec("PRAGMA foreign_keys = OFF");
  for (const [version, statements] of MIGRATIONS) {
    if (version > 23) break;
    for (const statement of statements) db.exec(statement);
  }
  db.exec("PRAGMA user_version = 23");
  db.exec("PRAGMA foreign_keys = ON");
  db.exec("PRAGMA recursive_triggers = ON");
  const plan = (planId: string, review: string) =>
    db.exec(
      `INSERT INTO fork_orch_plans (plan_id, root_thread_id, title, state, revision, created_by, created_at, updated_at${review === "" ? "" : ", review_state, review_revision"})
        VALUES ('${planId}', 'root-${planId}', 'Plan', 'active', 1, 'root', 'x', 'x'${review === "" ? "" : `, '${review}', 1`})`,
    );
  const node = (planId: string, nodeId: string, kind: string, sortKey: number) =>
    db.exec(
      `INSERT INTO fork_orch_plan_nodes (plan_id, node_id, title, kind, status, sort_key, revision, created_at, updated_at)
        VALUES ('${planId}', '${nodeId}', 'Node', '${kind}', 'pending', ${sortKey}, 1, 'x', 'x')`,
    );
  plan("plan_ok", "owner_approved");
  plan("plan_new", "");
  for (const planId of ["plan_ok", "plan_new"]) {
    node(planId, "lane", "lane", 0);
    node(planId, "build", "build", 1);
    node(planId, "review", "review", 2);
    node(planId, "gate", "decision", 3);
    db.exec(
      `UPDATE fork_orch_plan_nodes SET status = 'done', done_via = 'direct' WHERE plan_id = '${planId}' AND node_id = 'build'`,
    );
  }
  return db;
};

it.effect(
  "migrates v23 to v24 keeping every trigger and index, adding only the scale objects and backfilling review_pending",
  () =>
    Effect.gen(function* () {
      const filename = yield* tempFile;
      const db = openV23Fixture(filename);
      try {
        const before = schemaObjects(db);
        expect(before.map((o) => o.name)).toEqual(
          expect.arrayContaining([
            "fork_orch_plan_nodes_tn8",
            "fork_orch_plan_nodes_tn18_ins",
            "fork_orch_plan_nodes_running_resource",
            "fork_orch_plan_stamps_ts2",
            "fork_orch_reservations_live_resource",
          ]),
        );
        db.exec("PRAGMA foreign_keys = OFF");
        for (const statement of PLAN_SCALE_V24_MIGRATION) db.exec(statement);
        db.exec("PRAGMA user_version = 24");
        db.exec("PRAGMA foreign_keys = ON");
        const after = schemaObjects(db);
        const newNames = new Set(V24_NEW_OBJECTS);
        expect(after.filter((o) => !newNames.has(o.name))).toEqual(before);
        expect(
          after
            .filter((o) => newNames.has(o.name))
            .map((o) => o.name)
            .toSorted(),
        ).toEqual(V24_NEW_OBJECTS);
        expect(db.prepare("PRAGMA foreign_key_check").all()).toEqual([]);
        expect(
          db
            .prepare("SELECT plan_id, compacted_count FROM fork_orch_plans ORDER BY plan_id")
            .all()
            .map((row) => ({ ...row })),
        ).toEqual([
          { plan_id: "plan_new", compacted_count: 0 },
          { plan_id: "plan_ok", compacted_count: 0 },
        ]);
        expect(
          db
            .prepare("PRAGMA table_info(fork_orch_plan_landed_interfaces)")
            .all()
            .map((row) => [row.name, row.pk]),
        ).toEqual([
          ["plan_id", 1],
          ["interface_name", 2],
          ["producer_node_id", 3],
        ]);
        expect(
          db
            .prepare(
              "SELECT plan_id, node_id, review_pending, compacted_into FROM fork_orch_plan_nodes ORDER BY plan_id, sort_key",
            )
            .all()
            .map((row) => ({ ...row })),
        ).toEqual([
          { plan_id: "plan_new", node_id: "lane", review_pending: 1, compacted_into: null },
          { plan_id: "plan_new", node_id: "build", review_pending: 0, compacted_into: null },
          { plan_id: "plan_new", node_id: "review", review_pending: 0, compacted_into: null },
          { plan_id: "plan_new", node_id: "gate", review_pending: 0, compacted_into: null },
          { plan_id: "plan_ok", node_id: "lane", review_pending: 0, compacted_into: null },
          { plan_id: "plan_ok", node_id: "build", review_pending: 0, compacted_into: null },
          { plan_id: "plan_ok", node_id: "review", review_pending: 0, compacted_into: null },
          { plan_id: "plan_ok", node_id: "gate", review_pending: 0, compacted_into: null },
        ]);
      } finally {
        db.close();
      }

      const snapshot = yield* Effect.gen(function* () {
        const store = yield* OrchStore;
        return (yield* store.plans.getSnapshot("plan_new"))!;
      }).pipe(Effect.provide(layerFile(filename)));
      const lane = snapshot.nodes.find((n) => n.nodeId === "lane")!;
      expect(lane).toMatchObject({ reviewPending: true, compactedInto: null });
      expect(isNodeApproved(lane)).toBe(false);
      expect(isNodeApproved({ ...lane, kind: "hotfix" })).toBe(true);
      expect([...REVIEW_EXEMPT_KINDS].toSorted()).toEqual([
        "decision",
        "hotfix",
        "milestone",
        "review",
      ]);
      expect(snapshot.compactedCount).toBe(0);
      expect(snapshot.landedInterfaces).toEqual([]);
      expect(snapshot.landedProducers).toEqual(new Map());
    }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
);

it.effect("enforces the v24 milestone and compaction invariants", () =>
  Effect.gen(function* () {
    const filename = yield* tempFile;
    openV23Fixture(filename).close();
    yield* Effect.asVoid(OrchStore).pipe(Effect.provide(layerFile(filename)));
    const db = new NodeSqlite.DatabaseSync(filename);
    try {
      db.exec("PRAGMA foreign_keys = ON");
      db.exec("PRAGMA recursive_triggers = ON");
      const insert = (nodeId: string, kind: string, extra = "") =>
        db.exec(
          `INSERT INTO fork_orch_plan_nodes (plan_id, node_id, title, kind, status, sort_key, revision, created_at, updated_at${extra === "" ? "" : ", owned_json"})
            VALUES ('plan_new', '${nodeId}', 'Node', '${kind}', 'pending', 9, 1, 'x', 'x'${extra === "" ? "" : `, '${extra}'`})`,
        );
      const compact = (nodeId: string, into: string) =>
        db.exec(
          `UPDATE fork_orch_plan_nodes SET compacted_into = '${into}' WHERE plan_id = 'plan_new' AND node_id = '${nodeId}'`,
        );

      expect(() => insert("ms-owned", "milestone", '["a.ts"]')).toThrow(/CHECK constraint/);
      insert("ms", "milestone");
      db.exec(
        "UPDATE fork_orch_plan_nodes SET status = 'done', done_via = 'direct' WHERE plan_id = 'plan_new' AND node_id = 'ms'",
      );
      expect(() => insert("ms-two", "milestone")).toThrow(/UNIQUE constraint/);
      expect(() => compact("build", "review")).toThrow(/T-N19/);
      expect(() => compact("build", "missing")).toThrow(/T-N19/);
      compact("build", "ms");
      expect(() => compact("build", "ms")).toThrow(/T-N19/);
      expect(() =>
        db.exec(
          "UPDATE fork_orch_plan_nodes SET compacted_into = NULL WHERE plan_id = 'plan_new' AND node_id = 'build'",
        ),
      ).toThrow(/T-N19/);
      expect(() =>
        db.exec(
          "UPDATE fork_orch_plan_nodes SET status = 'pending' WHERE plan_id = 'plan_new' AND node_id = 'build'",
        ),
      ).toThrow(/CHECK constraint/);
      expect(() => compact("lane", "ms")).toThrow(/CHECK constraint/);
      for (const status of ["pending", "failed", "blocked"]) {
        expect(() =>
          db.exec(
            `UPDATE fork_orch_plan_nodes SET status = '${status}' WHERE plan_id = 'plan_new' AND node_id = 'ms'`,
          ),
        ).toThrow(/T-N21 cannot reopen completed milestone/);
      }
      db.exec(
        "UPDATE fork_orch_plan_nodes SET notes = 'still done' WHERE plan_id = 'plan_new' AND node_id = 'ms'",
      );
      expect(() =>
        db.exec(
          `INSERT INTO fork_orch_plan_nodes (plan_id, node_id, title, kind, status, sort_key, revision, created_at, updated_at, compacted_into)
            VALUES ('plan_new', 'pre', 'Node', 'lane', 'pending', 9, 1, 'x', 'x', 'ms')`,
        ),
      ).toThrow(/T-N20/);
      db.exec(
        "UPDATE fork_orch_plan_nodes SET review_pending = 0 WHERE plan_id = 'plan_new' AND node_id IN ('lane', 'build')",
      );
      insert("fix", "hotfix", '["a.ts"]');
      expect(
        db
          .prepare(
            "SELECT node_id, review_pending, compacted_into FROM fork_orch_plan_nodes WHERE plan_id = 'plan_new' AND node_id IN ('lane', 'build', 'fix') ORDER BY node_id",
          )
          .all()
          .map((row) => ({ ...row })),
      ).toEqual([
        { node_id: "build", review_pending: 0, compacted_into: "ms" },
        { node_id: "fix", review_pending: 0, compacted_into: null },
        { node_id: "lane", review_pending: 0, compacted_into: null },
      ]);
    } finally {
      db.close();
    }
  }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
);
