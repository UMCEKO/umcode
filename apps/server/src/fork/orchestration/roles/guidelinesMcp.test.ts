// @effect-diagnostics nodeBuiltinImport:off -- temp checkout fixture for the repo layer.
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { NodeHttpServer } from "@effect/platform-node";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { afterAll, describe, expect, it } from "@effect/vitest";
import {
  AuthOrchestrationOperateScope,
  AuthOrchestrationReadScope,
  EnvironmentId,
  ProviderInstanceId,
  ThreadId,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import { HttpBody, HttpClient, HttpRouter } from "effect/http";

import * as EnvironmentAuth from "../../../auth/EnvironmentAuth.ts";
import * as SessionStore from "../../../auth/SessionStore.ts";
import * as ServerConfig from "../../../config.ts";
import * as McpHttpServer from "../../../mcp/McpHttpServer.ts";
import * as McpInvocationContext from "../../../mcp/McpInvocationContext.ts";
import * as McpSessionRegistry from "../../../mcp/McpSessionRegistry.ts";
import * as McpToolAccess from "../../../mcp/McpToolAccess.ts";
import { liveThreadShell } from "../../../mcp/McpToolAccess.testkit.ts";
import * as MilestoneHub from "../../../milestones/MilestoneHub.ts";
import * as ThreadManagement from "../../../orchestration-v2/ThreadManagementService.ts";
import * as OrchestrationCommandReceipts from "../../../persistence/OrchestrationCommandReceipts.ts";
import * as ProjectService from "../../../project/ProjectService.ts";
import * as ServerSettings from "../../../serverSettings.ts";
import { handlerServices, scopeFor as tokenScope } from "../../fronts/testkit.ts";
import { applyMode } from "../membership.ts";
import {
  putMember,
  resetForTests as resetMembershipCache,
  type Membership,
} from "../membershipCache.ts";
import { member, Phase3World } from "../phase3.testkit.ts";
import { OrchStore, storeLayer as orchStoreLayer } from "../store.ts";
import { layerWithRoots } from "../testkit.ts";
import { refusalText } from "../visibility.ts";
import { resetLiveRolesForTests } from "./cache.ts";
import { defaultRoleGuideline, ROLE_CATALOG } from "./catalog.ts";
import { OrchRolesToolkit, rolesHandlersLayer } from "./mcp.ts";
import { deleteRole, loadRoles, resetRolesSnapshotForTests, saveRole } from "./store.ts";

const ROOT = "thread:gl-root";
const LEAD = "thread:gl-lead";
const NESTED = "thread:gl-nested";
const CAPPED = "thread:gl-capped";
const WORKER = "thread:gl-worker";
const SCRIPT = "thread:gl-script";
const PLAIN = "thread:gl-plain";
const FANOUT = "thread:gl-fanout";

const checkout = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "guidelines-mcp-"));
const REPO_MARKER = "REPO-IMPLEMENTER-MARKER";
NodeFS.mkdirSync(NodePath.join(checkout, ".umcode", "roles"), { recursive: true });
NodeFS.writeFileSync(
  NodePath.join(checkout, ".umcode", "roles", "implementer.md"),
  `- ${REPO_MARKER}\n`,
);
afterAll(() => NodeFS.rmSync(checkout, { recursive: true, force: true }));

const subagentOf = (parent: string) =>
  ({
    lineage: {
      rootThreadId: ThreadId.make(ROOT),
      parentThreadId: ThreadId.make(parent),
      relationshipToParent: "subagent",
    },
  }) as never;

const scriptShell = {
  lineage: {
    rootThreadId: ThreadId.make(ROOT),
    parentThreadId: ThreadId.make(LEAD),
    relationshipToParent: null,
    workflowStep: true,
  },
  workflowRun: { runId: "gl-child" },
} as never;

const world = () =>
  new Phase3World()
    .working(ROOT, { worktreePath: checkout })
    .working(LEAD, subagentOf(ROOT))
    .working(NESTED, subagentOf(LEAD))
    .working(CAPPED, subagentOf(NESTED))
    .working(WORKER, subagentOf(ROOT))
    .working(FANOUT, subagentOf(ROOT))
    .working(SCRIPT, scriptShell)
    .working(PLAIN);

const setup = Effect.gen(function* () {
  resetMembershipCache();
  resetRolesSnapshotForTests();
  resetLiveRolesForTests();
  const store = yield* OrchStore;
  const current = (yield* store.getMode(ROOT))!;
  applyMode(
    yield* store.putMode(
      ROOT,
      { enabled: true, maxDepth: 3, unassignedCanDelegate: false, source: "owner" },
      current.revision,
    ),
  );
  yield* loadRoles();
  yield* member(LEAD, ROOT, ROOT, { depth: 1, roleSlug: "lead", roleSource: "orch_delegate" });
  yield* member(NESTED, LEAD, ROOT, { depth: 2, roleSlug: "lead", roleSource: "orch_delegate" });
  yield* member(CAPPED, NESTED, ROOT, { depth: 3, roleSlug: "lead", roleSource: "orch_delegate" });
  yield* member(WORKER, ROOT, ROOT, {
    depth: 1,
    roleSlug: "implementer",
    roleSource: "orch_delegate",
  });
  yield* member(FANOUT, ROOT, ROOT, {
    depth: 1,
    roleSlug: "fanout-orchestrator",
    roleSource: "orch_delegate",
  });
  yield* member(SCRIPT, LEAD, ROOT, {
    depth: 2,
    kind: "script_worker",
    taskId: null,
    scriptRunId: "script-gl",
    callName: "call",
    attempt: 0,
    childRunId: "gl-child",
  });
});

const projects = Layer.mock(ProjectService.ProjectService)({ getById: () => Effect.succeedNone });

const provide = (
  fake: Phase3World,
  store: ReturnType<typeof layerWithRoots> = layerWithRoots([ROOT]),
) =>
  Effect.provide(
    McpToolAccess.HandlersLayer.layer(rolesHandlersLayer).pipe(
      Layer.provideMerge(Layer.mergeAll(fake.layer, store, projects)),
    ),
  );

interface Client {
  readonly access: "read-only" | "approval-required" | "auto-accept-edits" | "auto" | "full-access";
  readonly linked?: boolean;
}

const scopeLayer = (threadId: string | undefined, client?: Client) =>
  Layer.succeed(McpInvocationContext.McpInvocationContext, {
    environmentId: EnvironmentId.make("environment:guidelines"),
    requestNamespace: `provider:${threadId ?? "none"}`,
    thread:
      threadId === undefined
        ? undefined
        : {
            threadId: ThreadId.make(threadId),
            providerSessionId: `provider:${threadId}`,
            providerInstanceId: ProviderInstanceId.make("codex"),
          },
    client:
      client === undefined
        ? undefined
        : { sessionId: "client-session", label: "Test client", ...client },
    capabilities: new Set(["orchestration" as const]),
    issuedAt: 0,
  } as never);

type Input = Record<string, unknown>;
const decodeSuccess = Schema.decodeUnknownSync(
  OrchRolesToolkit.tools.t3_orch_guidelines.successSchema,
);
const decodeFailure = Schema.decodeUnknownSync(
  OrchRolesToolkit.tools.t3_orch_guidelines.failureSchema,
);

const call = (threadId: string | undefined, input: Input, client?: Client) =>
  Effect.gen(function* () {
    const toolkit = yield* OrchRolesToolkit;
    const parts = yield* toolkit
      .handle("t3_orch_guidelines", input as never)
      .pipe(Stream.unwrap, Stream.runCollect);
    const last = parts.at(-1)!;
    if (last.isFailure) {
      const failure = decodeFailure(last.result);
      return {
        isFailure: true as const,
        result: failure,
        code: failure.code,
        message: failure.message,
      };
    }
    return {
      isFailure: false as const,
      result: decodeSuccess(last.result),
      code: "",
      message: "",
    };
  }).pipe(Effect.provide(scopeLayer(threadId, client)));

const ok = (threadId: string, input: Input, client?: Client) =>
  call(threadId, input, client).pipe(
    Effect.map((outcome) => {
      expect(outcome.isFailure, JSON.stringify(outcome.result)).toBe(false);
      if (outcome.isFailure) throw new Error(outcome.message);
      return outcome.result;
    }),
  );

const refused = (threadId: string | undefined, input: Input, client?: Client) =>
  call(threadId, input, client).pipe(
    Effect.map((outcome) => {
      expect(outcome.isFailure, JSON.stringify(outcome.result)).toBe(true);
      return outcome;
    }),
  );

const rowsOf = Effect.gen(function* () {
  const store = yield* OrchStore;
  return yield* store.listRoleGuidelines(ROOT);
});

const revisionOf = (layer: "global" | "root", slug: string) =>
  rowsOf.pipe(
    Effect.map(
      (rows) => rows.find((row) => row.layer === layer && row.slug === slug)?.revision ?? 0,
    ),
  );

const FREE_SLUGS = ROLE_CATALOG.filter((role) => role.ownedBy === null).map((role) => role.slug);
const SEEDED_REVISION: Readonly<Record<string, number>> = {
  lead: 4,
  speccer: 4,
  reviewer: 2,
  "fanout-orchestrator": 3,
};

describe("t3_orch_guidelines list", () => {
  it.effect("lists metadata only: the wildcard first, then every live role", () =>
    Effect.gen(function* () {
      yield* setup;
      const listed = yield* ok(ROOT, { action: "list" });
      expect(listed.action).toBe("list");
      expect(listed.rootThreadId).toBe(ROOT);
      const entries = listed.entries!;
      expect(entries.map((entry) => entry.slug)).toEqual(["*", ...FREE_SLUGS]);
      expect(entries).toHaveLength(FREE_SLUGS.length + 1);
      expect(JSON.stringify(entries)).not.toContain('"text"');
      const withDefault = entries.filter((entry) => entry.builtInDefault !== null);
      expect(withDefault).toHaveLength(8);
      for (const entry of withDefault) {
        expect(entry.builtInDefault!.matchesGlobal, entry.slug).toBe(true);
        expect(entry.builtInDefault!.bytes, entry.slug).toBe(
          new TextEncoder().encode(defaultRoleGuideline(entry.slug)!).length,
        );
        expect(entry.global.revision, entry.slug).toBe(SEEDED_REVISION[entry.slug] ?? 1);
        expect(entry.global.cleared, entry.slug).toBe(false);
        expect(entry.root).toEqual({ bytes: 0, revision: 0, cleared: false });
      }
      expect(
        entries.filter((entry) => entry.builtInDefault === null).map((entry) => entry.slug),
      ).toEqual(["high-reasoning-implementer", "spec-reviewer"]);
    }).pipe(provide(world())),
  );

  it.effect(
    "drops a deleted custom role and brings back its tombstone revision when recreated",
    () =>
      Effect.gen(function* () {
        yield* setup;
        const create = saveRole("db-expert", {
          label: "DB expert",
          chain: [],
          expectedRevision: 0,
        });
        yield* create;
        yield* ok(ROOT, {
          action: "set",
          slug: "db-expert",
          scope: "root",
          text: "- Prefer migrations.",
          expectedRevision: 0,
        });
        yield* ok(ROOT, {
          action: "set",
          slug: "db-expert",
          scope: "root",
          text: "",
          expectedRevision: 1,
        });
        const before = (yield* ok(ROOT, { action: "list" })).entries!;
        expect(before.map((entry) => entry.slug)).toContain("db-expert");
        yield* deleteRole("db-expert");
        const during = (yield* ok(ROOT, { action: "list" })).entries!;
        expect(during.map((entry) => entry.slug)).not.toContain("db-expert");
        expect((yield* rowsOf).some((row) => row.slug === "db-expert" && row.revision === 2)).toBe(
          true,
        );
        yield* saveRole("db-expert", { label: "DB expert", chain: [], expectedRevision: 0 });
        const after = (yield* ok(ROOT, { action: "list" })).entries!;
        expect(after.find((entry) => entry.slug === "db-expert")).toMatchObject({
          root: { bytes: 0, revision: 2, cleared: true },
          builtInDefault: null,
        });
      }).pipe(provide(world())),
  );

  it.effect("lists a worker part only to its owner, yet get and set still reach it by slug", () =>
    Effect.gen(function* () {
      yield* setup;
      const slugsFor = (threadId: string) =>
        ok(threadId, { action: "list" }).pipe(
          Effect.map((listed) => listed.entries!.map((entry) => entry.slug)),
        );
      for (const threadId of [ROOT, LEAD]) {
        expect(yield* slugsFor(threadId), threadId).not.toContain("mechanical-implementer");
      }
      const owner = yield* slugsFor(FANOUT);
      expect(owner).toEqual(["*", ...ROLE_CATALOG.map((role) => role.slug)]);

      const got = yield* ok(ROOT, { action: "get", slug: "mechanical-implementer" });
      expect(got.entry).toMatchObject({
        slug: "mechanical-implementer",
        builtInDefault: { matchesGlobal: true },
      });
      const written = yield* ok(LEAD, {
        action: "set",
        slug: "mechanical-implementer",
        scope: "root",
        text: "- Recipe only.",
        expectedRevision: 0,
      });
      expect(written.written).toMatchObject({ slug: "mechanical-implementer", revision: 1 });
      expect(yield* slugsFor(ROOT)).not.toContain("mechanical-implementer");
    }).pipe(provide(world())),
  );
});

describe("t3_orch_guidelines get", () => {
  it.effect(
    "returns stored texts, the built-in default and a section-only preview for a role",
    () =>
      Effect.gen(function* () {
        yield* setup;
        const got = yield* ok(ROOT, { action: "get", slug: "lead" });
        const lead = defaultRoleGuideline("lead")!;
        expect(got.action).toBe("get");
        expect(got.entry).toMatchObject({
          slug: "lead",
          global: { text: lead, revision: 4, cleared: false },
          root: { text: "", bytes: 0, revision: 0, cleared: false },
          builtInDefault: { text: lead, matchesGlobal: true },
        });
        expect(got.preview!.role).toBe("lead");
        expect(got.preview!.rendered).toContain('<role_guidelines role="lead"');
        expect(got.preview!.rendered).toContain(lead.split("\n")[0]);
        const sections = got.preview!.sections;
        for (const section of sections) {
          expect(Object.keys(section).toSorted()).toEqual(
            ["applies", "bytes", "inherited", "layer", "path", "revision", "status"].toSorted(),
          );
        }
        const speccer = sections.find(
          (section) => section.layer === "global" && section.applies === "speccer",
        );
        expect(speccer).toMatchObject({ inherited: true, status: "ok" });
        expect(
          sections.find((section) => section.layer === "global" && section.applies === "lead"),
        ).toMatchObject({ inherited: false });
        expect(
          sections.some((section) => section.layer === "global" && section.applies === "*"),
        ).toBe(true);
      }).pipe(provide(world())),
  );

  it.effect("lets a nested lead read the root checkout's repo guideline in its preview", () =>
    Effect.gen(function* () {
      yield* setup;
      const got = yield* ok(NESTED, { action: "get", slug: "implementer" });
      const repo = got.preview!.sections.find(
        (section) => section.layer === "repo" && section.applies === "implementer",
      );
      expect(repo).toMatchObject({ status: "ok", path: ".umcode/roles/implementer.md" });
      expect(got.preview!.rendered).toContain(REPO_MARKER);
    }).pipe(provide(world())),
  );

  it.effect("previews only the wildcard layers for *", () =>
    Effect.gen(function* () {
      yield* setup;
      const got = yield* ok(ROOT, { action: "get", slug: "*" });
      expect(got.entry!.slug).toBe("*");
      expect(got.entry!.builtInDefault).toMatchObject({ text: defaultRoleGuideline("*") });
      const sections = got.preview!.sections;
      expect(sections.length).toBeGreaterThan(0);
      for (const section of sections) {
        expect(["repo", "global", "root"]).toContain(section.layer);
        expect(section.applies).toBe("*");
        expect(section.inherited).toBe(false);
      }
      expect(got.preview!.rendered).not.toContain(REPO_MARKER);
    }).pipe(provide(world())),
  );

  it.effect(
    "loads .umcode/roles/_all.md as the repo layer for * and attaches it to every role",
    () =>
      Effect.gen(function* () {
        const allCheckout = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "guidelines-all-"));
        try {
          const ALL_MARKER = "REPO-ALL-ROLES-MARKER";
          NodeFS.mkdirSync(NodePath.join(allCheckout, ".umcode", "roles"), { recursive: true });
          NodeFS.writeFileSync(
            NodePath.join(allCheckout, ".umcode", "roles", "_all.md"),
            `- ${ALL_MARKER}\n`,
          );
          NodeFS.writeFileSync(
            NodePath.join(allCheckout, ".umcode", "roles", "implementer.md"),
            `- ${REPO_MARKER}\n`,
          );
          yield* Effect.gen(function* () {
            yield* setup;
            const star = yield* ok(ROOT, { action: "get", slug: "*" });
            expect(
              star.preview!.sections.find(
                (section) => section.layer === "repo" && section.applies === "*",
              ),
            ).toMatchObject({ status: "ok", path: ".umcode/roles/_all.md" });
            expect(star.preview!.rendered).toContain(ALL_MARKER);
            expect(star.preview!.rendered).not.toContain(REPO_MARKER);

            const impl = yield* ok(ROOT, { action: "get", slug: "implementer" });
            expect(
              impl.preview!.sections.find(
                (section) => section.layer === "repo" && section.applies === "*",
              ),
            ).toMatchObject({ status: "ok", path: ".umcode/roles/_all.md" });
            expect(impl.preview!.rendered).toContain(ALL_MARKER);
            expect(impl.preview!.rendered).toContain(REPO_MARKER);
            expect(impl.preview!.rendered.indexOf(ALL_MARKER)).toBeLessThan(
              impl.preview!.rendered.indexOf(REPO_MARKER),
            );

            const lead = yield* ok(ROOT, { action: "get", slug: "lead" });
            expect(lead.preview!.rendered).toContain(ALL_MARKER);
          }).pipe(
            provide(
              new Phase3World()
                .working(ROOT, { worktreePath: allCheckout })
                .working(LEAD, subagentOf(ROOT))
                .working(NESTED, subagentOf(LEAD))
                .working(CAPPED, subagentOf(NESTED))
                .working(WORKER, subagentOf(ROOT))
                .working(SCRIPT, scriptShell)
                .working(PLAIN),
            ),
          );
        } finally {
          NodeFS.rmSync(allCheckout, { recursive: true, force: true });
        }
      }),
  );

  it.effect("needs a known slug for get, set and reset_default", () =>
    Effect.gen(function* () {
      yield* setup;
      for (const action of ["get", "set", "reset_default"]) {
        const missing = yield* refused(ROOT, {
          action,
          scope: "global",
          text: "x",
          expectedRevision: 0,
        });
        expect(missing.code).toBe("invalid_request");
        expect(missing.message).toBe(`slug is required for ${action}.`);
        const unknown = yield* refused(ROOT, {
          action,
          slug: "ghost-role",
          scope: "global",
          text: "x",
          expectedRevision: 0,
        });
        expect(unknown.message).toContain("Unknown role ghost-role. Roles: *, implementer");
      }
    }).pipe(provide(world())),
  );
});

describe("t3_orch_guidelines set", () => {
  it.effect("writes root then global, returning the committed write and the refreshed entry", () =>
    Effect.gen(function* () {
      yield* setup;
      const root = yield* ok(ROOT, {
        action: "set",
        slug: "implementer",
        scope: "root",
        text: "- Tree rule.",
        expectedRevision: 0,
      });
      expect(root.written).toEqual({ scope: "root", slug: "implementer", bytes: 12, revision: 1 });
      expect(root.entry?.root).toEqual({
        text: "- Tree rule.",
        bytes: 12,
        revision: 1,
        cleared: false,
      });
      expect(root.entry?.global.revision).toBe(1);
      const global = yield* ok(ROOT, {
        action: "set",
        slug: "implementer",
        scope: "global",
        text: "- Global rule.",
        expectedRevision: 1,
      });
      expect(global.written).toEqual({
        scope: "global",
        slug: "implementer",
        bytes: 14,
        revision: 2,
      });
      expect(global.entry?.global.text).toBe("- Global rule.");
      expect(global.entry?.builtInDefault?.matchesGlobal).toBe(false);
      expect(global.entry?.root.text).toBe("- Tree rule.");
    }).pipe(provide(world())),
  );

  it.effect("tells a missing text from an empty one, and clears without inventing rows", () =>
    Effect.gen(function* () {
      yield* setup;
      const missing = yield* refused(ROOT, {
        action: "set",
        slug: "tester",
        scope: "root",
        expectedRevision: 0,
      });
      expect(missing.message).toBe(
        'set requires scope, text (use "" to clear), and expectedRevision from list or get.',
      );
      for (const absent of [{ scope: "root" }, { text: "x" }, { scope: "root", text: "x" }]) {
        const partial = yield* refused(ROOT, { action: "set", slug: "tester", ...absent });
        expect(partial.message).toContain("set requires scope, text");
      }
      const absentClear = yield* ok(ROOT, {
        action: "set",
        slug: "tester",
        scope: "root",
        text: "",
        expectedRevision: 0,
      });
      expect(absentClear.written).toEqual({ scope: "root", slug: "tester", bytes: 0, revision: 0 });
      expect((yield* rowsOf).some((row) => row.layer === "root")).toBe(false);
      yield* ok(ROOT, {
        action: "set",
        slug: "tester",
        scope: "root",
        text: "- Keep.",
        expectedRevision: 0,
      });
      const cleared = yield* ok(ROOT, {
        action: "set",
        slug: "tester",
        scope: "root",
        text: "",
        expectedRevision: 1,
      });
      expect(cleared.written).toEqual({ scope: "root", slug: "tester", bytes: 0, revision: 2 });
      expect(cleared.entry?.root).toEqual({ text: "", bytes: 0, revision: 2, cleared: true });
    }).pipe(provide(world())),
  );

  it.effect("fails a stale edit and a stale clear, naming the current revision", () =>
    Effect.gen(function* () {
      yield* setup;
      yield* ok(ROOT, {
        action: "set",
        slug: "tester",
        scope: "root",
        text: "- First.",
        expectedRevision: 0,
      });
      const edit = yield* refused(ROOT, {
        action: "set",
        slug: "tester",
        scope: "root",
        text: "- Second.",
        expectedRevision: 0,
      });
      expect(edit.code).toBe("invalid_request");
      expect(edit.message).toBe("stale: current revision 1; call get and reapply your edit.");
      const clear = yield* refused(ROOT, {
        action: "set",
        slug: "tester",
        scope: "root",
        text: "",
        expectedRevision: 0,
      });
      expect(clear.message).toBe("stale: current revision 1; call get and reapply your edit.");
      expect(yield* revisionOf("root", "tester")).toBe(1);
      const stale = yield* refused(ROOT, {
        action: "set",
        slug: "tester",
        scope: "global",
        text: "- Global.",
        expectedRevision: 0,
      });
      expect(stale.message).toContain("current revision 1");
    }).pipe(provide(world())),
  );

  it.effect("rejects text over 4,096 UTF-8 bytes and text with a NUL, writing nothing", () =>
    Effect.gen(function* () {
      yield* setup;
      const before = yield* rowsOf;
      const wide = yield* refused(ROOT, {
        action: "set",
        slug: "tester",
        scope: "root",
        text: "é".repeat(2100),
        expectedRevision: 0,
      });
      expect(wide.code).toBe("invalid_request");
      expect(wide.message).toBe("Guidelines are at most 4096 bytes.");
      const nul = yield* refused(ROOT, {
        action: "set",
        slug: "tester",
        scope: "global",
        text: "a\u0000b",
        expectedRevision: 1,
      });
      expect(nul.message).toBe("Guidelines cannot contain NUL.");
      expect(yield* rowsOf).toEqual(before);
    }).pipe(provide(world())),
  );
});

describe("t3_orch_guidelines reset_default", () => {
  it.effect(
    "restores the built-in global text at the next revision and refuses a stale repeat",
    () =>
      Effect.gen(function* () {
        yield* setup;
        yield* ok(ROOT, {
          action: "set",
          slug: "implementer",
          scope: "global",
          text: "- Edited.",
          expectedRevision: 1,
        });
        const edited = yield* ok(ROOT, { action: "get", slug: "implementer" });
        expect(edited.entry?.builtInDefault?.matchesGlobal).toBe(false);
        const reset = yield* ok(ROOT, {
          action: "reset_default",
          slug: "implementer",
          expectedRevision: 2,
        });
        const text = defaultRoleGuideline("implementer")!;
        expect(reset.written).toEqual({
          scope: "global",
          slug: "implementer",
          bytes: new TextEncoder().encode(text).length,
          revision: 3,
        });
        expect(reset.entry?.global).toMatchObject({ text, revision: 3 });
        expect(reset.entry?.builtInDefault?.matchesGlobal).toBe(true);
        const stale = yield* refused(ROOT, {
          action: "reset_default",
          slug: "implementer",
          expectedRevision: 2,
        });
        expect(stale.message).toBe("stale: current revision 3; call get and reapply your edit.");
        expect(yield* revisionOf("global", "implementer")).toBe(3);
        const again = yield* ok(ROOT, {
          action: "reset_default",
          slug: "implementer",
          scope: "global",
          expectedRevision: 3,
        });
        expect(again.written?.revision).toBe(4);
      }).pipe(provide(world())),
  );

  it.effect("refuses the root scope, a role without a default, and a missing revision", () =>
    Effect.gen(function* () {
      yield* setup;
      const before = yield* rowsOf;
      const root = yield* refused(ROOT, {
        action: "reset_default",
        slug: "implementer",
        scope: "root",
        expectedRevision: 0,
      });
      expect(root.code).toBe("invalid_request");
      expect(root.message).toBe(
        'reset_default restores the global default; to clear this tree\'s override call set with scope "root" and text "".',
      );
      const none = yield* refused(ROOT, {
        action: "reset_default",
        slug: "spec-reviewer",
        expectedRevision: 0,
      });
      expect(none.message).toBe(
        "Role spec-reviewer has no built-in default (*, implementer, tester, speccer, reviewer, lead, researcher).",
      );
      const revision = yield* refused(ROOT, { action: "reset_default", slug: "implementer" });
      expect(revision.message).toBe(
        "reset_default requires expectedRevision (the global revision from list or get).",
      );
      expect(yield* rowsOf).toEqual(before);
    }).pipe(provide(world())),
  );
});

interface Persona {
  readonly name: string;
  readonly thread: string;
  readonly shell?: Record<string, unknown>;
  readonly client?: Client;
  readonly rootSet: boolean;
  readonly globalWrite: boolean;
}

const fencedOrigin = {
  sessionId: "link-session",
  label: "Remote env",
  access: "approval-required",
};
const fullAccessOrigin = { sessionId: "link-session", label: "Remote env", access: "full-access" };

const PERSONAS: ReadonlyArray<Persona> = [
  {
    name: "a read-only client on the root",
    thread: ROOT,
    client: { access: "read-only" },
    rootSet: false,
    globalWrite: false,
  },
  {
    name: "a writable plan-mode lead",
    thread: LEAD,
    shell: { interactionMode: "plan" },
    rootSet: true,
    globalWrite: false,
  },
  {
    name: "a narrow-mode lead",
    thread: LEAD,
    shell: { runtimeMode: "auto-accept-edits" },
    rootSet: true,
    globalWrite: false,
  },
  {
    name: "a fenced linked-origin lead",
    thread: LEAD,
    shell: { linkOrigin: fencedOrigin },
    rootSet: true,
    globalWrite: false,
  },
  {
    name: "a full-access linked-origin lead",
    thread: LEAD,
    shell: { linkOrigin: fullAccessOrigin },
    rootSet: true,
    globalWrite: true,
  },
  { name: "a local full-access default-mode root", thread: ROOT, rootSet: true, globalWrite: true },
  { name: "a local full-access default-mode lead", thread: LEAD, rootSet: true, globalWrite: true },
];

describe("t3_orch_guidelines access by caller", () => {
  it.effect.each(PERSONAS)("gates each action for $name", (persona) => {
    const fake = world();
    return Effect.gen(function* () {
      yield* setup;
      fake.thread(persona.thread, persona.shell ?? {});
      const asCaller = (input: Input) => call(persona.thread, input, persona.client);
      const listed = yield* asCaller({ action: "list" });
      expect(listed.isFailure, JSON.stringify(listed.result)).toBe(false);
      const got = yield* asCaller({ action: "get", slug: "tester" });
      expect(got.isFailure, JSON.stringify(got.result)).toBe(false);

      const before = yield* rowsOf;
      const rootSet = yield* asCaller({
        action: "set",
        slug: "tester",
        scope: "root",
        text: "- Root rule.",
        expectedRevision: 0,
      });
      expect(rootSet.isFailure, JSON.stringify(rootSet.result)).toBe(!persona.rootSet);
      if (!persona.rootSet) {
        expect(rootSet.code).toBe("capability_denied");
        expect(yield* rowsOf).toEqual(before);
      } else {
        expect(yield* revisionOf("root", "tester")).toBe(1);
      }

      const globalBefore = yield* rowsOf;
      const globalSet = yield* asCaller({
        action: "set",
        slug: "tester",
        scope: "global",
        text: "- Global rule.",
        expectedRevision: 1,
      });
      expect(globalSet.isFailure, JSON.stringify(globalSet.result)).toBe(!persona.globalWrite);
      const reset = yield* asCaller({
        action: "reset_default",
        slug: "reviewer",
        expectedRevision: 2,
      });
      expect(reset.isFailure, JSON.stringify(reset.result)).toBe(!persona.globalWrite);
      if (persona.globalWrite) {
        expect(yield* revisionOf("global", "tester")).toBe(2);
        expect(yield* revisionOf("global", "reviewer")).toBe(3);
      } else {
        for (const denied of [globalSet, reset]) expect(denied.code).toBe("capability_denied");
        expect(yield* rowsOf).toEqual(globalBefore);
      }
    }).pipe(provide(fake));
  });
});

describe("t3_orch_guidelines callers that cannot use it", () => {
  const CASES: ReadonlyArray<readonly [string, string, string]> = [
    ["a worker", WORKER, "Your role (implementer) does not delegate; do this work yourself."],
    ["a depth-capped lead", CAPPED, "Your role (lead) does not delegate; do this work yourself."],
    ["a script worker", SCRIPT, "Workflow workers do not delegate; do this work yourself."],
    ["a thread outside any tree", PLAIN, refusalText("t3_orch_guidelines")],
  ];
  it.effect.each(CASES)("refuses every action to %s and writes nothing", ([, thread, message]) =>
    Effect.gen(function* () {
      yield* setup;
      const before = yield* rowsOf;
      const inputs: ReadonlyArray<Input> = [
        { action: "list" },
        { action: "get", slug: "implementer" },
        { action: "set", slug: "implementer", scope: "root", text: "- x", expectedRevision: 0 },
        { action: "set", slug: "implementer", scope: "global", text: "- x", expectedRevision: 1 },
        { action: "reset_default", slug: "implementer", expectedRevision: 1 },
      ];
      for (const input of inputs) {
        const outcome = yield* refused(thread, input);
        expect(outcome.code, JSON.stringify(input)).toBe("invalid_request");
        expect(outcome.message, JSON.stringify(input)).toBe(message);
      }
      expect(yield* rowsOf).toEqual(before);
    }).pipe(provide(world())),
  );

  it.effect("refuses an unscoped caller in the access wrapper, before the handler runs", () =>
    Effect.gen(function* () {
      yield* setup;
      const before = yield* rowsOf;
      for (const input of [
        { action: "list" },
        { action: "set", slug: "tester", scope: "root", text: "- x", expectedRevision: 0 },
        { action: "set", slug: "tester", scope: "global", text: "- x", expectedRevision: 1 },
      ] as const) {
        const outcome = yield* refused(undefined, input);
        expect(outcome.message).not.toBe(refusalText("t3_orch_guidelines"));
        expect(outcome.message).not.toContain("t3_orch_guidelines");
      }
      expect(yield* rowsOf).toEqual(before);
    }).pipe(provide(world())),
  );

  it.effect("re-reads the live mode in the handler when the tree is disabled mid-call", () => {
    const state = { reads: 0 };
    const racing = Layer.effect(
      OrchStore,
      Effect.gen(function* () {
        const base = yield* OrchStore;
        return {
          ...base,
          getMode: (threadId: string) =>
            threadId === ROOT && ++state.reads > 1
              ? base
                  .getMode(threadId)
                  .pipe(Effect.map((row) => (row === null ? null : { ...row, enabled: false })))
              : base.getMode(threadId),
        };
      }),
    ).pipe(Layer.provide(layerWithRoots([ROOT])));
    return Effect.gen(function* () {
      yield* setup;
      state.reads = 0;
      const before = yield* rowsOf;
      const outcome = yield* refused(ROOT, {
        action: "set",
        slug: "tester",
        scope: "root",
        text: "- x",
        expectedRevision: 0,
      });
      expect(state.reads).toBeGreaterThan(1);
      expect(outcome.code).toBe("invalid_request");
      expect(outcome.message).toBe(refusalText("t3_orch_guidelines"));
      expect(yield* rowsOf).toEqual(before);
    }).pipe(provide(world(), racing));
  });
});

const TOKENS = ["root", "lead", "capped", "worker", "sw", "plain"];
const MCP_ROOT = "thread-root";

const mcpThreads = Layer.mock(ThreadManagement.ThreadManagementService)({
  getThreadShell: (id) => {
    const base = liveThreadShell(id);
    return Effect.succeed(
      id === "thread-root" || id === "thread-plain"
        ? base
        : {
            ...base,
            lineage: {
              rootThreadId: ThreadId.make(MCP_ROOT),
              parentThreadId: ThreadId.make(MCP_ROOT),
              relationshipToParent: "subagent",
            },
          },
    );
  },
  getThreadRecords: () =>
    Effect.succeed({
      subagents: [{ origin: "app_owned", status: "running", completedAt: null }],
    } as never),
});

const mcpAuth = Layer.mock(EnvironmentAuth.EnvironmentAuth)({
  authenticateHttpRequest: () =>
    Effect.succeed({
      scopes: [AuthOrchestrationReadScope, AuthOrchestrationOperateScope],
    } as never),
});

const mcpSessions = Layer.mock(McpSessionRegistry.McpSessionRegistry)({
  resolve: (token) => Effect.succeed(TOKENS.includes(token) ? tokenScope(token) : undefined),
});

const mcpReceipts = Layer.mock(OrchestrationCommandReceipts.OrchestrationCommandReceiptRepository)({
  insertIfAbsent: () => Effect.succeed(true),
  upsert: () => Effect.void,
  getByCommandId: () => Effect.succeedNone,
});

const mcpEnvironment = Layer.mergeAll(
  NodeHttpServer.layerTest,
  ServerConfig.layerTest(process.cwd(), { prefix: "guidelines-mcp-" }).pipe(
    Layer.provide(NodeServices.layer),
  ),
  NodeServices.layer,
  NodeCrypto.layer,
);

const jsonLines = (text: string) =>
  text
    .split("\n")
    .filter((line) => line.startsWith("data: ") || line.startsWith("{"))
    .map((line) => JSON.parse(line.replace(/^data: /u, "")) as { id?: number });

interface RpcEnvelope {
  readonly id?: unknown;
  readonly error?: unknown;
  readonly result?: {
    readonly isError?: boolean;
    readonly tools?: ReadonlyArray<{ readonly name: string }>;
    readonly structuredContent?: Record<string, unknown>;
  };
}

const rpcEnvelope = (text: string): RpcEnvelope => {
  const message = jsonLines(text).find((entry) => entry.id === 2);
  if (message === undefined) throw new Error(`Missing JSON-RPC response 2 in ${text}`);
  return message as RpcEnvelope;
};

const mcpSession = (httpClient: HttpClient.HttpClient, token: string, exposure?: string) =>
  Effect.gen(function* () {
    const headers = {
      accept: "application/json, text/event-stream",
      authorization: `Bearer ${token}`,
      ...(exposure === undefined ? {} : { "t3-tool-exposure": exposure }),
    };
    const initialize = yield* httpClient.post("/mcp", {
      headers,
      body: HttpBody.text(
        `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"probe","version":"1.0.0"}}}`,
        "application/json",
      ),
    });
    const rpc = (method: string, params: object) =>
      httpClient
        .post("/mcp", {
          headers: {
            ...headers,
            "mcp-session-id": initialize.headers["mcp-session-id"]!,
            "mcp-protocol-version": "2025-06-18",
          },
          body: HttpBody.text(
            JSON.stringify({ jsonrpc: "2.0", id: 2, method, params }),
            "application/json",
          ),
        })
        .pipe(
          Effect.flatMap((response) => response.text),
          Effect.map(rpcEnvelope),
        );
    const call = (name: string, args: object) => rpc("tools/call", { name, arguments: args });
    return {
      tools: rpc("tools/list", {}).pipe(
        Effect.map((body) => (body.result?.tools ?? []).map((tool) => tool.name)),
      ),
      call,
      search: call("tool_search", { query: "role guidelines" }).pipe(
        Effect.map((body) =>
          ((body.result?.structuredContent?.tools as ReadonlyArray<{ name: string }>) ?? []).map(
            (tool) => tool.name,
          ),
        ),
      ),
      proxy: (arguments_: object) =>
        call("tool_call", { name: "t3_orch_guidelines", arguments: arguments_ }),
    };
  });

const seedMcpTree = Effect.gen(function* () {
  resetMembershipCache();
  resetRolesSnapshotForTests();
  resetLiveRolesForTests();
  const store = yield* OrchStore;
  const mode = yield* store.putMode(
    MCP_ROOT,
    { enabled: true, maxDepth: 2, unassignedCanDelegate: false, source: "owner" },
    null,
  );
  applyMode(mode);
  yield* loadRoles();
  const placements: ReadonlyArray<readonly [string, Membership]> = [
    [
      "thread-lead",
      {
        rootThreadId: MCP_ROOT,
        depth: 1,
        kind: "subagent",
        parentThreadId: MCP_ROOT,
        roleSlug: "lead",
      },
    ],
    [
      "thread-capped",
      {
        rootThreadId: MCP_ROOT,
        depth: 2,
        kind: "subagent",
        parentThreadId: "thread-lead",
        roleSlug: "lead",
      },
    ],
    [
      "thread-worker",
      {
        rootThreadId: MCP_ROOT,
        depth: 1,
        kind: "subagent",
        parentThreadId: MCP_ROOT,
        roleSlug: "implementer",
      },
    ],
    [
      "thread-sw",
      {
        rootThreadId: MCP_ROOT,
        depth: 2,
        kind: "script_worker",
        parentThreadId: "thread-lead",
        roleSlug: null,
      },
    ],
  ];
  for (const [threadId, membership] of placements) {
    yield* store.upsertMember({
      threadId,
      rootThreadId: membership.rootThreadId,
      parentThreadId: membership.parentThreadId!,
      depth: membership.depth,
      kind: membership.kind === "script_worker" ? "script_worker" : "subagent",
      roleSlug: membership.roleSlug,
      roleSource: membership.roleSlug === null ? null : "orch_delegate",
      ...(membership.kind === "script_worker"
        ? { taskId: null, scriptRunId: "script-gl", callName: "call", attempt: 0 }
        : {}),
      source: "delegate",
    });
    putMember(threadId, membership);
  }
  return mode;
});

const serveMcp = HttpRouter.serve(McpHttpServer.layer, {
  disableListenLog: true,
  disableLogger: true,
}).pipe(
  Layer.provide(
    Layer.mergeAll(
      handlerServices,
      MilestoneHub.layer,
      mcpThreads,
      mcpAuth,
      Layer.succeed(SessionStore.SessionStore, {} as never),
      mcpSessions,
      mcpReceipts,
    ),
  ),
  Layer.provide(ServerSettings.layerTest()),
  Layer.build,
);

const rejected = (outcome: RpcEnvelope) => {
  expect(outcome.error !== undefined || outcome.result?.isError === true).toBe(true);
  expect(JSON.stringify(outcome)).toMatch(/not found|Orchestration Mode/i);
};

const inStore = <A, E>(effect: Effect.Effect<A, E, OrchStore>) =>
  effect.pipe(Effect.provide(orchStoreLayer));

const guidelineRows = inStore(
  Effect.gen(function* () {
    const store = yield* OrchStore;
    return yield* store.listRoleGuidelines(MCP_ROOT);
  }),
);

describe("t3_orch_guidelines through the real MCP server", () => {
  it.live("offers the tool to the root and a delegating lead on every exposure and runs it", () =>
    Effect.scoped(
      Effect.gen(function* () {
        yield* inStore(seedMcpTree);
        yield* serveMcp;
        const httpClient = yield* HttpClient.HttpClient;
        for (const token of ["root", "lead"]) {
          const eager = yield* mcpSession(httpClient, token);
          expect(yield* eager.tools, token).toContain("t3_orch_guidelines");
          const deferred = yield* mcpSession(httpClient, token, "deferred");
          expect(yield* deferred.tools, token).not.toContain("t3_orch_guidelines");
          expect(yield* deferred.search, token).toContain("t3_orch_guidelines");
          expect(yield* deferred.tools, token).toContain("t3_orch_guidelines");
          const proxying = yield* mcpSession(httpClient, token, "deferred-proxy");
          expect(yield* proxying.search, token).toContain("t3_orch_guidelines");

          const listed = yield* eager.call("t3_orch_guidelines", { action: "list" });
          expect(decodeSuccess(listed.result?.structuredContent).entries, token).toHaveLength(
            FREE_SLUGS.length + 1,
          );
          const viaProxy = yield* proxying.proxy({ action: "get", slug: "lead" });
          expect(decodeSuccess(viaProxy.result?.structuredContent).entry?.slug, token).toBe("lead");
        }
        const root = yield* mcpSession(httpClient, "root");
        const direct = yield* root.call("t3_orch_guidelines", {
          action: "set",
          slug: "tester",
          scope: "root",
          text: "- Direct.",
          expectedRevision: 0,
        });
        expect(decodeSuccess(direct.result?.structuredContent).written).toMatchObject({
          scope: "root",
          revision: 1,
        });
        const lead = yield* mcpSession(httpClient, "lead", "deferred-proxy");
        const deferredSet = yield* lead.proxy({
          action: "set",
          slug: "tester",
          scope: "root",
          text: "- Deferred.",
          expectedRevision: 1,
        });
        expect(decodeSuccess(deferredSet.result?.structuredContent).written).toMatchObject({
          revision: 2,
        });
        const rows = yield* guidelineRows;
        expect(rows.find((row) => row.layer === "root" && row.slug === "tester")).toMatchObject({
          text: "- Deferred.",
          revision: 2,
        });
        const tooLong = yield* root.call("t3_orch_guidelines", {
          action: "set",
          slug: "tester",
          scope: "root",
          text: "x".repeat(4097),
          expectedRevision: 2,
        });
        expect(tooLong.error !== undefined || tooLong.result?.isError === true).toBe(true);
        expect(
          (yield* guidelineRows).find((row) => row.slug === "tester" && row.layer === "root")
            ?.revision,
        ).toBe(2);
      }).pipe(Effect.provide(mcpEnvironment)),
    ),
  );

  it.live("hides the tool from workers, capped leads, script workers and non-tree threads", () =>
    Effect.scoped(
      Effect.gen(function* () {
        yield* inStore(seedMcpTree);
        yield* serveMcp;
        const httpClient = yield* HttpClient.HttpClient;
        const before = yield* guidelineRows;
        for (const token of ["worker", "capped", "sw", "plain"]) {
          const eager = yield* mcpSession(httpClient, token);
          expect(yield* eager.tools, token).not.toContain("t3_orch_guidelines");
          const deferred = yield* mcpSession(httpClient, token, "deferred");
          expect(yield* deferred.search, token).not.toContain("t3_orch_guidelines");
          expect(yield* deferred.tools, token).not.toContain("t3_orch_guidelines");
          const proxying = yield* mcpSession(httpClient, token, "deferred-proxy");
          expect(yield* proxying.search, token).not.toContain("t3_orch_guidelines");
          for (const input of [
            { action: "list" },
            { action: "set", slug: "tester", scope: "root", text: "- x", expectedRevision: 0 },
            { action: "set", slug: "tester", scope: "global", text: "- x", expectedRevision: 1 },
            { action: "reset_default", slug: "tester", expectedRevision: 1 },
          ]) {
            rejected(yield* eager.call("t3_orch_guidelines", input));
            rejected(yield* proxying.proxy(input));
          }
        }
        expect(yield* guidelineRows).toEqual(before);
      }).pipe(Effect.provide(mcpEnvironment)),
    ),
  );

  it.live("stops serving the tool once the tree is switched off after discovery", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const mode = yield* inStore(seedMcpTree);
        yield* serveMcp;
        const httpClient = yield* HttpClient.HttpClient;
        const eager = yield* mcpSession(httpClient, "lead");
        const deferred = yield* mcpSession(httpClient, "lead", "deferred");
        const proxying = yield* mcpSession(httpClient, "lead", "deferred-proxy");
        expect(yield* eager.tools).toContain("t3_orch_guidelines");
        expect(yield* deferred.search).toContain("t3_orch_guidelines");
        expect(yield* proxying.search).toContain("t3_orch_guidelines");
        const before = yield* guidelineRows;

        const off = yield* inStore(
          OrchStore.use((store) =>
            store.putMode(MCP_ROOT, { enabled: false, source: "owner" }, mode.revision),
          ),
        );
        applyMode(off);
        const write = {
          action: "set",
          slug: "tester",
          scope: "root",
          text: "- Late.",
          expectedRevision: 0,
        };
        rejected(yield* eager.call("t3_orch_guidelines", write));
        rejected(yield* proxying.proxy(write));
        expect(yield* eager.tools).not.toContain("t3_orch_guidelines");
        expect(yield* deferred.search).not.toContain("t3_orch_guidelines");
        expect(yield* proxying.search).not.toContain("t3_orch_guidelines");
        expect(yield* guidelineRows).toEqual(before);
      }).pipe(Effect.provide(mcpEnvironment)),
    ),
  );
});
