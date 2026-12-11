import * as NodeSqlite from "node:sqlite";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { NodeHttpServer } from "@effect/platform-node";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import {
  AuthAdministrativeClientScopes,
  AuthOrchestrationOperateScope,
  AuthOrchestrationReadScope,
  CommandId,
  EnvironmentId,
  NonNegativeInt,
  RunId,
  ThreadId,
} from "@t3tools/contracts";
import { derive } from "@t3tools/provider-core/server/IdAllocator";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as Clock from "effect/Clock";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as SqlClient from "effect/sql/SqlClient";
import * as Stream from "effect/Stream";
import { HttpBody, HttpClient, HttpClientRequest, HttpRouter } from "effect/http";

import * as EnvironmentAuth from "../../auth/EnvironmentAuth.ts";
import * as McpOAuth from "../../auth/McpOAuth.ts";
import * as ServerSecretStore from "../../auth/ServerSecretStore.ts";
import * as SessionStore from "../../auth/SessionStore.ts";
import * as ServerConfig from "../../config.ts";
import * as ServerEnvironment from "../../environment/ServerEnvironment.ts";
import * as McpHttpServer from "../../mcp/McpHttpServer.ts";
import * as McpSessionRegistry from "../../mcp/McpSessionRegistry.ts";
import * as McpAppModelContext from "../../mcpApps/McpAppModelContext.ts";
import * as McpToolAccessTestkit from "../../mcp/McpToolAccess.testkit.ts";
import * as CommandReceiptStore from "../../orchestration-v2/CommandReceiptStore.ts";
import * as RuntimeLayer from "../../orchestration-v2/runtimeLayer.ts";
import * as ThreadCommandExecutor from "../../orchestration-v2/ThreadCommandExecutor.ts";
import * as ThreadManagement from "../../orchestration-v2/ThreadManagementService.ts";
import * as MilestoneHub from "../../milestones/MilestoneHub.ts";
import * as OrchestrationCommandReceipts from "../../persistence/OrchestrationCommandReceipts.ts";
import * as SqlitePersistence from "../../persistence/Sqlite.ts";
import * as ManagedPolicy from "../../policy/ManagedPolicy.ts";
import * as ServerSettings from "../../serverSettings.ts";
import * as Workflows from "../../workflows/Workflows.ts";
import { routeLayer } from "../http.ts";
import { handlerServices, scopeFor } from "../fronts/testkit.ts";
import * as Bus from "./bus.ts";
import { issueGuestShareTokens } from "./guestShare.testkit.ts";
import { NOTE_KEY } from "./instructions.ts";
import { delegateRequestKey, reconcile, reserveSlot, resetBarriers } from "./admission.ts";
import { applyMode, refreshCache } from "./membership.ts";
import {
  cachedMembership,
  drainFallbackUpserts,
  openFallback,
  putMember,
  resetForTests,
} from "./membershipCache.ts";
import {
  addPlanDecision,
  initPlan,
  planDelegateNamespace,
  resetPlanRuntimeForTests,
} from "./plan.ts";
import { layer as forkOrchHubLayer } from "./opsHub.ts";
import { layerFile, OrchStore, storeLayer as orchStoreLayer } from "./store.ts";
import { resetLiveRolesForTests } from "./roles/cache.ts";
import { resetRolesSnapshotForTests, saveRole } from "./roles/store.ts";
import { FakeRouting, FakeWorld, fakeProvider, layerWithRoots } from "./testkit.ts";
import { layerFile as workflowsLayerFile, WorkflowsJobStore } from "../workflows/store.ts";

const hubLayer = forkOrchHubLayer.pipe(Layer.provide(orchStoreLayer));

const threads = Layer.mock(ThreadManagement.ThreadManagementService)({
  getThreadShell: (id) => {
    const base = McpToolAccessTestkit.liveThreadShell(id as never);
    return Effect.succeed(
      id === "thread-deep"
        ? {
            ...base,
            lineage: {
              rootThreadId: ThreadId.make("thread-lead"),
              parentThreadId: ThreadId.make("thread-lead"),
              relationshipToParent: "subagent",
            },
          }
        : base,
    );
  },
  getThreadRecords: () =>
    Effect.succeed({
      subagents: [{ origin: "app_owned", status: "running", completedAt: null }],
      plans: [],
      runs: [],
      turnItems: [],
    } as never),
});

const TOKENS = ["lead", "deep", "outsider", "mid", "worker", "plain"];

const auth = Layer.mock(EnvironmentAuth.EnvironmentAuth)({
  authenticateHttpRequest: () =>
    Effect.succeed({
      scopes: [AuthOrchestrationReadScope, AuthOrchestrationOperateScope],
    } as never),
});

const sessions = Layer.mock(McpSessionRegistry.McpSessionRegistry)({
  resolve: (token) => Effect.succeed(TOKENS.includes(token) ? scopeFor(token) : undefined),
});

const emptyReceipts = Layer.mock(
  OrchestrationCommandReceipts.OrchestrationCommandReceiptRepository,
)({
  insertIfAbsent: () => Effect.succeed(true),
  upsert: () => Effect.void,
  getByCommandId: () => Effect.succeedNone,
});

const jsonLines = (text: string) =>
  text
    .split("\n")
    .filter((line) => line.startsWith("data: ") || line.startsWith("{"))
    .map((line) => JSON.parse(line.replace(/^data: /u, "")) as { id?: number });

const environment = Layer.mergeAll(
  NodeHttpServer.layerTest,
  ServerConfig.layerTest(process.cwd(), { prefix: "orch-prod-" }).pipe(
    Layer.provide(NodeServices.layer),
  ),
  NodeServices.layer,
  NodeCrypto.layer,
);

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
          Effect.map((text): any => jsonLines(text).find((message) => message.id === 2)),
        );
    return {
      tools: rpc("tools/list", {}).pipe(
        Effect.map((body) =>
          (body.result.tools as ReadonlyArray<{ name: string }>).map((t) => t.name),
        ),
      ),
      call: (name: string, args: object) => rpc("tools/call", { name, arguments: args }),
    };
  });

it.live(
  "serves the orchestration tools from a cold cache and enforces the depth guard through MCP",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        resetForTests();
        yield* Effect.gen(function* () {
          const store = yield* OrchStore;
          yield* store.putMode(
            "thread-lead",
            { enabled: true, maxDepth: 1, source: "owner" },
            null,
          );
          yield* store.upsertMember({
            threadId: "thread-deep",
            rootThreadId: "thread-lead",
            parentThreadId: "thread-lead",
            depth: 1,
            kind: "subagent",
            source: "delegate",
          });
        }).pipe(Effect.provide(orchStoreLayer));
        yield* HttpRouter.serve(Layer.mergeAll(McpHttpServer.layer, routeLayer), {
          disableListenLog: true,
          disableLogger: true,
        }).pipe(
          Layer.provide(hubLayer),
          Layer.provide(
            Layer.mergeAll(
              handlerServices,
              MilestoneHub.layer,
              threads,
              auth,
              Layer.succeed(SessionStore.SessionStore, {} as never),
              sessions,
              emptyReceipts,
            ),
          ),
          Layer.provide(ServerSettings.layerTest()),
          Layer.build,
        );
        const httpClient = yield* HttpClient.HttpClient;

        const lead = yield* mcpSession(httpClient, "lead");
        expect(yield* lead.tools).toContain("t3_orch_tree");
        const outsider = yield* mcpSession(httpClient, "outsider");
        const outsiderTools = yield* outsider.tools;
        expect(outsiderTools).not.toContain("t3_orch_tree");
        expect(outsiderTools).toContain("delegate_task");

        const deferring = yield* mcpSession(httpClient, "lead", "deferred");
        expect(yield* deferring.tools).not.toContain("t3_orch_tree");
        const found = yield* deferring.call("tool_search", { query: "orchestration tree" });
        expect(found.result.structuredContent.tools.map((tool: any) => tool.name)).toContain(
          "t3_orch_tree",
        );
        expect(yield* deferring.tools).toContain("t3_orch_tree");
        const proxying = yield* mcpSession(httpClient, "lead", "deferred-proxy");
        const viaProxy = yield* proxying.call("tool_call", { name: "t3_orch_tree", arguments: {} });
        expect(viaProxy.result.structuredContent).toMatchObject({
          rootThreadId: "thread-lead",
          maxDepth: 1,
        });
        const outsiderProxy = yield* (yield* mcpSession(
          httpClient,
          "outsider",
          "deferred-proxy",
        )).call("tool_call", { name: "t3_orch_tree", arguments: {} });
        expect(JSON.stringify(outsiderProxy)).toContain("not found");

        const deep = yield* mcpSession(httpClient, "deep");
        expect(yield* deep.tools).not.toContain("delegate_task");
        const refused = yield* deep.call("delegate_task", { task: "Go deeper" });
        expect(JSON.stringify(refused)).toContain("not found");
        yield* Effect.gen(function* () {
          const store = yield* OrchStore;
          expect(yield* store.activeCount("thread-lead")).toBe(1);
          expect(yield* store.liveReservations("thread-lead")).toEqual([]);
        }).pipe(Effect.provide(orchStoreLayer));
      }).pipe(Effect.provide(environment)),
    ),
);

it.live(
  "enforces same-session mode switch-on and switch-off across tools/list, tool_search, and cached calls",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        resetForTests();
        const leadOn = yield* Effect.gen(function* () {
          const store = yield* OrchStore;
          const mode = yield* store.putMode(
            "thread-lead",
            { enabled: true, maxDepth: 2, source: "owner" },
            null,
          );
          yield* store.upsertMember({
            threadId: "thread-deep",
            rootThreadId: "thread-lead",
            parentThreadId: "thread-lead",
            depth: 1,
            kind: "subagent",
            source: "delegate",
          });
          return mode;
        }).pipe(Effect.provide(orchStoreLayer));
        applyMode(leadOn);
        putMember("thread-deep", {
          rootThreadId: "thread-lead",
          depth: 1,
          kind: "subagent",
          roleSlug: null,
          parentThreadId: "thread-lead",
        });
        yield* HttpRouter.serve(Layer.mergeAll(McpHttpServer.layer, routeLayer), {
          disableListenLog: true,
          disableLogger: true,
        }).pipe(
          Layer.provide(hubLayer),
          Layer.provide(
            Layer.mergeAll(
              handlerServices,
              MilestoneHub.layer,
              threads,
              auth,
              Layer.succeed(SessionStore.SessionStore, {} as never),
              sessions,
              emptyReceipts,
            ),
          ),
          Layer.provide(ServerSettings.layerTest()),
          Layer.build,
        );
        const httpClient = yield* HttpClient.HttpClient;

        const outsiderEager = yield* mcpSession(httpClient, "outsider");
        const outsiderDeferred = yield* mcpSession(httpClient, "outsider", "deferred");
        const outsiderProxy = yield* mcpSession(httpClient, "outsider", "deferred-proxy");
        expect(yield* outsiderEager.tools).not.toContain("t3_orch_tree");
        expect(yield* outsiderEager.tools).not.toContain("t3_fronts");
        expect(yield* outsiderEager.tools).not.toContain("t3_workflow_script");
        const beforeDeferred = yield* outsiderDeferred.call("tool_search", {
          query: "orchestration tree",
        });
        expect(
          beforeDeferred.result.structuredContent.tools.map((tool: any) => tool.name),
        ).not.toContain("t3_orch_tree");
        const beforeProxy = yield* outsiderProxy.call("tool_search", {
          query: "orchestration tree",
        });
        expect(
          beforeProxy.result.structuredContent.tools.map((tool: any) => tool.name),
        ).not.toContain("t3_orch_tree");

        const switchedOn = yield* OrchStore.use((store) =>
          store.putMode("thread-outsider", { enabled: true, source: "owner" }, null),
        ).pipe(Effect.provide(orchStoreLayer));
        applyMode(switchedOn);
        const afterEager = yield* outsiderEager.tools;
        expect(afterEager).toContain("t3_orch_tree");
        expect(afterEager).not.toContain("t3_fronts");
        expect(afterEager).toContain("t3_workflow_script");
        const afterDeferred = yield* outsiderDeferred.call("tool_search", {
          query: "orchestration tree",
        });
        expect(
          afterDeferred.result.structuredContent.tools.map((tool: any) => tool.name),
        ).toContain("t3_orch_tree");
        expect(yield* outsiderDeferred.tools).toContain("t3_orch_tree");
        const afterProxy = yield* outsiderProxy.call("tool_search", {
          query: "orchestration tree",
        });
        expect(afterProxy.result.structuredContent.tools.map((tool: any) => tool.name)).toContain(
          "t3_orch_tree",
        );
        const proxyCall = yield* outsiderProxy.call("tool_call", {
          name: "t3_orch_tree",
          arguments: {},
        });
        expect(proxyCall.result.structuredContent).toMatchObject({
          rootThreadId: "thread-outsider",
        });

        const leadSession = yield* mcpSession(httpClient, "lead");
        const deepSession = yield* mcpSession(httpClient, "deep");
        const leadDeferred = yield* mcpSession(httpClient, "lead", "deferred");
        const leadProxy = yield* mcpSession(httpClient, "lead", "deferred-proxy");
        expect(yield* leadSession.tools).toContain("t3_orch_tree");
        expect(yield* deepSession.tools).toContain("t3_todos");
        expect(yield* deepSession.tools).not.toContain("t3_orch_tree");
        expect(yield* deepSession.tools).not.toContain("t3_fronts");
        expect(
          (yield* leadDeferred.call("tool_search", {
            query: "orchestration tree",
          })).result.structuredContent.tools.map((tool: any) => tool.name),
        ).toContain("t3_orch_tree");
        expect(
          (yield* leadProxy.call("tool_search", {
            query: "orchestration tree",
          })).result.structuredContent.tools.map((tool: any) => tool.name),
        ).toContain("t3_orch_tree");
        const quietSince = (yield* Clock.currentTimeMillis) - 540_000;
        yield* OrchStore.use((store) =>
          store.todos.raiseFlag({
            threadId: "thread-deep",
            kind: "quiet",
            episode: String(quietSince),
            detail: {},
          }),
        ).pipe(Effect.provide(orchStoreLayer));
        const leadTree = (yield* leadSession.call("t3_orch_tree", {})).result.structuredContent;
        expect(leadTree).toMatchObject({ rootThreadId: "thread-lead" });
        const quietFlags = leadTree.nodes.find(
          (node: any) => node.threadId === "thread-deep",
        )?.flags;
        expect(quietFlags).toHaveLength(1);
        expect(quietFlags[0]).toMatchObject({ kind: "quiet" });
        expect(quietFlags[0].sinceMs).toBeGreaterThanOrEqual(540_000);
        expect(quietFlags[0]).not.toHaveProperty("sinceAt");

        const switchedOff = yield* OrchStore.use((store) =>
          store.putMode("thread-lead", { enabled: false, source: "owner" }, leadOn.revision),
        ).pipe(Effect.provide(orchStoreLayer));
        applyMode(switchedOff);
        for (const call of [
          yield* leadSession.call("t3_orch_tree", {}),
          yield* deepSession.call("t3_orch_tree", {}),
          yield* deepSession.call("t3_fronts", { action: "list" }),
          yield* leadSession.call("t3_workflow_script", { action: "list" }),
          yield* leadProxy.call("tool_call", { name: "t3_orch_tree", arguments: {} }),
        ]) {
          expect(call.error !== undefined || call.result?.isError === true).toBe(true);
          expect(JSON.stringify(call)).toMatch(/not found|Orchestration Mode/i);
        }
        for (const search of [
          yield* leadDeferred.call("tool_search", { query: "orchestration tree" }),
          yield* leadProxy.call("tool_search", { query: "orchestration tree" }),
        ]) {
          expect(search.result.structuredContent.tools.map((tool: any) => tool.name)).not.toContain(
            "t3_orch_tree",
          );
        }
        for (const tools of [yield* leadSession.tools, yield* deepSession.tools]) {
          expect(tools).not.toContain("t3_orch_tree");
          expect(tools).not.toContain("t3_fronts");
          expect(tools).not.toContain("t3_workflow_script");
        }
      }).pipe(Effect.provide(environment)),
    ),
);

const withModelContext = <A, E>(
  body: (context: McpAppModelContext.McpAppModelContext["Service"]) => Effect.Effect<A, E, never>,
) =>
  Effect.gen(function* () {
    yield* (yield* SqlClient.SqlClient).unsafe(
      "CREATE TABLE mcp_app_model_context (thread_id TEXT, item_id TEXT, server TEXT, tool TEXT, text TEXT, updated_at TEXT, PRIMARY KEY (thread_id, item_id))",
    );
    return yield* body(yield* McpAppModelContext.McpAppModelContext);
  }).pipe(
    Effect.provide(
      McpAppModelContext.layer.pipe(
        Layer.provideMerge(NodeSqliteClient.layer({ filename: ":memory:" })),
      ),
    ),
  );

it.effect("hands the standing note to the provider through the real model context", () =>
  Effect.gen(function* () {
    resetForTests();
    applyMode(
      yield* OrchStore.use((store) =>
        store.putMode("thread-lead", { enabled: true, source: "owner" }, null),
      ),
    );
    putMember("thread-deep", {
      rootThreadId: "thread-lead",
      depth: 1,
      kind: "subagent",
      roleSlug: null,
      parentThreadId: "thread-lead",
    });
    yield* withModelContext((context) =>
      Effect.gen(function* () {
        const root = yield* McpAppModelContext.forProvider(context, ThreadId.make("thread-lead"));
        const member = yield* McpAppModelContext.forProvider(context, ThreadId.make("thread-deep"));
        const plain = yield* McpAppModelContext.forProvider(context, ThreadId.make("thread-plain"));
        expect(root.map((note) => note.key)).toContain(NOTE_KEY);
        expect(member.map((note) => note.key)).toContain(NOTE_KEY);
        expect(member[0]!.text).not.toBe(root[0]!.text);
        expect(plain).toEqual([]);
      }),
    );
  }).pipe(Effect.provide(orchStoreLayer.pipe(Layer.provideMerge(environment)))),
);

const readRepoFile = (path: string) =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const joined = yield* Path.Path;
    return yield* fileSystem.readFileString(
      joined.resolve(import.meta.dirname, "../../../../..", path),
    );
  });

it.effect("keeps every provider turn and steer path on the notes hook", () =>
  Effect.gen(function* () {
    for (const path of [
      "apps/server/src/orchestration-v2/RunExecutionService.ts",
      "apps/server/src/orchestration-v2/ProviderTurnControlService.ts",
    ]) {
      expect(yield* readRepoFile(path)).toContain("McpAppModelContext.forProvider(");
    }
  }).pipe(Effect.provide(NodeServices.layer)),
);

const SEAMS: ReadonlyArray<readonly [string, ReadonlyArray<string>]> = [
  [
    "apps/server/src/mcp/McpHttpServer.ts",
    ["../fork/mcp.ts", "ForkMcp.withForkTools(toolkitRegistration)"],
  ],
  [
    "apps/server/src/mcp/McpToolAccess.ts",
    ["fork/orchestration/visibility.ts", "...forkThreadOnlyPredicates"],
  ],
  [
    "apps/server/src/mcpApps/McpAppModelContext.ts",
    ["fork/orchestration/context.ts", "forkOrchestrationNotes(threadId)"],
  ],
  [
    "apps/server/src/mcp/toolkits/orchestrator/handlers.ts",
    ["forkDelegate(scope, input", "forkCancelTask(scope, input"],
  ],
  [
    "apps/server/src/workflows/WorkflowRuntime.ts",
    ["fork/workflows/host.ts", "ForkScripts.hosted(make)"],
  ],
  ["apps/server/src/server.ts", ["./fork/http.ts", "ForkHttp.routeLayer"]],
  [
    "apps/server/src/orchestration-v2/Adapters/ClaudeAdapterV2.ts",
    ["registerClaudePermissionReader"],
  ],
  ["apps/web/src/routes/_chat.tsx", ["ForkThreadChrome"]],
  ["apps/web/src/components/Sidebar.tsx", ["orchestrationMenuApi"]],
  ["apps/web/src/components/sidebar/SidebarThreadRow.tsx", ["OrchestrationRowMark"]],
  ["apps/web/src/components/chat/ThreadRelationshipsControl.tsx", ["ForkRoleRelationshipIcon"]],
];

it.effect("keeps every Phase 1 fork wiring point intact", () =>
  Effect.gen(function* () {
    for (const [path, markers] of SEAMS) {
      const source = yield* readRepoFile(path);
      for (const marker of markers) expect(source, `${path}: ${marker}`).toContain(marker);
    }
  }).pipe(Effect.provide(NodeServices.layer)),
);

const GUEST_CALLS = [
  ["t3_orch_tree", {}],
  ["t3_orch_roles", {}],
  ["t3_orch_plan", { action: "plan_tree" }],
  ["t3_fronts", { action: "list" }],
  ["t3_todos", { action: "list" }],
  ["t3_workflow_script", { action: "status", runId: "script-run" }],
] as const;

const ORCH = "/api/fork/orchestration";

const FORK_ROUTES: ReadonlyArray<
  readonly [method: "GET" | "PUT" | "POST" | "DELETE", path: string, owner: number]
> = [
  ["GET", `${ORCH}/modes`, 200],
  ["GET", `${ORCH}/modes/events`, 200],
  ["GET", `${ORCH}/members/thread-lead`, 200],
  ["GET", `${ORCH}/threads/thread-lead/ops`, 200],
  ["GET", `${ORCH}/threads/thread-lead/ops/events`, 200],
  ["PUT", `${ORCH}/threads/thread-lead/mode`, 400],
  ["PUT", `${ORCH}/roles/db-expert`, 400],
  ["DELETE", `${ORCH}/roles/db-expert`, 404],
  ["POST", `${ORCH}/roles/order`, 400],
  ["PUT", `${ORCH}/threads/thread-lead/roles/reviewer`, 400],
  ["PUT", `${ORCH}/cooldowns`, 400],
  ["DELETE", `${ORCH}/cooldowns/codex/gpt-5`, 200],
  ["POST", `${ORCH}/threads/thread-lead/todos/a/actions`, 400],
  ["POST", `${ORCH}/threads/thread-lead/flags/quiet/1/dismiss`, 200],
  ["POST", `${ORCH}/threads/thread-lead/plans/plan_1/decisions/D1/resolve`, 400],
  ["POST", `${ORCH}/threads/thread-lead/plans/plan_1/decisions/resolve-batch`, 400],
  ["POST", `${ORCH}/threads/thread-lead/plans/plan_1/decisions/D1/reopen`, 400],
  ["POST", `${ORCH}/threads/thread-lead/plans/plan_1/archive`, 400],
  ["GET", "/api/fork/fronts?threadId=thread-lead", 200],
  ["GET", "/api/fork/fronts/events?threadId=thread-lead", 200],
  ["POST", "/api/fork/fronts/retire", 400],
  ["POST", "/api/fork/fronts/unpark", 400],
  ["GET", "/api/fork/workflows/runs/script-run/events?threadId=thread-lead", 200],
  ["GET", "/api/fork/workflows/threads/thread-lead/runs", 200],
  ["GET", "/api/fork/workflows/threads/thread-lead/events/stream", 200],
  ["POST", "/api/fork/workflows/runs/script-run/pause", 400],
  ["POST", "/api/fork/workflows/runs/script-run/resume", 400],
  ["POST", "/api/fork/workflows/runs/script-run/steer", 400],
  ["GET", "/api/fork/workflows/runs/script-run/timeline?threadId=thread-lead", 200],
  ["GET", "/api/fork/achat/identities", 403],
  ["PUT", "/api/fork/orchestration/threads/thread-lead/achat", 403],
  ["GET", "/api/fork/achat/threads/thread-lead/channels", 404],
  ["GET", "/api/fork/achat/threads/thread-lead/history", 404],
  ["GET", "/api/fork/achat/threads/thread-lead/events", 404],
  ["GET", "/api/fork/achat/threads/thread-lead/files/f1", 404],
];

const authEnvironmentId = EnvironmentId.make("environment-orch-prod");

const realAuth = McpOAuth.layerMcpClientAuthenticator.pipe(
  Layer.provideMerge(
    Layer.mergeAll(
      EnvironmentAuth.layer,
      McpSessionRegistry.layer,
      RuntimeLayer.layerEventInfrastructure,
    ),
  ),
  Layer.provideMerge(
    Layer.mock(ServerEnvironment.ServerEnvironment)({
      getEnvironmentId: Effect.succeed(authEnvironmentId),
    }),
  ),
  Layer.provideMerge(SqlitePersistence.layerMemory),
  Layer.provide(ServerSecretStore.layer),
  Layer.provide(ManagedPolicy.layerTest()),
  Layer.provideMerge(ServerEnvironment.layerIdentity),
);

const runningScript = Layer.mock(Workflows.Workflows)({
  get: () =>
    Effect.succeed({
      run: {
        status: "running",
        detail: null,
        result: null,
        startedAt: "2026-01-01T00:00:00.000Z",
        updatedAt: "2026-01-01T00:00:00.000Z",
        endedAt: null,
      },
      steps: [],
      references: [],
    } as never),
});

const rawMcp = (httpClient: HttpClient.HttpClient, token: string, method: string, params: object) =>
  httpClient.post("/mcp", {
    headers: {
      accept: "application/json, text/event-stream",
      authorization: `Bearer ${token}`,
      "mcp-protocol-version": "2025-06-18",
    },
    body: HttpBody.text(
      JSON.stringify({ jsonrpc: "2.0", id: 2, method, params }),
      "application/json",
    ),
  });

const sendRoute = (
  httpClient: HttpClient.HttpClient,
  method: "GET" | "PUT" | "POST" | "DELETE",
  path: string,
  authorization: string | undefined,
) =>
  HttpClient.withScope(httpClient)
    .execute(
      HttpClientRequest.make(method)(path).pipe(
        HttpClientRequest.setHeaders(authorization === undefined ? {} : { authorization }),
        method === "GET" || method === "DELETE"
          ? (request) => request
          : HttpClientRequest.bodyJsonUnsafe({}),
      ),
    )
    .pipe(
      Effect.map((response) => response.status),
      Effect.scoped,
    );

it.live("rejects an issued guest share token at /mcp and with 401 on every fork HTTP route", () =>
  Effect.scoped(
    Effect.gen(function* () {
      resetForTests();
      yield* Effect.gen(function* () {
        const store = yield* OrchStore;
        yield* store.putMode("thread-lead", { enabled: true, source: "owner" }, null);
        yield* refreshCache();
      }).pipe(Effect.provide(orchStoreLayer));
      const config = yield* ServerConfig.ServerConfig;
      const fileSystem = yield* FileSystem.FileSystem;
      const forkDirectory = `${config.stateDir}/fork`;
      yield* fileSystem.makeDirectory(forkDirectory, { recursive: true });
      yield* Effect.gen(function* () {
        const jobs = yield* WorkflowsJobStore;
        yield* jobs.admit({
          startKey: "key",
          hostVersion: 1,
          callerThreadId: "thread-lead",
          projectId: "p",
          payloadJson: JSON.stringify({ meta: { name: "review" } }),
        });
        yield* jobs.started("key", "script-run");
      }).pipe(Effect.provide(workflowsLayerFile(`${forkDirectory}/workflows.sqlite`)));
      const guest = yield* issueGuestShareTokens;
      yield* HttpRouter.serve(Layer.mergeAll(McpHttpServer.layer, routeLayer), {
        disableListenLog: true,
        disableLogger: true,
      }).pipe(
        Layer.provide(hubLayer),
        Layer.provide(Layer.mergeAll(handlerServices, MilestoneHub.layer, threads, runningScript)),
        Layer.provide(ServerSettings.layerTest()),
        Layer.build,
      );
      const httpClient = yield* HttpClient.HttpClient;
      const auth = yield* EnvironmentAuth.EnvironmentAuth;
      const registry = yield* McpSessionRegistry.McpSessionRegistry;
      const owner = yield* auth.issueSession({ label: "owner" });
      const issue = (threadId: string) =>
        registry
          .issue({ threadId: ThreadId.make(threadId), providerInstanceId: "codex" as never })
          .pipe(Effect.map((issued) => issued.config.authorizationHeader.slice(7)));

      const lead = yield* mcpSession(httpClient, yield* issue("thread-lead"));
      const leadTools = yield* lead.tools;
      expect(leadTools).not.toContain("t3_fronts");
      for (const [tool, args] of GUEST_CALLS.filter(([tool]) => tool !== "t3_fronts")) {
        expect(leadTools, `the lead lists ${tool}`).toContain(tool);
        expect((yield* lead.call(tool, args)).error, `the lead calls ${tool}`).toBeUndefined();
      }
      const outsider = yield* mcpSession(httpClient, yield* issue("thread-outsider"));
      const outsiderTools = yield* outsider.tools;
      for (const [tool, args] of GUEST_CALLS) {
        expect(outsiderTools, `the outsider lists ${tool}`).not.toContain(tool);
        expect(JSON.stringify(yield* outsider.call(tool, args))).not.toContain("rootThreadId");
      }

      for (const [kind, token] of [
        ["invite", guest.invite],
        ["session", guest.session],
      ] as const) {
        const messages: ReadonlyArray<readonly [string, object]> = [
          [
            "initialize",
            {
              protocolVersion: "2025-06-18",
              capabilities: {},
              clientInfo: { name: "guest", version: "1.0.0" },
            },
          ],
          ["tools/list", {}],
          ...GUEST_CALLS.map(
            ([tool, args]) => ["tools/call", { name: tool, arguments: args }] as const,
          ),
        ];
        for (const [method, params] of messages) {
          const response = yield* rawMcp(httpClient, token, method, params);
          const label = `guest ${kind} ${method} ${JSON.stringify(params).slice(0, 40)}`;
          expect(response.status, label).toBe(401);
          expect(response.headers["www-authenticate"], label).toContain('error="invalid_token"');
          expect(yield* response.json, label).toEqual({
            error: "invalid_mcp_credential",
            message: "A valid T3 Code MCP credential is required.",
          });
        }
      }

      for (const [method, path, ownerStatus] of FORK_ROUTES) {
        for (const [who, authorization] of [
          ["anonymous", undefined],
          ["guest invite", `Bearer ${guest.invite}`],
          ["guest session", `Bearer ${guest.session}`],
        ] as const) {
          expect(
            yield* sendRoute(httpClient, method, path, authorization),
            `${who} ${method} ${path}`,
          ).toBe(401);
        }
        expect(
          yield* sendRoute(httpClient, method, path, `Bearer ${owner.token}`),
          `owner ${method} ${path}`,
        ).toBe(ownerStatus);
      }

      const admin = yield* auth.issueSession({
        label: "admin",
        scopes: AuthAdministrativeClientScopes,
      });
      const stdIds = yield* HttpClient.withScope(httpClient)
        .get("/api/fork/achat/identities", { headers: { authorization: `Bearer ${owner.token}` } })
        .pipe(
          Effect.flatMap((response) =>
            Effect.map(response.json, (body) => ({ status: response.status, body })),
          ),
          Effect.scoped,
        );
      expect(stdIds).toMatchObject({ status: 403, body: { error: "insufficient_scope" } });
      const stdBind = yield* HttpClient.withScope(httpClient)
        .execute(
          HttpClientRequest.put("/api/fork/orchestration/threads/thread-lead/achat").pipe(
            HttpClientRequest.setHeaders({ authorization: `Bearer ${owner.token}` }),
            HttpClientRequest.bodyJsonUnsafe({
              identity: null,
              listenerEnabled: false,
              storageHosts: [],
              expectedRevision: 0,
            }),
          ),
        )
        .pipe(
          Effect.flatMap((response) =>
            Effect.map(response.json, (body) => ({ status: response.status, body })),
          ),
          Effect.scoped,
        );
      expect(stdBind).toMatchObject({ status: 403, body: { error: "insufficient_scope" } });

      expect(
        yield* sendRoute(httpClient, "GET", "/api/fork/achat/identities", `Bearer ${admin.token}`),
      ).toBe(200);
      const adminUnbind = yield* HttpClient.withScope(httpClient)
        .execute(
          HttpClientRequest.put("/api/fork/orchestration/threads/thread-lead/achat").pipe(
            HttpClientRequest.setHeaders({ authorization: `Bearer ${admin.token}` }),
            HttpClientRequest.bodyJsonUnsafe({
              identity: null,
              listenerEnabled: false,
              storageHosts: [],
              expectedRevision: 0,
            }),
          ),
        )
        .pipe(
          Effect.flatMap((response) =>
            Effect.map(response.json, (body) => ({ status: response.status, body })),
          ),
          Effect.scoped,
        );
      expect(adminUnbind).toMatchObject({ status: 200, body: { version: 1, achat: null } });

      const deep = yield* mcpSession(httpClient, yield* issue("thread-deep"));
      expect(yield* lead.tools).not.toContain("t3_achat");
      expect(yield* outsider.tools).not.toContain("t3_achat");
      expect(yield* deep.tools).not.toContain("t3_achat");
      const bound = yield* OrchStore.use((store) =>
        store.putAChatBinding({
          rootThreadId: "thread-lead",
          identity: "@alice/bot",
          listenerEnabled: false,
          storageHosts: [],
          boundBySession: "admin-1",
          expectedRevision: 0,
        }),
      ).pipe(Effect.provide(orchStoreLayer));
      expect(yield* lead.tools).toContain("t3_achat");
      expect(yield* outsider.tools).not.toContain("t3_achat");
      expect(yield* deep.tools).not.toContain("t3_achat");
      yield* OrchStore.use((store) =>
        store.deleteAChatBinding("thread-lead", bound.revision, "unbound"),
      ).pipe(Effect.provide(orchStoreLayer));
      expect(yield* lead.tools).not.toContain("t3_achat");
    }).pipe(Effect.provide(realAuth.pipe(Layer.provideMerge(environment)))),
  ),
);

it.live(
  "lists the orchestration tools to a script worker on its very first tools/list, cache cold",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const config = yield* ServerConfig.ServerConfig;
        const fileSystem = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const forkDirectory = path.join(config.stateDir, "fork");
        yield* fileSystem.makeDirectory(forkDirectory, { recursive: true });
        const workflowsPath = path.join(forkDirectory, "workflows.sqlite");
        const projectionPath = path.join(forkDirectory, "projection.sqlite");
        resetForTests();
        yield* Effect.gen(function* () {
          const store = yield* OrchStore;
          yield* store.putMode("thread-lead", { enabled: true, source: "owner" }, null);
          yield* refreshCache();
        }).pipe(Effect.provide(orchStoreLayer));
        yield* Effect.gen(function* () {
          const jobs = yield* WorkflowsJobStore;
          yield* jobs.admit({
            startKey: "key",
            hostVersion: 1,
            callerThreadId: "thread-lead",
            projectId: "p",
            payloadJson: "{}",
          });
          yield* jobs.started("key", "script-run");
          yield* jobs.appendCall("script-run", "a", { callHash: "a", call: {} });
          yield* jobs.journalAttempt({
            runId: "script-run",
            callName: "a",
            payloadJson: "{}",
            payloadHash: "a",
            reservationId: "res-a",
          });
          yield* jobs.bindAttemptChild("script-run", "a", "child-run");
        }).pipe(Effect.provide(workflowsLayerFile(workflowsPath)));
        const projection = new NodeSqlite.DatabaseSync(projectionPath);
        projection.exec(
          "CREATE TABLE orchestration_v2_projection_threads (thread_id TEXT PRIMARY KEY, payload_json TEXT, deleted_at TEXT)",
        );
        projection.exec("CREATE TABLE orchestration_v2_events (sequence INTEGER PRIMARY KEY)");
        const insert = projection.prepare(
          "INSERT INTO orchestration_v2_projection_threads VALUES (?, ?, NULL)",
        );
        insert.run("thread-lead", JSON.stringify({}));
        insert.run(
          "thread-sw",
          JSON.stringify({
            lineage: {
              parentThreadId: "thread-lead",
              relationshipToParent: null,
              workflowStep: true,
            },
            workflowRun: { runId: "child-run" },
          }),
        );
        projection.close();
        const close = openFallback({ projectionPath, workflowsPath });
        yield* Effect.addFinalizer(() => Effect.sync(close));
        yield* HttpRouter.serve(McpHttpServer.layer, {
          disableListenLog: true,
          disableLogger: true,
        }).pipe(
          Layer.provide(
            Layer.mergeAll(
              handlerServices,
              MilestoneHub.layer,
              threads,
              auth,
              Layer.succeed(SessionStore.SessionStore, {} as never),
              Layer.mock(McpSessionRegistry.McpSessionRegistry)({
                resolve: (token) => Effect.succeed(token === "sw" ? scopeFor("sw") : undefined),
              }),
              emptyReceipts,
            ),
          ),
          Layer.provide(ServerSettings.layerTest()),
          Layer.build,
        );
        const httpClient = yield* HttpClient.HttpClient;
        expect(cachedMembership("thread-sw")).toBeUndefined();
        const worker = yield* mcpSession(httpClient, "sw");
        const listed = yield* worker.tools;
        expect(listed).toContain("t3_todos");
        expect(listed).not.toContain("t3_orch_tree");
        expect(listed).not.toContain("t3_fronts");
        expect(cachedMembership("thread-sw")).toMatchObject({
          rootThreadId: "thread-lead",
          kind: "script_worker",
          depth: 1,
        });
        expect(drainFallbackUpserts().map((upsert) => upsert.threadId)).toContain("thread-sw");
      }).pipe(Effect.provide(environment)),
    ),
);

it.effect(
  "binds a reservation whose dispatch landed before a crash, without counting it twice",
  () => {
    const fake = new FakeWorld();
    fake.add("root");
    const key = "command:mcp:ns:delegate-task:dispatched";
    fake.receipts.add(key);
    const slot = reserveSlot({
      rootThreadId: "root",
      parentThreadId: "root",
      kind: "local_delegate",
      requestKey: key,
      requestNamespace: "ns",
      clientRequestId: "dispatched",
    });
    return Effect.gen(function* () {
      const fileSystem = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const directory = yield* fileSystem.makeTempDirectoryScoped({ prefix: "orch-crash-bind-" });
      const filename = path.join(directory, "orchestration.sqlite");
      const firstId = yield* Effect.gen(function* () {
        const store = yield* OrchStore;
        const first = yield* slot;
        expect(first._tag).toBe("Reserved");
        expect(yield* store.activeCount("root")).toBe(1);
        return first._tag === "Reserved" ? first.row.id : undefined;
      }).pipe(
        Effect.provide(Layer.mergeAll(layerWithRoots(["root"], layerFile(filename)), fake.layer)),
      );
      resetForTests();
      resetBarriers();
      yield* Effect.gen(function* () {
        const store = yield* OrchStore;
        yield* refreshCache();
        expect(yield* store.reservationByKey("local_delegate", key)).toMatchObject({
          id: firstId,
          state: "reserved",
        });
        yield* reconcile();
        const row = yield* store.reservationByKey("local_delegate", key);
        expect(row).toMatchObject({ id: firstId, state: "bound" });
        expect(yield* store.activeCount("root")).toBe(1);
        const replay = yield* slot;
        expect(replay._tag === "Reserved" && replay.row.id === firstId).toBe(true);
        expect(yield* store.activeCount("root")).toBe(1);
      }).pipe(Effect.provide(Layer.mergeAll(layerFile(filename), fake.layer)));
    }).pipe(Effect.scoped, Effect.provide(NodeServices.layer));
  },
);

it.live("t3_orch_delegate starts a task that upstream task_status reads through one service", () =>
  Effect.scoped(
    Effect.gen(function* () {
      resetForTests();
      resetRolesSnapshotForTests();
      resetLiveRolesForTests();
      const lead = ThreadId.make("thread-lead");
      const child = ThreadId.make("thread-reviewer");
      const commands: Array<{ readonly modelSelection?: { readonly model: string } }> = [];
      const task = () => ({
        id: "node:review-task",
        threadId: lead,
        origin: "app_owned",
        childThreadId: child,
        providerInstanceId: "codex",
        model: "gpt-5",
        status: "running",
        result: null,
      });
      const delegating = Layer.mock(ThreadManagement.ThreadManagementService)({
        hasReceipt: () => Effect.succeed(false),
        getThreadShell: (id) =>
          Effect.succeed({
            ...McpToolAccessTestkit.liveThreadShell(id as never),
            modelSelection: { instanceId: "codex", model: "gpt-5" },
          } as never),
        getThreadRecords: (id) =>
          Effect.sync(
            () =>
              (id === lead
                ? {
                    thread: {
                      id: lead,
                      projectId: "project-lead",
                      modelSelection: { instanceId: "codex", model: "gpt-5" },
                      runtimeMode: "full-access",
                      interactionMode: "default",
                    },
                    runs: [
                      {
                        id: "run-lead",
                        ordinal: 1,
                        status: "running",
                        rootNodeId: "node-lead",
                        providerInstanceId: "codex",
                        modelSelection: { instanceId: "codex", model: "gpt-5" },
                      },
                    ],
                    contextTransfers: [],
                    subagents: commands.length > 0 ? [task()] : [],
                  }
                : {
                    thread: { id, title: "Reviewer" },
                    runs: [],
                    contextTransfers: [],
                    messages: [],
                    subagents: [],
                    providerThreads: [],
                    providerTurns: [],
                    runtimeRequests: [],
                    turnItems: [],
                  }) as never,
          ),
        dispatch: (command) =>
          Effect.sync(() => {
            commands.push(command as never);
            return {
              sequence: commands.length,
              storedEvents: [{ event: { type: "subagent.updated", payload: task() } }],
            } as never;
          }),
      });
      const routing = new FakeRouting([
        fakeProvider({ instanceId: "codex", driver: "codex", models: ["gpt-5"] }),
      ]);
      yield* Effect.gen(function* () {
        const store = yield* OrchStore;
        applyMode(yield* store.putMode("thread-lead", { enabled: true, source: "owner" }, null));
        yield* saveRole("reviewer", {
          chain: [{ providerInstanceId: "codex", model: "gpt-5" }],
          expectedRevision: 1,
        });
      }).pipe(Effect.provide(orchStoreLayer));
      yield* HttpRouter.serve(Layer.mergeAll(McpHttpServer.layer, routeLayer), {
        disableListenLog: true,
        disableLogger: true,
      }).pipe(
        Layer.provide(hubLayer),
        Layer.provide(
          Layer.mergeAll(
            handlerServices,
            MilestoneHub.layer,
            delegating,
            routing.layer(),
            auth,
            Layer.succeed(SessionStore.SessionStore, {} as never),
            sessions,
            emptyReceipts,
          ),
        ),
        Layer.build,
      );
      const httpClient = yield* HttpClient.HttpClient;
      const session = yield* mcpSession(httpClient, "lead");
      expect(yield* session.tools).toEqual(
        expect.arrayContaining(["t3_orch_delegate", "t3_orch_roles", "task_status"]),
      );
      const roles = yield* session.call("t3_orch_roles", {});
      expect(roles.result.structuredContent.roles).toEqual(
        expect.arrayContaining([
          expect.objectContaining({
            slug: "reviewer",
            route: expect.objectContaining({
              via: "reviewer",
              target: { providerInstanceId: "codex", model: "gpt-5", effort: null },
            }),
          }),
        ]),
      );
      const unknown = yield* session.call("t3_orch_delegate", { role: "nobody", task: "Review" });
      expect(unknown.result.isError).toBe(true);
      expect(JSON.stringify(unknown)).toContain("Unknown role nobody");
      const delegated = yield* session.call("t3_orch_delegate", {
        role: "reviewer",
        task: "Review the change.",
      });
      expect(delegated.result.isError).not.toBe(true);
      const started = delegated.result.structuredContent;
      expect(started).toMatchObject({
        taskId: "node:review-task",
        childThreadId: child,
        route: { roleSlug: "reviewer", via: "reviewer", entryIndex: 0 },
      });
      expect(commands[0]?.modelSelection).toMatchObject({ model: "gpt-5" });
      const status = yield* session.call("task_status", { taskId: started.taskId });
      expect(status.result.structuredContent).toMatchObject({
        taskId: "node:review-task",
        childThreadId: child,
      });
      yield* Effect.gen(function* () {
        const store = yield* OrchStore;
        expect(yield* store.getMember(child)).toMatchObject({
          roleSlug: "reviewer",
          roleSource: "orch_delegate",
        });
      }).pipe(Effect.provide(orchStoreLayer));
    }).pipe(Effect.provide(environment)),
  ),
);

it.live(
  "enforces real EnvironmentAuth, guest-share, MCP token, and scope boundaries on plan HTTP routes and t3_orch_plan visibility",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        resetForTests();
        resetPlanRuntimeForTests();
        const seeded = yield* Effect.gen(function* () {
          const store = yield* OrchStore;
          yield* store.putMode("thread-lead", { enabled: true, source: "owner" }, null);
          yield* store.upsertMember({
            threadId: "thread-deep",
            rootThreadId: "thread-lead",
            parentThreadId: "thread-lead",
            depth: 1,
            kind: "subagent",
            source: "delegate",
          });
          yield* refreshCache();
          const view = yield* initPlan({
            rootThreadId: "thread-lead",
            callerId: "thread-lead",
            title: "Production Plan",
            nodes: [{ nodeId: "after", title: "After", kind: "review" }],
          });
          const planId = view.plan!.planId;
          const dec = yield* addPlanDecision({
            rootThreadId: "thread-lead",
            callerId: "thread-lead",
            canGate: true,
            planId,
            nodeId: "dec-prod",
            title: "Approve launch",
            question: "Proceed?",
            options: [{ id: "go", label: "Go" }],
            gates: ["after"],
          });
          return {
            planId,
            decisionId: dec.decision.decisionId,
            decisionRevision: dec.decision.revision,
          };
        }).pipe(Effect.provide(orchStoreLayer));

        const guest = yield* issueGuestShareTokens;
        yield* HttpRouter.serve(Layer.mergeAll(McpHttpServer.layer, routeLayer), {
          disableListenLog: true,
          disableLogger: true,
        }).pipe(
          Layer.provide(hubLayer),
          Layer.provide(
            Layer.mergeAll(handlerServices, MilestoneHub.layer, threads, runningScript),
          ),
          Layer.provide(ServerSettings.layerTest()),
          Layer.build,
        );
        const httpClient = yield* HttpClient.HttpClient;
        const envAuth = yield* EnvironmentAuth.EnvironmentAuth;
        const registry = yield* McpSessionRegistry.McpSessionRegistry;

        const readOnly = yield* envAuth.issueSession({
          label: "read-only",
          scopes: [AuthOrchestrationReadScope],
        });
        const owner = yield* envAuth.issueSession({
          label: "owner-operate",
          scopes: [AuthOrchestrationReadScope, AuthOrchestrationOperateScope],
        });
        const issueMcp = (threadId: string) =>
          registry
            .issue({ threadId: ThreadId.make(threadId), providerInstanceId: "codex" as never })
            .pipe(Effect.map((issued) => issued.config.authorizationHeader.slice(7)));

        const leadMcpToken = yield* issueMcp("thread-lead");
        const deepMcpToken = yield* issueMcp("thread-deep");
        const outsiderMcpToken = yield* issueMcp("thread-outsider");

        const resolvePath = `${ORCH}/threads/thread-lead/plans/${seeded.planId}/decisions/${seeded.decisionId}/resolve`;
        const reopenPath = `${ORCH}/threads/thread-lead/plans/${seeded.planId}/decisions/${seeded.decisionId}/reopen`;
        const archivePath = `${ORCH}/threads/thread-lead/plans/${seeded.planId}/archive`;

        const postPlan = (path: string, authorization: string | undefined, body: unknown) =>
          HttpClient.withScope(httpClient)
            .execute(
              HttpClientRequest.post(path).pipe(
                HttpClientRequest.setHeaders(authorization === undefined ? {} : { authorization }),
                HttpClientRequest.bodyJsonUnsafe(body),
              ),
            )
            .pipe(
              Effect.flatMap((response) =>
                Effect.map(response.json, (payload) => ({
                  status: response.status,
                  body: payload as any,
                })),
              ),
              Effect.scoped,
            );

        // Anonymous, guest invite, guest session, and MCP thread token all get 401 unauthorized.
        for (const [path, payload] of [
          [
            resolvePath,
            {
              expectedRevision: seeded.decisionRevision,
              answer: { kind: "option", optionId: "go" },
              deferLinkedFindings: false,
            },
          ],
          [reopenPath, { expectedRevision: seeded.decisionRevision }],
          [archivePath, { expectedRevision: 1 }],
        ] as const) {
          for (const [label, authorization] of [
            ["anonymous", undefined],
            ["guest invite", `Bearer ${guest.invite}`],
            ["guest session", `Bearer ${guest.session}`],
            ["mcp thread token", `Bearer ${leadMcpToken}`],
          ] as const) {
            const res = yield* postPlan(path, authorization, payload);
            expect(res.status, `${label} ${path}`).toBe(401);
            expect(res.body.error, `${label} ${path}`).toBe("unauthorized");
          }
          const readOnlyRes = yield* postPlan(path, `Bearer ${readOnly.token}`, payload);
          expect(readOnlyRes.status, `read-only ${path}`).toBe(403);
          expect(readOnlyRes.body.error, `read-only ${path}`).toBe("insufficient_scope");
        }

        // Read-only session can still read ?sections=plan.
        expect(
          yield* sendRoute(
            httpClient,
            "GET",
            `${ORCH}/threads/thread-lead/ops?sections=plan`,
            `Bearer ${readOnly.token}`,
          ),
        ).toBe(200);

        // Real human session with orchestration:operate succeeds across resolve -> reopen -> archive.
        const resolved = yield* postPlan(resolvePath, `Bearer ${owner.token}`, {
          expectedRevision: seeded.decisionRevision,
          answer: { kind: "option", optionId: "go", note: "Approved" },
          deferLinkedFindings: false,
        });
        expect(resolved.status).toBe(200);
        expect(resolved.body.decision.status).toBe("resolved");

        const reopened = yield* postPlan(reopenPath, `Bearer ${owner.token}`, {
          expectedRevision: resolved.body.decision.revision,
        });
        expect(reopened.status).toBe(200);
        expect(reopened.body.decision.status).toBe("pending");

        const archived = yield* postPlan(archivePath, `Bearer ${owner.token}`, {
          expectedRevision: reopened.body.planRevision,
        });
        expect(archived.status).toBe(200);
        expect(archived.body.planId).toBe(seeded.planId);

        // t3_orch_plan MCP visibility matrix: root, member, outsider, and guest.
        const leadSession = yield* mcpSession(httpClient, leadMcpToken);
        const deepSession = yield* mcpSession(httpClient, deepMcpToken);
        const outsiderSession = yield* mcpSession(httpClient, outsiderMcpToken);
        const leadDeferred = yield* mcpSession(httpClient, leadMcpToken, "deferred");
        const leadProxy = yield* mcpSession(httpClient, leadMcpToken, "deferred-proxy");

        expect(yield* leadSession.tools).toContain("t3_orch_plan");
        expect(yield* deepSession.tools).toContain("t3_orch_plan");
        expect(yield* outsiderSession.tools).not.toContain("t3_orch_plan");

        const searched = yield* leadDeferred.call("tool_search", { query: "orchestration plan" });
        expect(searched.result.structuredContent.tools.map((t: any) => t.name)).toContain(
          "t3_orch_plan",
        );
        const proxied = yield* leadProxy.call("tool_call", {
          name: "t3_orch_plan",
          arguments: { action: "plan_tree" },
        });
        expect(proxied.result.structuredContent).toMatchObject({
          action: "plan_tree",
          planId: null,
        });

        const deepRead = yield* deepSession.call("t3_orch_plan", { action: "plan_tree" });
        expect(deepRead.result.structuredContent).toMatchObject({
          action: "plan_tree",
          planId: null,
        });
        const deepWrite = yield* deepSession.call("t3_orch_plan", {
          action: "plan_init",
          title: "Not allowed",
          nodes: [{ id: "n1", kind: "lane", title: "Lane 1", dependsOn: [] }],
        });
        expect(deepWrite.error !== undefined || deepWrite.result?.isError === true).toBe(true);

        const outsiderCall = yield* outsiderSession.call("t3_orch_plan", { action: "plan_tree" });
        expect(outsiderCall.error !== undefined || outsiderCall.result?.isError === true).toBe(
          true,
        );

        const guestPlan = yield* rawMcp(httpClient, guest.session, "tools/call", {
          name: "t3_orch_plan",
          arguments: { action: "plan_tree" },
        });
        expect(guestPlan.status).toBe(401);
      }).pipe(Effect.provide(realAuth.pipe(Layer.provideMerge(environment)))),
    ),
);

it.live(
  "wires shared CommandReceiptStore.layerFromApplicationReceipts over RuntimeLayer.layerEventInfrastructure into both MCP tools and routeLayer boot recovery",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        resetForTests();
        resetPlanRuntimeForTests();
        const config = yield* ServerConfig.ServerConfig;
        const path = yield* Path.Path;
        const orchDbPath = path.join(config.stateDir, "fork", "orchestration.sqlite");

        const bootSeed = yield* Effect.gen(function* () {
          const store = yield* OrchStore;
          yield* store.putMode("thread-lead", { enabled: true, source: "owner" }, null);
          yield* refreshCache();
          const view = yield* initPlan({
            rootThreadId: "thread-lead",
            callerId: "thread-lead",
            title: "Receipt Wiring Plan",
            nodes: [
              { nodeId: "n-boot", title: "Boot Recover Node", kind: "review" },
              { nodeId: "n-mcp", title: "MCP Recover Node", kind: "review" },
            ],
          });
          const planId = view.plan!.planId;
          const bootCmd = delegateRequestKey(
            planDelegateNamespace(planId, "n-boot"),
            `plan:${planId}:n-boot:la_boot1`,
            false,
          );
          yield* store.plans.claimNode(planId, "n-boot", {
            launchAttemptId: "la_boot1",
            dispatchCommandId: bootCmd,
            clientRequestAlias: "boot-alias",
            claimRootHead: null,
          });
          return { planId, bootCmd };
        }).pipe(Effect.provide(orchStoreLayer));

        const bootTaskId = derive.delegatedTaskNode({
          commandId: CommandId.make(bootSeed.bootCmd),
        });
        const bootThreads = Layer.mock(ThreadManagement.ThreadManagementService)({
          hasReceipt: () => Effect.succeed(false),
          getThreadShell: (id) => Effect.succeed(McpToolAccessTestkit.liveThreadShell(id as never)),
          getThreadRecords: (id) =>
            Effect.succeed(
              (id === "thread-lead"
                ? {
                    subagents: [
                      {
                        id: bootTaskId,
                        origin: "app_owned",
                        childThreadId: ThreadId.make("thread-boot-child"),
                        status: "running",
                        completedAt: null,
                      },
                    ],
                  }
                : { subagents: [] }) as never,
            ),
        });

        const sharedEventInfra = RuntimeLayer.layerEventInfrastructure.pipe(
          Layer.provideMerge(SqlitePersistence.layerMemory),
        );
        const infraContext = yield* Layer.build(sharedEventInfra);
        const infraLayer = Layer.succeedContext(infraContext);

        // Write accepted boot receipt via CommandReceiptStore.layerFromApplicationReceipts (same as layerThreadManagementProvided).
        yield* Effect.gen(function* () {
          const receipts = yield* CommandReceiptStore.CommandReceiptStoreV2;
          yield* receipts.insertIfAbsent({
            commandId: CommandId.make(bootSeed.bootCmd),
            threadId: ThreadId.make("thread-lead"),
            commandType: "delegated_task.create",
            acceptedAt: DateTime.makeUnsafe("2026-12-04T00:00:00.000Z"),
            resultSequence: NonNegativeInt.make(1),
            status: "accepted",
            error: null,
          });
        }).pipe(
          Effect.provide(
            CommandReceiptStore.layerFromApplicationReceipts.pipe(Layer.provide(infraLayer)),
          ),
        );

        const bootBound = yield* Deferred.make<void>();
        const feed = yield* Bus.subscribe;
        const watcher = yield* Stream.runForEach(feed, (event) =>
          event.type === "ops" &&
          event.rootThreadId === "thread-lead" &&
          event.sections.includes("plan")
            ? Deferred.succeed(bootBound, undefined).pipe(Effect.asVoid)
            : Effect.void,
        ).pipe(Effect.forkChild({ startImmediately: true }));

        yield* HttpRouter.serve(Layer.mergeAll(McpHttpServer.layer, routeLayer), {
          disableListenLog: true,
          disableLogger: true,
        }).pipe(
          Layer.provide(hubLayer),
          Layer.provide(
            Layer.mergeAll(
              handlerServices,
              MilestoneHub.layer,
              bootThreads,
              auth,
              Layer.succeed(SessionStore.SessionStore, {} as never),
              sessions,
              infraLayer,
            ),
          ),
          Layer.provide(ServerSettings.layerTest()),
          Layer.build,
        );

        // 1) routeLayer boot recovery read the real accepted receipt and bound n-boot.
        yield* Deferred.await(bootBound);
        yield* Fiber.interrupt(watcher);
        const afterBoot = yield* OrchStore.use((store) =>
          store.plans.getNode(bootSeed.planId, "n-boot"),
        ).pipe(Effect.provide(orchStoreLayer));
        expect(afterBoot).toMatchObject({
          status: "running",
          threadId: "thread-boot-child",
          taskId: bootTaskId,
        });

        // 2) Claim n-mcp, backdate claimed_at > 60s, write a real rejected receipt, and verify t3_orch_plan releases it (not store_error).
        const mcpCmd = delegateRequestKey(
          planDelegateNamespace(bootSeed.planId, "n-mcp"),
          `plan:${bootSeed.planId}:n-mcp:la_mcp1`,
          false,
        );
        yield* OrchStore.use((store) =>
          store.plans.claimNode(bootSeed.planId, "n-mcp", {
            launchAttemptId: "la_mcp1",
            dispatchCommandId: mcpCmd,
            clientRequestAlias: "mcp-alias",
            claimRootHead: null,
          }),
        ).pipe(Effect.provide(orchStoreLayer));
        const rawDb = new NodeSqlite.DatabaseSync(orchDbPath);
        rawDb
          .prepare(
            "UPDATE fork_orch_plan_nodes SET claimed_at = ? WHERE plan_id = ? AND node_id = ?",
          )
          .run("2020-01-01T00:00:00.000Z", bootSeed.planId, "n-mcp");
        rawDb.close();

        yield* Effect.gen(function* () {
          const receipts = yield* CommandReceiptStore.CommandReceiptStoreV2;
          yield* receipts.insertIfAbsent({
            commandId: CommandId.make(mcpCmd),
            threadId: ThreadId.make("thread-lead"),
            commandType: "delegated_task.create",
            acceptedAt: DateTime.makeUnsafe("2026-12-04T00:00:00.000Z"),
            resultSequence: NonNegativeInt.make(2),
            status: "rejected",
            error: "rejected by test",
          });
        }).pipe(
          Effect.provide(
            CommandReceiptStore.layerFromApplicationReceipts.pipe(Layer.provide(infraLayer)),
          ),
        );

        const httpClient = yield* HttpClient.HttpClient;
        const lead = yield* mcpSession(httpClient, "lead");
        const ready = yield* lead.call("t3_orch_plan", { action: "plan_ready" });
        expect(ready.result.isError).not.toBe(true);
        expect(ready.result.structuredContent.ready.map((n: any) => n.nodeId)).toContain("n-mcp");
        const afterMcp = yield* OrchStore.use((store) =>
          store.plans.getNode(bootSeed.planId, "n-mcp"),
        ).pipe(Effect.provide(orchStoreLayer));
        expect(afterMcp).toMatchObject({ status: "pending", launchAttemptId: null });
      }).pipe(Effect.provide(environment)),
    ),
);

it.live(
  "shares singleton ThreadCommandExecutor.layer between t3_orch_plan MCP handlers and concurrent thread command locks",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        resetForTests();
        resetPlanRuntimeForTests();
        const planId = yield* Effect.gen(function* () {
          const store = yield* OrchStore;
          yield* store.putMode("thread-lead", { enabled: true, source: "owner" }, null);
          yield* store.upsertMember({
            threadId: "thread-deep",
            rootThreadId: "thread-lead",
            parentThreadId: "thread-lead",
            depth: 1,
            kind: "subagent",
            source: "delegate",
          });
          yield* refreshCache();
          const view = yield* initPlan({
            rootThreadId: "thread-lead",
            callerId: "thread-lead",
            title: "Executor Wiring Plan",
            nodes: [{ nodeId: "n-lock", title: "Review Lock", kind: "review" }],
          });
          yield* store.plans.claimNode(view.plan!.planId, "n-lock", {
            launchAttemptId: "la_prod_lock",
            dispatchCommandId: "cmd-prod-lock",
            clientRequestAlias: null,
            claimRootHead: null,
            threadId: "thread-deep",
            taskId: "task-deep",
          });
          return view.plan!.planId;
        }).pipe(Effect.provide(orchStoreLayer));

        let deepActiveRunId: RunId | null = null;
        const preflightRead = yield* Deferred.make<void>();
        const wiringThreads = Layer.mock(ThreadManagement.ThreadManagementService)({
          hasReceipt: () => Effect.succeed(false),
          getThreadShell: (id) => {
            const base = McpToolAccessTestkit.liveThreadShell(id as never);
            if (id === "thread-deep") {
              return Deferred.succeed(preflightRead, undefined).pipe(
                Effect.as({
                  ...base,
                  activeRunId: deepActiveRunId,
                  lineage: {
                    rootThreadId: ThreadId.make("thread-lead"),
                    parentThreadId: ThreadId.make("thread-lead"),
                    relationshipToParent: "subagent",
                  },
                }),
              );
            }
            return Effect.succeed(base);
          },
          getThreadRecords: () =>
            Effect.succeed({ subagents: [], plans: [], runs: [], turnItems: [] } as never),
        });

        const serverContext = yield* Layer.mergeAll(
          HttpRouter.serve(Layer.mergeAll(McpHttpServer.layer, routeLayer), {
            disableListenLog: true,
            disableLogger: true,
          }).pipe(
            Layer.provide(hubLayer),
            Layer.provide(
              Layer.mergeAll(
                handlerServices,
                MilestoneHub.layer,
                wiringThreads,
                auth,
                Layer.succeed(SessionStore.SessionStore, {} as never),
                sessions,
                emptyReceipts,
              ),
            ),
            Layer.provide(ServerSettings.layerTest()),
          ),
          ThreadCommandExecutor.layer,
        ).pipe(Layer.build);

        const executor = yield* Effect.serviceOption(
          ThreadCommandExecutor.ThreadCommandExecutor,
        ).pipe(Effect.provideContext(serverContext));
        expect(executor._tag).toBe("Some");
        if (executor._tag !== "Some") return;

        const httpClient = yield* HttpClient.HttpClient;
        const lead = yield* mcpSession(httpClient, "lead");

        const wsLockHeld = yield* Deferred.make<void>();
        const releaseWsLock = yield* Deferred.make<void>();
        const wsFiber = yield* executor.value
          .withLock(
            ThreadId.make("thread-deep"),
            Deferred.succeed(wsLockHeld, undefined).pipe(
              Effect.andThen(Deferred.await(releaseWsLock)),
              Effect.andThen(
                Effect.sync(() => {
                  deepActiveRunId = RunId.make("run-ws");
                }),
              ),
            ),
          )
          .pipe(Effect.forkChild({ startImmediately: true }));

        yield* Deferred.await(wsLockHeld);
        const mcpFiber = yield* lead
          .call("t3_orch_plan", {
            action: "plan_update_node",
            planId,
            nodeId: "n-lock",
            status: "done",
          })
          .pipe(Effect.forkChild({ startImmediately: true }));

        yield* Deferred.await(preflightRead);
        yield* Deferred.succeed(releaseWsLock, undefined);
        yield* Fiber.join(wsFiber);
        const reply = yield* Fiber.join(mcpFiber);
        expect(reply.result.isError).toBe(true);
        expect(JSON.stringify(reply.result)).toContain("is still running");

        const afterNode = yield* OrchStore.use((store) =>
          store.plans.getNode(planId, "n-lock"),
        ).pipe(Effect.provide(orchStoreLayer));
        expect(afterNode?.status).toBe("running");
      }).pipe(Effect.provide(environment)),
    ),
);

it.live("scopes MCP tools to the caller's role through list, call, proxy and search", () =>
  Effect.scoped(
    Effect.gen(function* () {
      resetForTests();
      const roles = { "thread-mid": "lead", "thread-worker": "implementer", "thread-plain": null };
      yield* Effect.gen(function* () {
        const store = yield* OrchStore;
        yield* store.putMode("thread-lead", { enabled: true, maxDepth: 3, source: "owner" }, null);
        for (const [threadId, roleSlug] of Object.entries(roles)) {
          yield* store.upsertMember({
            threadId,
            rootThreadId: "thread-lead",
            parentThreadId: "thread-lead",
            depth: 1,
            kind: "subagent",
            roleSlug,
            roleSource: roleSlug === null ? null : "orch_delegate",
            source: "delegate",
          });
        }
      }).pipe(Effect.provide(orchStoreLayer));
      yield* HttpRouter.serve(Layer.mergeAll(McpHttpServer.layer, routeLayer), {
        disableListenLog: true,
        disableLogger: true,
      }).pipe(
        Layer.provide(hubLayer),
        Layer.provide(
          Layer.mergeAll(
            handlerServices,
            MilestoneHub.layer,
            threads,
            auth,
            Layer.succeed(SessionStore.SessionStore, {} as never),
            sessions,
            emptyReceipts,
          ),
        ),
        Layer.provide(ServerSettings.layerTest()),
        Layer.build,
      );
      const httpClient = yield* HttpClient.HttpClient;
      const DELEGATING = ["delegate_task", "t3_workflow_script"];

      const root = yield* (yield* mcpSession(httpClient, "lead")).tools;
      for (const tool of [...DELEGATING, "t3_orch_plan"])
        expect(root, `root lists ${tool}`).toContain(tool);
      expect(root).not.toContain("t3_thread_wait");
      expect(root).not.toContain("t3_fronts");

      const mid = yield* (yield* mcpSession(httpClient, "mid")).tools;
      for (const tool of [...DELEGATING, "t3_orch_plan"])
        expect(mid, `lead lists ${tool}`).toContain(tool);
      expect(mid).not.toContain("t3_thread_wait");

      for (const token of ["worker", "plain"]) {
        const tools = yield* (yield* mcpSession(httpClient, token)).tools;
        for (const tool of DELEGATING) expect(tools, `${token} lists ${tool}`).not.toContain(tool);
        expect(tools).toContain("t3_orch_plan");
        expect(tools).toContain("t3_todos");
        expect(tools).not.toContain("t3_orch_tree");
        expect(tools).not.toContain("t3_thread_wait");
        const direct = yield* (yield* mcpSession(httpClient, token)).call("delegate_task", {
          task: "Go deeper",
        });
        expect(JSON.stringify(direct)).toContain("not found");
        const proxy = yield* mcpSession(httpClient, token, "deferred-proxy");
        const viaProxy = yield* proxy.call("tool_call", {
          name: "delegate_task",
          arguments: { task: "Go deeper" },
        });
        expect(JSON.stringify(viaProxy)).toContain("not found");
        const badProxy = yield* proxy.call("tool_call", {
          name: "delegate_task",
          arguments: { task: 42 },
        });
        expect(JSON.stringify(badProxy)).toContain("not found");
        expect(JSON.stringify(badProxy)).not.toContain("inputSchema");
        const found = yield* (yield* mcpSession(httpClient, token, "deferred")).call(
          "tool_search",
          { query: "delegate task" },
        );
        expect(JSON.stringify(found.result.structuredContent.tools)).not.toContain("delegate_task");
      }
      const midBad = yield* (yield* mcpSession(httpClient, "mid", "deferred-proxy")).call(
        "tool_call",
        { name: "delegate_task", arguments: { task: 42 } },
      );
      expect(JSON.stringify(midBad)).toContain("Expected inputSchema");
      const leadFound = yield* (yield* mcpSession(httpClient, "mid", "deferred")).call(
        "tool_search",
        { query: "delegate task" },
      );
      expect(JSON.stringify(leadFound.result.structuredContent.tools)).toContain("delegate_task");

      const on = yield* Effect.gen(function* () {
        const store = yield* OrchStore;
        const mode = yield* store.getMode("thread-lead");
        return yield* store.putMode(
          "thread-lead",
          { enabled: true, unassignedCanDelegate: true, source: "owner" },
          mode!.revision,
        );
      }).pipe(Effect.provide(orchStoreLayer));
      applyMode(on);
      const plain = yield* (yield* mcpSession(httpClient, "plain")).tools;
      expect(plain).toContain("delegate_task");
      expect(plain).not.toContain("t3_thread_wait");
      const stillWorker = yield* (yield* mcpSession(httpClient, "worker")).tools;
      expect(stillWorker).not.toContain("delegate_task");
    }).pipe(Effect.provide(environment)),
  ),
);

it.live(
  "enforces real auth and scopes on /decisions/resolve-batch and resolves owner batches end-to-end",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        resetForTests();
        resetPlanRuntimeForTests();
        const seeded = yield* Effect.gen(function* () {
          const store = yield* OrchStore;
          yield* store.putMode("thread-lead", { enabled: true, source: "owner" }, null);
          yield* refreshCache();
          const view = yield* initPlan({
            rootThreadId: "thread-lead",
            callerId: "thread-lead",
            title: "Production Batch Resolve",
            nodes: [{ nodeId: "after", title: "After Decisions", kind: "review" }],
          });
          const planId = view.plan!.planId;
          const d1 = yield* addPlanDecision({
            rootThreadId: "thread-lead",
            callerId: "thread-lead",
            canGate: true,
            planId,
            question: "Deploy strategy?",
            options: [{ id: "canary", label: "Canary" }],
            gates: ["after"],
          });
          const d2 = yield* addPlanDecision({
            rootThreadId: "thread-lead",
            callerId: "thread-lead",
            canGate: true,
            planId,
            question: "Alert channel?",
            gates: ["after"],
          });
          return { planId, d1: d1.decision, d2: d2.decision };
        }).pipe(Effect.provide(orchStoreLayer));

        const delivered = yield* Deferred.make<{
          readonly threadId: string;
          readonly text: string;
          readonly commandId: string;
        }>();
        const batchThreads = Layer.mock(ThreadManagement.ThreadManagementService)({
          getThreadShell: (id) =>
            Effect.succeed({
              ...McpToolAccessTestkit.liveThreadShell(id as never),
              activeRunId: null,
              pendingBackgroundTasks: [],
            } as never),
          getThreadRecords: () =>
            Effect.succeed({ subagents: [], plans: [], runs: [], turnItems: [] } as never),
          sendToThread: (input) =>
            Deferred.succeed(delivered, {
              threadId: input.threadId,
              text: input.text,
              commandId: input.commandId,
            }).pipe(Effect.as({ delivery: "queued" } as never)),
        });

        yield* HttpRouter.serve(routeLayer, {
          disableListenLog: true,
          disableLogger: true,
        }).pipe(
          Layer.provide(hubLayer),
          Layer.provide(Layer.mergeAll(handlerServices, MilestoneHub.layer, batchThreads)),
          Layer.provide(ServerSettings.layerTest()),
          Layer.build,
        );

        const httpClient = yield* HttpClient.HttpClient;
        const envAuth = yield* EnvironmentAuth.EnvironmentAuth;
        const readOnly = yield* envAuth.issueSession({
          label: "read-only",
          scopes: [AuthOrchestrationReadScope],
        });
        const owner = yield* envAuth.issueSession({ label: "owner" });
        const url = `${ORCH}/threads/thread-lead/plans/${seeded.planId}/decisions/resolve-batch`;
        const payload = {
          items: [
            {
              decisionId: seeded.d1.decisionId,
              expectedRevision: seeded.d1.revision,
              answer: { kind: "option", optionId: "canary", note: "10% first" },
            },
            {
              decisionId: seeded.d2.decisionId,
              expectedRevision: seeded.d2.revision,
              answer: { kind: "custom", text: "#ops-alerts" },
            },
          ],
        };

        const postBatch = (authorization?: string) =>
          HttpClient.withScope(httpClient)
            .execute(
              HttpClientRequest.post(url).pipe(
                HttpClientRequest.setHeaders(authorization === undefined ? {} : { authorization }),
                HttpClientRequest.bodyJsonUnsafe(payload),
              ),
            )
            .pipe(
              Effect.flatMap((response) =>
                Effect.map(response.json, (body: any) => ({ status: response.status, body })),
              ),
              Effect.scoped,
            );

        const unauth = yield* postBatch();
        expect(unauth).toMatchObject({ status: 401, body: { error: "unauthorized" } });

        const wrongScope = yield* postBatch(`Bearer ${readOnly.token}`);
        expect(wrongScope).toMatchObject({ status: 403, body: { error: "insufficient_scope" } });

        const ok = yield* postBatch(`Bearer ${owner.token}`);
        expect(ok.status).toBe(200);
        expect(ok.body).toMatchObject({
          version: 1,
          resolvedDecisionIds: [seeded.d1.decisionId, seeded.d2.decisionId],
          deferredFindingIds: [],
          newlyReady: ["after"],
          notified: ["thread-lead"],
        });
        expect(ok.body.view.counts.pendingDecisions).toBe(0);

        const sent = yield* Deferred.await(delivered);
        expect(sent.threadId).toBe("thread-lead");
        expect(sent.commandId).toBe(
          `command:umcode-orch:plan-decision-batch:${encodeURIComponent(seeded.planId)}:${ok.body.planRevision}:root`,
        );
        expect(sent.text).toContain("Canary (canary): 10% first");
        expect(sent.text).toContain("#ops-alerts");
        expect(sent.text).toContain("Newly ready nodes: after");
      }).pipe(Effect.provide(realAuth.pipe(Layer.provideMerge(environment)))),
    ),
);
