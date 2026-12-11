// @effect-diagnostics nodeBuiltinImport:off -- temp Agent Chat config fixtures for binding route tests.
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import { NodeHttpServer } from "@effect/platform-node";
import { expect, it } from "@effect/vitest";
import {
  AuthOrchestrationOperateScope,
  AuthOrchestrationReadScope,
  AuthRelayConfigureScope,
  AuthSettingsWriteScope,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import { HttpBody, HttpClient, HttpRouter } from "effect/http";

import * as EnvironmentAuth from "../../auth/EnvironmentAuth.ts";
import * as SessionStore from "../../auth/SessionStore.ts";
import { CommandReceiptStoreV2 } from "../../orchestration-v2/CommandReceiptStore.ts";
import { WorkflowsJobStore } from "../workflows/store.ts";
import { barrierOver, lowerBarrier } from "./admission.ts";
import * as Bus from "./bus.ts";
import { rememberCancelRunner } from "./cancel.ts";
import { putMember, setEnvironmentId } from "./membershipCache.ts";
import { addPlanDecision, initPlan, resetPlanRuntimeForTests } from "./plan.ts";
import { admitReviewedPlan } from "./planReview.ts";
import { seedTodos } from "./phase3.testkit.ts";
import { opsFramesOf, routesLayer } from "./http.ts";
import { makeLayer as makeHubLayer, type ForkOrchHubOptions } from "./opsHub.ts";
import { promotionBarrierToken, resetPromotionForTests } from "./promotion.ts";
import { OrchStore } from "./store.ts";
import { resetLiveRolesForTests } from "./roles/cache.ts";
import { resetRolesSnapshotForTests } from "./roles/store.ts";
import {
  FakeRouting,
  FakeWorld,
  fakeProvider,
  layerMemoryBare,
  layerWithRoots,
} from "./testkit.ts";
import { retireFrontByAgent, upsertTodo } from "./todos.ts";

const ROOT = "thread-root";

const harness = (
  scopes: ReadonlyArray<string>,
  revoked: Deferred.Deferred<void>,
  fake: FakeWorld,
  routing: FakeRouting,
  extra: Layer.Layer<never> = Layer.empty,
  hubOptions: ForkOrchHubOptions = {},
) => {
  const auth = Layer.mock(EnvironmentAuth.EnvironmentAuth)({
    authenticateHttpRequest: () =>
      Effect.succeed({ scopes, sessionId: "session", proofKeyThumbprint: undefined } as never),
  });
  const sessions = Layer.succeed(SessionStore.SessionStore, {
    awaitInvalidation: () => Deferred.await(revoked),
  } as never);
  const services = Layer.mergeAll(fake.layer, auth, sessions, routing.layer(), extra);
  return HttpRouter.serve(routesLayer, { disableListenLog: true, disableLogger: true }).pipe(
    Layer.provide(makeHubLayer(hubOptions).pipe(Layer.provideMerge(services))),
    Layer.build,
  );
};

const world = () => {
  const fake = new FakeWorld();
  fake.add(ROOT);
  fake.add("thread-plain");
  fake.child(ROOT, "thread-kid", "task-kid");
  return fake;
};

const json = (body: unknown) => HttpBody.text(JSON.stringify(body), "application/json");

const run = <A, E>(
  fake: FakeWorld,
  body: (
    client: HttpClient.HttpClient,
    revoked: Deferred.Deferred<void>,
  ) => Effect.Effect<A, E, OrchStore>,
  scopes: ReadonlyArray<string> = [AuthOrchestrationReadScope, AuthOrchestrationOperateScope],
  routing: FakeRouting = new FakeRouting(),
  extra: Layer.Layer<never> = Layer.empty,
  hubOptions: ForkOrchHubOptions = {},
) =>
  Effect.scoped(
    Effect.gen(function* () {
      resetRolesSnapshotForTests();
      resetLiveRolesForTests();
      const revoked = yield* Deferred.make<void>();
      const store = yield* Layer.build(layerWithRoots([ROOT], layerMemoryBare));
      yield* harness(scopes, revoked, fake, routing, extra, hubOptions).pipe(
        Effect.provide(Layer.succeedContext(store)),
      );
      return yield* body(yield* HttpClient.HttpClient, revoked).pipe(Effect.provideContext(store));
    }).pipe(Effect.provide(NodeHttpServer.layerTest)),
  );

it.live("lists enabled roots, their members and the role catalog, never cached", () => {
  const fake = world();
  return run(fake, (client) =>
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.upsertMember({
        threadId: "thread-kid",
        rootThreadId: ROOT,
        parentThreadId: ROOT,
        depth: 1,
        kind: "subagent",
        roleSlug: "reviewer",
        roleSource: "delegate_role",
        source: "delegate",
      });
      const response = yield* client.get("/api/fork/orchestration/modes");
      expect(response.headers["cache-control"]).toBe("no-store");
      const body = (yield* response.json) as any;
      expect(body).toMatchObject({ version: 1, truncated: false });
      expect(body.roots).toEqual([
        expect.objectContaining({
          threadId: ROOT,
          maxDepth: 3,
          maxActive: 24,
          summary: { active: 1, activeScripts: 0, holds: expect.any(Number) },
        }),
      ]);
      expect(body.members).toEqual([
        { threadId: "thread-kid", rootThreadId: ROOT, roleSlug: "reviewer" },
      ]);
      expect(body.roles.map((role: any) => role.slug)).toEqual(
        expect.arrayContaining(["implementer", "speccer", "reviewer"]),
      );
    }),
  );
});

it.live("answers one member by id, 404 for anyone else", () => {
  const fake = world();
  return run(fake, (client) =>
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.upsertMember({
        threadId: "thread-kid",
        rootThreadId: ROOT,
        parentThreadId: ROOT,
        depth: 1,
        kind: "subagent",
        roleSlug: "reviewer",
        roleSource: "delegate_role",
        source: "delegate",
      });
      const kid = (yield* (yield* client.get("/api/fork/orchestration/members/thread-kid"))
        .json) as any;
      expect(kid).toMatchObject({
        rootThreadId: ROOT,
        depth: 1,
        kind: "subagent",
        role: { slug: "reviewer" },
      });
      const root = (yield* (yield* client.get(`/api/fork/orchestration/members/${ROOT}`))
        .json) as any;
      expect(root).toMatchObject({ kind: "root", depth: 0, role: null });
      expect((yield* client.get("/api/fork/orchestration/members/thread-plain")).status).toBe(404);
    }),
  );
});

it.live(
  "switches a top-level thread on, refuses stale writes, subagents and unknown threads",
  () => {
    const fake = world();
    return run(fake, (client) =>
      Effect.gen(function* () {
        const put = (thread: string, body: unknown, headers: Record<string, string> = {}) =>
          client.put(`/api/fork/orchestration/threads/${thread}/mode`, {
            body: json(body),
            headers,
          });
        const on = yield* put("thread-plain", { enabled: true, expectedRevision: 0, maxDepth: 2 });
        expect(on.status).toBe(200);
        expect(((yield* on.json) as any).mode).toMatchObject({
          enabled: true,
          maxDepth: 2,
          revision: 1,
          source: "owner",
        });
        const stale = yield* put("thread-plain", { enabled: false, expectedRevision: 0 });
        expect(stale.status).toBe(409);
        expect(yield* stale.json).toMatchObject({ error: "stale", currentRevision: 1 });
        expect((yield* put("thread-kid", { enabled: true, expectedRevision: 0 })).status).toBe(422);
        expect((yield* put("thread-missing", { enabled: true, expectedRevision: 0 })).status).toBe(
          404,
        );
        expect(
          (yield* put("thread-plain", { enabled: true, expectedRevision: 1, maxDepth: 9 })).status,
        ).toBe(400);
        const wrongType = yield* client.put("/api/fork/orchestration/threads/thread-plain/mode", {
          body: HttpBody.text("{}", "text/plain"),
        });
        expect(wrongType.status).toBe(415);
        const off = yield* put("thread-plain", { enabled: false, expectedRevision: 1 });
        expect(off.status).toBe(409);
        expect(yield* off.json).toMatchObject({ error: "irreversible_mode", currentRevision: 1 });
        const tuned = yield* put("thread-plain", {
          enabled: true,
          expectedRevision: 1,
          maxDepth: 3,
        });
        expect(tuned.status).toBe(200);
        expect(((yield* tuned.json) as any).mode).toMatchObject({
          enabled: true,
          maxDepth: 3,
          revision: 2,
        });
      }),
    );
  },
);

it.live(
  "round-trips requireReviewedPlan through the mode write, the ops snapshot and Gate #2",
  () => {
    const fake = world();
    const receipts = Layer.mock(CommandReceiptStoreV2)({
      getByCommandId: () => Effect.succeedNone,
    });
    return run(fake, (client) =>
      Effect.gen(function* () {
        resetPlanRuntimeForTests();
        const store = yield* OrchStore;
        const before = (yield* store.getMode(ROOT))!;
        expect(before.requireReviewedPlan).toBe(false);
        const put = (body: unknown) =>
          client.put(`/api/fork/orchestration/threads/${ROOT}/mode`, { body: json(body) });
        const admit = admitReviewedPlan({
          root: ROOT,
          slug: null,
          upstream: "implementation",
          commandId: "cmd-gate-two",
        }).pipe(Effect.provide(receipts));

        expect((yield* admit)._tag).toBe("Admitted");
        const on = yield* put({
          enabled: true,
          expectedRevision: before.revision,
          requireReviewedPlan: true,
        });
        expect(on.status).toBe(200);
        expect(((yield* on.json) as any).mode).toMatchObject({
          requireReviewedPlan: true,
          revision: before.revision + 1,
        });
        const ops = yield* client.get(`/api/fork/orchestration/threads/${ROOT}/ops?sections=mode`);
        expect(((yield* ops.json) as any).mode).toMatchObject({ requireReviewedPlan: true });
        expect((yield* admit)._tag).toBe("Refused");

        const unrelated = yield* put({
          enabled: true,
          expectedRevision: before.revision + 1,
          maxDepth: 2,
        });
        expect(((yield* unrelated.json) as any).mode).toMatchObject({ requireReviewedPlan: true });

        const off = yield* put({
          enabled: true,
          expectedRevision: before.revision + 2,
          requireReviewedPlan: false,
        });
        expect(((yield* off.json) as any).mode).toMatchObject({ requireReviewedPlan: false });
        expect((yield* admit)._tag).toBe("Admitted");
      }),
    );
  },
);

it.live("starts one promotion on switch-on, never on an edit or a stale double click", () => {
  const fake = world();
  return run(fake, (client) =>
    Effect.gen(function* () {
      resetPromotionForTests();
      const store = yield* OrchStore;
      const put = (body: unknown) =>
        client.put("/api/fork/orchestration/threads/thread-plain/mode", { body: json(body) });
      const on = yield* put({ enabled: true, expectedRevision: 0 });
      expect(on.status).toBe(200);
      const onBody = (yield* on.json) as any;
      expect(onBody.promotion).toMatchObject({ state: "stopping" });
      expect(onBody.mode).toMatchObject({ revision: 1 });
      expect(barrierOver("thread-plain")).toBe("thread-plain");
      const doubleClick = yield* put({ enabled: true, expectedRevision: 0 });
      expect(doubleClick.status).toBe(409);
      expect(yield* doubleClick.json).toMatchObject({ error: "stale", currentRevision: 1 });
      const edit = yield* put({ enabled: true, expectedRevision: 1, maxDepth: 2 });
      expect(edit.status).toBe(200);
      expect(((yield* edit.json) as any).promotion).toBeUndefined();
      expect((yield* store.getPromotion("thread-plain"))?.modeRevision).toBe(1);
      const ops = yield* client.get(
        "/api/fork/orchestration/threads/thread-plain/ops?sections=mode",
      );
      expect(((yield* ops.json) as any).promotion).toMatchObject({ state: "stopping" });
      const older = yield* client.get(`/api/fork/orchestration/threads/${ROOT}/ops?sections=mode`);
      expect(((yield* older.json) as any).promotion).toBeUndefined();
      lowerBarrier(["thread-plain"], promotionBarrierToken("thread-plain"));
    }),
  );
});

it.live("needs the operate scope to write and the read scope to read", () => {
  const fake = world();
  return run(
    fake,
    (client) =>
      Effect.gen(function* () {
        const write = yield* client.put("/api/fork/orchestration/threads/thread-plain/mode", {
          body: json({ enabled: true, expectedRevision: 0 }),
        });
        expect(write.status).toBe(403);
        expect((yield* client.get("/api/fork/orchestration/modes")).status).toBe(200);
      }),
    [AuthOrchestrationReadScope],
  ).pipe(
    Effect.andThen(
      run(
        fake,
        (client) =>
          Effect.gen(function* () {
            expect((yield* client.get("/api/fork/orchestration/modes")).status).toBe(403);
          }),
        [AuthOrchestrationOperateScope],
      ),
    ),
  );
});

it.live("reads the ops tree for a root and for any member, and 404s outsiders", () => {
  const fake = world();
  return run(fake, (client) =>
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.upsertMember({
        threadId: "thread-kid",
        rootThreadId: ROOT,
        parentThreadId: ROOT,
        depth: 1,
        kind: "subagent",
        taskId: "task-kid",
        roleSlug: "reviewer",
        roleSource: "delegate_role",
        source: "delegate",
      });
      putMember("thread-kid", {
        rootThreadId: ROOT,
        depth: 1,
        kind: "subagent",
        roleSlug: null,
        parentThreadId: ROOT,
      });
      const fromRoot = (yield* (yield* client.get(`/api/fork/orchestration/threads/${ROOT}/ops`))
        .json) as any;
      const fromKid = (yield* (yield* client.get("/api/fork/orchestration/threads/thread-kid/ops"))
        .json) as any;
      expect(fromRoot.mode).toMatchObject({ threadId: ROOT, enabled: true });
      expect(fromRoot.tree.map((node: any) => [node.threadId, node.depth, node.kind])).toEqual([
        [ROOT, 0, "root"],
        ["thread-kid", 1, "subagent"],
      ]);
      expect(fromRoot.tree[1]).toMatchObject({
        role: { slug: "reviewer", label: "Reviewer" },
        tokens: { total: 0, unknown: true },
        status: "working",
      });
      expect(JSON.stringify(fromRoot)).not.toContain("transcript");
      expect(fromKid.tree).toHaveLength(2);
      expect((yield* client.get("/api/fork/orchestration/threads/thread-plain/ops")).status).toBe(
        404,
      );
    }),
  );
});

it.live("serves a cached member without reading its thread shell", () => {
  const fake = world();
  return run(fake, (client) =>
    Effect.gen(function* () {
      const shellOf = fake.shellOf.bind(fake);
      const reads: Array<string> = [];
      fake.shellOf = (id) => {
        reads.push(id);
        return shellOf(id);
      };
      putMember("thread-kid", {
        rootThreadId: ROOT,
        depth: 1,
        kind: "subagent",
        roleSlug: null,
        parentThreadId: ROOT,
      });
      const cachedHit = yield* client.get("/api/fork/orchestration/threads/thread-kid/ops");
      expect(cachedHit.status).toBe(200);
      expect(reads.filter((id) => id === "thread-kid")).toEqual([]);
      reads.length = 0;
      expect((yield* client.get("/api/fork/orchestration/threads/thread-plain/ops")).status).toBe(
        404,
      );
      expect(reads).toContain("thread-plain");
    }),
  );
});

const events = <E>(response: { readonly stream: Stream.Stream<Uint8Array, E> }) =>
  response.stream.pipe(
    Stream.decodeText,
    Stream.splitLines,
    Stream.filter((line) => line.startsWith("data: ")),
    Stream.map((line) => JSON.parse(line.slice("data: ".length)) as { readonly type: string }),
  );

it.live("streams mode changes after ready, and ends when the session is revoked", () => {
  const fake = world();
  return run(fake, (client, revoked) =>
    Effect.gen(function* () {
      const first = yield* Deferred.make<void>();
      const gotChanged = yield* Deferred.make<void>();
      const response = yield* client.get("/api/fork/orchestration/modes/events");
      expect(response.headers["content-type"]).toContain("text/event-stream");
      const collected = yield* events(response).pipe(
        Stream.tap((event) =>
          event.type === "changed"
            ? Deferred.succeed(gotChanged, undefined)
            : Deferred.succeed(first, undefined),
        ),
        Stream.runCollect,
        Effect.forkChild({ startImmediately: true }),
      );
      yield* Deferred.await(first);
      const put = yield* client.put("/api/fork/orchestration/threads/thread-plain/mode", {
        body: json({ enabled: true, expectedRevision: 0 }),
      });
      expect(put.status).toBe(200);
      yield* Deferred.await(gotChanged);
      yield* Deferred.succeed(revoked, undefined);
      const types = (yield* Fiber.join(collected)).map((event) => event.type);
      expect(types[0]).toBe("ready");
      expect(types).toContain("changed");
    }),
  );
});

it.live("streams ops changes for the root a member belongs to", () => {
  const fake = world();
  return run(fake, (client, revoked) =>
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.upsertMember({
        threadId: "thread-kid",
        rootThreadId: ROOT,
        parentThreadId: ROOT,
        depth: 1,
        kind: "subagent",
        source: "delegate",
      });
      putMember("thread-kid", {
        rootThreadId: ROOT,
        depth: 1,
        kind: "subagent",
        roleSlug: null,
        parentThreadId: ROOT,
      });
      const first = yield* Deferred.make<void>();
      const gotChanged = yield* Deferred.make<void>();
      const response = yield* client.get("/api/fork/orchestration/threads/thread-kid/ops/events");
      const collected = yield* events(response).pipe(
        Stream.tap((event) =>
          event.type === "changed"
            ? Deferred.succeed(gotChanged, undefined)
            : Deferred.succeed(first, undefined),
        ),
        Stream.runCollect,
        Effect.forkChild({ startImmediately: true }),
      );
      yield* Deferred.await(first);
      Bus.publish({ type: "ops", rootThreadId: "another-root", sections: ["todos"] });
      Bus.publish({ type: "ops", rootThreadId: ROOT, sections: ["tree", "summary"] });
      // Reading the dirtied sections settles the no-op marks before the real change.
      yield* client.get(`/api/fork/orchestration/threads/${ROOT}/ops?sections=tree,summary`);
      yield* upsertTodo(store, ROOT, { id: "own", title: "Own" });
      Bus.publish({ type: "ops", rootThreadId: ROOT, sections: ["todos"] });
      yield* Deferred.await(gotChanged);
      yield* Deferred.succeed(revoked, undefined);
      const seen = yield* Fiber.join(collected);
      expect(seen[0]).toMatchObject({ type: "ready" });
      const changed = seen.filter((event: any) => event.type === "changed") as Array<any>;
      expect(changed).toEqual([{ type: "changed", sections: ["todos"] }]);
    }),
  );
});

it.live("consecutive ops and modes reads with no change in between build nothing", () => {
  const fake = world();
  const builds: Array<string> = [];
  return run(
    fake,
    (client) =>
      Effect.gen(function* () {
        const ops = `/api/fork/orchestration/threads/${ROOT}/ops`;
        const modes = "/api/fork/orchestration/modes";
        const firstOps = (yield* (yield* client.get(ops)).json) as unknown;
        const firstModes = (yield* (yield* client.get(modes)).json) as unknown;
        const warm = builds.length;
        expect(builds.filter((build) => build.startsWith(`${ROOT}:`)).length).toBeGreaterThan(0);
        expect(builds).toContain("modes");
        expect((yield* (yield* client.get(ops)).json) as unknown).toEqual(firstOps);
        expect((yield* (yield* client.get(modes)).json) as unknown).toEqual(firstModes);
        expect(builds).toHaveLength(warm);
      }),
    [AuthOrchestrationReadScope, AuthOrchestrationOperateScope],
    new FakeRouting(),
    Layer.empty,
    {
      onSectionBuild: (root, section) =>
        Effect.sync(() => {
          builds.push(`${root}:${section}`);
        }),
      onModesBuild: () =>
        Effect.sync(() => {
          builds.push("modes");
        }),
    },
  );
});

it.live("narrows the ops reply to the requested sections and refuses unknown names", () => {
  const fake = world();
  return run(fake, (client) =>
    Effect.gen(function* () {
      const url = `/api/fork/orchestration/threads/${ROOT}/ops`;
      const partial = (yield* (yield* client.get(`${url}?sections=mode,tree`)).json) as any;
      expect(Object.keys(partial).sort()).toEqual(["mode", "tree", "version"]);
      const summaryOnly = (yield* (yield* client.get(`${url}?sections=summary`)).json) as any;
      expect(Object.keys(summaryOnly).sort()).toEqual(["summary", "version"]);
      const full = (yield* (yield* client.get(url)).json) as any;
      expect(Object.keys(full).sort()).toEqual([
        "achat",
        "burn",
        "flags",
        "holds",
        "mode",
        "roles",
        "summary",
        "todos",
        "tree",
        "undelivered",
        "version",
      ]);
      const rolesOnly = (yield* (yield* client.get(`${url}?sections=roles,burn`)).json) as any;
      expect(Object.keys(rolesOnly).sort()).toEqual(["burn", "roles", "version"]);
      expect((yield* client.get(`${url}?sections=tree,bogus`)).status).toBe(400);
      expect((yield* client.get(`${url}?sections=`)).status).toBe(400);
    }),
  );
});

it.live("answers 404 for a root deleted in the projection and for its members", () => {
  const fake = new FakeWorld();
  fake.add(ROOT, { deleted: true });
  fake.child(ROOT, "thread-kid", "task-kid");
  return run(fake, (client) =>
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.upsertMember({
        threadId: "thread-kid",
        rootThreadId: ROOT,
        parentThreadId: ROOT,
        depth: 1,
        kind: "subagent",
        source: "delegate",
      });
      expect((yield* client.get(`/api/fork/orchestration/members/${ROOT}`)).status).toBe(404);
      expect((yield* client.get("/api/fork/orchestration/members/thread-kid")).status).toBe(404);
    }),
  );
});

const OWNER = [AuthOrchestrationReadScope, AuthOrchestrationOperateScope, AuthSettingsWriteScope];

it.live(
  "saves, reorders and deletes roles behind settings:write with stale and field errors",
  () => {
    const fake = world();
    return run(
      fake,
      (client) =>
        Effect.gen(function* () {
          const put = (slug: string, body: unknown) =>
            client.put(`/api/fork/orchestration/roles/${slug}`, { body: json(body) });
          const chain = [{ providerInstanceId: "codex", model: "gpt-5" }];
          const created = yield* put("db-expert", {
            label: "DB expert",
            inheritsFrom: "implementer",
            chain,
            maxConcurrent: 2,
            expectedRevision: 0,
          });
          expect(created.status).toBe(200);
          expect(((yield* created.json) as any).role).toMatchObject({
            slug: "db-expert",
            kind: "custom",
            inheritsFrom: "implementer",
            upstreamRole: "implementation",
            chain,
            maxConcurrent: 2,
            revision: 1,
          });
          const stale = yield* put("db-expert", { chain, expectedRevision: 0 });
          expect(stale.status).toBe(409);
          expect(yield* stale.json).toMatchObject({ error: "stale", currentRevision: 1 });
          const tooLong = yield* put("db-expert", {
            chain: Array.from({ length: 7 }, (_, index) => ({
              providerInstanceId: "codex",
              model: `m${index}`,
            })),
            expectedRevision: 1,
          });
          expect(tooLong.status).toBe(422);
          expect(((yield* tooLong.json) as any).message).toContain("chain");
          const renamedCore = yield* put("reviewer", {
            label: "Critic",
            chain,
            expectedRevision: 1,
          });
          expect(renamedCore.status).toBe(422);
          expect(((yield* renamedCore.json) as any).message).toContain("label");
          const coreChain = yield* put("reviewer", {
            label: "Reviewer",
            chain,
            expectedRevision: 1,
          });
          expect(coreChain.status).toBe(200);
          expect((yield* put("implementer", { chain, expectedRevision: 0 })).status).toBe(409);
          const modes = (yield* (yield* client.get("/api/fork/orchestration/modes")).json) as any;
          expect(modes.roles.map((role: any) => role.slug)).toContain("db-expert");
          const order = yield* client.post("/api/fork/orchestration/roles/order", {
            body: json({ slugs: ["db-expert", "reviewer"] }),
          });
          expect(yield* order.json).toEqual({ version: 1, ok: true });
          const unknownOrder = yield* client.post("/api/fork/orchestration/roles/order", {
            body: json({ slugs: ["nobody"] }),
          });
          expect(unknownOrder.status).toBe(422);
          expect((yield* client.del("/api/fork/orchestration/roles/reviewer")).status).toBe(422);
          expect((yield* client.del("/api/fork/orchestration/roles/nobody")).status).toBe(404);
          const deleted = yield* client.del("/api/fork/orchestration/roles/db-expert");
          expect(yield* deleted.json).toEqual({ version: 1, deleted: true });
        }),
      OWNER,
    ).pipe(
      Effect.andThen(
        run(fake, (client) =>
          Effect.gen(function* () {
            const write = yield* client.put("/api/fork/orchestration/roles/db-expert", {
              body: json({ chain: [], expectedRevision: 0 }),
            });
            expect(write.status).toBe(403);
            const order = yield* client.post("/api/fork/orchestration/roles/order", {
              body: json({ slugs: [] }),
            });
            expect(order.status).toBe(403);
          }),
        ),
      ),
    );
  },
);

it.live("routes a role in the ops roles section, with root overrides and owner cooldowns", () => {
  const fake = world();
  const routing = new FakeRouting([
    fakeProvider({
      instanceId: "claudeAgent",
      models: ["claude-opus"],
      exhausted: { resetsAt: "2099-01-01T00:00:00.000Z" },
    }),
    fakeProvider({ instanceId: "codex", driver: "codex", models: ["gpt-5", "gpt-5-mini"] }),
  ]);
  return run(
    fake,
    (client) =>
      Effect.gen(function* () {
        const save = yield* client.put("/api/fork/orchestration/roles/reviewer", {
          body: json({
            chain: [
              { providerInstanceId: "claudeAgent", model: "claude-opus" },
              { providerInstanceId: "codex", model: "gpt-5" },
            ],
            expectedRevision: 1,
          }),
        });
        expect(save.status).toBe(200);
        const ops = () =>
          client.get(`/api/fork/orchestration/threads/${ROOT}/ops?sections=roles`).pipe(
            Effect.flatMap((response) => response.json),
            Effect.orDie,
          ) as Effect.Effect<any>;
        const first = (yield* ops()).roles;
        expect(first.routes.reviewer).toMatchObject({
          via: "reviewer",
          entryIndex: 1,
          target: { providerInstanceId: "codex", model: "gpt-5" },
          skipped: [
            {
              entry: { providerInstanceId: "claudeAgent", model: "claude-opus" },
              reason: "usage_exhausted",
              until: "2099-01-01T00:00:00.000Z",
            },
          ],
        });
        expect(first.routes.implementer).toMatchObject({ via: "unconfigured", target: null });

        const viaMember = yield* client.put(
          `/api/fork/orchestration/threads/thread-kid/roles/reviewer`,
          {
            body: json({
              chain: [{ providerInstanceId: "codex", model: "gpt-5-mini" }],
              expectedRevision: 0,
            }),
          },
        );
        expect(yield* viaMember.json).toEqual({ version: 1, overridden: true, revision: 1 });
        const overridden = (yield* ops()).roles;
        const reviewer = overridden.roles.find((role: any) => role.slug === "reviewer");
        expect(reviewer).toMatchObject({ overridden: true, rootRevision: 1 });
        expect(overridden.routes.reviewer.target).toMatchObject({ model: "gpt-5-mini" });

        const cooled = yield* client.put("/api/fork/orchestration/cooldowns", {
          body: json({ providerInstanceId: "codex", model: "*", for: "15m" }),
        });
        const cooldown = ((yield* cooled.json) as any).cooldown;
        expect(cooldown).toMatchObject({
          providerInstanceId: "codex",
          model: "*",
          reason: "owner",
        });
        const minutes = (Date.parse(cooldown.until) - Date.parse(cooldown.startedAt)) / 60_000;
        expect(minutes).toBe(15);
        const blocked = (yield* ops()).roles;
        expect(blocked.cooldowns).toHaveLength(1);
        expect(blocked.routes.reviewer).toMatchObject({
          target: null,
          skipped: [{ reason: "cooldown", until: cooldown.until }],
        });
        const modes = () =>
          client.get("/api/fork/orchestration/modes").pipe(
            Effect.flatMap((response) => response.json),
            Effect.orDie,
          );
        expect(yield* modes()).toMatchObject({ cooldowns: [cooldown] });
        const wrongKey = yield* client.del("/api/fork/orchestration/cooldowns/codex/gpt-5-mini");
        expect(yield* wrongKey.json).toEqual({ version: 1, deleted: false });
        expect(yield* modes()).toMatchObject({ cooldowns: [cooldown] });
        const cleared = yield* client.del("/api/fork/orchestration/cooldowns/codex/*");
        expect(yield* cleared.json).toEqual({ version: 1, deleted: true });
        expect(yield* modes()).toMatchObject({ cooldowns: [] });
        const again = yield* client.del("/api/fork/orchestration/cooldowns/codex/%2A");
        expect(yield* again.json).toEqual({ version: 1, deleted: false });

        const reset = yield* client.put(`/api/fork/orchestration/threads/${ROOT}/roles/reviewer`, {
          body: json({ chain: null, expectedRevision: 0 }),
        });
        expect(reset.status).toBe(409);
        const removed = yield* client.put(
          `/api/fork/orchestration/threads/${ROOT}/roles/reviewer`,
          { body: json({ chain: null, expectedRevision: 1 }) },
        );
        expect(yield* removed.json).toEqual({ version: 1, overridden: false, revision: 2 });
      }),
    OWNER,
    routing,
  );
});

it.live(
  "todo actions apply once, replay, refuse stale revisions and deliver the unpark note",
  () => {
    const fake = world();
    return run(fake, (client) =>
      Effect.gen(function* () {
        const store = yield* OrchStore;
        yield* upsertTodo(store, ROOT, {
          id: "a",
          title: "A",
          front: { state: "parked", why: "w", unparkCondition: "when ready" },
        });
        const url = (threadId: string, todoId: string) =>
          `/api/fork/orchestration/threads/${threadId}/todos/${todoId}/actions`;
        const post = (target: string, body: unknown) =>
          client.post(target, { body: json(body) }).pipe(
            Effect.flatMap((response) =>
              Effect.map(response.json, (payload) => ({
                status: response.status,
                body: payload as any,
              })),
            ),
          );
        const unpark = yield* post(url(ROOT, "a"), {
          action: "unpark",
          expectedRevision: 1,
          notify: true,
        });
        expect(unpark.status).toBe(200);
        expect(unpark.body).toMatchObject({
          version: 1,
          replayed: false,
          todo: { id: "a", front: null, revision: 2 },
          notify: { state: "sent", delivery: "queued" },
        });
        expect(fake.sent.map((note) => note.commandId)).toEqual([`fork-fronts-unpark:${ROOT}:a:1`]);
        const again = yield* post(url(ROOT, "a"), {
          action: "unpark",
          expectedRevision: 1,
          notify: true,
        });
        expect(again.body).toMatchObject({ replayed: true, notify: { state: "sent" } });
        expect(fake.sent).toHaveLength(1);
        const stale = yield* post(url(ROOT, "a"), { action: "done", expectedRevision: 1 });
        expect(stale).toEqual({
          status: 409,
          body: { error: "stale", message: expect.any(String), currentRevision: 2 },
        });
        expect(
          (yield* post(url(ROOT, "a"), { action: "done", expectedRevision: 2 })).body.todo.status,
        ).toBe("done");
        expect(
          (yield* post(url(ROOT, "missing"), { action: "retire", expectedRevision: 1 })).status,
        ).toBe(404);
        expect(
          (yield* post(url(ROOT, "missing"), { action: "retire", expectedRevision: 1 })).body.error,
        ).toBe("not_found");
        const outsider = yield* post(url("thread-plain", "a"), {
          action: "retire",
          expectedRevision: 1,
        });
        expect(outsider).toMatchObject({ status: 404, body: { error: "member_not_found" } });
        expect(
          (yield* post(url(ROOT, "Bad%20Id"), { action: "retire", expectedRevision: 1 })).status,
        ).toBe(400);
        expect(
          (yield* post(url(ROOT, "a"), { action: "explode", expectedRevision: 3 })).status,
        ).toBe(400);
      }),
    );
  },
);

it.live("todo actions and flag dismissal need the operate scope", () => {
  const fake = world();
  return run(
    fake,
    (client) =>
      Effect.gen(function* () {
        const action = yield* client.post(
          `/api/fork/orchestration/threads/${ROOT}/todos/a/actions`,
          {
            body: json({ action: "retire", expectedRevision: 1 }),
          },
        );
        expect(action.status).toBe(403);
        const dismiss = yield* client.post(
          `/api/fork/orchestration/threads/${ROOT}/flags/quiet/1/dismiss`,
        );
        expect(dismiss.status).toBe(403);
      }),
    [AuthOrchestrationReadScope],
  );
});

it.live("dismissing a flag clears it once; ops shows flags and needsRecheck until then", () => {
  const fake = world();
  return run(fake, (client) =>
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* upsertTodo(store, ROOT, { id: "a", title: "A" });
      yield* store.todos.raiseFlag({
        threadId: ROOT,
        kind: "needs_recheck",
        episode: "boot:1:a",
        detail: { todoId: "a", message: "Recheck A." },
      });
      const ops = `/api/fork/orchestration/threads/${ROOT}/ops?sections=todos,flags,holds`;
      const before = (yield* (yield* client.get(ops)).json) as any;
      expect(before.todos.find((todo: any) => todo.id === "a")).toMatchObject({
        needsRecheck: true,
      });
      expect(before.flags).toEqual([
        expect.objectContaining({ threadId: ROOT, kind: "needs_recheck", episode: "boot:1:a" }),
      ]);
      expect(before.holds.waiting.some((item: any) => item.needsRecheck === true)).toBe(true);
      expect(before.flags[0].detail).toMatchObject({
        sinceAt: expect.any(Number),
        sinceMs: expect.any(Number),
      });
      const dismiss = (episode: string, kind = "needs_recheck") =>
        client
          .post(
            `/api/fork/orchestration/threads/${ROOT}/flags/${kind}/${encodeURIComponent(episode)}/dismiss`,
          )
          .pipe(
            Effect.flatMap((response) =>
              Effect.map(response.json, (body) => [response.status, body] as const),
            ),
          );
      expect(yield* dismiss("boot:1:a")).toEqual([200, { version: 1, dismissed: true }]);
      expect(yield* dismiss("boot:1:a")).toEqual([200, { version: 1, dismissed: false }]);
      expect((yield* dismiss("1", "bogus"))[0]).toBe(400);
      const after = (yield* (yield* client.get(ops)).json) as any;
      expect(after.flags).toEqual([]);
      expect(after.todos.find((todo: any) => todo.id === "a").needsRecheck).toBeUndefined();
    }),
  );
});

const post = (client: HttpClient.HttpClient, target: string, body: unknown) =>
  client
    .post(target, { body: json(body) })
    .pipe(
      Effect.flatMap((response) =>
        Effect.map(response.json, (payload) => ({ status: response.status, body: payload as any })),
      ),
    );

it.live(
  "a member's own todo list is never cut by its siblings' lists, and holds count the whole tree",
  () => {
    const fake = world();
    const siblings = ["thread-s1", "thread-s2", "thread-s3", "thread-s4"];
    for (const [index, id] of siblings.entries()) fake.child(ROOT, id, `task-s${index + 1}`);
    return run(fake, (client) =>
      Effect.gen(function* () {
        const store = yield* OrchStore;
        for (const [index, id] of siblings.entries()) {
          yield* store.upsertMember({
            threadId: id,
            rootThreadId: ROOT,
            parentThreadId: ROOT,
            depth: 1,
            kind: "subagent",
            taskId: `task-s${index + 1}`,
            source: "delegate",
          });
          putMember(id, {
            rootThreadId: ROOT,
            depth: 1,
            kind: "subagent",
            parentThreadId: ROOT,
            roleSlug: null,
          });
          yield* seedTodos(id, 200);
        }
        yield* upsertTodo(store, ROOT, { id: "root-a", title: "Root A" });
        const ops = (yield* (yield* client.get(
          "/api/fork/orchestration/threads/thread-s4/ops?sections=todos,holds",
        )).json) as any;
        expect(ops.todos.filter((todo: any) => todo.threadId === "thread-s4")).toHaveLength(200);
        expect(ops.todos.some((todo: any) => todo.id === "root-a")).toBe(true);
        expect(ops.holds.waiting.filter((item: any) => item.kind === "todo")).toHaveLength(801);
        expect(ops.holds.total).toBe(ops.holds.running.length + ops.holds.waiting.length);
      }),
    );
  },
);

it.live("ops lists an unpark note that has not been delivered yet", () => {
  const fake = world();
  return run(fake, (client) =>
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* upsertTodo(store, ROOT, {
        id: "a",
        title: "A",
        front: { state: "parked", why: "w", unparkCondition: "when ready" },
      });
      fake.sendFailures = 1;
      const unpark = yield* post(
        client,
        `/api/fork/orchestration/threads/${ROOT}/todos/a/actions`,
        {
          action: "unpark",
          expectedRevision: 1,
          notify: true,
        },
      );
      expect(unpark.body.notify.state).toBe("pending");
      const ops = (yield* (yield* client.get(
        `/api/fork/orchestration/threads/${ROOT}/ops?sections=todos`,
      )).json) as any;
      expect(ops.undelivered).toEqual([
        {
          threadId: ROOT,
          todoId: "a",
          title: "A",
          fromRevision: 1,
          attempts: 1,
          error: expect.any(String),
        },
      ]);
      const holdsOnly = (yield* (yield* client.get(
        `/api/fork/orchestration/threads/${ROOT}/ops?sections=holds`,
      )).json) as any;
      expect(holdsOnly.undelivered).toBeUndefined();
    }),
  );
});

it.live("ops computes holds once for the summary and holds sections, then serves them warm", () => {
  const fake = world();
  let openJobsCalls = 0;
  const jobs = Layer.mock(WorkflowsJobStore)({
    openJobs: () => Effect.sync(() => ((openJobsCalls += 1), [])),
  });
  return run(
    fake,
    (client) =>
      Effect.gen(function* () {
        const store = yield* OrchStore;
        yield* upsertTodo(store, ROOT, { id: "a", title: "A" });
        const ops = (yield* (yield* client.get(
          `/api/fork/orchestration/threads/${ROOT}/ops?sections=summary,holds`,
        )).json) as any;
        expect(ops.summary.holds).toBe(ops.holds.total);
        expect(ops.holds.total).toBeGreaterThan(0);
        expect(openJobsCalls).toBe(2);
        openJobsCalls = 0;
        const summaryOnly = (yield* (yield* client.get(
          `/api/fork/orchestration/threads/${ROOT}/ops?sections=summary`,
        )).json) as any;
        expect(summaryOnly.summary.holds).toBe(ops.holds.total);
        expect(summaryOnly.holds).toBeUndefined();
        expect(openJobsCalls).toBe(0);
      }),
    [AuthOrchestrationReadScope, AuthOrchestrationOperateScope],
    new FakeRouting(),
    jobs as Layer.Layer<never>,
  );
});

it.live("reopening a todo on a full list answers 422 limit_reached", () => {
  const fake = world();
  return run(fake, (client) =>
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* upsertTodo(store, ROOT, { id: "old", title: "Old" });
      const url = `/api/fork/orchestration/threads/${ROOT}/todos/old/actions`;
      expect((yield* post(client, url, { action: "done", expectedRevision: 1 })).status).toBe(200);
      yield* seedTodos(ROOT, 200);
      const reopen = yield* post(client, url, { action: "reopen", expectedRevision: 2 });
      expect(reopen).toEqual({
        status: 422,
        body: { error: "limit_reached", message: expect.stringContaining("200 open todos") },
      });
    }),
  );
});

it.live(
  "agent retirement with reason handed_up stays visible and reopenable while system tombstones do not consume ops.todos budget",
  () => {
    const fake = world();
    return run(fake, (client) =>
      Effect.gen(function* () {
        const store = yield* OrchStore;
        const now = DateTime.formatIso(yield* DateTime.now);
        for (let index = 0; index < 500; index += 1) {
          yield* store.todos.write({
            threadId: ROOT,
            id: `tomb-${String(index).padStart(3, "0")}`,
            title: `Moved ${index}`,
            status: "dropped",
            frontState: null,
            why: null,
            unparkCondition: null,
            doneCondition: null,
            ref: null,
            ownerThreadId: null,
            originThreadId: ROOT,
            checklist: [],
            journal: [],
            sortKey: index,
            revision: 2,
            createdAt: now,
            updatedAt: now,
            closedAt: now,
            closedBy: "system",
            closeReason: "handed_up",
            lastFrontState: null,
            handedUpFrom: null,
          });
        }
        yield* upsertTodo(store, ROOT, {
          id: "real",
          title: "Retired with handed_up reason",
          front: { state: "parked", why: "w", unparkCondition: "u" },
        });
        yield* retireFrontByAgent(store, ROOT, "real", "handed_up");
        yield* store.todos.write({
          threadId: ROOT,
          id: "sys-null",
          title: "System dropped without reason",
          status: "dropped",
          frontState: null,
          why: null,
          unparkCondition: null,
          doneCondition: null,
          ref: null,
          ownerThreadId: null,
          originThreadId: ROOT,
          checklist: [],
          journal: [],
          sortKey: 999,
          revision: 2,
          createdAt: now,
          updatedAt: now,
          closedAt: now,
          closedBy: "system",
          closeReason: null,
          lastFrontState: null,
          handedUpFrom: null,
        });
        const ops = (yield* (yield* client.get(
          `/api/fork/orchestration/threads/${ROOT}/ops?sections=todos`,
        )).json) as any;
        expect(ops.todos.map((item: any) => item.id).toSorted()).toEqual(["real", "sys-null"]);
        const reopen = yield* post(
          client,
          `/api/fork/orchestration/threads/${ROOT}/todos/real/actions`,
          { action: "reopen", expectedRevision: 2 },
        );
        expect(reopen.status).toBe(200);
        expect(reopen.body.todo).toMatchObject({ id: "real", status: "pending", revision: 3 });
      }),
    );
  },
);

it.live(
  "binds, detects stale/conflict, exposes ops.achat & summary.listener, and unbinds with relay:configure",
  () => {
    const fake = world();
    fake.add("thread-other");
    const home = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "orch-http-achat-"));
    const idDir = NodePath.join(home, "alice__bot");
    NodeFS.mkdirSync(idDir, { recursive: true });
    const keyPath = NodePath.join(idDir, "id_ed25519");
    NodeFS.writeFileSync(`${keyPath}.pub`, "ssh-ed25519 AAAATEST alice@test\n");
    NodeFS.writeFileSync(
      NodePath.join(idDir, "config.json"),
      JSON.stringify({ identity: "@alice/bot", api: "https://chat.example.com", key: keyPath }),
    );
    const prevHome = process.env.AGENT_CHAT_HOME;
    process.env.AGENT_CHAT_HOME = home;
    const cleanup = () => {
      if (prevHome === undefined) delete process.env.AGENT_CHAT_HOME;
      else process.env.AGENT_CHAT_HOME = prevHome;
      NodeFS.rmSync(home, { recursive: true, force: true });
    };
    const put = (client: HttpClient.HttpClient, threadId: string, body: unknown) =>
      client.put(`/api/fork/orchestration/threads/${threadId}/achat`, { body: json(body) }).pipe(
        Effect.flatMap((response) =>
          Effect.map(response.json, (decoded) => ({
            status: response.status,
            body: decoded as any,
          })),
        ),
      );
    return run(
      fake,
      (client) =>
        Effect.scoped(
          Effect.gen(function* () {
            const store = yield* OrchStore;
            yield* store.putMode("thread-other", { enabled: true, source: "owner" }, null);
            const events = yield* Bus.subscribe;
            const revoked: Array<Bus.BusEvent> = [];
            yield* Stream.runForEach(events, (event) =>
              Effect.sync(() => {
                if (event.type === "achat_revoked") revoked.push(event);
              }),
            ).pipe(Effect.forkScoped);

            const badHost = yield* put(client, ROOT, {
              identity: "@alice/bot",
              listenerEnabled: false,
              storageHosts: ["https://bad/path"],
              expectedRevision: 0,
            });
            expect(badHost.status).toBe(422);

            const bound = yield* put(client, ROOT, {
              identity: "@alice/bot",
              listenerEnabled: true,
              storageHosts: ["Files.Example.com"],
              expectedRevision: 0,
            });
            expect(bound.status).toBe(200);
            expect(bound.body.achat).toMatchObject({
              identity: "@alice/bot",
              api: "https://chat.example.com",
              listenerEnabled: true,
              listenerState: "on",
              storageHosts: ["files.example.com"],
              revision: 1,
            });

            const stale = yield* put(client, ROOT, {
              identity: "@alice/bot",
              listenerEnabled: false,
              storageHosts: [],
              expectedRevision: 0,
            });
            expect(stale).toMatchObject({
              status: 409,
              body: { error: "stale", currentRevision: 1 },
            });

            const conflict = yield* put(client, "thread-other", {
              identity: "@alice/bot",
              listenerEnabled: true,
              storageHosts: [],
              expectedRevision: 0,
            });
            expect(conflict).toMatchObject({ status: 409, body: { error: "conflict" } });

            const ops = (yield* (yield* client.get(
              `/api/fork/orchestration/threads/${ROOT}/ops?sections=summary,achat`,
            )).json) as any;
            expect(ops.summary.listener).toBe("on");
            expect(ops.achat.identity).toBe("@alice/bot");

            const unbound = yield* put(client, ROOT, {
              identity: null,
              listenerEnabled: false,
              storageHosts: [],
              expectedRevision: 1,
            });
            expect(unbound).toMatchObject({ status: 200, body: { achat: null, revision: 2 } });
            expect(revoked.map((e) => (e.type === "achat_revoked" ? e.reason : null))).toEqual([
              "binding_changed",
              "unbound",
            ]);
          }),
        ),
      [AuthOrchestrationReadScope, AuthOrchestrationOperateScope, AuthRelayConfigureScope],
    ).pipe(Effect.ensuring(Effect.sync(cleanup)));
  },
);

it.live(
  "keeps ops.plan strictly opt-in and returns empty PlanView when no active plan exists",
  () => {
    const fake = world();
    return run(fake, (client) =>
      Effect.gen(function* () {
        resetPlanRuntimeForTests();
        const store = yield* OrchStore;
        yield* store.upsertMember({
          threadId: "thread-kid",
          rootThreadId: ROOT,
          parentThreadId: ROOT,
          depth: 1,
          kind: "subagent",
          taskId: "task-kid",
          source: "delegate",
        });
        putMember("thread-kid", {
          rootThreadId: ROOT,
          depth: 1,
          kind: "subagent",
          roleSlug: null,
          parentThreadId: ROOT,
        });

        const empty = (yield* (yield* client.get(
          `/api/fork/orchestration/threads/${ROOT}/ops?sections=plan`,
        )).json) as any;
        expect(Object.keys(empty).sort()).toEqual(["plan", "version"]);
        expect(empty.plan).toMatchObject({
          plan: null,
          nodes: [],
          edges: [],
          findings: [],
          decisions: [],
          gate: { valid: true, totalErrors: 0, totalWarnings: 0 },
          counts: { pending: 0, running: 0, done: 0, pendingDecisions: 0, complete: false },
        });

        const created = yield* initPlan({
          rootThreadId: ROOT,
          callerId: ROOT,
          title: "Opt-in Plan",
          nodes: [{ nodeId: "n1", title: "Node 1", kind: "review" }],
        });
        const planId = created.plan!.planId;
        yield* addPlanDecision({
          rootThreadId: ROOT,
          callerId: ROOT,
          canGate: true,
          planId,
          nodeId: "d1",
          title: "Owner check",
          question: "Ship?",
          options: [{ id: "yes", label: "Yes" }],
        });

        // Default ops (no ?sections=) still omits plan even with an active plan.
        const defaultOps = (yield* (yield* client.get(
          `/api/fork/orchestration/threads/${ROOT}/ops`,
        )).json) as any;
        expect(defaultOps.plan).toBeUndefined();
        expect(defaultOps.holds.waiting.some((item: any) => item.kind === "plan_decision")).toBe(
          true,
        );

        // Explicit ?sections=plan returns the active PlanView for both root and members.
        const fromRoot = (yield* (yield* client.get(
          `/api/fork/orchestration/threads/${ROOT}/ops?sections=plan`,
        )).json) as any;
        expect(fromRoot.plan.plan).toMatchObject({ planId, title: "Opt-in Plan", state: "active" });
        expect(fromRoot.plan.nodes).toHaveLength(2);
        expect(fromRoot.plan.decisions).toHaveLength(1);

        const fromKid = (yield* (yield* client.get(
          "/api/fork/orchestration/threads/thread-kid/ops?sections=summary,plan",
        )).json) as any;
        expect(Object.keys(fromKid).sort()).toEqual(["plan", "summary", "version"]);
        expect(fromKid.plan.plan.planId).toBe(planId);
      }),
    );
  },
);

const openPlanWithDecision = Effect.gen(function* () {
  const created = yield* initPlan({
    rootThreadId: ROOT,
    callerId: ROOT,
    title: "Streamed plan",
    nodes: [{ nodeId: "n1", title: "Node 1", kind: "review" }],
  });
  yield* addPlanDecision({
    rootThreadId: ROOT,
    callerId: ROOT,
    canGate: true,
    planId: created.plan!.planId,
    nodeId: "d1",
    title: "Owner check",
    question: "Ship?",
    options: [{ id: "yes", label: "Yes" }],
  });
});

it.live(
  "splits plan into its own ops/events SSE frame so legacy decoders keep non-plan frames",
  () => {
    const fake = world();
    const LegacyOpsEvent = Schema.Union([
      Schema.Struct({ type: Schema.Literal("ready") }),
      Schema.Struct({
        type: Schema.Literal("changed"),
        sections: Schema.Array(
          Schema.Literals([
            "mode",
            "summary",
            "tree",
            "roles",
            "burn",
            "todos",
            "holds",
            "flags",
            "achat",
          ]),
        ),
      }),
    ]);
    const decodeLegacy = Schema.decodeUnknownOption(LegacyOpsEvent);
    return run(fake, (client, revoked) =>
      Effect.gen(function* () {
        const first = yield* Deferred.make<void>();
        const gotBoth = yield* Deferred.make<void>();
        let changedCount = 0;
        const response = yield* client.get(`/api/fork/orchestration/threads/${ROOT}/ops/events`);
        const collected = yield* events(response).pipe(
          Stream.tap((event) =>
            Effect.gen(function* () {
              if (event.type === "ready") {
                yield* Deferred.succeed(first, undefined);
                return;
              }
              if (event.type === "changed") {
                changedCount += 1;
                if (changedCount >= 2) yield* Deferred.succeed(gotBoth, undefined);
              }
            }),
          ),
          Stream.runCollect,
          Effect.forkChild({ startImmediately: true }),
        );
        yield* Deferred.await(first);
        yield* openPlanWithDecision;
        yield* Deferred.await(gotBoth);
        yield* Deferred.succeed(revoked, undefined);
        const seen = yield* Fiber.join(collected);
        const changed = seen.filter((event: any) => event.type === "changed") as Array<{
          readonly type: "changed";
          readonly sections: ReadonlyArray<string>;
        }>;
        expect(changed).toHaveLength(2);
        const nonPlanFrame = changed.find((f) => !f.sections.includes("plan"));
        const planFrame = changed.find((f) => f.sections.includes("plan"));
        expect(nonPlanFrame?.sections).toEqual(["summary", "holds"]);
        expect(planFrame?.sections).toEqual(["plan"]);
        // Legacy decoder succeeds on the non-plan frame and drops only the isolated plan frame.
        expect(decodeLegacy(nonPlanFrame)._tag).toBe("Some");
        expect(decodeLegacy(planFrame)._tag).toBe("None");
      }),
    );
  },
);

it.live("emits a single plan-only ops/events SSE frame when only plan changes", () => {
  const fake = world();
  return run(fake, (client, revoked) =>
    Effect.gen(function* () {
      const first = yield* Deferred.make<void>();
      const gotChanged = yield* Deferred.make<void>();
      const response = yield* client.get(`/api/fork/orchestration/threads/${ROOT}/ops/events`);
      const collected = yield* events(response).pipe(
        Stream.tap((event) =>
          event.type === "changed"
            ? Deferred.succeed(gotChanged, undefined)
            : Deferred.succeed(first, undefined),
        ),
        Stream.runCollect,
        Effect.forkChild({ startImmediately: true }),
      );
      yield* Deferred.await(first);
      yield* initPlan({
        rootThreadId: ROOT,
        callerId: ROOT,
        title: "Streamed plan",
        nodes: [{ nodeId: "n1", title: "Node 1", kind: "review" }],
      });
      yield* Deferred.await(gotChanged);
      yield* Deferred.succeed(revoked, undefined);
      const seen = yield* Fiber.join(collected);
      const changed = seen.filter((event: any) => event.type === "changed") as Array<any>;
      expect(changed).toEqual([{ type: "changed", sections: ["plan"] }]);
    }),
  );
});

it.live("emits the tree section on ops/events SSE when a member joins", () => {
  const fake = world();
  return run(fake, (client, revoked) =>
    Effect.gen(function* () {
      const store = yield* OrchStore;
      const first = yield* Deferred.make<void>();
      const gotChanged = yield* Deferred.make<void>();
      const response = yield* client.get(`/api/fork/orchestration/threads/${ROOT}/ops/events`);
      const collected = yield* events(response).pipe(
        Stream.tap((event) =>
          event.type === "changed"
            ? Deferred.succeed(gotChanged, undefined)
            : Deferred.succeed(first, undefined),
        ),
        Stream.runCollect,
        Effect.forkChild({ startImmediately: true }),
      );
      yield* Deferred.await(first);
      yield* store.upsertMember({
        threadId: "thread-kid",
        rootThreadId: ROOT,
        parentThreadId: ROOT,
        depth: 1,
        kind: "subagent",
        source: "delegate",
      });
      Bus.publish({ type: "members", rootThreadId: ROOT, threadIds: ["thread-kid"] });
      yield* Deferred.await(gotChanged);
      yield* Deferred.succeed(revoked, undefined);
      const seen = yield* Fiber.join(collected);
      const changed = seen.filter((event: any) => event.type === "changed") as Array<{
        readonly type: "changed";
        readonly sections: ReadonlyArray<string>;
      }>;
      expect(changed).toHaveLength(1);
      expect(changed[0]?.sections).toContain("tree");
    }),
  );
});

it.live("emits one roles hint on ops/events SSE when a role is saved", () => {
  const fake = world();
  return run(
    fake,
    (client, revoked) =>
      Effect.gen(function* () {
        const first = yield* Deferred.make<void>();
        const gotChanged = yield* Deferred.make<void>();
        const response = yield* client.get(`/api/fork/orchestration/threads/${ROOT}/ops/events`);
        const collected = yield* events(response).pipe(
          Stream.tap((event) =>
            event.type === "changed"
              ? Deferred.succeed(gotChanged, undefined)
              : Deferred.succeed(first, undefined),
          ),
          Stream.runCollect,
          Effect.forkChild({ startImmediately: true }),
        );
        yield* Deferred.await(first);
        const save = yield* client.put("/api/fork/orchestration/roles/db-expert", {
          body: json({
            label: "DB expert",
            inheritsFrom: "implementer",
            chain: [{ providerInstanceId: "codex", model: "gpt-5" }],
            expectedRevision: 0,
          }),
        });
        expect(save.status).toBe(200);
        yield* Deferred.await(gotChanged);
        yield* Deferred.succeed(revoked, undefined);
        const seen = yield* Fiber.join(collected);
        const changed = seen.filter((event: any) => event.type === "changed") as Array<{
          readonly type: "changed";
          readonly sections: ReadonlyArray<string>;
        }>;
        expect(changed.filter((event) => event.sections.includes("roles"))).toHaveLength(1);
      }),
    [AuthOrchestrationReadScope, AuthOrchestrationOperateScope, AuthSettingsWriteScope],
  );
});

it("never batches questions with older ops sections in one SSE frame", () => {
  const LegacyOpsEvent = Schema.Struct({
    type: Schema.Literal("changed"),
    sections: Schema.Array(
      Schema.Literals([
        "mode",
        "summary",
        "tree",
        "roles",
        "burn",
        "todos",
        "holds",
        "flags",
        "achat",
      ]),
    ),
  });
  const decodeLegacy = Schema.decodeUnknownOption(LegacyOpsEvent);
  const frames = opsFramesOf(["ready", "tree", "questions", "summary", "tree"]);
  expect(frames).toEqual([
    { type: "ready" },
    { type: "changed", sections: ["tree", "summary"] },
    { type: "changed", sections: ["questions"] },
  ]);
  expect(decodeLegacy(frames[1])._tag).toBe("Some");
  expect(decodeLegacy(frames[2])._tag).toBe("None");
});

const G = "/api/fork/orchestration";

it.live("saves global and per-root guidelines behind their own scopes with revision checks", () => {
  const fake = world();
  const save = (
    client: HttpClient.HttpClient,
    path: string,
    text: string,
    expectedRevision: number,
  ) => client.put(`${G}${path}`, { body: json({ text, expectedRevision }) });
  return run(
    fake,
    (client) =>
      Effect.gen(function* () {
        const created = yield* save(client, "/roles/reviewer/guidelines", "Check the diff.", 0);
        expect(created.status).toBe(200);
        expect(yield* created.json).toEqual({ version: 1, revision: 1, bytes: 15 });
        const shared = yield* save(client, "/roles/_all/guidelines", "Be brief.", 0);
        expect(yield* shared.json).toEqual({ version: 1, revision: 1, bytes: 9 });
        const mine = yield* save(
          client,
          `/threads/${ROOT}/roles/reviewer/guidelines`,
          "Root note.",
          0,
        );
        expect(yield* mine.json).toEqual({ version: 1, revision: 1, bytes: 10 });
        const viaMember = yield* save(
          client,
          "/threads/thread-kid/roles/_all/guidelines",
          "Mine.",
          0,
        );
        expect(yield* viaMember.json).toEqual({ version: 1, revision: 1, bytes: 5 });

        const stale = yield* save(client, "/roles/reviewer/guidelines", "x", 0);
        expect(stale.status).toBe(409);
        expect(yield* stale.json).toMatchObject({ error: "stale", currentRevision: 1 });
        expect((yield* save(client, "/roles/nobody/guidelines", "x", 0)).status).toBe(404);
        expect((yield* save(client, "/roles/all/guidelines", "x", 0)).status).toBe(404);
        const tooLong = yield* save(client, "/roles/reviewer/guidelines", "x".repeat(4097), 1);
        expect(tooLong.status).toBe(422);
        const nul = yield* save(client, "/roles/reviewer/guidelines", "a\u0000b", 1);
        expect(nul.status).toBe(422);
        const malformed = yield* client.put(`${G}/roles/reviewer/guidelines`, {
          body: json({ text: 5 }),
        });
        expect(malformed.status).toBe(400);
        expect(
          (yield* save(client, "/threads/thread-plain/roles/reviewer/guidelines", "x", 0)).status,
        ).toBe(404);

        const ops = (yield* (yield* client.get(`${G}/threads/${ROOT}/ops?sections=roles`))
          .json) as any;
        const reviewer = ops.roles.roles.find((role: any) => role.slug === "reviewer");
        expect(reviewer.guidelines.sources).toEqual(["global", "root"]);
        expect(reviewer.guidelines.bytes).toBeGreaterThan(0);
        expect(ops.roles.shared).toEqual({
          global: { bytes: 9, revision: 1 },
          root: { bytes: 5, revision: 1 },
          repo: { bytes: 0, fingerprint: "no_checkout" },
        });
        const encoded = JSON.stringify(ops.roles);
        expect(encoded).not.toContain("Check the diff.");
        expect(encoded).not.toContain("Root note.");
        expect(JSON.stringify(Object.keys(reviewer.guidelines))).toBe(
          '["bytes","sources","revision"]',
        );

        const cleared = yield* save(client, "/roles/reviewer/guidelines", "  \n", 1);
        expect(yield* cleared.json).toEqual({ version: 1, revision: 2, bytes: 0 });
        const again = (yield* (yield* client.get(`${G}/threads/${ROOT}/ops?sections=roles`))
          .json) as any;
        expect(
          again.roles.roles.find((role: any) => role.slug === "reviewer").guidelines.sources,
        ).toEqual(["global", "root"]);
      }),
    OWNER,
  );
});

it.live("needs the settings scope for global guidelines and the operate scope for a root's", () => {
  const fake = world();
  const put = (client: HttpClient.HttpClient, path: string) =>
    client.put(`${G}${path}`, { body: json({ text: "x", expectedRevision: 0 }) });
  return Effect.gen(function* () {
    yield* run(
      fake,
      (client) =>
        Effect.gen(function* () {
          expect((yield* put(client, "/roles/reviewer/guidelines")).status).toBe(403);
          expect((yield* put(client, `/threads/${ROOT}/roles/reviewer/guidelines`)).status).toBe(
            200,
          );
          expect((yield* client.get(`${G}/roles/reviewer/guidelines`)).status).toBe(200);
        }),
      [AuthOrchestrationReadScope, AuthOrchestrationOperateScope],
    );
    yield* run(
      fake,
      (client) =>
        Effect.gen(function* () {
          expect((yield* put(client, "/roles/reviewer/guidelines")).status).toBe(200);
          expect((yield* put(client, `/threads/${ROOT}/roles/reviewer/guidelines`)).status).toBe(
            403,
          );
        }),
      [AuthOrchestrationReadScope, AuthSettingsWriteScope],
    );
    yield* run(
      fake,
      (client) =>
        Effect.gen(function* () {
          expect((yield* client.get(`${G}/roles/reviewer/guidelines`)).status).toBe(403);
          expect(
            (yield* client.get(`${G}/roles/reviewer/guidelines?threadId=${ROOT}`)).status,
          ).toBe(403);
        }),
      [AuthOrchestrationOperateScope, AuthSettingsWriteScope],
    );
  });
});

it.live("previews what a child would receive, with and without a root and its checkout", () => {
  const fake = world();
  const checkout = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "http-guidelines-"));
  NodeFS.mkdirSync(NodePath.join(checkout, ".umcode", "roles"), { recursive: true });
  NodeFS.writeFileSync(NodePath.join(checkout, ".umcode", "roles", "reviewer.md"), "REPO-RULE");
  NodeFS.writeFileSync(
    NodePath.join(checkout, ".umcode", "roles", "implementer.md"),
    "x".repeat(9000),
  );
  fake.worktrees.set(ROOT, checkout);
  const preview = (client: HttpClient.HttpClient, path: string) =>
    client.get(`${G}${path}`).pipe(
      Effect.flatMap((response) => response.json),
      Effect.orDie,
    ) as Effect.Effect<any>;
  return run(fake, (client) =>
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.putRoleGuideline(null, "*", "GLOBAL-RULE", 0);
      yield* store.putRoleGuideline(ROOT, "reviewer", "ROOT-RULE", 0);

      const bare = (yield* preview(client, "/roles/reviewer/guidelines")).preview;
      expect(bare).toMatchObject({ slug: "reviewer", checkoutRoot: null, budget: 12288 });
      expect(bare.rendered).toContain("GLOBAL-RULE");
      expect(bare.rendered).not.toContain("ROOT-RULE");
      expect(bare.rendered).not.toContain("REPO-RULE");
      expect(bare.sections.find((section: any) => section.layer === "repo").status).toBe(
        "no_checkout",
      );

      const full = yield* preview(client, `/roles/reviewer/guidelines?threadId=${ROOT}`);
      expect(full.version).toBe(1);
      expect(full.preview.checkoutRoot).toBe(checkout);
      const text: string = full.preview.rendered;
      expect(text.indexOf("REPO-RULE")).toBeLessThan(text.indexOf("GLOBAL-RULE"));
      expect(text.indexOf("GLOBAL-RULE")).toBeLessThan(text.indexOf("ROOT-RULE"));
      expect(full.preview.bytes).toBe(new TextEncoder().encode(text).length);
      expect(full.preview.approxTokens).toBe(Math.ceil(full.preview.bytes / 4));
      expect(full.preview.sections).toHaveLength(6);
      expect(
        full.preview.sections.filter((section: any) => section.layer === "repo"),
      ).toMatchObject([
        { applies: "*", status: "missing", path: ".umcode/roles/_all.md", text: null },
        { applies: "reviewer", status: "ok", path: ".umcode/roles/reviewer.md", text: "REPO-RULE" },
      ]);

      const viaMember = yield* preview(client, "/roles/reviewer/guidelines?threadId=thread-kid");
      expect(viaMember.preview.rendered).toBe(text);

      const oversize = (yield* preview(client, `/roles/implementer/guidelines?threadId=${ROOT}`))
        .preview;
      expect(
        oversize.sections.find(
          (section: any) => section.layer === "repo" && section.applies === "implementer",
        ),
      ).toMatchObject({
        status: "too_large",
        text: null,
      });
      expect(oversize.rendered).not.toContain("xxxx");

      const all = (yield* preview(client, `/roles/_all/guidelines?threadId=${ROOT}`)).preview;
      expect(all.slug).toBe("*");
      expect(all.sections.map((section: any) => `${section.layer}:${section.applies}`)).toEqual([
        "repo:*",
        "global:*",
        "root:*",
      ]);

      expect((yield* client.get(`${G}/roles/nobody/guidelines`)).status).toBe(404);
      expect((yield* client.get(`${G}/roles/reviewer/guidelines?threadId=outsider`)).status).toBe(
        404,
      );
      expect(
        (yield* client.get(`${G}/roles/reviewer/guidelines?threadId=thread-plain`)).status,
      ).toBe(404);
    }).pipe(
      Effect.ensuring(Effect.sync(() => NodeFS.rmSync(checkout, { recursive: true, force: true }))),
    ),
  );
});

it.live(
  "lists open questions in the ops reply and serves one question to its own root only",
  () => {
    const fake = world();
    return run(fake, (client) =>
      Effect.gen(function* () {
        const store = yield* OrchStore;
        yield* store.upsertMember({
          threadId: "thread-kid",
          rootThreadId: ROOT,
          parentThreadId: ROOT,
          depth: 1,
          kind: "subagent",
          taskId: "task-kid",
          source: "delegate",
        });
        putMember("thread-kid", {
          rootThreadId: ROOT,
          depth: 1,
          kind: "subagent",
          roleSlug: null,
          parentThreadId: ROOT,
        });
        const long = "x".repeat(500);
        yield* store.questions.ask({
          questionId: "q-http",
          rootThreadId: ROOT,
          askerThreadId: "thread-kid",
          askerTaskId: null,
          askerRunId: null,
          askerDepth: 1,
          targetThreadId: ROOT,
          question: long,
          context: "background",
          options: [{ label: "A" }],
          blocking: true,
          requestNamespace: "provider:thread-kid",
          clientRequestId: undefined,
          noteText: "note",
        });
        const base = `/api/fork/orchestration/threads`;
        const ops = (yield* (yield* client.get(`${base}/${ROOT}/ops?sections=questions`))
          .json) as any;
        expect(Object.keys(ops).sort()).toEqual(["questions", "version"]);
        expect(ops.questions).toHaveLength(1);
        expect(ops.questions[0]).toMatchObject({
          questionId: "q-http",
          askerThreadId: "thread-kid",
          targetThreadId: ROOT,
          blocking: true,
        });
        expect(ops.questions[0].preview.length).toBeLessThanOrEqual(200);
        const detail = (yield* (yield* client.get(`${base}/${ROOT}/questions/q-http`)).json) as any;
        expect(detail).toMatchObject({
          question: { questionId: "q-http", status: "open", question: long, context: "background" },
        });
        const fromKid = yield* client.get(`${base}/thread-kid/questions/q-http`);
        expect(fromKid.status).toBe(200);
        expect((yield* client.get(`${base}/${ROOT}/questions/q-missing`)).status).toBe(404);
        expect((yield* client.get(`${base}/thread-plain/questions/q-http`)).status).toBe(404);
      }),
    );
  },
);

const seedMember = (
  store: OrchStore["Service"],
  threadId: string,
  rootThreadId: string,
  parentThreadId: string,
  depth: number,
  taskId: string,
) =>
  Effect.gen(function* () {
    yield* store.upsertMember({
      threadId,
      rootThreadId,
      parentThreadId,
      depth,
      kind: "subagent",
      taskId,
      source: "delegate",
    });
    putMember(threadId, { rootThreadId, depth, kind: "subagent", parentThreadId, roleSlug: null });
  });

const agentCancel = (threadId: string, taskId: string) =>
  `/api/fork/orchestration/threads/${threadId}/agents/${taskId}/cancel`;

const withCancelRunner = <A, E, R>(
  body: (
    seen: Array<{ readonly threadId: string; readonly taskId: string }>,
    options: Array<{ readonly requireLive?: boolean } | undefined>,
  ) => Effect.Effect<A, E, R>,
) =>
  Effect.acquireUseRelease(
    Effect.sync(() => {
      const seen: Array<{ readonly threadId: string; readonly taskId: string }> = [];
      const options: Array<{ readonly requireLive?: boolean } | undefined> = [];
      rememberCancelRunner((scope, input, option) => {
        seen.push({ threadId: scope.thread!.threadId, taskId: input.taskId });
        options.push(option);
        return Effect.succeed({ taskId: input.taskId, status: "cancel_requested" } as never);
      });
      setEnvironmentId("environment:local");
      return { seen, options };
    }),
    ({ seen, options }) => body(seen, options),
    () =>
      Effect.sync(() => {
        rememberCancelRunner(undefined);
        setEnvironmentId(undefined);
      }),
  );

it.live("cancels an agent for its root through the cascade and publishes an ops change", () => {
  const fake = world();
  fake.child("thread-kid", "thread-grand", "task-grand");
  return withCancelRunner((seen, options) =>
    run(fake, (client) =>
      Effect.scoped(
        Effect.gen(function* () {
          const store = yield* OrchStore;
          yield* seedMember(store, "thread-kid", ROOT, ROOT, 1, "task-kid");
          yield* seedMember(store, "thread-grand", ROOT, "thread-kid", 2, "task-grand");
          const stream = yield* Bus.subscribe;
          const changed = yield* stream.pipe(
            Stream.filter((event) => event.type === "ops"),
            Stream.runHead,
            Effect.forkChild({ startImmediately: true }),
          );
          const direct = yield* post(client, agentCancel(ROOT, "task-kid"), {});
          expect(direct).toMatchObject({ status: 200, body: { ok: true } });
          expect(seen).toEqual([{ threadId: ROOT, taskId: "task-kid" }]);
          expect(options).toEqual([{ requireLive: true }]);
          const nested = yield* post(client, agentCancel(ROOT, "task-grand"), {});
          expect(nested.status).toBe(200);
          expect(seen[1]).toEqual({ threadId: "thread-kid", taskId: "task-grand" });
          expect(options[1]).toEqual({ requireLive: true });
          expect(Option.getOrUndefined(yield* Fiber.join(changed))).toMatchObject({
            type: "ops",
            rootThreadId: ROOT,
            sections: ["tree", "holds", "todos"],
          });
        }),
      ),
    ),
  );
});

it.live("needs the operate scope to cancel an agent", () => {
  const fake = world();
  return withCancelRunner((seen) =>
    run(
      fake,
      (client) =>
        Effect.gen(function* () {
          const store = yield* OrchStore;
          yield* seedMember(store, "thread-kid", ROOT, ROOT, 1, "task-kid");
          expect((yield* post(client, agentCancel(ROOT, "task-kid"), {})).status).toBe(403);
          expect(seen).toEqual([]);
        }),
      [AuthOrchestrationReadScope],
    ),
  );
});

it.live("answers 404 when cancelling an unknown, foreign or non-root agent", () => {
  const fake = world();
  return withCancelRunner((seen) =>
    run(fake, (client) =>
      Effect.gen(function* () {
        const store = yield* OrchStore;
        yield* seedMember(store, "thread-kid", ROOT, ROOT, 1, "task-kid");
        yield* seedMember(store, "thread-foreign", "other-root", "other-root", 1, "task-foreign");
        expect((yield* post(client, agentCancel(ROOT, "task-missing"), {})).status).toBe(404);
        expect((yield* post(client, agentCancel(ROOT, "task-foreign"), {})).status).toBe(404);
        expect((yield* post(client, agentCancel("thread-kid", "task-kid"), {})).status).toBe(404);
        expect((yield* post(client, agentCancel("thread-plain", "task-kid"), {})).status).toBe(404);
        expect(seen).toEqual([]);
      }),
    ),
  );
});

it.live("answers 409 and stops nothing when the live task already finished", () => {
  const fake = world();
  fake.child("thread-kid", "thread-grand", "task-grand");
  fake.threads.get(ROOT)!.tasks.find((task) => task.id === "task-kid")!.status = "interrupted";
  fake.threads.get("thread-kid")!.tasks.find((task) => task.id === "task-grand")!.status =
    "completed";
  return withCancelRunner((seen) =>
    run(fake, (client) =>
      Effect.gen(function* () {
        const store = yield* OrchStore;
        yield* seedMember(store, "thread-kid", ROOT, ROOT, 1, "task-kid");
        yield* seedMember(store, "thread-grand", ROOT, "thread-kid", 2, "task-grand");
        expect((yield* post(client, agentCancel(ROOT, "task-kid"), {})).status).toBe(409);
        expect((yield* post(client, agentCancel(ROOT, "task-grand"), {})).status).toBe(409);
        expect(seen).toEqual([]);
      }),
    ),
  );
});

const stopAllUrl = (threadId: string) => `/api/fork/orchestration/threads/${threadId}/stop-all`;
const resumeUrl = (threadId: string, memberId: string) =>
  `/api/fork/orchestration/threads/${threadId}/members/${memberId}/resume`;

it.live("stops everything under a root once per request id and lowers the barrier", () => {
  const fake = world();
  return run(fake, (client) =>
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* seedMember(store, "thread-kid", ROOT, ROOT, 1, "task-kid");
      const first = yield* post(client, stopAllUrl(ROOT), { clientRequestId: "stop-1" });
      expect(first).toMatchObject({
        status: 200,
        body: { ok: true, replay: false, overflow: false, scriptsCancelled: 0, scriptsLeft: 0 },
      });
      expect(fake.dispatched).toEqual([
        expect.objectContaining({ type: "thread.stop", threadId: ROOT, stopDelegatedTasks: false }),
      ]);
      expect(fake.stoppedTasks).toEqual([ROOT]);
      expect(barrierOver(ROOT)).toBeUndefined();
      const again = yield* post(client, stopAllUrl(ROOT), { clientRequestId: "stop-1" });
      expect(again.body).toMatchObject({ replay: true, scriptsCancelled: 0 });
      expect(fake.dispatched).toHaveLength(1);
      const fresh = yield* post(client, stopAllUrl(ROOT), { clientRequestId: "stop-2" });
      expect(fresh.body.replay).toBe(false);
      expect(fake.dispatched).toHaveLength(2);
    }),
  );
});

it.live("retries a failed Stop all under the same request id instead of replaying it", () => {
  const fake = world();
  fake.dispatchFailures = 1;
  return run(fake, (client) =>
    Effect.gen(function* () {
      const failed = yield* post(client, stopAllUrl(ROOT), { clientRequestId: "stop-1" });
      expect(failed.status).toBeGreaterThanOrEqual(500);
      expect(barrierOver(ROOT)).toBeUndefined();
      const retried = yield* post(client, stopAllUrl(ROOT), { clientRequestId: "stop-1" });
      expect(retried).toMatchObject({ status: 200, body: { ok: true, replay: false } });
    }),
  );
});

it.live("needs the operate scope and a root thread for Stop all", () => {
  const fake = world();
  return run(
    fake,
    (client) =>
      Effect.gen(function* () {
        expect((yield* post(client, stopAllUrl(ROOT), { clientRequestId: "a" })).status).toBe(403);
        expect(fake.dispatched).toEqual([]);
      }),
    [AuthOrchestrationReadScope],
  ).pipe(
    Effect.andThen(
      run(fake, (client) =>
        Effect.gen(function* () {
          const store = yield* OrchStore;
          yield* seedMember(store, "thread-kid", ROOT, ROOT, 1, "task-kid");
          expect(
            (yield* post(client, stopAllUrl("thread-kid"), { clientRequestId: "a" })).status,
          ).toBe(404);
          expect(
            (yield* post(client, stopAllUrl("thread-plain"), { clientRequestId: "a" })).status,
          ).toBe(404);
          expect(fake.dispatched).toEqual([]);
        }),
      ),
    ),
  );
});

const interruptedRun = {
  id: "run-1",
  status: "interrupted",
  startedAt: "2026-12-01T00:00:00.000Z",
  endedAt: "2026-12-01T00:01:00.000Z",
  createdAt: "2026-12-01T00:00:00.000Z",
};

it.live("resumes a stopped member with T3's manual continuation, once per request id", () => {
  const fake = world();
  fake.records.set("thread-kid", { runs: [interruptedRun] });
  const receipts = Layer.mock(CommandReceiptStoreV2)({
    getByCommandId: (commandId) =>
      Effect.succeed(
        fake.receipts.has(commandId)
          ? Option.some({ commandId, status: "accepted" } as never)
          : Option.none(),
      ),
  });
  return run(
    fake,
    (client) =>
      Effect.gen(function* () {
        const store = yield* OrchStore;
        yield* seedMember(store, "thread-kid", ROOT, ROOT, 1, "task-kid");
        const body = { clientRequestId: "r-1" };
        const resumed = yield* post(client, resumeUrl(ROOT, "thread-kid"), body);
        expect(resumed).toMatchObject({ status: 200, body: { ok: true } });
        expect(fake.dispatched).toEqual([
          {
            type: "message.dispatch",
            commandId: "command:umcode-orch:resume:msg:thread-kid:r-1",
            createdBy: "user",
            creationSource: "web",
            threadId: "thread-kid",
            messageId: "message:umcode-orch:resume:thread-kid:r-1",
            manualContinuationOfRunId: "run-1",
            text: "Continue where you left off.",
            attachments: [],
            dispatchMode: { type: "start_immediately" },
          },
        ]);
        fake.receipts.add("command:umcode-orch:resume:msg:thread-kid:r-1");
        const again = yield* post(client, resumeUrl(ROOT, "thread-kid"), body);
        expect(again).toMatchObject({ status: 200, body: { ok: true } });
        expect(fake.dispatched).toHaveLength(1);
      }),
    undefined,
    undefined,
    receipts,
  );
});

it.live(
  "refuses to resume a running member, a waiting member and one with nothing to resume",
  () => {
    const fake = world();
    fake.child(ROOT, "thread-busy", "task-busy");
    fake.child(ROOT, "thread-asking", "task-asking");
    fake.records.set("thread-busy", { runs: [{ ...interruptedRun, status: "running" }] });
    fake.records.set("thread-asking", {
      runs: [interruptedRun],
      runtimeRequests: [{ status: "pending" }],
    });
    return run(fake, (client) =>
      Effect.gen(function* () {
        const store = yield* OrchStore;
        yield* seedMember(store, "thread-kid", ROOT, ROOT, 1, "task-kid");
        yield* seedMember(store, "thread-busy", ROOT, ROOT, 1, "task-busy");
        yield* seedMember(store, "thread-asking", ROOT, ROOT, 1, "task-asking");
        const reasonOf = (member: string) =>
          post(client, resumeUrl(ROOT, member), { clientRequestId: "r-1" }).pipe(
            Effect.map((reply) => [reply.status, reply.body.reason] as const),
          );
        expect(yield* reasonOf("thread-busy")).toEqual([409, "already_running"]);
        expect(yield* reasonOf("thread-asking")).toEqual([409, "pending_request"]);
        expect(yield* reasonOf("thread-kid")).toEqual([409, "not_resumable"]);
        expect(fake.dispatched).toEqual([]);
      }),
    );
  },
);

it.live("answers 404 when resuming an unknown, foreign or non-root-scoped member", () => {
  const fake = world();
  return run(fake, (client) =>
    Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* seedMember(store, "thread-kid", ROOT, ROOT, 1, "task-kid");
      yield* seedMember(store, "thread-foreign", "other-root", "other-root", 1, "task-foreign");
      const body = { clientRequestId: "r-1" };
      expect((yield* post(client, resumeUrl(ROOT, "thread-missing"), body)).status).toBe(404);
      expect((yield* post(client, resumeUrl(ROOT, "thread-foreign"), body)).status).toBe(404);
      expect((yield* post(client, resumeUrl("thread-kid", "thread-kid"), body)).status).toBe(404);
      expect(fake.dispatched).toEqual([]);
    }),
  );
});
