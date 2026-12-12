import { OrchestratorMcpFailure, ThreadId } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import { McpSchema, Tool, Toolkit } from "effect/ai";

import type * as McpHttpServer from "../../mcp/McpHttpServer.ts";
import * as McpInvocationContext from "../../mcp/McpInvocationContext.ts";
import * as McpToolAccess from "../../mcp/McpToolAccess.ts";
import * as OrchestratorMcpService from "../../mcp/OrchestratorMcpService.ts";
import * as ThreadMetadataMcpService from "../../mcp/ThreadMetadataMcpService.ts";
import * as CommandReceiptStore from "../../orchestration-v2/CommandReceiptStore.ts";
import * as ThreadCommandExecutor from "../../orchestration-v2/ThreadCommandExecutor.ts";
import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import { admissionLayer } from "./admission.ts";
import { bubbleLayer } from "./bubbleUp.ts";
import { rememberCancelRunner } from "./cancel.ts";
import { requireMember } from "./gate.ts";
import { membershipLayer } from "./membership.ts";
import { outboxLayer } from "./outbox.ts";
import { PlanToolkit, planHandlersLayer } from "./planTool.ts";
import { promotionLayer } from "./promotion.ts";
import { QuestionToolkit, questionHandlersLayer } from "./questionTool.ts";
import { OrchRolesToolkit, rolesHandlersLayer } from "./roles/mcp.ts";
import { sendGuardLayer } from "./sendGuard.ts";
import { SendToolkit, sendHandlersLayer } from "./sendTool.ts";
import { OrchStore, storeLayer } from "./store.ts";
import { TodosToolkit, todosHandlersLayer } from "./todosTool.ts";
import { buildTree, isDescendantOf } from "./tree.ts";
import { statusLayer } from "./status.ts";
import { orchestrationMembersOnly } from "./visibility.ts";
import { watchdogLayer } from "./watchdog.ts";
import { OrchTreeInput, OrchTreeResult } from "./wire.ts";

const OrchTreeTool = Tool.make("t3_orch_tree", {
  description:
    "The orchestration tree under this thread: every delegated agent and script worker, with role, status, model and token use. Structure only, no transcripts. `focus` all (default), leads or subtree; `threadId` must be you or one of your descendants; `includeEnded` (default false) omits ended/settled children unless true.",
  parameters: OrchTreeInput,
  success: OrchTreeResult,
  failure: OrchestratorMcpFailure,
  failureMode: "return",
  dependencies: [
    McpInvocationContext.McpInvocationContext,
    ThreadManagementService.ThreadManagementService,
    OrchStore,
  ],
})
  .annotate(Tool.Title, "Show the orchestration tree")
  .annotate(Tool.Readonly, true)
  .annotate(Tool.Destructive, false)
  .annotate(Tool.Idempotent, true)
  .annotate(McpSchema.EnabledWhen, orchestrationMembersOnly);

export const OrchToolkit = Toolkit.make(OrchTreeTool);

const isFailure = Schema.is(OrchestratorMcpFailure);

const invalid = (message: string) =>
  new OrchestratorMcpFailure({ code: "invalid_request", message });

const handle = Effect.fn("orchestration.tree")(
  function* (input: OrchTreeInput) {
    const scope = yield* McpInvocationContext.McpInvocationContext;
    const caller = yield* requireMember(scope, "t3_orch_tree");
    const store = yield* OrchStore;
    const callerId = caller.thread.threadId;
    const scopeThreadId = input.threadId ?? callerId;
    if (scopeThreadId !== callerId && !(yield* isDescendantOf(store, callerId, scopeThreadId))) {
      return yield* invalid("threadId must be this thread or one of its descendants.");
    }
    const mode = yield* store.getMode(caller.membership.rootThreadId);
    const tree = yield* buildTree({
      rootThreadId: caller.membership.rootThreadId,
      scopeThreadId,
      focus: input.focus ?? "all",
      includeEnded: input.includeEnded ?? false,
    });
    return {
      rootThreadId: ThreadId.make(caller.membership.rootThreadId),
      maxDepth: mode?.maxDepth ?? 3,
      maxActive: mode?.maxActive ?? 24,
      active: tree.active,
      nodes: tree.nodes,
      truncated: tree.truncated,
    } satisfies OrchTreeResult;
  },
  Effect.mapError((error) =>
    isFailure(error)
      ? error
      : new OrchestratorMcpFailure({ code: "orchestration_error", message: String(error.message) }),
  ),
);

const handlersLayer = McpToolAccess.toLayer(OrchToolkit, {
  t3_orch_tree: McpToolAccess.readsAsCaller(handle),
});

/** Tools plus the daemons that keep membership, reservations and notes true. */
export const daemonsLayer = Layer.mergeAll(
  membershipLayer,
  admissionLayer,
  outboxLayer,
  bubbleLayer,
  watchdogLayer,
  statusLayer,
  promotionLayer,
);

const cancelRunnerLayer = Layer.effectDiscard(
  Effect.gen(function* () {
    const orchestrator = yield* OrchestratorMcpService.OrchestratorMcpService;
    yield* Effect.acquireRelease(
      Effect.sync(() =>
        rememberCancelRunner((scope, input, options) =>
          orchestrator.cancelTask(scope, input, options),
        ),
      ),
      () => Effect.sync(() => rememberCancelRunner(undefined)),
    );
  }),
).pipe(Layer.provide(OrchestratorMcpService.layer));

export const withForkTools =
  (register: typeof McpHttpServer.toolkitRegistration) =>
  <A, E, R>(upstream: Layer.Layer<A, E, R>) =>
    Layer.mergeAll(
      upstream.pipe(
        Layer.provide(sendGuardLayer),
        Layer.provide(CommandReceiptStore.layerFromApplicationReceipts),
        Layer.provide(ThreadCommandExecutor.layer),
      ),
      register(OrchToolkit, handlersLayer),
      register(TodosToolkit, todosHandlersLayer),
      register(QuestionToolkit, questionHandlersLayer),
      register(SendToolkit, sendHandlersLayer).pipe(Layer.provide(OrchestratorMcpService.layer)),
      register(PlanToolkit, planHandlersLayer).pipe(
        Layer.provide(CommandReceiptStore.layerFromApplicationReceipts),
        Layer.provide(ThreadCommandExecutor.layer),
      ),
      register(OrchRolesToolkit, rolesHandlersLayer).pipe(
        Layer.provide(CommandReceiptStore.layerFromApplicationReceipts),
        Layer.provide(ThreadCommandExecutor.layer),
        Layer.provide(OrchestratorMcpService.layer),
        Layer.provide(ThreadMetadataMcpService.layer),
      ),
      cancelRunnerLayer,
    ).pipe(Layer.provide(storeLayer));
