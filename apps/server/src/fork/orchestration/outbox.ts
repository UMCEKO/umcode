import { CommandId, MessageId, NodeId, ThreadId } from "@t3tools/contracts";
import * as Clock from "effect/Clock";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";

import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import { forkParked } from "../../serverActivation.ts";
import { barrierOver } from "./admission.ts";
import { parsePlanBatchDecisions } from "./planStore.ts";
import { retargetQuestion } from "./questionNotes.ts";
import { QUESTION_CLOSED, type QuestionRow } from "./questionStore.ts";
import { hasWaiter } from "./questionWaiters.ts";
import {
  ACHAT_BINDING_CHANGED,
  OrchStore,
  type OrchStoreError,
  type OutboxKind,
  type OutboxRow,
} from "./store.ts";

const GONE = "thread is gone";
const PLAN_DECISION_SUPERSEDED = "plan decision superseded";
const SEND_FAILED = "Could not send the note to the thread.";
const POLL_EVERY = Duration.seconds(5);
const BACKOFF_BASE_MS = 5_000;
const BACKOFF_CAP_MS = 5 * 60_000;
const BATCH = 50;
const PRUNE_EVERY_MS = 60 * 60_000;
const ACHAT_SEEN_KEEP_MS = 7 * 24 * 60 * 60_000;
const ACHAT_SENT_KEEP_MS = 14 * 24 * 60 * 60_000;

export const backoffMs = (attempts: number): number =>
  Math.min(BACKOFF_CAP_MS, BACKOFF_BASE_MS * 2 ** Math.max(0, attempts));

const messageOf = (error: unknown) =>
  typeof error === "object" && error !== null && "message" in error
    ? String((error as { readonly message: unknown }).message)
    : String(error);

type Delivered = Exit.Exit<OutboxRow | null, OrchStoreError>;

interface Delivery {
  readonly mode: "auto" | "queue";
  readonly continuesDelegatedWork: boolean | "for_asker";
}

const auto = (continuesDelegatedWork: Delivery["continuesDelegatedWork"]): Delivery => ({
  mode: "auto",
  continuesDelegatedWork,
});
const queue = (continuesDelegatedWork: boolean): Delivery => ({
  mode: "queue",
  continuesDelegatedWork,
});

/** One decision per note kind: how it lands, and whether it hands the thread work it owes back to its delegates. */
export const DELIVERY: Record<OutboxKind, (row: OutboxRow) => Delivery> = {
  // An escalated or retargeted note only reports a question that is still open.
  question_answer: (row) => auto(row.title !== "escalated" && row.title !== "retargeted"),
  // Answering joins the open follow-up the asker works for, but never opens a task on the grandparent.
  parent_question: () => auto("for_asker"),
  unpark: () => queue(true),
  plan_decision: () => queue(true),
  failover: () => queue(true),
  bubble_up: () => queue(true),
  silent_exit: () => queue(true),
  quiet: () => queue(false),
  worker_bloat: () => queue(false),
  ancestor_cancel: () => queue(false),
  mode_enabled: () => queue(false),
  native_subagent: () => auto(false),
  achat: () => queue(false),
};

const inflight = new Map<string, Deferred.Deferred<Delivered>>();

const parsePlanSubject = (
  subjectId: string | null,
): { readonly planId: string; readonly decisionId: string } | null => {
  if (subjectId === null) return null;
  const slash = subjectId.indexOf("/");
  if (slash <= 0 || slash >= subjectId.length - 1) return null;
  return { planId: subjectId.slice(0, slash), decisionId: subjectId.slice(slash + 1) };
};

const sendOnce = Effect.fn("OrchOutbox.sendOnce")(function* (row: OutboxRow) {
  const store = yield* OrchStore;
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const first = yield* store.getOutbox(row.commandId);
  if (first === null || first.state !== "pending") return first;
  const planSubject = row.kind === "plan_decision" ? parsePlanSubject(row.subjectId) : null;
  const planRoot = planSubject === null ? null : yield* store.plans.getPlanRoot(planSubject.planId);
  const threadId = ThreadId.make(row.threadId);
  const shell = yield* threads.getThreadShell(threadId).pipe(Effect.result);
  const failed = (error: unknown) =>
    Effect.logWarning("An orchestration note was not delivered.", {
      commandId: row.commandId,
      message: messageOf(error),
    }).pipe(
      Effect.andThen(nextAt(row.attempts)),
      Effect.flatMap((at) =>
        store.markOutbox(row.commandId, { _tag: "Failed", error: SEND_FAILED, nextAt: at }),
      ),
    );
  const abandon = () => store.markOutbox(row.commandId, { _tag: "Abandoned", reason: GONE });
  const isQuestionNote = row.kind === "parent_question" || row.kind === "question_answer";
  const bindingHolds = Effect.gen(function* () {
    if (row.kind !== "achat") return true;
    const binding = yield* store.getAChatBinding(row.threadId);
    const mode = yield* store.getMode(row.threadId);
    return (
      binding !== null &&
      binding.revision === row.bindingRevision &&
      (row.subjectId === "reply_affinity" || binding.listenerEnabled) &&
      mode?.enabled === true
    );
  });
  const planDecisionHolds = Effect.gen(function* () {
    if (row.kind !== "plan_decision") return true;
    if (planSubject === null || row.fromRevision === null) return false;
    const plan = yield* store.plans.get(planSubject.planId);
    if (plan === null || plan.state !== "active") return false;
    if (planSubject.decisionId.startsWith("batch:")) {
      const batchDecisions = parsePlanBatchDecisions(row.title);
      if (batchDecisions === null) return false;
      for (const entry of batchDecisions) {
        const decision = yield* store.plans.getDecision(planSubject.planId, entry.decisionId);
        if (
          decision === null ||
          decision.status !== "resolved" ||
          decision.revision !== entry.revision
        ) {
          return false;
        }
      }
      return true;
    }
    const decision = yield* store.plans.getDecision(planSubject.planId, planSubject.decisionId);
    return (
      decision !== null && decision.status === "resolved" && decision.revision === row.fromRevision
    );
  });
  const questionHolds = (question: QuestionRow | null, enabled: boolean): boolean => {
    if (!isQuestionNote) return true;
    if (question === null || !enabled) return false;
    if (row.kind === "parent_question") {
      return question.status === "open" && question.targetThreadId === row.threadId;
    }
    if (row.title === "unanswerable") return question.status === "unanswerable";
    if (row.title === "escalated" || row.title === "retargeted") return question.status === "open";
    return question.status === "answered";
  };
  let followUpNotes: ReadonlyArray<OutboxRow> = [];
  // A parent_question whose target is gone moves once to the next live ancestor, then closes as unanswerable.
  const targetGone = Effect.fn("OrchOutbox.targetGone")(function* (question: QuestionRow | null) {
    const abandoned = yield* abandon();
    if (row.kind !== "parent_question" || question === null || question.status !== "open") {
      return abandoned;
    }
    followUpNotes = yield* retargetQuestion(question);
    return abandoned;
  });
  const critical = Effect.gen(function* () {
    const current = yield* store.getOutbox(row.commandId);
    if (current === null || current.state !== "pending") return current;
    if (!(yield* bindingHolds)) {
      return yield* store.markOutbox(row.commandId, {
        _tag: "Abandoned",
        reason: ACHAT_BINDING_CHANGED,
      });
    }
    if (!(yield* planDecisionHolds)) {
      return yield* store.markOutbox(row.commandId, {
        _tag: "Abandoned",
        reason: PLAN_DECISION_SUPERSEDED,
      });
    }
    const question: QuestionRow | null =
      isQuestionNote && row.subjectId !== null ? yield* store.questions.get(row.subjectId) : null;
    const questionMode = question === null ? null : yield* store.getMode(question.rootThreadId);
    if (!questionHolds(question, questionMode?.enabled === true)) {
      return yield* store.markOutbox(row.commandId, { _tag: "Abandoned", reason: QUESTION_CLOSED });
    }
    if (isQuestionNote && barrierOver(row.threadId)) return current;
    if (row.kind === "question_answer" && row.title === null && hasWaiter(row.subjectId!)) {
      return current;
    }
    if (shell._tag === "Failure") return yield* failed(shell.failure);
    if (shell.success === null || shell.success.deletedAt !== null) {
      return yield* targetGone(question);
    }
    const delivery = DELIVERY[row.kind](row);
    const sent = yield* threads
      .sendToThread({
        projectId: shell.success.projectId,
        threadId,
        commandId: CommandId.make(row.commandId),
        messageId: MessageId.make(row.messageId),
        text: row.text,
        attachments: [],
        mode: delivery.mode,
        createdBy: row.createdBy,
        creationSource: "server",
        ...(delivery.continuesDelegatedWork === true
          ? { continuesDelegatedWork: true as const }
          : delivery.continuesDelegatedWork === "for_asker" && question !== null
            ? {
                continuesDelegatedWork: {
                  forChildThreadId: ThreadId.make(question.askerThreadId),
                  // A known asking run with no task asked outside any follow-up; no run is a pre-v25 row.
                  ...(question.askerTaskId !== null
                    ? { forChildTaskId: NodeId.make(question.askerTaskId) }
                    : question.askerRunId !== null
                      ? { forChildTaskId: null }
                      : {}),
                },
              }
            : {}),
      })
      .pipe(Effect.result);
    if (sent._tag === "Success") {
      return yield* store.markOutbox(row.commandId, {
        _tag: "Sent",
        delivery: sent.success.delivery,
      });
    }
    const gone =
      typeof sent.failure === "object" &&
      sent.failure !== null &&
      "_tag" in sent.failure &&
      sent.failure._tag === "ThreadManagementThreadNotFoundError";
    return yield* gone ? targetGone(question) : failed(sent.failure);
  });
  // Todo writes that supersede an unpark note take this lock, so check, send and record are one step for them.
  if (row.kind === "unpark" && row.subjectId !== null) {
    return yield* store.withTodoLock(row.threadId, row.subjectId, critical);
  }
  // Plan reopen/archive/replace take the root's thread lock before abandoning, so re-check and send stay serialized.
  if (row.kind === "plan_decision") {
    return yield* planRoot === null ? critical : store.withThreadLock(planRoot, critical);
  }
  // Question notes serialize with inline claim and subtree cancel on the target thread lock.
  if (isQuestionNote) {
    const out = yield* store.withThreadLock(row.threadId, critical);
    for (const note of followUpNotes) yield* deliver(note).pipe(Effect.ignore);
    return out;
  }
  // Binding changes take the root's thread lock, so none can commit between the re-check and the send.
  return yield* row.kind === "achat" ? store.withThreadLock(row.threadId, critical) : critical;
});

/** The one deliverer for every outbox note; ids are stable, so a retry is a receipt replay, and concurrent callers share one send. */
export const deliver = (
  row: OutboxRow,
): Effect.Effect<
  OutboxRow | null,
  OrchStoreError,
  OrchStore | ThreadManagementService.ThreadManagementService
> =>
  Effect.uninterruptibleMask((restore) =>
    Effect.suspend(() => {
      const existing = inflight.get(row.commandId);
      if (existing !== undefined) {
        return restore(
          Deferred.await(existing).pipe(
            Effect.flatMap((exit) => (Exit.hasInterrupts(exit) ? deliver(row) : exit)),
          ),
        );
      }
      const pending = Deferred.makeUnsafe<Delivered>();
      inflight.set(row.commandId, pending);
      return restore(sendOnce(row)).pipe(
        Effect.onExit((exit) =>
          Effect.sync(() => inflight.delete(row.commandId)).pipe(
            Effect.andThen(Deferred.succeed(pending, exit)),
          ),
        ),
      );
    }),
  );

const nextAt = (attempts: number) =>
  Effect.map(DateTime.now, (now) =>
    DateTime.formatIso(DateTime.add(now, { milliseconds: backoffMs(attempts) })),
  );

export const enqueueAncestorCancel = Effect.fn("OrchOutbox.enqueueAncestorCancel")(
  function* (input: {
    readonly ownerThreadId: string;
    readonly taskId: string;
    readonly title: string | null;
    readonly callerLink: string;
    readonly reason: string;
  }) {
    const store = yield* OrchStore;
    const stable = encodeURIComponent(input.taskId);
    const label = input.title === null || input.title === "" ? "" : ` (${input.title})`;
    const row = yield* store.enqueueOutbox({
      commandId: `command:umcode-orch:ancestor-cancel:${stable}`,
      messageId: `message:umcode-orch:ancestor-cancel:${stable}`,
      threadId: input.ownerThreadId,
      kind: "ancestor_cancel",
      dedupeKey: `ancestor_cancel:${input.taskId}`,
      text: `[Umcode] Your delegated task ${input.taskId}${label} was cancelled by ancestor ${input.callerLink}: ${input.reason}. Do not wait for it.`,
      createdBy: "agent",
    });
    yield* deliver(row).pipe(Effect.ignore);
    return row;
  },
);

export const drain = Effect.fn("OrchOutbox.drain")(function* () {
  const store = yield* OrchStore;
  const at = DateTime.formatIso(yield* DateTime.now);
  const due: ReadonlyArray<OutboxRow> = yield* store.pendingOutbox(at, BATCH);
  for (const row of due) {
    yield* deliver(row).pipe(
      Effect.catch((error: OrchStoreError) =>
        Effect.logWarning("Orchestration outbox update failed; the note stays pending.", {
          commandId: row.commandId,
          message: error.message,
        }),
      ),
    );
  }
  return due.length;
});

/** Drops a-chat seen rows after 7 days and sent rows (reply affinity) after 14. */
export const pruneAChat = Effect.fn("OrchOutbox.pruneAChat")(function* () {
  const store = yield* OrchStore;
  const now = yield* DateTime.now;
  const before = (ms: number) => DateTime.formatIso(DateTime.subtract(now, { milliseconds: ms }));
  const seen = yield* store.pruneAChatSeen(before(ACHAT_SEEN_KEEP_MS));
  const sent = yield* store.pruneAChatSent(before(ACHAT_SENT_KEEP_MS));
  return { seen, sent };
});

export const outboxLayer = Layer.effectDiscard(
  forkParked(
    Effect.gen(function* () {
      let prunedAt = -Infinity;
      const pruneIfDue = Effect.gen(function* () {
        const at = yield* Clock.currentTimeMillis;
        if (at - prunedAt < PRUNE_EVERY_MS) return;
        prunedAt = at;
        yield* pruneAChat();
      });
      return yield* Effect.forever(
        drain().pipe(
          Effect.andThen(pruneIfDue),
          Effect.catch((error) =>
            Effect.logWarning("The orchestration outbox pass failed.", {
              message: messageOf(error),
            }),
          ),
          Effect.andThen(Effect.sleep(POLL_EVERY)),
        ),
      );
    }),
  ),
);
