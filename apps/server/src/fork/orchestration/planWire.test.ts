import { describe, expect, it } from "@effect/vitest";
import { CommandId } from "@t3tools/contracts";
import { derive } from "@t3tools/provider-core/server/IdAllocator";
import * as Schema from "effect/Schema";

import { delegateRequestKey } from "./admission.ts";
import { planDelegateNamespace } from "./plan.ts";
import {
  NodeInput,
  PLAN_LIMITS,
  PLAN_VIEW_MAX_BYTES,
  PlanBaseRef,
  PlanCommitSha,
  PlanDecisionId,
  PlanDiffHash,
  PlanExclusiveResource,
  PlanFindingId,
  PlanFullDecision,
  PlanFullNode,
  PlanFullView,
  PlanHeader,
  PlanId,
  PlanInterfaceName,
  PlanMutateOp,
  PlanNodeId,
  PlanNodeView,
  PlanReviewView,
  PlanThreadId,
  PlanToolInput,
  PlanToolResult,
  PlanView,
  PlanViewId,
  ResolveDecisionRequest,
  ResolveDecisionResponse,
  ResolveDecisionsBatchRequest,
  ResolveDecisionsBatchResponse,
  SetPlanReviewRequest,
  SetPlanReviewResponse,
  computePlanFullPageMaxBytes,
  computePlanViewMaxBytes,
  emptyPlanView,
  exclusiveHoldText,
  exclusiveHolds,
  findExclusiveHolder,
  DecisionPrerequisite,
  DecisionView,
  FindingView,
  GateView,
  PlanCounts,
  PlanEdgeView,
  PLAN_FULL_PAGE_MAX_BYTES,
  type PlanExclusiveHold,
  type ValidationIssue,
} from "./planWire.ts";
import { HoldItem, HoldKind, OpsPartialResponse, OpsSection, OrchErrorResponse } from "./wire.ts";

const decodePlanView = Schema.decodeUnknownSync(PlanView);
const decodePlanId = Schema.decodeUnknownExit(PlanId);
const decodePlanNodeId = Schema.decodeUnknownExit(PlanNodeId);
const decodePlanFindingId = Schema.decodeUnknownExit(PlanFindingId);
const decodePlanDecisionId = Schema.decodeUnknownExit(PlanDecisionId);
const decodePlanBaseRef = Schema.decodeUnknownExit(PlanBaseRef);
const decodePlanInterfaceName = Schema.decodeUnknownExit(PlanInterfaceName);
const decodePlanCommitSha = Schema.decodeUnknownExit(PlanCommitSha);
const decodePlanDiffHash = Schema.decodeUnknownExit(PlanDiffHash);
const decodePlanViewId = Schema.decodeUnknownExit(PlanViewId);
const decodePlanThreadId = Schema.decodeUnknownExit(PlanThreadId);
const decodePlanViewExit = Schema.decodeUnknownExit(PlanView);
const decodePlanToolResult = Schema.decodeUnknownSync(PlanToolResult);
const isPlanFullView = Schema.is(PlanFullView);
const decodePlanReviewViewExit = Schema.decodeUnknownExit(PlanReviewView);
const decodePlanToolInput = Schema.decodeUnknownExit(PlanToolInput);
const decodePlanHeaderExit = Schema.decodeExit(PlanHeader);
const decodeSetPlanReviewRequest = Schema.decodeUnknownSync(SetPlanReviewRequest);
const decodeSetPlanReviewRequestExit = Schema.decodeUnknownExit(SetPlanReviewRequest);
const decodeSetPlanReviewResponse = Schema.decodeUnknownSync(SetPlanReviewResponse);
const decodeResolveDecisionRequest = Schema.decodeUnknownExit(ResolveDecisionRequest);
const decodeResolveDecisionResponse = Schema.decodeUnknownExit(ResolveDecisionResponse);
const decodeResolveDecisionsBatchRequest = Schema.decodeUnknownExit(ResolveDecisionsBatchRequest);
const decodeResolveDecisionsBatchResponse = Schema.decodeUnknownExit(ResolveDecisionsBatchResponse);
const decodeDecisionViewExit = Schema.decodeUnknownExit(DecisionView);
const decodePlanFullDecisionExit = Schema.decodeUnknownExit(PlanFullDecision);
const decodeNodeInputExit = Schema.decodeUnknownExit(NodeInput);
const decodePlanFullNodeExit = Schema.decodeUnknownExit(PlanFullNode);
const decodePlanExclusiveResourceExit = Schema.decodeUnknownExit(PlanExclusiveResource);
const decodePlanMutateOpExit = Schema.decodeUnknownExit(PlanMutateOp);
const decodePlanToolResultExit = Schema.decodeUnknownExit(PlanToolResult);
const decodeOpsSection = Schema.decodeUnknownSync(OpsSection);
const decodeHoldKind = Schema.decodeUnknownSync(HoldKind);
const decodeHoldItem = Schema.decodeUnknownSync(HoldItem);
const decodeOpsPartialResponse = Schema.decodeUnknownSync(OpsPartialResponse);
const decodeOrchErrorResponse = Schema.decodeUnknownSync(OrchErrorResponse);

const padId = (prefix: string, index: number, width: number) => {
  const stem = `${prefix}${index}-`;
  return stem + "a".repeat(Math.max(0, width - stem.length));
};

const fillToUnits = (pattern: string, units: number) => {
  let out = "";
  while (out.length < units) {
    const remaining = units - out.length;
    if (remaining >= pattern.length) {
      out += pattern;
    } else {
      out += "\u001f".repeat(remaining);
    }
  }
  return out;
};

const buildWorstCasePlanView = (
  freeTextUnit: string,
  distribution: "concentrated" | "spread" = "concentrated",
): PlanView => {
  const ts = "2026-12-04T23:59:59.999999+00:00";
  const sha64 = "f".repeat(64);
  const id64 = "u".repeat(PLAN_LIMITS.maxViewIdBytes);
  const rootThreadId = "r".repeat(PLAN_LIMITS.maxThreadIdBytes);
  const fullChunks = Math.floor(
    PLAN_LIMITS.maxPlanNodeThreadIdBytesTotal / PLAN_LIMITS.maxThreadIdBytes,
  );
  const remainderChunk =
    PLAN_LIMITS.maxPlanNodeThreadIdBytesTotal - fullChunks * PLAN_LIMITS.maxThreadIdBytes;
  const spreadChunk = Math.floor(PLAN_LIMITS.maxPlanNodeThreadIdBytesTotal / PLAN_LIMITS.maxNodes);
  const attempt40 = `la_${"a".repeat(37)}`;
  const iface80 = `I${"a".repeat(79)}`;

  const nodes: PlanNodeView[] = Array.from({ length: PLAN_LIMITS.maxNodes }, (_, idx) => {
    const ownedCount =
      idx < PLAN_LIMITS.maxOwnedFilesPerPlan / PLAN_LIMITS.maxOwnedFilesPerNode
        ? PLAN_LIMITS.maxOwnedFilesPerNode
        : 0;
    const producesCount = idx < 4 ? PLAN_LIMITS.maxInterfacesPerList : 0;
    const consumesCount = idx >= 4 && idx < 8 ? PLAN_LIMITS.maxInterfacesPerList : 0;
    const threadId =
      distribution === "spread"
        ? "r".repeat(spreadChunk)
        : idx < fullChunks
          ? "r".repeat(PLAN_LIMITS.maxThreadIdBytes)
          : idx === fullChunks && remainderChunk > 0
            ? "r".repeat(remainderChunk)
            : null;
    return {
      nodeId: padId("n", idx, 48),
      title: fillToUnits(freeTextUnit, PLAN_LIMITS.maxNodeTitle),
      kind: "lane",
      status: "running",
      allowEmpty: true,
      ownedFiles: Array.from({ length: ownedCount }, () =>
        fillToUnits(freeTextUnit, PLAN_LIMITS.maxPatternLength),
      ),
      produces: Array.from({ length: producesCount }, () => iface80),
      consumes: Array.from({ length: consumesCount }, () => iface80),
      launchAttemptId: attempt40,
      launchCount: PLAN_LIMITS.maxLaunchesPerNode,
      threadId,
      taskId: id64,
      threadEnded: false,
      worktreeBound: true,
      baseCommitSha: sha64,
      baseSource: "prepared",
      verifiedHeadSha: sha64,
      stamp: {
        stampId: PLAN_LIMITS.maxStampsPerNode,
        launchAttemptId: attempt40,
        baseCommitSha: sha64,
        verifiedHeadSha: sha64,
        diffHash: sha64,
        policyRevision: 99999,
        changedCount: 5_000,
        verifiedBy: id64,
        verifiedAt: ts,
      },
      artifactPath: fillToUnits(freeTextUnit, PLAN_LIMITS.maxArtifactPath),
      notes: fillToUnits(freeTextUnit, PLAN_LIMITS.maxNodeNotesView),
      notesTruncated: true,
      sortKey: idx,
      revision: 99999,
      createdAt: ts,
      updatedAt: ts,
      startedAt: ts,
      finishedAt: ts,
      doneVia: "decision",
      attestedSha: sha64,
      reviewSlot: "s".repeat(48),
      exclusiveResource: "r".repeat(48),
      reuseThreadId: null,
    };
  });

  const edges: PlanEdgeView[] = Array.from({ length: PLAN_LIMITS.maxEdges }, (_, idx) => ({
    nodeId: padId("n", idx % PLAN_LIMITS.maxNodes, 48),
    dependsOn: padId("n", (idx + 1) % PLAN_LIMITS.maxNodes, 48),
  }));

  const findings: FindingView[] = Array.from({ length: PLAN_LIMITS.maxFindings }, (_, idx) => ({
    findingId: `F${10000 + idx}`,
    source: "s".repeat(PLAN_LIMITS.maxFindingSource),
    severity: "info",
    summary: fillToUnits(freeTextUnit, PLAN_LIMITS.maxFindingSummary),
    nodeId: padId("n", idx % PLAN_LIMITS.maxNodes, 48),
    status: "verified_closed",
    deferredBy: "D10000",
    note: fillToUnits(freeTextUnit, PLAN_LIMITS.maxFindingNoteView),
    noteTruncated: true,
    createdBy: id64,
    closedBy: id64,
    revision: 99999,
    createdAt: ts,
    updatedAt: ts,
  }));

  const decisions: DecisionView[] = Array.from({ length: PLAN_LIMITS.maxDecisions }, (_, idx) => ({
    decisionId: `D${10000 + idx}`,
    nodeId: padId("n", idx, 48),
    question: fillToUnits(freeTextUnit, PLAN_LIMITS.maxDecisionQuestion),
    options: Array.from({ length: PLAN_LIMITS.maxDecisionOptions }, (__, optIdx) => ({
      id: padId("opt", optIdx, PLAN_LIMITS.maxDecisionOptionId),
      label: fillToUnits(freeTextUnit, PLAN_LIMITS.maxDecisionOptionLabel),
    })),
    linkedFindingIds: Array.from(
      { length: PLAN_LIMITS.maxDecisionLinkedFindings },
      (__, fIdx) => `F${10000 + fIdx}`,
    ),
    deferredFindingIds: Array.from(
      { length: PLAN_LIMITS.maxDecisionLinkedFindings },
      (__, fIdx) => `F${10000 + fIdx}`,
    ),
    prerequisites: Array.from({ length: PLAN_LIMITS.maxDependsOnPerNode }, (__, pIdx) => ({
      nodeId: padId("n", pIdx, 48),
      status: "pending" as const,
    })),
    status: "resolved",
    answer: fillToUnits(freeTextUnit, PLAN_LIMITS.maxDecisionAnswerView),
    answerTruncated: true,
    optionId: padId("opt", 0, PLAN_LIMITS.maxDecisionOptionId),
    resolvedBy: id64,
    resolvedAt: ts,
    createdBy: id64,
    revision: 99999,
    createdAt: ts,
    updatedAt: ts,
    context: fillToUnits(freeTextUnit, PLAN_LIMITS.maxDecisionContext),
    supersedesDecisionId: "D99999",
  }));

  const makeIssue = (idx: number): ValidationIssue => ({
    code: "interface_consumer_not_downstream",
    key: "k".repeat(PLAN_LIMITS.maxGateIssueKey),
    nodeIds: Array.from({ length: PLAN_LIMITS.maxGateIssueNodeIds }, (__, nIdx) =>
      padId("n", (idx + nIdx) % PLAN_LIMITS.maxNodes, 48),
    ),
    patterns: Array.from({ length: PLAN_LIMITS.maxGateCollisionPatterns }, (): [number, number] => [
      31, 31,
    ]),
    interface: iface80,
    detail: "d".repeat(PLAN_LIMITS.maxGateIssueDetail),
  });

  return {
    plan: {
      planId: `plan_${"a".repeat(35)}`,
      rootThreadId,
      title: fillToUnits(freeTextUnit, PLAN_LIMITS.maxPlanTitle),
      state: "active",
      policy: {
        rules: Array.from({ length: PLAN_LIMITS.maxPolicyRules }, (_, idx) => ({
          id: padId("r", idx, PLAN_LIMITS.maxPolicyRuleId),
          description: fillToUnits(freeTextUnit, PLAN_LIMITS.maxPolicyRuleDescription),
          pattern: fillToUnits(freeTextUnit, PLAN_LIMITS.maxPolicyRulePattern),
          flags: "i" as const,
          pathGlob: fillToUnits(freeTextUnit, PLAN_LIMITS.maxPolicyRulePathGlob),
          scope: "added_lines" as const,
        })),
        builtins: ["no_multiline_comments"],
      },
      policyRevision: 99999,
      revision: 99999,
      createdBy: id64,
      createdAt: ts,
      updatedAt: ts,
      review: {
        state: "in_review",
        structuralRevision: 99999,
        reviewRevision: 99999,
        reviewGeneration: 99999,
        reviewerThreadId: rootThreadId,
        reason: "rejected",
        note: fillToUnits(freeTextUnit, PLAN_LIMITS.maxReviewNote),
        reviewedAt: ts,
      },
    },
    nodes,
    edges,
    findings,
    decisions,
    gate: {
      valid: false,
      totalErrors: 1000,
      totalWarnings: 1000,
      errors: Array.from({ length: PLAN_LIMITS.maxGateErrors }, (_, idx) => makeIssue(idx)),
      warnings: Array.from({ length: PLAN_LIMITS.maxGateWarnings }, (_, idx) => makeIssue(idx)),
      truncated: true,
    },
    counts: {
      running: 100,
      ready: 100,
      blocked: 100,
      pending: 100,
      done: 100,
      failed: 100,
      pendingDecisions: 24,
      decisionsAwaitingPrerequisites: 24,
      openFindings: { total: 120, p0: 120, unassigned: 120 },
      complete: false,
    },
  };
};

describe("planWire parity and §2.6 bounds", () => {
  it("satisfies the §2.6 formula bound under ×6 JSON expansion", () => {
    const bound = computePlanViewMaxBytes(PLAN_LIMITS);
    expect(bound.freeTextUnits).toBe(298_880);
    expect(bound.freeTextBytes).toBe(1_793_280);
    expect(bound.asciiStructureBytes).toBe(982_046);
    expect(bound.totalBytes).toBe(2_775_326);
    expect(PLAN_VIEW_MAX_BYTES).toBe(4_194_304);
    expect(bound.totalBytes).toBeLessThanOrEqual(PLAN_VIEW_MAX_BYTES);

    const overflow = computePlanViewMaxBytes({ ...PLAN_LIMITS, maxNodes: 1000 });
    expect(overflow.totalBytes).toBeGreaterThan(PLAN_VIEW_MAX_BYTES);
  });

  it("pins the raised plan caps", () => {
    expect({
      maxNodes: PLAN_LIMITS.maxNodes,
      maxDependsOnPerNode: PLAN_LIMITS.maxDependsOnPerNode,
      maxEdges: PLAN_LIMITS.maxEdges,
      maxOwnedFilesPerNode: PLAN_LIMITS.maxOwnedFilesPerNode,
      maxOwnedFilesPerPlan: PLAN_LIMITS.maxOwnedFilesPerPlan,
      maxLeadingWildcardPatterns: PLAN_LIMITS.maxLeadingWildcardPatterns,
      maxInterfacesPerList: PLAN_LIMITS.maxInterfacesPerList,
      maxInterfaceRefsPerPlan: PLAN_LIMITS.maxInterfaceRefsPerPlan,
    }).toEqual({
      maxNodes: 250,
      maxDependsOnPerNode: 64,
      maxEdges: 1024,
      maxOwnedFilesPerNode: 128,
      maxOwnedFilesPerPlan: 1024,
      maxLeadingWildcardPatterns: 16,
      maxInterfacesPerList: 64,
      maxInterfaceRefsPerPlan: 512,
    });
  });

  it("keeps worst-case JSON-escaped and multibyte PlanView strictly under 1 MiB across concentrated and spread threadId budgets", () => {
    const bound = computePlanViewMaxBytes(PLAN_LIMITS);
    for (const distribution of ["concentrated", "spread"] as const) {
      const worstControl = decodePlanView(buildWorstCasePlanView("\u001f", distribution));
      const totalThreadBytes = worstControl.nodes.reduce(
        (sum, node) => sum + (node.threadId?.length ?? 0),
        0,
      );
      expect(totalThreadBytes).toBe(PLAN_LIMITS.maxPlanNodeThreadIdBytesTotal);
      const controlBytes = Buffer.byteLength(JSON.stringify(worstControl), "utf8");
      expect(controlBytes).toBeLessThan(bound.totalBytes);
      expect(controlBytes).toBeLessThan(PLAN_VIEW_MAX_BYTES);

      const worstMixed = decodePlanView(buildWorstCasePlanView('\u001f"\\\u0800😀', distribution));
      const mixedBytes = Buffer.byteLength(JSON.stringify(worstMixed), "utf8");
      expect(mixedBytes).toBeLessThan(bound.totalBytes);
      expect(mixedBytes).toBeLessThan(PLAN_VIEW_MAX_BYTES);
    }

    const overBudget = buildWorstCasePlanView("x", "concentrated");
    const lastNullIdx = overBudget.nodes.findIndex((node) => node.threadId === null);
    const overBudgetNodes = overBudget.nodes.map((node, idx) =>
      idx === lastNullIdx ? { ...node, threadId: "z" } : node,
    );
    expect(decodePlanViewExit({ ...overBudget, nodes: overBudgetNodes })._tag).toBe("Failure");
  });
});

describe("plan review wire bounds", () => {
  const worstFullPage = (freeTextUnit: string) => {
    const id64 = "u".repeat(PLAN_LIMITS.maxViewIdBytes);
    const iface80 = `I${"a".repeat(79)}`;
    const node = {
      nodeId: padId("n", 1, 48),
      title: fillToUnits(freeTextUnit, PLAN_LIMITS.maxNodeTitle),
      kind: "lane" as const,
      status: "running" as const,
      dependsOn: Array.from({ length: PLAN_LIMITS.maxDependsOnPerNode }, (_, idx) =>
        padId("n", idx, 48),
      ),
      ownedFiles: Array.from({ length: PLAN_LIMITS.maxOwnedFilesPerNode }, () =>
        fillToUnits(freeTextUnit, PLAN_LIMITS.maxPatternLength),
      ),
      produces: Array.from({ length: PLAN_LIMITS.maxInterfacesPerList }, () => iface80),
      consumes: Array.from({ length: PLAN_LIMITS.maxInterfacesPerList }, () => iface80),
      allowEmpty: true,
      artifactPath: fillToUnits(freeTextUnit, PLAN_LIMITS.maxArtifactPath),
      notes: fillToUnits(freeTextUnit, PLAN_LIMITS.maxNodeNotesStored),
      spec: fillToUnits(freeTextUnit, PLAN_LIMITS.maxNodeSpecStored),
      doneVia: "decision" as const,
      attestedSha: "f".repeat(64),
      reviewSlot: "s".repeat(48),
      exclusiveResource: "r".repeat(48),
      sortKey: 99999,
    };
    return {
      action: "plan_full" as const,
      planId: `plan_${"a".repeat(35)}`,
      planRevision: 99999,
      review: {
        state: "in_review" as const,
        structuralRevision: 99999,
        reviewRevision: 99999,
        reviewGeneration: 99999,
        reviewerThreadId: "r".repeat(PLAN_LIMITS.maxThreadIdBytes),
        reason: "rejected" as const,
        note: fillToUnits(freeTextUnit, PLAN_LIMITS.maxReviewNote),
        reviewedAt: "2026-12-04T23:59:59.999999+00:00",
      },
      full: {
        meta: {
          title: fillToUnits(freeTextUnit, PLAN_LIMITS.maxPlanTitle),
          policy: {
            rules: Array.from({ length: PLAN_LIMITS.maxPolicyRules }, (_, idx) => ({
              id: padId("r", idx, PLAN_LIMITS.maxPolicyRuleId),
              description: fillToUnits(freeTextUnit, PLAN_LIMITS.maxPolicyRuleDescription),
              pattern: fillToUnits(freeTextUnit, PLAN_LIMITS.maxPolicyRulePattern),
              flags: "i" as const,
              pathGlob: fillToUnits(freeTextUnit, PLAN_LIMITS.maxPolicyRulePathGlob),
              scope: "added_lines" as const,
            })),
            builtins: ["no_multiline_comments" as const],
          },
          workspace: {
            mode: "shared" as const,
            path: fillToUnits(freeTextUnit, PLAN_LIMITS.maxWorkspacePath),
          },
          ambientFiles: Array.from({ length: PLAN_LIMITS.maxAmbientFiles }, () =>
            fillToUnits(freeTextUnit, PLAN_LIMITS.maxPatternLength),
          ),
        },
        decisions: Array.from({ length: PLAN_LIMITS.maxDecisions }, (_, idx) => ({
          decisionId: `D${10000 + idx}`,
          nodeId: padId("n", idx, 48),
          question: fillToUnits(freeTextUnit, PLAN_LIMITS.maxDecisionQuestion),
          options: Array.from({ length: PLAN_LIMITS.maxDecisionOptions }, (__, optIdx) => ({
            id: padId("opt", optIdx, PLAN_LIMITS.maxDecisionOptionId),
            label: fillToUnits(freeTextUnit, PLAN_LIMITS.maxDecisionOptionLabel),
          })),
          status: "resolved" as const,
          answer: fillToUnits(freeTextUnit, PLAN_LIMITS.maxDecisionAnswerView),
          context: fillToUnits(freeTextUnit, PLAN_LIMITS.maxDecisionContext),
          supersedesDecisionId: "D99999",
        })),
        openFindings: Array.from({ length: PLAN_LIMITS.maxFindings }, (_, idx) => ({
          findingId: `F${10000 + idx}`,
          severity: "P0" as const,
          summary: fillToUnits(freeTextUnit, PLAN_LIMITS.maxFindingSummary),
          nodeId: padId("n", idx % PLAN_LIMITS.maxNodes, 48),
          status: "open" as const,
          note: fillToUnits(freeTextUnit, PLAN_LIMITS.maxFindingNoteStored),
        })),
        nodes: [node],
        page: { structuralRevision: 99999, offset: 0, total: PLAN_LIMITS.maxNodes },
      },
      nextCursor: `pf1:plan_${"a".repeat(35)}:99999:${PLAN_LIMITS.maxNodes}`,
      id64,
    };
  };

  it("keeps the worst valid plan_full page 1 with one node inside its bound and the page cap", () => {
    const bound = computePlanFullPageMaxBytes(PLAN_LIMITS);
    expect(PLAN_FULL_PAGE_MAX_BYTES).toBe(1536 * 1024);
    expect(bound.total).toBe(bound.metaBytes + bound.nodeBytes);
    expect(bound.total).toBeLessThan(PLAN_FULL_PAGE_MAX_BYTES);
    for (const unit of ["\u0001", '\u0001"\\\u0800😀']) {
      const { id64: _ignored, ...page } = worstFullPage(unit);
      const decoded = decodePlanToolResult(page);
      expect(decoded.full).not.toBeNull();
      expect(isPlanFullView(decoded.full)).toBe(true);
      const bytes = Buffer.byteLength(JSON.stringify(page), "utf8");
      expect(bytes).toBeLessThan(bound.total);
      expect(bytes).toBeLessThan(PLAN_FULL_PAGE_MAX_BYTES);
    }
  });

  it("decodes the review view and refuses an over-long note", () => {
    const view = {
      state: "approved",
      structuralRevision: 3,
      reviewRevision: 3,
      reviewGeneration: 2,
      reviewerThreadId: "thread:r",
      reason: null,
      note: null,
      reviewedAt: "2026-12-04T00:00:00.000Z",
    };
    expect(decodePlanReviewViewExit(view)._tag).toBe("Success");
    expect(
      decodePlanReviewViewExit({
        ...view,
        note: "x".repeat(PLAN_LIMITS.maxReviewNote + 1),
      })._tag,
    ).toBe("Failure");
  });

  it("decodes a plan header without review and round-trips the owner review request and response", () => {
    const { review: _review, ...legacyHeader } = buildWorstCasePlanView("x", "spread").plan!;
    expect("review" in legacyHeader).toBe(false);
    expect(decodePlanHeaderExit(legacyHeader)._tag).toBe("Success");

    const request = {
      action: "revoke",
      expectedStructuralRevision: 3,
      expectedReviewGeneration: 2,
    };
    expect(decodeSetPlanReviewRequest(request)).toEqual(request);
    expect(decodeSetPlanReviewRequestExit({ ...request, action: "reject" })._tag).toBe("Failure");

    const response = {
      version: 1,
      planId: "plan_abc",
      planRevision: 9,
      review: {
        state: "unreviewed",
        structuralRevision: 3,
        reviewRevision: null,
        reviewGeneration: 3,
        reviewerThreadId: null,
        reason: "revoked",
        note: null,
        reviewedAt: null,
      },
    };
    expect(decodeSetPlanReviewResponse(response)).toEqual(response);
  });

  it("bounds plan_full cursor and limit inputs", () => {
    const ok = (input: unknown) => decodePlanToolInput(input)._tag === "Success";
    expect(ok({ action: "plan_full", cursor: "pf1:plan_a:1:0", limit: 100 })).toBe(true);
    expect(ok({ action: "plan_full", limit: 0 })).toBe(false);
    expect(ok({ action: "plan_full", limit: 101 })).toBe(false);
    expect(ok({ action: "plan_full", cursor: "c".repeat(200) })).toBe(true);
    expect(ok({ action: "plan_full", cursor: "c".repeat(201) })).toBe(false);
    expect(ok({ action: "plan_approve", reviewRevision: 1, reviewGeneration: 1 })).toBe(true);
  });
});

describe("planWire schemas and shared wire extensions", () => {
  it("validates ID and ref patterns", () => {
    const ok = (decoder: (value: unknown) => { readonly _tag: string }, value: unknown) =>
      decoder(value)._tag === "Success";

    expect(ok(decodePlanId, "plan_abc-123")).toBe(true);
    expect(ok(decodePlanId, "other_abc")).toBe(false);
    expect(ok(decodePlanId, `plan_${"a".repeat(36)}`)).toBe(false);

    expect(ok(decodePlanNodeId, "seam-1")).toBe(true);
    expect(ok(decodePlanNodeId, "Bad_Id")).toBe(false);

    expect(ok(decodePlanFindingId, "F1")).toBe(true);
    expect(ok(decodePlanFindingId, "F99999")).toBe(true);
    expect(ok(decodePlanFindingId, "F0")).toBe(false);
    expect(ok(decodePlanFindingId, "F100000")).toBe(false);

    expect(ok(decodePlanDecisionId, "D1")).toBe(true);
    expect(ok(decodePlanDecisionId, "D0")).toBe(false);

    expect(ok(decodePlanBaseRef, "HEAD~1")).toBe(true);
    expect(ok(decodePlanBaseRef, "refs/heads/main")).toBe(true);
    expect(ok(decodePlanBaseRef, "-bad-flag")).toBe(false);

    expect(ok(decodePlanInterfaceName, "api.v1/PlanView:type_1-a")).toBe(true);
    expect(ok(decodePlanInterfaceName, "1bad")).toBe(false);

    expect(ok(decodePlanCommitSha, "a".repeat(40))).toBe(true);
    expect(ok(decodePlanCommitSha, "0".repeat(64))).toBe(true);
    expect(ok(decodePlanCommitSha, "a".repeat(39))).toBe(false);
    expect(ok(decodePlanCommitSha, "A".repeat(40))).toBe(false);

    expect(ok(decodePlanDiffHash, "0".repeat(64))).toBe(true);
    expect(ok(decodePlanDiffHash, "0".repeat(40))).toBe(false);

    expect(ok(decodePlanViewId, "u".repeat(64))).toBe(true);
    expect(ok(decodePlanViewId, "u".repeat(65))).toBe(false);
    expect(ok(decodePlanViewId, 'bad"quote')).toBe(false);
    expect(ok(decodePlanViewId, "bad\\slash")).toBe(false);
    expect(ok(decodePlanViewId, "bad space")).toBe(false);

    expect(ok(decodePlanThreadId, "r".repeat(PLAN_LIMITS.maxThreadIdBytes))).toBe(true);
    expect(ok(decodePlanThreadId, "r".repeat(PLAN_LIMITS.maxThreadIdBytes + 1))).toBe(false);
    expect(ok(decodePlanThreadId, 'bad"quote')).toBe(false);
    expect(ok(decodePlanThreadId, "bad\\slash")).toBe(false);
  });

  it("decodes real IdAllocator delegated thread IDs up to 256-char 3-byte UTF-8 across PlanView, PlanToolInput, and ResolveDecisionResponse", () => {
    const planId = `plan_${"a".repeat(35)}`;
    const nodeId = "n".repeat(48);
    const attemptId = `la_${"b".repeat(37)}`;
    const cases = [
      {
        label: "max-plan-local",
        commandId: CommandId.make(
          delegateRequestKey(
            planDelegateNamespace(planId, nodeId),
            `plan:${planId}:${nodeId}:${attemptId}`,
            false,
          ),
        ),
        minLen: 300,
      },
      {
        label: "max-plan-remote",
        commandId: CommandId.make(
          delegateRequestKey(
            planDelegateNamespace(planId, nodeId),
            `plan:${planId}:${nodeId}:${attemptId}`,
            true,
          ),
        ),
        minLen: 300,
      },
      {
        label: "unicode-40-char-clientRequestId",
        commandId: CommandId.make(delegateRequestKey("thread-parent-01", "あ".repeat(40), false)),
        minLen: 650,
      },
      {
        label: "unicode-256-char-clientRequestId",
        commandId: CommandId.make(delegateRequestKey("thread-parent-01", "あ".repeat(256), false)),
        minLen: 3900,
      },
    ] as const;

    for (const c of cases) {
      const threadId = derive.delegatedTaskThread({ commandId: c.commandId });
      expect(threadId.length).toBeGreaterThan(c.minLen);
      expect(threadId.length).toBeLessThanOrEqual(PLAN_LIMITS.maxThreadIdBytes);

      const base = buildWorstCasePlanView("x");
      const view = decodePlanView({
        ...base,
        plan: { ...base.plan!, rootThreadId: threadId },
        nodes: [{ ...base.nodes[0]!, threadId, taskId: "task:0123456789abcdef" }],
      });
      expect(view.plan?.rootThreadId).toBe(threadId);
      expect(view.nodes[0]?.threadId).toBe(threadId);
      expect(view.nodes[0]?.taskId).toBe("task:0123456789abcdef");

      const manualBind = decodePlanToolInput({
        action: "plan_update_node",
        planId,
        nodeId,
        status: "running",
        threadId,
        baseRef: "HEAD",
      });
      expect(manualBind._tag).toBe("Success");

      const resolved = decodeResolveDecisionResponse({
        version: 1,
        planRevision: 2,
        decision: base.decisions[0]!,
        newlyReady: [],
        notified: [threadId],
      });
      expect(resolved._tag).toBe("Success");
    }
  });

  it("decodes direct-done and reviewer-slot tool input and rejects malformed values", () => {
    const sha = "a".repeat(40);
    const node = { nodeId: "n1", title: "t", kind: "review" as const };
    const input = (extra: Record<string, unknown>) => ({
      action: "plan_init",
      title: "p",
      nodes: [{ ...node, ...extra }],
    });
    expect(decodePlanToolInput(input({ status: "done", attestedSha: sha }))._tag).toBe("Success");
    expect(decodePlanToolInput(input({ status: "pending", reviewSlot: "rev-a" }))._tag).toBe(
      "Success",
    );
    expect(decodePlanToolInput(input({ status: "running" }))._tag).toBe("Failure");
    expect(decodePlanToolInput(input({ status: "failed" }))._tag).toBe("Failure");
    expect(decodePlanToolInput(input({ attestedSha: "xyz" }))._tag).toBe("Failure");
    expect(decodePlanToolInput(input({ reviewSlot: "Rev A" }))._tag).toBe("Failure");
    expect(decodePlanToolInput(input({ reviewSlot: "a".repeat(49) }))._tag).toBe("Failure");
    expect(decodePlanToolInput(input({ reviewSlot: "" }))._tag).toBe("Failure");

    const update = (extra: Record<string, unknown>) => ({
      action: "plan_update_node",
      nodeId: "n1",
      ...extra,
    });
    expect(decodePlanToolInput(update({ status: "done", attestedSha: sha }))._tag).toBe("Success");
    expect(decodePlanToolInput(update({ reviewSlot: "rev-a" }))._tag).toBe("Success");
    expect(decodePlanToolInput(update({ attestedSha: "A".repeat(40) }))._tag).toBe("Failure");
  });

  it("decodes a v9-shaped node view without the new optional keys", () => {
    const base = buildWorstCasePlanView("x");
    const legacyNodes = base.nodes.map(
      ({
        doneVia: _a,
        attestedSha: _b,
        reviewSlot: _c,
        exclusiveResource: _e,
        reuseThreadId: _d,
        ...rest
      }) => rest,
    );
    const view = decodePlanView({ ...base, nodes: legacyNodes });
    expect(view.nodes[0]?.doneVia).toBeUndefined();
    expect(view.nodes[0]?.exclusiveResource).toBeUndefined();
    expect(view.nodes[0]?.reuseThreadId).toBeUndefined();
  });

  it("sums a reserved reuseThreadId into the thread-id budget but never doubles a bound row", () => {
    const base = buildWorstCasePlanView("x", "concentrated");
    const bound = base.nodes.findIndex((node) => node.threadId !== null);
    const free = base.nodes.findIndex((node) => node.threadId === null);
    const withNodes = (patch: (node: PlanNodeView, idx: number) => PlanNodeView) => ({
      ...base,
      nodes: base.nodes.map(patch),
    });

    const atBudget = decodePlanViewExit(base);
    expect(atBudget._tag).toBe("Success");

    const reservedOverBudget = withNodes((node, idx) =>
      idx === free ? { ...node, reuseThreadId: "z" } : node,
    );
    expect(decodePlanViewExit(reservedOverBudget)._tag).toBe("Failure");

    const boundRowEqual = withNodes((node, idx) =>
      idx === bound ? { ...node, reuseThreadId: node.threadId } : node,
    );
    expect(decodePlanViewExit(boundRowEqual)._tag).toBe("Failure");

    const boundRowOmitted = withNodes((node, idx) => {
      if (idx !== bound) return node;
      const { reuseThreadId: _omit, ...rest } = node;
      return rest;
    });
    expect(decodePlanViewExit(boundRowOmitted)._tag).toBe("Success");
  });

  it("enforces ResolveDecisionRequest decode vs 422 semantic boundary", () => {
    expect(
      decodeResolveDecisionRequest({
        expectedRevision: 1,
        answer: { kind: "option", optionId: "opt-1", note: "looks good" },
        deferLinkedFindings: true,
      })._tag,
    ).toBe("Success");

    expect(
      decodeResolveDecisionRequest({
        expectedRevision: 1,
        answer: { kind: "custom", text: "   " },
        deferLinkedFindings: false,
      })._tag,
    ).toBe("Success");

    expect(
      decodeResolveDecisionRequest({
        expectedRevision: 1,
        answer: { kind: "custom", text: "answer", note: "should trigger 422" },
        deferLinkedFindings: false,
      })._tag,
    ).toBe("Success");

    expect(
      decodeResolveDecisionRequest({
        expectedRevision: 1,
        answer: { kind: "custom", text: "" },
        deferLinkedFindings: false,
      })._tag,
    ).toBe("Failure");

    expect(
      decodeResolveDecisionRequest({
        expectedRevision: 1,
        answer: { kind: "bogus", text: "x" },
        deferLinkedFindings: false,
      })._tag,
    ).toBe("Failure");
  });

  it("extends OpsSection, HoldKind, HoldItem, OpsPartialResponse, and OrchErrorResponse", () => {
    expect(decodeOpsSection("plan")).toBe("plan");
    expect(decodeHoldKind("plan_decision")).toBe("plan_decision");

    const hold = decodeHoldItem({
      id: "decision:plan_1:D1",
      section: "waiting",
      kind: "plan_decision",
      title: "Ship Wave A?",
      detail: null,
      threadId: null,
      planDecisionId: "D1",
    });
    expect(hold.planDecisionId).toBe("D1");

    const partial = decodeOpsPartialResponse({
      version: 1,
      plan: emptyPlanView(),
    });
    expect(partial.plan?.plan).toBeNull();

    const stale = decodeOrchErrorResponse({
      error: "stale",
      message: "Plan changed.",
      currentPlanId: null,
      currentRevision: 4,
    });
    expect(stale.currentPlanId).toBeNull();

    const conflict = decodeOrchErrorResponse({
      error: "conflict",
      message: "Prerequisites incomplete.",
      reason: "prerequisites",
      prerequisites: [{ nodeId: "seam-1", status: "running" }],
    });
    expect(conflict.reason).toBe("prerequisites");
    expect(conflict.prerequisites).toEqual([{ nodeId: "seam-1", status: "running" }]);
  });
});

describe("planWire mixed-version decode", () => {
  const frozenV9PlanView = Schema.Struct({
    plan: Schema.NullOr(PlanHeader),
    nodes: Schema.Array(
      Schema.Struct({
        ...PlanNodeView.fields,
        ownedFiles: Schema.Array(Schema.String).check(Schema.isMaxLength(32)),
      }),
    ).check(Schema.isMaxLength(100)),
    edges: Schema.Array(PlanEdgeView).check(Schema.isMaxLength(256)),
    findings: Schema.Array(FindingView).check(Schema.isMaxLength(120)),
    decisions: Schema.Array(
      Schema.Struct({
        ...DecisionView.fields,
        prerequisites: Schema.Array(DecisionPrerequisite).check(Schema.isMaxLength(16)),
      }),
    ).check(Schema.isMaxLength(24)),
    gate: GateView,
    counts: PlanCounts,
  });
  const decodeFrozenV9 = Schema.decodeUnknownExit(frozenV9PlanView);

  const nodeTemplate = buildWorstCasePlanView("x", "spread").nodes[0]!;
  const decisionTemplate = buildWorstCasePlanView("x", "spread").decisions[0]!;
  const edgeAt = (idx: number): PlanEdgeView => ({
    nodeId: padId("n", idx % 100, 48),
    dependsOn: padId("n", (idx + 1) % 100, 48),
  });
  const viewWith = (shape: {
    readonly nodes?: number;
    readonly owned?: number;
    readonly edges?: number;
    readonly prerequisites?: number;
  }): PlanView => ({
    ...emptyPlanView(),
    nodes: Array.from({ length: shape.nodes ?? 1 }, (_, idx) => ({
      ...nodeTemplate,
      nodeId: padId("n", idx, 48),
      threadId: null,
      ownedFiles: Array.from({ length: shape.owned ?? 0 }, (__, o) => `src/f${o}.ts`),
    })),
    edges: Array.from({ length: shape.edges ?? 0 }, (_, idx) => edgeAt(idx)),
    decisions: [
      {
        ...decisionTemplate,
        prerequisites: Array.from({ length: shape.prerequisites ?? 0 }, (_, idx) => ({
          nodeId: padId("n", idx, 48),
          status: "done" as const,
        })),
      },
    ],
  });

  it("decodes views within the v9 caps on both the frozen v9 and the current decoder", () => {
    const view = viewWith({ nodes: 100, owned: 32, edges: 256, prerequisites: 16 });
    expect(decodeFrozenV9(view)._tag).toBe("Success");
    expect(decodePlanViewExit(view)._tag).toBe("Success");
  });

  it.each([
    ["257 edges", { edges: 257 }],
    ["33 owned patterns on one node", { owned: 33 }],
    ["101 nodes", { nodes: 101 }],
    ["17 decision prerequisites", { prerequisites: 17 }],
  ] as const)(
    "rejects %s on the frozen v9 decoder and accepts it on the current one",
    (_, shape) => {
      const view = viewWith(shape);
      expect(decodeFrozenV9(view)._tag).toBe("Failure");
      expect(decodePlanViewExit(view)._tag).toBe("Success");
    },
  );

  it("accepts every new cap exactly and rejects one over each", () => {
    const atCaps = viewWith({
      nodes: PLAN_LIMITS.maxNodes,
      owned: PLAN_LIMITS.maxOwnedFilesPerNode,
      edges: PLAN_LIMITS.maxEdges,
      prerequisites: PLAN_LIMITS.maxDependsOnPerNode,
    });
    expect(decodePlanViewExit(atCaps)._tag).toBe("Success");
    for (const over of [
      { nodes: PLAN_LIMITS.maxNodes + 1 },
      { owned: PLAN_LIMITS.maxOwnedFilesPerNode + 1 },
      { edges: PLAN_LIMITS.maxEdges + 1 },
      { prerequisites: PLAN_LIMITS.maxDependsOnPerNode + 1 },
    ]) {
      expect(decodePlanViewExit(viewWith(over))._tag).toBe("Failure");
    }
  });

  it("accepts and rejects plan_init input at the new node, dependency and owned-file caps", () => {
    const node = (extra: Record<string, unknown>) => ({
      nodeId: "n1",
      title: "t",
      kind: "lane",
      ...extra,
    });
    const ids = (n: number) => Array.from({ length: n }, (_, i) => `n${i}`);
    const files = (n: number) => Array.from({ length: n }, (_, i) => `src/f${i}.ts`);
    const init = (nodes: ReadonlyArray<unknown>) =>
      decodePlanToolInput({ action: "plan_init", title: "p", nodes });

    expect(init([node({ dependsOn: ids(64), ownedFiles: files(128) })])._tag).toBe("Success");
    expect(init([node({ dependsOn: ids(65) })])._tag).toBe("Failure");
    expect(init([node({ ownedFiles: files(129) })])._tag).toBe("Failure");
    expect(init(Array.from({ length: 250 }, (_, i) => node({ nodeId: `n${i}` })))._tag).toBe(
      "Success",
    );
    expect(init(Array.from({ length: 251 }, (_, i) => node({ nodeId: `n${i}` })))._tag).toBe(
      "Failure",
    );
    expect(
      decodePlanToolInput({ action: "plan_update_node", nodeId: "n1", dependsOn: ids(64) })._tag,
    ).toBe("Success");
    expect(
      decodePlanToolInput({ action: "plan_update_node", nodeId: "n1", dependsOn: ids(65) })._tag,
    ).toBe("Failure");
    expect(decodePlanToolInput({ action: "decision_add", gates: ids(64) })._tag).toBe("Success");
    expect(decodePlanToolInput({ action: "decision_add", gates: ids(65) })._tag).toBe("Failure");
  });

  it("excludes decision from plan_init and plan_add_node input schemas and enforces 64-interface caps", () => {
    const ifaces = (n: number) => Array.from({ length: n }, (_, i) => `Iface${i}`);
    for (const kind of ["seam", "lane", "build", "review"] as const) {
      expect(
        decodePlanToolInput({
          action: "plan_init",
          title: "p",
          nodes: [{ nodeId: "n1", title: "t", kind }],
        })._tag,
      ).toBe("Success");
      expect(
        decodePlanToolInput({ action: "plan_add_node", nodeId: "n1", title: "t", kind })._tag,
      ).toBe("Success");
    }
    expect(
      decodePlanToolInput({
        action: "plan_init",
        title: "p",
        nodes: [{ nodeId: "d1", title: "t", kind: "decision" }],
      })._tag,
    ).toBe("Failure");
    expect(
      decodePlanToolInput({
        action: "plan_add_node",
        nodeId: "d1",
        title: "t",
        kind: "decision",
      })._tag,
    ).toBe("Failure");

    expect(
      decodePlanToolInput({
        action: "plan_init",
        title: "p",
        nodes: [
          {
            nodeId: "n1",
            title: "t",
            kind: "lane",
            produces: ifaces(64),
            consumes: ifaces(64),
          },
        ],
      })._tag,
    ).toBe("Success");
    expect(
      decodePlanToolInput({
        action: "plan_init",
        title: "p",
        nodes: [{ nodeId: "n1", title: "t", kind: "lane", produces: ifaces(65) }],
      })._tag,
    ).toBe("Failure");
    expect(
      decodePlanToolInput({
        action: "plan_add_node",
        nodeId: "n1",
        title: "t",
        kind: "lane",
        produces: ifaces(64),
        consumes: ifaces(64),
      })._tag,
    ).toBe("Success");
    expect(
      decodePlanToolInput({
        action: "plan_add_node",
        nodeId: "n1",
        title: "t",
        kind: "lane",
        consumes: ifaces(65),
      })._tag,
    ).toBe("Failure");
  });

  it("enforces raised decision limits at exact boundaries and rejects +1", () => {
    expect({
      maxDecisionQuestion: PLAN_LIMITS.maxDecisionQuestion,
      maxDecisionOptionLabel: PLAN_LIMITS.maxDecisionOptionLabel,
      maxDecisionContext: PLAN_LIMITS.maxDecisionContext,
      maxPlanFullPageBytes: PLAN_LIMITS.maxPlanFullPageBytes,
    }).toEqual({
      maxDecisionQuestion: 800,
      maxDecisionOptionLabel: 120,
      maxDecisionContext: 1200,
      maxPlanFullPageBytes: 1536 * 1024,
    });

    const baseDecision = buildWorstCasePlanView("x", "spread").decisions[0]!;
    const qMax = "q".repeat(800);
    const lMax = "l".repeat(120);
    const cMax = "c".repeat(1200);

    expect(
      decodeDecisionViewExit({
        ...baseDecision,
        question: qMax,
        options: [{ id: "opt-1", label: lMax }],
        context: cMax,
      })._tag,
    ).toBe("Success");
    expect(decodeDecisionViewExit({ ...baseDecision, question: `${qMax}x` })._tag).toBe("Failure");
    expect(
      decodeDecisionViewExit({ ...baseDecision, options: [{ id: "opt-1", label: `${lMax}x` }] })
        ._tag,
    ).toBe("Failure");
    expect(decodeDecisionViewExit({ ...baseDecision, context: `${cMax}x` })._tag).toBe("Failure");

    const baseFullDecision = {
      decisionId: "D1",
      nodeId: "n1",
      question: qMax,
      options: [{ id: "opt-1", label: lMax }],
      status: "pending" as const,
      answer: null,
      context: cMax,
      supersedesDecisionId: "D2",
    };
    expect(decodePlanFullDecisionExit(baseFullDecision)._tag).toBe("Success");
    expect(decodePlanFullDecisionExit({ ...baseFullDecision, question: `${qMax}x` })._tag).toBe(
      "Failure",
    );
    expect(
      decodePlanFullDecisionExit({
        ...baseFullDecision,
        options: [{ id: "opt-1", label: `${lMax}x` }],
      })._tag,
    ).toBe("Failure");
    expect(decodePlanFullDecisionExit({ ...baseFullDecision, context: `${cMax}x` })._tag).toBe(
      "Failure",
    );

    const baseTool = {
      action: "decision_add",
      question: qMax,
      options: [{ id: "opt-1", label: lMax }],
      context: cMax,
      supersedesDecisionId: "D1",
    };
    expect(decodePlanToolInput(baseTool)._tag).toBe("Success");
    expect(decodePlanToolInput({ ...baseTool, question: `${qMax}x` })._tag).toBe("Failure");
    expect(
      decodePlanToolInput({ ...baseTool, options: [{ id: "opt-1", label: `${lMax}x` }] })._tag,
    ).toBe("Failure");
    expect(decodePlanToolInput({ ...baseTool, context: `${cMax}x` })._tag).toBe("Failure");
  });

  it("decodes DecisionView and PlanFullDecision with omitted, null, and populated context and supersedesDecisionId", () => {
    const baseDecision = buildWorstCasePlanView("x", "spread").decisions[0]!;
    const { context: _c, supersedesDecisionId: _s, ...legacyDecision } = baseDecision;

    const omittedView = decodeDecisionViewExit(legacyDecision);
    expect(omittedView._tag).toBe("Success");
    if (omittedView._tag === "Success") {
      expect(omittedView.value.context).toBeUndefined();
      expect(omittedView.value.supersedesDecisionId).toBeUndefined();
    }

    const nullView = decodeDecisionViewExit({
      ...legacyDecision,
      context: null,
      supersedesDecisionId: null,
    });
    expect(nullView._tag).toBe("Success");
    if (nullView._tag === "Success") {
      expect(nullView.value.context).toBeNull();
      expect(nullView.value.supersedesDecisionId).toBeNull();
    }

    const populatedView = decodeDecisionViewExit({
      ...legacyDecision,
      context: "Background context",
      supersedesDecisionId: "D42",
    });
    expect(populatedView._tag).toBe("Success");
    if (populatedView._tag === "Success") {
      expect(populatedView.value.context).toBe("Background context");
      expect(populatedView.value.supersedesDecisionId).toBe("D42");
    }

    expect(decodeDecisionViewExit({ ...legacyDecision, supersedesDecisionId: "D0" })._tag).toBe(
      "Failure",
    );

    const legacyFull = {
      decisionId: "D2",
      nodeId: "n1",
      question: "Proceed?",
      options: [{ id: "yes", label: "Yes" }],
      status: "pending" as const,
      answer: null,
    };
    const omittedFull = decodePlanFullDecisionExit(legacyFull);
    expect(omittedFull._tag).toBe("Success");
    if (omittedFull._tag === "Success") {
      expect(omittedFull.value.context).toBeUndefined();
      expect(omittedFull.value.supersedesDecisionId).toBeUndefined();
    }

    const nullFull = decodePlanFullDecisionExit({
      ...legacyFull,
      context: null,
      supersedesDecisionId: null,
    });
    expect(nullFull._tag).toBe("Success");
    if (nullFull._tag === "Success") {
      expect(nullFull.value.context).toBeNull();
      expect(nullFull.value.supersedesDecisionId).toBeNull();
    }

    const populatedFull = decodePlanFullDecisionExit({
      ...legacyFull,
      context: "Tradeoffs for D2",
      supersedesDecisionId: "D1",
    });
    expect(populatedFull._tag).toBe("Success");
    if (populatedFull._tag === "Success") {
      expect(populatedFull.value.context).toBe("Tradeoffs for D2");
      expect(populatedFull.value.supersedesDecisionId).toBe("D1");
    }

    expect(decodePlanFullDecisionExit({ ...legacyFull, supersedesDecisionId: "bad" })._tag).toBe(
      "Failure",
    );
  });

  it("validates PlanToolInput context and supersedesDecisionId fields", () => {
    expect(
      decodePlanToolInput({
        action: "decision_add",
        question: "Follow-up?",
        context: "",
        supersedesDecisionId: "D99999",
      })._tag,
    ).toBe("Success");
    expect(
      decodePlanToolInput({
        action: "decision_add",
        question: "Follow-up?",
        context: "c".repeat(PLAN_LIMITS.maxDecisionContext),
        supersedesDecisionId: "D1",
      })._tag,
    ).toBe("Success");
    expect(
      decodePlanToolInput({
        action: "decision_add",
        question: "Follow-up?",
        context: "c".repeat(PLAN_LIMITS.maxDecisionContext + 1),
      })._tag,
    ).toBe("Failure");
    expect(
      decodePlanToolInput({
        action: "decision_add",
        question: "Follow-up?",
        context: null,
      })._tag,
    ).toBe("Failure");
    for (const badId of ["D0", "D100000", "F1", "", "d1", null]) {
      expect(
        decodePlanToolInput({
          action: "decision_add",
          question: "Follow-up?",
          supersedesDecisionId: badId,
        })._tag,
      ).toBe("Failure");
    }
  });

  it("validates ResolveDecisionsBatchRequest and ResolveDecisionsBatchResponse", () => {
    const item = (idx: number, extra: Record<string, unknown> = {}) => ({
      decisionId: `D${idx}`,
      expectedRevision: idx,
      answer: { kind: "option", optionId: "opt-1" },
      ...extra,
    });

    const singleOmitted = decodeResolveDecisionsBatchRequest({ items: [item(1)] });
    expect(singleOmitted._tag).toBe("Success");
    if (singleOmitted._tag === "Success") {
      expect(singleOmitted.value.items[0]?.deferLinkedFindings).toBeUndefined();
    }

    expect(
      decodeResolveDecisionsBatchRequest({
        items: [
          item(1, { deferLinkedFindings: true }),
          item(2, {
            deferLinkedFindings: false,
            answer: { kind: "custom", text: "custom answer" },
          }),
        ],
      })._tag,
    ).toBe("Success");

    expect(
      decodeResolveDecisionsBatchRequest({
        items: Array.from({ length: PLAN_LIMITS.maxDecisions }, (_, i) => item(i + 1)),
      })._tag,
    ).toBe("Success");

    expect(decodeResolveDecisionsBatchRequest({ items: [] })._tag).toBe("Failure");
    expect(
      decodeResolveDecisionsBatchRequest({
        items: Array.from({ length: PLAN_LIMITS.maxDecisions + 1 }, (_, i) => item(i + 1)),
      })._tag,
    ).toBe("Failure");
    expect(
      decodeResolveDecisionsBatchRequest({
        items: [item(1), item(2), item(1)],
      })._tag,
    ).toBe("Failure");
    expect(
      decodeResolveDecisionsBatchRequest({
        items: [item(1, { deferLinkedFindings: "yes" })],
      })._tag,
    ).toBe("Failure");

    const responsePayload = {
      version: 1,
      planRevision: 7,
      resolvedDecisionIds: ["D1", "D2"],
      deferredFindingIds: ["F1"],
      newlyReady: ["seam-1"],
      notified: ["thread:root"],
      view: emptyPlanView(),
    };
    const decodedResponse = decodeResolveDecisionsBatchResponse(responsePayload);
    expect(decodedResponse._tag).toBe("Success");
    if (decodedResponse._tag === "Success") {
      expect(decodedResponse.value).toEqual(responsePayload);
    }

    expect(decodeResolveDecisionsBatchResponse({ ...responsePayload, version: 2 })._tag).toBe(
      "Failure",
    );
    expect(
      decodeResolveDecisionsBatchResponse({ ...responsePayload, resolvedDecisionIds: ["D0"] })._tag,
    ).toBe("Failure");
    expect(
      decodeResolveDecisionsBatchResponse({ ...responsePayload, deferredFindingIds: ["X1"] })._tag,
    ).toBe("Failure");
    expect(
      decodeResolveDecisionsBatchResponse({ ...responsePayload, newlyReady: ["Bad_Id"] })._tag,
    ).toBe("Failure");
  });

  it("validates optional nullable spec on NodeInput, PlanToolInput, and PlanFullNode without adding it to PlanNodeView", () => {
    expect(PLAN_LIMITS.maxNodeSpecStored).toBe(1000);
    expect("spec" in PlanNodeView.fields).toBe(false);

    const sMax = "s".repeat(PLAN_LIMITS.maxNodeSpecStored);
    const sOver = `${sMax}x`;

    const baseNodeInput = { nodeId: "n1", title: "Spec node", kind: "lane" as const };
    const nodeOmitted = decodeNodeInputExit(baseNodeInput);
    expect(nodeOmitted._tag).toBe("Success");
    if (nodeOmitted._tag === "Success") expect(nodeOmitted.value.spec).toBeUndefined();

    const nodeNull = decodeNodeInputExit({ ...baseNodeInput, spec: null });
    expect(nodeNull._tag).toBe("Success");
    if (nodeNull._tag === "Success") expect(nodeNull.value.spec).toBeNull();

    const nodeMax = decodeNodeInputExit({ ...baseNodeInput, spec: sMax });
    expect(nodeMax._tag).toBe("Success");
    if (nodeMax._tag === "Success") expect(nodeMax.value.spec).toBe(sMax);

    expect(decodeNodeInputExit({ ...baseNodeInput, spec: "" })._tag).toBe("Success");
    expect(decodeNodeInputExit({ ...baseNodeInput, spec: sOver })._tag).toBe("Failure");

    const baseToolUpdate = { action: "plan_update_node", nodeId: "n1" };
    const toolOmitted = decodePlanToolInput(baseToolUpdate);
    expect(toolOmitted._tag).toBe("Success");
    if (toolOmitted._tag === "Success") expect(toolOmitted.value.spec).toBeUndefined();

    const toolNull = decodePlanToolInput({ ...baseToolUpdate, spec: null });
    expect(toolNull._tag).toBe("Success");
    if (toolNull._tag === "Success") expect(toolNull.value.spec).toBeNull();

    const toolMax = decodePlanToolInput({ ...baseToolUpdate, spec: sMax });
    expect(toolMax._tag).toBe("Success");
    if (toolMax._tag === "Success") expect(toolMax.value.spec).toBe(sMax);

    expect(decodePlanToolInput({ ...baseToolUpdate, spec: sOver })._tag).toBe("Failure");
    expect(
      decodePlanToolInput({
        action: "plan_init",
        title: "p",
        nodes: [{ ...baseNodeInput, spec: sMax }],
      })._tag,
    ).toBe("Success");
    expect(
      decodePlanToolInput({
        action: "plan_init",
        title: "p",
        nodes: [{ ...baseNodeInput, spec: sOver }],
      })._tag,
    ).toBe("Failure");

    const baseFullNode = {
      nodeId: "n1",
      title: "Spec node",
      kind: "lane" as const,
      status: "pending" as const,
      dependsOn: [],
      ownedFiles: [],
      produces: [],
      consumes: [],
      allowEmpty: false,
      artifactPath: null,
      notes: null,
      doneVia: null,
      attestedSha: null,
      reviewSlot: null,
      exclusiveResource: null,
      sortKey: 0,
    };
    const fullOmitted = decodePlanFullNodeExit(baseFullNode);
    expect(fullOmitted._tag).toBe("Success");
    if (fullOmitted._tag === "Success") expect(fullOmitted.value.spec).toBeUndefined();

    const fullNull = decodePlanFullNodeExit({ ...baseFullNode, spec: null });
    expect(fullNull._tag).toBe("Success");
    if (fullNull._tag === "Success") expect(fullNull.value.spec).toBeNull();

    const fullMax = decodePlanFullNodeExit({ ...baseFullNode, spec: sMax });
    expect(fullMax._tag).toBe("Success");
    if (fullMax._tag === "Success") expect(fullMax.value.spec).toBe(sMax);

    expect(decodePlanFullNodeExit({ ...baseFullNode, spec: sOver })._tag).toBe("Failure");
  });

  it("validates PlanExclusiveResource, PlanMutateOp, and PlanToolResult extensions", () => {
    expect(PLAN_LIMITS.maxMutateOps).toBe(64);

    for (const valid of ["gpu", "gpu-0", "a.b_c:d-0", "r".repeat(48)]) {
      expect(decodePlanExclusiveResourceExit(valid)._tag).toBe("Success");
    }
    for (const invalid of ["", "GPU", "gpu 1", "gpu/0", "r".repeat(49), null]) {
      expect(decodePlanExclusiveResourceExit(invalid)._tag).toBe("Failure");
    }

    expect(
      decodeNodeInputExit({
        nodeId: "n1",
        title: "GPU lane",
        kind: "lane",
        exclusiveResource: "gpu-0",
      })._tag,
    ).toBe("Success");
    expect(
      decodeNodeInputExit({
        nodeId: "n1",
        title: "GPU lane",
        kind: "lane",
        exclusiveResource: "BAD",
      })._tag,
    ).toBe("Failure");

    expect(
      decodePlanToolInput({
        action: "plan_update_node",
        nodeId: "n1",
        exclusiveResource: "gpu",
      })._tag,
    ).toBe("Success");
    expect(
      decodePlanToolInput({
        action: "plan_update_node",
        nodeId: "n1",
        exclusiveResource: null,
      })._tag,
    ).toBe("Success");
    expect(
      decodePlanToolInput({
        action: "plan_update_node",
        nodeId: "n1",
        exclusiveResource: "Bad Resource",
      })._tag,
    ).toBe("Failure");

    const addOp = decodePlanMutateOpExit({
      op: "add",
      node: {
        nodeId: "p1",
        title: "P1",
        kind: "lane",
        dependsOn: ["seam-1"],
        ownedFiles: ["src/a.ts"],
        produces: ["IfaceA"],
        consumes: ["IfaceB"],
        allowEmpty: false,
        artifactPath: "out.md",
        notes: "note",
        spec: "spec",
        sortKey: 3,
        reviewSlot: "rev-a",
        exclusiveResource: "gpu",
      },
    });
    expect(addOp._tag).toBe("Success");
    expect(
      decodePlanMutateOpExit({
        op: "add",
        node: { nodeId: "d1", title: "D1", kind: "decision" },
      })._tag,
    ).toBe("Failure");

    const addWithStripped = decodePlanMutateOpExit({
      op: "add",
      node: {
        nodeId: "p1",
        title: "P1",
        kind: "lane",
        status: "done",
        attestedSha: "a".repeat(40),
      },
    });
    expect(addWithStripped._tag).toBe("Success");
    if (addWithStripped._tag === "Success" && addWithStripped.value.op === "add") {
      expect("status" in addWithStripped.value.node).toBe(false);
      expect("attestedSha" in addWithStripped.value.node).toBe(false);
    }

    expect(
      decodePlanMutateOpExit({
        op: "update",
        nodeId: "gate",
        title: "Gate",
        dependsOn: ["p1", "p2"],
        ownedFiles: ["src/g.ts"],
        produces: ["GateOut"],
        consumes: ["IfaceA"],
        allowEmpty: true,
        artifactPath: null,
        notes: null,
        spec: "updated spec",
        sortKey: 5,
        reviewSlot: null,
        exclusiveResource: "gpu",
      })._tag,
    ).toBe("Success");
    expect(
      decodePlanMutateOpExit({
        op: "update",
        nodeId: "gate",
        exclusiveResource: null,
      })._tag,
    ).toBe("Success");
    expect(
      decodePlanMutateOpExit({
        op: "update",
        nodeId: "gate",
        exclusiveResource: "INVALID",
      })._tag,
    ).toBe("Failure");
    expect(decodePlanMutateOpExit({ op: "remove", nodeId: "old-node" })._tag).toBe("Success");
    expect(decodePlanMutateOpExit({ op: "remove", nodeId: "Bad_Id" })._tag).toBe("Failure");

    const makeRemoveOps = (n: number) =>
      Array.from({ length: n }, (_, i) => ({ op: "remove" as const, nodeId: `n${i}` }));
    expect(
      decodePlanToolInput({
        action: "plan_mutate",
        expectedRevision: 3,
        ops: makeRemoveOps(1),
      })._tag,
    ).toBe("Success");
    expect(
      decodePlanToolInput({
        action: "plan_mutate",
        expectedRevision: 3,
        ops: makeRemoveOps(PLAN_LIMITS.maxMutateOps),
      })._tag,
    ).toBe("Success");
    expect(
      decodePlanToolInput({
        action: "plan_mutate",
        expectedRevision: 3,
        ops: [],
      })._tag,
    ).toBe("Failure");
    expect(
      decodePlanToolInput({
        action: "plan_mutate",
        expectedRevision: 3,
        ops: makeRemoveOps(PLAN_LIMITS.maxMutateOps + 1),
      })._tag,
    ).toBe("Failure");

    const sampleNode = buildWorstCasePlanView("x", "spread").nodes[0]!;
    expect(
      decodePlanToolResultExit({
        action: "plan_mutate",
        planId: "plan_1",
        planRevision: 4,
        nodes: [sampleNode],
        removedNodeIds: ["old-1"],
      })._tag,
    ).toBe("Success");
    expect(
      decodePlanToolResultExit({
        action: "plan_ready",
        planId: "plan_1",
        planRevision: 4,
        ready: [],
        held: [
          { nodeId: "p5", heldBy: "p4", reason: "resource", key: "gpu" },
          { nodeId: "rv-2", heldBy: "rv-1", reason: "slot", key: "code" },
          { nodeId: "lane-2", heldBy: "lane-1", reason: "files" },
        ],
      })._tag,
    ).toBe("Success");
    expect(
      decodePlanToolResultExit({
        action: "plan_ready",
        planId: "plan_1",
        held: [{ nodeId: "p5", heldBy: "p4", reason: "unknown" }],
      })._tag,
    ).toBe("Failure");
  });

  it("computes exclusiveHolds, findExclusiveHolder, and exclusiveHoldText consistently", () => {
    expect(exclusiveHolds({ kind: "lane" })).toEqual([]);
    expect(exclusiveHolds({ kind: "lane", reviewSlot: "rev-a", exclusiveResource: null })).toEqual(
      [],
    );
    expect(exclusiveHolds({ kind: "lane", reviewSlot: "rev-a", exclusiveResource: "gpu" })).toEqual(
      [{ kind: "resource", key: "gpu" }],
    );
    expect(
      exclusiveHolds({ kind: "review", reviewSlot: "rev-a", exclusiveResource: null }),
    ).toEqual([{ kind: "slot", key: "rev-a" }]);
    expect(
      exclusiveHolds({ kind: "review", reviewSlot: "rev-a", exclusiveResource: "gpu" }),
    ).toEqual([
      { kind: "slot", key: "rev-a" },
      { kind: "resource", key: "gpu" },
    ]);

    const slotHold: PlanExclusiveHold = { kind: "slot", key: "rev-a" };
    const resourceHold: PlanExclusiveHold = { kind: "resource", key: "gpu" };
    expect(exclusiveHoldText(slotHold)).toBe('review slot "rev-a"');
    expect(exclusiveHoldText(resourceHold)).toBe('resource "gpu"');

    const nodes = [
      {
        nodeId: "p1",
        status: "done",
        kind: "lane",
        reviewSlot: null,
        exclusiveResource: "gpu",
      },
      {
        nodeId: "p2",
        status: "running",
        kind: "build",
        reviewSlot: null,
        exclusiveResource: "gpu",
      },
      {
        nodeId: "p3",
        status: "pending",
        kind: "lane",
        reviewSlot: null,
        exclusiveResource: "gpu",
      },
      {
        nodeId: "p4",
        status: "pending",
        kind: "lane",
        reviewSlot: null,
        exclusiveResource: "db",
      },
      {
        nodeId: "rv-1",
        status: "running",
        kind: "review",
        reviewSlot: "code",
        exclusiveResource: null,
      },
      {
        nodeId: "rv-2",
        status: "pending",
        kind: "review",
        reviewSlot: "code",
        exclusiveResource: "gpu",
      },
      {
        nodeId: "plain",
        status: "pending",
        kind: "lane",
        reviewSlot: null,
        exclusiveResource: null,
      },
    ];

    expect(findExclusiveHolder(nodes, nodes[6]!)).toBeNull();
    expect(findExclusiveHolder(nodes, nodes[3]!)).toBeNull();
    // Self is never returned as its own holder.
    expect(findExclusiveHolder(nodes, nodes[1]!)).toBeNull();
    expect(findExclusiveHolder(nodes, nodes[2]!)).toEqual({
      hold: { kind: "resource", key: "gpu" },
      holder: nodes[1],
    });
    // First running node in list order holding any of rv-2's holds is p2 (resource "gpu").
    expect(findExclusiveHolder(nodes, nodes[5]!)).toEqual({
      hold: { kind: "resource", key: "gpu" },
      holder: nodes[1],
    });
    // Without p2 running, rv-2 is held by rv-1 on review slot "code".
    expect(
      findExclusiveHolder(
        nodes.map((n) => (n.nodeId === "p2" ? { ...n, status: "done" } : n)),
        nodes[5]!,
      ),
    ).toEqual({
      hold: { kind: "slot", key: "code" },
      holder: nodes[4],
    });
    // A non-running node holding a resource does not block another node.
    expect(
      findExclusiveHolder(
        nodes.map((n) => (n.nodeId === "p2" ? { ...n, status: "failed" } : n)),
        nodes[2]!,
      ),
    ).toBeNull();
  });
});
