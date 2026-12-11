/* oxlint-disable t3code/no-untranslated-copy -- fork copy stays English; GT catalogs are upstream-owned */
import { useAtomSet, useAtomValue } from "@effect/atom-react";
import { scopeThreadRef } from "@t3tools/client-runtime/environment";
import { threadKey } from "@t3tools/client-runtime/state/entities";
import {
  AuthOrchestrationOperateScope,
  AuthRelayConfigureScope,
  type ScopedThreadRef,
  type ThreadId,
} from "@t3tools/contracts";
import {
  AlertTriangleIcon,
  Columns2Icon,
  DiffIcon,
  Maximize2Icon,
  Minimize2Icon,
  NetworkIcon,
  Rows2Icon,
  Settings2Icon,
  SquareIcon,
  TerminalIcon,
} from "lucide-react";
import {
  type CSSProperties,
  type KeyboardEvent as ReactKeyboardEvent,
  type PointerEvent,
  useEffect,
  useRef,
  useState,
} from "react";

import { Badge } from "~/components/ui/badge";
import { Button } from "~/components/ui/button";
import { Input } from "~/components/ui/input";
import { SharedTooltipTrigger } from "~/components/ui/shared-tooltip";
import { Sheet, SheetHeader, SheetPopup, SheetTitle } from "~/components/ui/sheet";
import { SidebarInset } from "~/components/ui/sidebar";
import { toastManager } from "~/components/ui/toast";
import { Switch } from "~/components/ui/switch";
import { type ToolCallDiffTarget, useDiffPanelStore } from "~/diffPanelStore";
import { useStableCallback } from "~/hooks/useStableCallback";
import { isEditableFocused } from "~/lib/editableFocus";
import { observeResize } from "~/lib/observeResize";
import { cn, randomUUID } from "~/lib/utils";
import { useQuietThreadShell } from "~/state/entities";
import { useEnvironmentScope } from "~/state/session";
import { COLLAPSED_SIDEBAR_TITLEBAR_INSET_CLASS } from "~/workspaceTitlebar";
import { AChatTab } from "../achat/AChatTab";
import { BindingDialog } from "../achat/BindingDialog";
import { useFrontsBadgeCount } from "../fronts/FrontsDrawer";
import { frontsLiveAtomFamily } from "../fronts/liveAtom";
import { useScriptRunsSummary } from "../workflows/ScriptRunsPanel";
import {
  opsAchatAtom,
  opsFlagsAtom,
  opsHoldsAtom,
  opsModeAtom,
  opsPromotionAtom,
  opsRolesAtom,
  opsSummaryAtom,
  opsTodosAtom,
  opsTreeAtom,
  rootEntryAtomFamily,
  saveModeOnceAtom,
  stopAllNow,
} from "./clientAtoms";
import {
  chatPanesOf,
  clampSplitterRatio,
  DECK_MOBILE_MAX_WIDTH,
  DECK_WIDE_PORTRAIT_WIDTH,
  type DeckOrientationMode,
  type DeckPrefs,
  isActiveTreeNode,
  OPS_PANE_TABS,
  type OpsPaneTab,
  pinLatest,
  readDeckPrefs,
  resolveDeckOrientation,
  selectDeckPanes,
  splitterBounds,
  takeDiffHandoff,
  withUntrackedMembers,
  writeDeckPrefs,
} from "./deckState";
import { EmbeddedPaneChat } from "./EmbeddedPaneChat";
import { planBadgeCount, todosBadgeCount } from "./holds";
import { OpsStage } from "./OpsStage";
import { OrchestrationAccent } from "./OrchestrationAccent";
import { needsOwnerInput } from "./questionsLogic";
import { formatTokens } from "./tree";
import type { FlagView, Mode, TreeNode } from "./wire";
import { WorkspaceDiffDrawer, WorkspaceTerminalDrawer } from "./WorkspaceDrawers";

const SPLITTER_STEP = 0.05;

// Module-level fallbacks keep `tree` and `openFlags` identity-stable, so the compiler can cache what derives from them.
const NO_TREE: ReadonlyArray<TreeNode> = [];
const NO_FLAGS: ReadonlyArray<FlagView> = [];

const NEXT_ORIENTATION: Record<DeckOrientationMode, DeckOrientationMode> = {
  auto: "horizontal",
  horizontal: "vertical",
  vertical: "auto",
};

const ORIENTATION_LABEL: Record<DeckOrientationMode, string> = {
  auto: "Layout: Auto (click for Horizontal)",
  horizontal: "Layout: Horizontal (click for Vertical)",
  vertical: "Layout: Vertical (click for Auto)",
};

const MAX_DEPTH = { min: 1, max: 4 } as const;
const MAX_ACTIVE = { min: 1, max: 64 } as const;
const QUIET_MINUTES = { min: 5, max: 30 } as const;

const inRange = (value: number, range: { readonly min: number; readonly max: number }) =>
  Number.isInteger(value) && value >= range.min && value <= range.max;

const minutesOf = (mode: Mode) => Math.round(mode.quietAfterMs / 60_000);

/** The sort runs once per tree, prefs or focus change; the workspace body re-runs on every resize and tick. */
function useDeckSelection(
  tree: ReadonlyArray<TreeNode>,
  root: ScopedThreadRef,
  prefs: DeckPrefs,
  focusedPaneId: string | null,
) {
  const focusedShell = useQuietThreadShell(
    focusedPaneId === null ? null : scopeThreadRef(root.environmentId, focusedPaneId as ThreadId),
  );
  const deckTree = withUntrackedMembers(
    tree,
    root.threadId,
    [focusedPaneId, ...prefs.pinnedIds],
    (threadId) => (threadId === focusedPaneId ? focusedShell?.title : undefined) ?? "Agent",
  );
  return selectDeckPanes(deckTree, root.threadId, prefs, focusedPaneId);
}

type ActiveDrawer =
  | { readonly kind: "settings" }
  | { readonly kind: "diff"; readonly threadRef: ScopedThreadRef }
  | {
      readonly kind: "shell";
      readonly threadRef: ScopedThreadRef;
      readonly command: string | null;
      readonly nonce: number;
    }
  | null;

export function OrchestratorWorkspace({
  shown,
  root,
  initialFocusThreadId,
  background,
}: {
  readonly shown: ScopedThreadRef;
  readonly root: ScopedThreadRef;
  readonly initialFocusThreadId: string | null;
  readonly background: boolean;
}) {
  const [prefs, setPrefsState] = useState<DeckPrefs>(() => {
    const stored = readDeckPrefs(root.threadId);
    return initialFocusThreadId !== null ? { ...stored, opsTab: "tree" } : stored;
  });
  const [focusedPaneId, setFocusedPaneId] = useState<string | null>(initialFocusThreadId);
  const [seenFocusThreadId, setSeenFocusThreadId] = useState(initialFocusThreadId);
  const [treeChatOpen, setTreeChatOpen] = useState(initialFocusThreadId !== null);
  const [opsExpanded, setOpsExpanded] = useState(false);
  const [coordExpanded, setCoordExpanded] = useState(false);
  const [activeDrawer, setActiveDrawer] = useState<ActiveDrawer>(null);
  const [mobileView, setMobileView] = useState<"coord" | "ops">(
    initialFocusThreadId !== null ? "ops" : "coord",
  );
  const [size, setSize] = useState({ width: 1600, height: 960 });
  const [stageSize, setStageSize] = useState({ width: 1300, height: 960 });
  const [dragging, setDragging] = useState(false);
  const stageRef = useRef<HTMLDivElement | null>(null);
  const drawerNonce = useRef(0);
  const coordRef = useRef<HTMLElement | null>(null);
  const focusCoordOnMount = useRef(false);

  if (seenFocusThreadId !== initialFocusThreadId) {
    setSeenFocusThreadId(initialFocusThreadId);
    setFocusedPaneId(initialFocusThreadId);
    if (initialFocusThreadId !== null) {
      setPrefsState((current) => ({ ...current, opsTab: "tree" }));
      setTreeChatOpen(true);
      setCoordExpanded(false);
      setMobileView("ops");
    }
  }

  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- consumes a one-shot diff request, kept in module state, left by a member navigation that remounted this workspace
  useEffect(() => {
    // oxlint-disable-next-line react/set-state-in-effect -- the request lives outside React, so render cannot read it purely
    if (takeDiffHandoff(threadKey(shown))) setActiveDrawer({ kind: "diff", threadRef: shown });
  }, [shown]);

  const attachBody = useStableCallback((node: HTMLDivElement | null) => {
    if (node === null) return undefined;
    const measure = () =>
      setSize((prev) =>
        prev.width === node.clientWidth && prev.height === node.clientHeight
          ? prev
          : { width: node.clientWidth, height: node.clientHeight },
      );
    measure();
    return observeResize(node, measure);
  });

  const attachCoord = useStableCallback((node: HTMLElement | null) => {
    coordRef.current = node;
    if (node !== null && focusCoordOnMount.current) {
      focusCoordOnMount.current = false;
      node.focus();
    }
    return undefined;
  });

  const attachStage = useStableCallback((node: HTMLDivElement | null) => {
    stageRef.current = node;
    if (node === null) return undefined;
    const measure = () =>
      setStageSize((prev) =>
        prev.width === node.clientWidth && prev.height === node.clientHeight
          ? prev
          : { width: node.clientWidth, height: node.clientHeight },
      );
    measure();
    return observeResize(node, measure);
  });

  const updatePrefs = useStableCallback((next: DeckPrefs) => {
    setPrefsState(next);
    writeDeckPrefs(root.threadId, next);
  });

  const selectOpsTab = useStableCallback((tab: OpsPaneTab) => {
    setCoordExpanded(false);
    if (tab === "tree") {
      setTreeChatOpen(false);
      setFocusedPaneId(null);
    }
    updatePrefs({ ...prefs, opsTab: tab });
    if (size.width <= DECK_MOBILE_MAX_WIDTH) setMobileView("ops");
  });

  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- workspace stage and escape shortcuts held while mounted
  useEffect(() => {
    if (background) return undefined;
    const onKeyDown = (event: KeyboardEvent) => {
      if (event.defaultPrevented || event.repeat || event.isComposing || event.keyCode === 229) {
        return;
      }
      if (event.key === "Escape") {
        setActiveDrawer(null);
        setFocusedPaneId(null);
        setOpsExpanded(false);
        setCoordExpanded(false);
        return;
      }
      if (isEditableFocused(event.target)) return;
      if ((event.metaKey || event.ctrlKey) && event.shiftKey && !event.altKey) {
        if (event.key.toLowerCase() === "y") {
          event.preventDefault();
          selectOpsTab("todos");
        }
        return;
      }
      if ((event.metaKey || event.ctrlKey) && !event.shiftKey && !event.altKey) {
        const index = Number(event.key) - 1;
        const targetTab = OPS_PANE_TABS[index];
        if (targetTab !== undefined) {
          event.preventDefault();
          selectOpsTab(targetTab);
        }
      }
    };
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, [background, selectOpsTab]);

  const viewerKey = threadKey(root);
  const treeList = useAtomValue(opsTreeAtom(viewerKey));
  const holds = useAtomValue(opsHoldsAtom(viewerKey));
  const flags = useAtomValue(opsFlagsAtom(viewerKey));
  const todos = useAtomValue(opsTodosAtom(viewerKey));
  const roles = useAtomValue(opsRolesAtom(viewerKey));

  const entry = useAtomValue(rootEntryAtomFamily(root.threadId));
  const rootShell = useQuietThreadShell(root);
  const live = useAtomValue(frontsLiveAtomFamily(threadKey(root)));
  const todoFallback = useFrontsBadgeCount(root, live);
  const scripts = useScriptRunsSummary(root);

  const tree = treeList ?? NO_TREE;
  const selection = useDeckSelection(tree, root, prefs, focusedPaneId);
  const pinnedSet = new Set(prefs.pinnedIds);
  const chatPanes = chatPanesOf(selection);

  const rootNode = tree.find((node) => node.threadId === root.threadId);
  const decisionCount = planBadgeCount(holds);
  const openFlags = flags ?? NO_FLAGS;
  const waitingInput = tree.filter(needsOwnerInput);
  const attentionCount = decisionCount + waitingInput.length + openFlags.length;
  const cooldownCount = roles?.cooldowns.length ?? 0;

  const tabCounts: Record<OpsPaneTab, number> = {
    tree: selection.activeCount,
    plan: decisionCount,
    todos: todos === undefined ? todoFallback : todosBadgeCount(todos, openFlags, root.threadId),
    scripts: scripts.running,
    usage: cooldownCount,
  };

  const orientation = resolveDeckOrientation(prefs.orientation, size.width, size.height);
  const portrait = orientation === "vertical";
  const isMobile = size.width > 0 && size.width <= DECK_MOBILE_MAX_WIDTH;
  const opsMaximized = opsExpanded && !isMobile;
  const coordMaximized = coordExpanded && !isMobile;

  const openAgent = (threadId: string) => {
    setCoordExpanded(false);
    setFocusedPaneId(threadId);
    setTreeChatOpen(true);
    updatePrefs({
      ...prefs,
      opsTab: "tree",
      dismissedIds: prefs.dismissedIds.filter((id) => id !== threadId),
    });
    setActiveDrawer(null);
    if (isMobile) setMobileView("ops");
  };

  const addSplitAgent = (threadId: string) => {
    setCoordExpanded(false);
    setFocusedPaneId(null);
    setTreeChatOpen(true);
    updatePrefs({
      ...prefs,
      opsTab: "tree",
      pinnedIds: pinLatest(prefs.pinnedIds, threadId),
      dismissedIds: prefs.dismissedIds.filter((id) => id !== threadId),
    });
    setActiveDrawer(null);
    if (isMobile) setMobileView("ops");
  };

  const openPanes = () => {
    setFocusedPaneId(null);
    setTreeChatOpen(true);
  };

  const backToTree = () => {
    setFocusedPaneId(null);
    setTreeChatOpen(false);
  };

  const openCoordinator = () => {
    setOpsExpanded(false);
    setCoordExpanded(false);
    if (isMobile) setMobileView("coord");
    if (coordRef.current === null) focusCoordOnMount.current = true;
    else coordRef.current.focus();
  };

  const togglePin = (threadId: string) => {
    const nextPinned = pinnedSet.has(threadId)
      ? prefs.pinnedIds.filter((id) => id !== threadId)
      : pinLatest(prefs.pinnedIds, threadId);
    updatePrefs({
      ...prefs,
      pinnedIds: nextPinned,
      dismissedIds: prefs.dismissedIds.filter((id) => id !== threadId),
    });
  };

  // A primitive keeps `dismissPane` stable across tree updates, which rebuild `chatPanes`; pane ids are unique.
  const soleChatPaneId =
    chatPanes.length === 0 ? "" : chatPanes.length === 1 ? chatPanes[0]!.threadId : null;
  const dismissPane = (threadId: string) => {
    if (focusedPaneId === threadId) setFocusedPaneId(null);
    if (soleChatPaneId === "" || soleChatPaneId === threadId) setTreeChatOpen(false);
    updatePrefs({
      ...prefs,
      pinnedIds: prefs.pinnedIds.filter((id) => id !== threadId),
      dismissedIds: prefs.dismissedIds.includes(threadId)
        ? prefs.dismissedIds
        : [...prefs.dismissedIds, threadId],
    });
  };

  const openThreadInStage = (threadId: string) => {
    openAgent(threadId);
  };

  const openToolDiff = (target: ToolCallDiffTarget, threadRef: ScopedThreadRef) => {
    useDiffPanelStore.getState().selectToolCall(threadRef, target);
    setActiveDrawer({ kind: "diff", threadRef });
  };
  const runShellCommand = (command: string, threadRef: ScopedThreadRef) =>
    setActiveDrawer({ kind: "shell", threadRef, command, nonce: ++drawerNonce.current });
  const openUtilityDrawer = (threadRef: ScopedThreadRef, kind: "diff" | "shell") =>
    setActiveDrawer(
      kind === "diff"
        ? { kind, threadRef }
        : { kind, threadRef, command: null, nonce: ++drawerNonce.current },
    );

  const onSplitterDown = (event: PointerEvent<HTMLDivElement>) => {
    event.currentTarget.setPointerCapture(event.pointerId);
    setDragging(true);
  };

  const bounds = splitterBounds(orientation, stageSize);
  const splitterRatio = clampSplitterRatio(
    portrait ? prefs.coordHeightRatio : prefs.opsRatio,
    bounds,
  );

  const saveSplitterRatio = (next: number) => {
    const ratio = Number(clampSplitterRatio(next, bounds).toFixed(3));
    updatePrefs(portrait ? { ...prefs, coordHeightRatio: ratio } : { ...prefs, opsRatio: ratio });
  };

  const onSplitterKeyDown = (event: ReactKeyboardEvent<HTMLDivElement>) => {
    const grow = portrait ? "ArrowUp" : "ArrowLeft";
    const shrink = portrait ? "ArrowDown" : "ArrowRight";
    const next =
      event.key === grow
        ? splitterRatio + SPLITTER_STEP
        : event.key === shrink
          ? splitterRatio - SPLITTER_STEP
          : event.key === "Home"
            ? bounds.min
            : event.key === "End"
              ? bounds.max
              : null;
    if (next === null) return;
    event.preventDefault();
    saveSplitterRatio(next);
  };

  const onSplitterMove = (event: PointerEvent<HTMLDivElement>) => {
    if (!event.currentTarget.hasPointerCapture(event.pointerId) || stageRef.current === null) {
      return;
    }
    const rect = stageRef.current.getBoundingClientRect();
    const measured = splitterBounds(orientation, rect);
    const pointerRatio = portrait
      ? (rect.bottom - event.clientY) / Math.max(1, rect.height)
      : (rect.right - event.clientX) / Math.max(1, rect.width);
    const ratio = Number(clampSplitterRatio(pointerRatio, measured).toFixed(3));
    updatePrefs(portrait ? { ...prefs, coordHeightRatio: ratio } : { ...prefs, opsRatio: ratio });
  };

  const onSplitterUp = () => setDragging(false);

  const openDecisions = (holds?.waiting ?? []).filter((item) => item.kind === "plan_decision");
  const firstDecision = openDecisions[0];
  const firstInput = waitingInput[0];
  const firstFlag = openFlags[0];

  const showCoord = !opsMaximized && (!isMobile || mobileView === "coord");
  const showOps = !coordMaximized && (!isMobile || mobileView === "ops");

  const switchMobileView = (view: "coord" | "ops") => {
    setOpsExpanded(false);
    setCoordExpanded(false);
    setMobileView(view);
  };

  const opsStyle: CSSProperties | undefined =
    opsMaximized || isMobile
      ? { flex: "1 1 auto", width: "100%", height: "100%" }
      : portrait
        ? { flex: "1 1 0%", minHeight: `${bounds.opsMinPx}px`, width: "100%" }
        : { width: `${(splitterRatio * 100).toFixed(2)}%` };

  const coordStyle: CSSProperties | undefined =
    coordMaximized || isMobile
      ? { flex: "1 1 auto", width: "100%", height: "100%" }
      : portrait
        ? {
            height: `${(splitterRatio * 100).toFixed(2)}%`,
            width: "100%",
          }
        : { flex: "1 1 0%", minWidth: `${bounds.coordMinPx}px` };

  return (
    <SidebarInset
      className="h-svh min-h-0 overflow-hidden overscroll-y-none md:h-dvh"
      inert={background}
    >
      <OrchestrationAccent />
      <div
        data-umcode-orch-workspace="root"
        data-umcode-deck-orientation={orientation}
        className="flex h-full min-h-0 flex-1 flex-col overflow-hidden bg-background text-foreground"
      >
        <header
          className={cn(
            "drag-region flex h-[var(--workspace-topbar-height)] min-h-[var(--workspace-topbar-height)] shrink-0 items-center gap-3 border-b border-border/70 bg-background pl-(--workspace-gutter-start) pr-(--workspace-gutter-end) wco:pr-(--workspace-native-controls-inset)",
            COLLAPSED_SIDEBAR_TITLEBAR_INSET_CLASS,
          )}
        >
          <div className="flex min-w-0 flex-1 items-center gap-2 overflow-hidden [-webkit-app-region:no-drag]">
            <NetworkIcon
              aria-hidden
              className="size-4 shrink-0"
              style={{ color: "var(--umcode-orch-accent)" }}
            />
            <span className="truncate font-medium text-sm">
              {rootShell?.title ?? rootNode?.title ?? "Orchestrator Workspace"}
            </span>
          </div>

          <div className="hidden shrink-0 items-center gap-1 rounded-lg border border-border/70 bg-secondary/25 px-1.5 py-1 text-2xs font-mono tabular-nums lg:flex [-webkit-app-region:no-drag]">
            <button
              type="button"
              onClick={() => selectOpsTab("tree")}
              className="inline-flex items-center gap-1.5 rounded px-2 py-0.5 text-muted-foreground transition-colors hover:bg-secondary hover:text-foreground"
            >
              <span
                className={cn(
                  "size-1.5 rounded-full",
                  selection.activeCount > 0 ? "bg-success" : "bg-muted-foreground/50",
                )}
              />
              <span>
                {selection.activeCount > 0
                  ? `${selection.activeCount} live`
                  : `${selection.sortedMembers.length} runs`}
              </span>
            </button>

            <span aria-hidden className="text-border">
              /
            </span>

            <button
              type="button"
              onClick={() => selectOpsTab("plan")}
              className="inline-flex items-center gap-1 rounded px-2 py-0.5 text-muted-foreground transition-colors hover:bg-secondary hover:text-foreground"
            >
              <span>Plan</span>
              {decisionCount > 0 ? (
                <span className="text-warning">· {decisionCount} hold</span>
              ) : null}
            </button>

            <span aria-hidden className="text-border">
              /
            </span>

            <button
              type="button"
              onClick={() => selectOpsTab("todos")}
              className="rounded px-2 py-0.5 text-muted-foreground transition-colors hover:bg-secondary hover:text-foreground"
            >
              {tabCounts.todos} todos
            </button>

            <span aria-hidden className="text-border">
              /
            </span>

            <button
              type="button"
              onClick={() => selectOpsTab("usage")}
              className="inline-flex items-center gap-1 rounded px-2 py-0.5 text-muted-foreground transition-colors hover:bg-secondary hover:text-foreground"
            >
              <span>{rootNode === undefined ? "Usage" : formatTokens(rootNode.tokens)}</span>
              {cooldownCount > 0 ? (
                <span className="text-warning">· {cooldownCount} cd</span>
              ) : null}
            </button>
          </div>

          <div className="flex min-w-0 flex-1 items-center justify-end gap-1.5 [-webkit-app-region:no-drag]">
            {entry === undefined ? null : (
              <span className="hidden font-mono text-2xs text-muted-foreground xl:inline">
                d{entry.maxDepth} · max {entry.maxActive}
              </span>
            )}

            <PromotionStopping viewerKey={viewerKey} />

            <StopAllButton root={root} viewerKey={viewerKey} />

            {attentionCount > 0 ? (
              <Button
                size="xs"
                variant="outline"
                onClick={() => selectOpsTab(decisionCount > 0 ? "plan" : "todos")}
              >
                <AlertTriangleIcon className="size-3.5 text-warning" />
                <span>
                  {attentionCount} {attentionCount === 1 ? "hold" : "holds"}
                </span>
              </Button>
            ) : null}

            {isMobile ? (
              <div className="flex items-center gap-0.5 rounded-md border border-border/70 p-0.5">
                <button
                  type="button"
                  onClick={() => switchMobileView("coord")}
                  className={cn(
                    "rounded px-2 py-0.5 text-2xs font-medium",
                    mobileView === "coord"
                      ? "bg-secondary text-foreground"
                      : "text-muted-foreground",
                  )}
                >
                  Coord
                </button>
                <button
                  type="button"
                  onClick={() => switchMobileView("ops")}
                  className={cn(
                    "rounded px-2 py-0.5 text-2xs font-medium",
                    mobileView === "ops" ? "bg-secondary text-foreground" : "text-muted-foreground",
                  )}
                >
                  Ops
                </button>
              </div>
            ) : (
              <SharedTooltipTrigger
                render={
                  <Button
                    size="icon-xs"
                    variant="ghost"
                    aria-label={ORIENTATION_LABEL[prefs.orientation]}
                    onClick={() =>
                      updatePrefs({
                        ...prefs,
                        orientation: NEXT_ORIENTATION[prefs.orientation],
                      })
                    }
                  />
                }
                side="bottom"
                label={ORIENTATION_LABEL[prefs.orientation]}
              >
                {portrait ? (
                  <Rows2Icon className="size-3.5" />
                ) : (
                  <Columns2Icon className="size-3.5" />
                )}
              </SharedTooltipTrigger>
            )}

            <Button
              size="icon-xs"
              variant={activeDrawer?.kind === "settings" ? "secondary" : "ghost"}
              aria-label="Orchestrator settings"
              onClick={() =>
                setActiveDrawer((current) =>
                  current?.kind === "settings" ? null : { kind: "settings" },
                )
              }
            >
              <Settings2Icon className="size-3.5" />
            </Button>
          </div>
        </header>

        {firstDecision !== undefined || firstInput !== undefined || firstFlag !== undefined ? (
          <div
            role="status"
            data-umcode-action-strip
            className="flex shrink-0 items-center justify-between gap-3 border-b border-warning/30 bg-warning/10 px-3.5 py-1.5 text-xs"
          >
            <div className="flex min-w-0 items-center gap-2">
              <Badge size="sm" variant="warning">
                {firstDecision !== undefined
                  ? "Decision"
                  : firstInput !== undefined
                    ? "Needs input"
                    : "Flag"}
              </Badge>
              <span className="truncate">
                {firstDecision !== undefined
                  ? firstDecision.title
                  : firstInput !== undefined
                    ? `${firstInput.title} is waiting for your input`
                    : `${firstFlag?.kind ?? "Alert"} needs attention`}
              </span>
            </div>
            <div className="flex shrink-0 items-center gap-1.5">
              {firstDecision !== undefined ? (
                <Button size="xs" variant="outline" onClick={() => selectOpsTab("plan")}>
                  Resolve in Plan
                </Button>
              ) : firstInput !== undefined ? (
                <Button
                  size="xs"
                  variant="outline"
                  onClick={() => {
                    if (firstInput.threadId === root.threadId) {
                      setOpsExpanded(false);
                      setCoordExpanded(false);
                      if (isMobile) setMobileView("coord");
                      return;
                    }
                    openAgent(firstInput.threadId);
                  }}
                >
                  {firstInput.threadId === root.threadId ? "Open chat" : "Focus agent"}
                </Button>
              ) : (
                <Button size="xs" variant="outline" onClick={() => selectOpsTab("todos")}>
                  Inspect in Todos
                </Button>
              )}
            </div>
          </div>
        ) : null}

        <div ref={attachBody} className="flex min-h-0 flex-1 overflow-hidden">
          <div
            ref={attachStage}
            className={cn(
              "flex min-h-0 min-w-0 flex-1 overflow-hidden",
              portrait ? "flex-col-reverse" : "flex-row",
            )}
          >
            {showCoord ? (
              <section
                ref={attachCoord}
                tabIndex={-1}
                aria-label="Coordinator"
                data-umcode-pane="coordinator"
                className="flex min-h-0 min-w-0 shrink-0 flex-col bg-background outline-none"
                style={coordStyle}
              >
                <div
                  className="h-0.5 w-full shrink-0"
                  style={{ background: "var(--umcode-orch-accent)" }}
                />
                <div className="flex h-8 shrink-0 items-center justify-between gap-2 border-b border-border/60 px-3">
                  <span className="flex items-center gap-1.5 text-2xs font-medium uppercase tracking-wider text-muted-foreground">
                    <span
                      aria-hidden
                      className="size-1.5 rounded-full"
                      style={{ background: "var(--umcode-orch-accent)" }}
                    />
                    Coordinator
                  </span>
                  <div className="flex items-center gap-0.5">
                    <SharedTooltipTrigger
                      render={
                        <Button
                          size="icon-xs"
                          variant="ghost"
                          aria-label="Open coordinator diff"
                          onClick={() => openUtilityDrawer(root, "diff")}
                        />
                      }
                      side="bottom"
                      label="Diff"
                    >
                      <DiffIcon className="size-3.5" />
                    </SharedTooltipTrigger>
                    <SharedTooltipTrigger
                      render={
                        <Button
                          size="icon-xs"
                          variant="ghost"
                          aria-label="Open coordinator terminal"
                          onClick={() => openUtilityDrawer(root, "shell")}
                        />
                      }
                      side="bottom"
                      label="Terminal"
                    >
                      <TerminalIcon className="size-3.5" />
                    </SharedTooltipTrigger>
                    {isMobile ? null : (
                      <SharedTooltipTrigger
                        render={
                          <Button
                            size="icon-xs"
                            variant="ghost"
                            aria-label={
                              coordExpanded ? "Restore workspace" : "Maximize coordinator"
                            }
                            onClick={() => {
                              setOpsExpanded(false);
                              setCoordExpanded((current) => !current);
                            }}
                          />
                        }
                        side="bottom"
                        label={coordExpanded ? "Restore workspace" : "Maximize coordinator"}
                      >
                        {coordExpanded ? (
                          <Minimize2Icon className="size-3.5" />
                        ) : (
                          <Maximize2Icon className="size-3.5" />
                        )}
                      </SharedTooltipTrigger>
                    )}
                  </div>
                </div>
                <EmbeddedPaneChat
                  threadRef={root}
                  hostRef={root}
                  background={false}
                  onOpenToolDiff={openToolDiff}
                  onRunShellCommand={runShellCommand}
                />
              </section>
            ) : null}

            {showCoord && showOps && !isMobile ? (
              <div
                role="separator"
                aria-orientation={portrait ? "horizontal" : "vertical"}
                aria-label="Resize coordinator and operations panes"
                aria-valuemin={Math.round(bounds.min * 100)}
                aria-valuemax={Math.round(bounds.max * 100)}
                aria-valuenow={Math.round(splitterRatio * 100)}
                tabIndex={0}
                onPointerDown={onSplitterDown}
                onPointerMove={onSplitterMove}
                onPointerUp={onSplitterUp}
                onPointerCancel={onSplitterUp}
                onLostPointerCapture={onSplitterUp}
                onKeyDown={onSplitterKeyDown}
                className={cn(
                  "shrink-0 select-none transition-colors",
                  portrait
                    ? "flex h-2 w-full cursor-row-resize items-center justify-center border-y border-border/70 bg-background"
                    : "w-1 cursor-col-resize bg-border/70",
                  dragging ? "bg-primary/50" : "hover:bg-primary/35",
                )}
              >
                {portrait ? (
                  <span className="h-0.5 w-10 rounded-full bg-muted-foreground/35" />
                ) : null}
              </div>
            ) : null}

            {showOps ? (
              <div
                className="flex min-h-0 min-w-0 shrink-0 flex-col overflow-hidden"
                style={opsStyle}
              >
                <OpsStage
                  shown={shown}
                  root={root}
                  tree={tree}
                  selection={selection}
                  activeTab={prefs.opsTab}
                  tabCounts={tabCounts}
                  pinnedSet={pinnedSet}
                  focusedPaneId={focusedPaneId}
                  chatOpen={treeChatOpen}
                  opsExpanded={opsMaximized}
                  canExpand={!isMobile}
                  portrait={portrait}
                  widePortrait={portrait && size.width >= DECK_WIDE_PORTRAIT_WIDTH}
                  live={live}
                  scripts={scripts}
                  onSelectTab={selectOpsTab}
                  onToggleExpand={() => {
                    setCoordExpanded(false);
                    setOpsExpanded((current) => !current);
                  }}
                  onOpenThread={openThreadInStage}
                  onOpenCoordinator={openCoordinator}
                  onTogglePin={togglePin}
                  onFocusPane={setFocusedPaneId}
                  onFocusAsker={openAgent}
                  onDismissPane={dismissPane}
                  onAddSplit={addSplitAgent}
                  onBackToTree={backToTree}
                  onOpenPanes={openPanes}
                  onOpenToolDiff={openToolDiff}
                  onRunShellCommand={runShellCommand}
                  onOpenUtilityDrawer={openUtilityDrawer}
                />
              </div>
            ) : null}
          </div>
        </div>
      </div>

      <Sheet
        open={activeDrawer !== null}
        onOpenChange={(open) => {
          if (!open) setActiveDrawer(null);
        }}
      >
        <SheetPopup
          side="right"
          className={
            activeDrawer?.kind === "diff" || activeDrawer?.kind === "shell"
              ? "max-w-[min(96vw,1040px)]"
              : undefined
          }
        >
          <SheetHeader>
            <SheetTitle>
              {activeDrawer?.kind === "settings"
                ? "Orchestrator Settings"
                : activeDrawer?.kind === "shell"
                  ? "Terminal"
                  : "Workspace Diff"}
            </SheetTitle>
            {activeDrawer?.kind === "diff" || activeDrawer?.kind === "shell" ? (
              <div className="flex items-center gap-1">
                <Button
                  size="xs"
                  variant={activeDrawer.kind === "diff" ? "secondary" : "outline"}
                  onClick={() => openUtilityDrawer(activeDrawer.threadRef, "diff")}
                >
                  <DiffIcon className="size-3.5" />
                  Diff
                </Button>
                <Button
                  size="xs"
                  variant={activeDrawer.kind === "shell" ? "secondary" : "outline"}
                  onClick={() => openUtilityDrawer(activeDrawer.threadRef, "shell")}
                >
                  <TerminalIcon className="size-3.5" />
                  Terminal
                </Button>
              </div>
            ) : null}
          </SheetHeader>
          {activeDrawer?.kind === "settings" ? (
            <div className="min-h-0 flex-1 overflow-y-auto p-4">
              <WorkspaceSettingsBody root={root} viewerKey={viewerKey} />
            </div>
          ) : activeDrawer?.kind === "shell" ? (
            <WorkspaceTerminalDrawer
              key={`${activeDrawer.nonce}:${threadKey(activeDrawer.threadRef)}`}
              threadRef={activeDrawer.threadRef}
              command={activeDrawer.command}
            />
          ) : activeDrawer?.kind === "diff" ? (
            <WorkspaceDiffDrawer shown={shown} threadRef={activeDrawer.threadRef} />
          ) : null}
        </SheetPopup>
      </Sheet>
    </SidebarInset>
  );
}

function PromotionStopping({ viewerKey }: { readonly viewerKey: string }) {
  const promotion = useAtomValue(opsPromotionAtom(viewerKey));
  if (promotion?.state !== "stopping") return null;
  return (
    <span
      role="status"
      data-umcode-orch-promotion="stopping"
      className="inline-flex items-center gap-1.5 rounded-md border border-border/70 bg-secondary/25 px-2 py-0.5 text-2xs text-muted-foreground"
    >
      <span aria-hidden className="size-1.5 rounded-full bg-warning" />
      Stopping agents…
    </span>
  );
}

function StopAllButton({
  root,
  viewerKey,
}: {
  readonly root: ScopedThreadRef;
  readonly viewerKey: string;
}) {
  const tree = useAtomValue(opsTreeAtom(viewerKey));
  const summary = useAtomValue(opsSummaryAtom(viewerKey));
  const canOperate = useEnvironmentScope(root.environmentId, AuthOrchestrationOperateScope);
  const [stoppingAll, setStoppingAll] = useState(false);
  const visible =
    tree !== undefined &&
    summary !== undefined &&
    (tree.some(isActiveTreeNode) || summary.activeScripts > 0 || summary.active > 0);
  if (!visible) return null;

  const stopAll = async () => {
    setStoppingAll(true);
    const result = await stopAllNow({
      rootThreadId: root.threadId,
      clientRequestId: randomUUID(),
    });
    setStoppingAll(false);
    if (result._tag !== "Done") {
      toastManager.add({
        type: "error",
        title: "Could not stop everything",
        description: result._tag === "Failed" ? result.message : "Try again.",
      });
      return;
    }
    const { scriptsLeft, linkedStopping, overflow } = result.value;
    const notes = [
      ...(overflow
        ? ["The tree was too large to check fully, so some work may keep running."]
        : []),
      ...(scriptsLeft !== null && scriptsLeft > 0
        ? [`${scriptsLeft} script(s) could not be stopped.`]
        : []),
      ...(linkedStopping > 0
        ? [`${linkedStopping} linked agent(s) stop when their machine is reachable.`]
        : []),
    ];
    if (notes.length > 0)
      toastManager.add({ type: "warning", title: "Stopped.", description: notes.join(" ") });
  };

  return (
    <SharedTooltipTrigger
      render={
        <Button
          size="xs"
          variant="destructive-outline"
          disabled={!canOperate || stoppingAll}
          onClick={() => void stopAll()}
        />
      }
      side="bottom"
      label="Stop the coordinator, every agent and every script"
    >
      <SquareIcon className="size-3.5" />
      <span>Stop all</span>
    </SharedTooltipTrigger>
  );
}

const noop = () => undefined;

function WorkspaceSettingsBody({
  root,
  viewerKey,
}: {
  readonly root: ScopedThreadRef;
  readonly viewerKey: string;
}) {
  const canOperate = useEnvironmentScope(root.environmentId, AuthOrchestrationOperateScope);
  const canConfigureChat = useEnvironmentScope(root.environmentId, AuthRelayConfigureScope);
  const mode = useAtomValue(opsModeAtom(viewerKey));
  const binding = useAtomValue(opsAchatAtom(viewerKey)) ?? null;
  const [chatOpen, setChatOpen] = useState(false);

  return (
    <div className="flex flex-col gap-5 text-sm">
      <div className="rounded-lg border bg-card p-3">
        <div className="font-medium text-xs">One-way Orchestrator Mode</div>
        <p className="mt-1 text-xs text-muted-foreground">
          This thread runs permanently as an Orchestrator Workspace. Runtime limits below stay
          editable.
        </p>
      </div>

      {mode === undefined ? (
        <p role="status" className="text-xs text-muted-foreground">
          Loading settings…
        </p>
      ) : (
        <RuntimeLimitsForm root={root} loaded={mode} canOperate={canOperate} />
      )}

      <div className="border-t pt-4">
        {binding !== null ? (
          <AChatTab
            threadId={root.threadId}
            binding={binding}
            canConfigure={canConfigureChat && canOperate}
            onBindingRevoked={noop}
          />
        ) : (
          <div className="flex flex-col gap-2">
            <div className="font-medium text-xs">Agent Chat Relay</div>
            <p className="text-xs text-muted-foreground">
              No Agent Chat channel bound to this workspace.
            </p>
            <div>
              <Button
                size="xs"
                variant="outline"
                disabled={!canConfigureChat || !canOperate}
                onClick={() => setChatOpen(true)}
              >
                Bind Agent Chat…
              </Button>
            </div>
          </div>
        )}
      </div>

      <BindingDialog
        open={chatOpen}
        onOpenChange={setChatOpen}
        environmentId={root.environmentId}
        threadId={root.threadId}
        binding={binding}
        onSaved={noop}
      />
    </div>
  );
}

function RuntimeLimitsForm({
  root,
  loaded,
  canOperate,
}: {
  readonly root: ScopedThreadRef;
  readonly loaded: Mode;
  readonly canOperate: boolean;
}) {
  const save = useAtomSet(saveModeOnceAtom, { mode: "promiseExit" });
  const [baseline, setBaseline] = useState(loaded);
  const [depth, setDepth] = useState(String(loaded.maxDepth));
  const [active, setActive] = useState(String(loaded.maxActive));
  const [quiet, setQuiet] = useState(String(minutesOf(loaded)));
  const [scripts, setScripts] = useState(loaded.scriptsForLeads);
  const [unassigned, setUnassigned] = useState(loaded.unassignedCanDelegate ?? false);
  const [requireReviewed, setRequireReviewed] = useState(loaded.requireReviewedPlan ?? false);
  const [message, setMessage] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);
  const unassignedSupported = baseline.unassignedCanDelegate !== undefined;
  const requireReviewedSupported = baseline.requireReviewedPlan !== undefined;

  const submit = async () => {
    const nextDepth = Number(depth);
    const nextActive = Number(active);
    const nextQuiet = Number(quiet);
    const depthChanged = nextDepth !== baseline.maxDepth;
    const activeChanged = nextActive !== baseline.maxActive;
    const quietChanged = nextQuiet !== minutesOf(baseline);
    if (depthChanged && !inRange(nextDepth, MAX_DEPTH)) {
      setMessage(`Max depth must be a whole number from ${MAX_DEPTH.min} to ${MAX_DEPTH.max}.`);
      return;
    }
    if (activeChanged && !inRange(nextActive, MAX_ACTIVE)) {
      setMessage(
        `Max active agents must be a whole number from ${MAX_ACTIVE.min} to ${MAX_ACTIVE.max}.`,
      );
      return;
    }
    if (quietChanged && !inRange(nextQuiet, QUIET_MINUTES)) {
      setMessage(
        `Quiet threshold must be a whole number from ${QUIET_MINUTES.min} to ${QUIET_MINUTES.max} minutes.`,
      );
      return;
    }
    const changes = {
      ...(depthChanged ? { maxDepth: nextDepth } : {}),
      ...(activeChanged ? { maxActive: nextActive } : {}),
      ...(quietChanged ? { quietAfterMs: nextQuiet * 60_000 } : {}),
      ...(scripts === baseline.scriptsForLeads ? {} : { scriptsForLeads: scripts }),
      ...(unassignedSupported && unassigned !== baseline.unassignedCanDelegate
        ? { unassignedCanDelegate: unassigned }
        : {}),
      ...(requireReviewedSupported && requireReviewed !== baseline.requireReviewedPlan
        ? { requireReviewedPlan: requireReviewed }
        : {}),
    };
    if (Object.keys(changes).length === 0) {
      setMessage("No changes to save.");
      return;
    }
    setBusy(true);
    setMessage(null);
    const exit = await save({
      threadId: root.threadId,
      request: { enabled: true, expectedRevision: baseline.revision, ...changes },
    });
    setBusy(false);
    if (exit._tag === "Failure") {
      setMessage("Could not save settings.");
      return;
    }
    if (exit.value._tag === "Done") {
      setBaseline(exit.value.mode);
      setMessage("Settings saved.");
      return;
    }
    setMessage(
      exit.value._tag === "Stale"
        ? "Settings changed in another window. Close and reopen to edit."
        : exit.value.message,
    );
  };

  return (
    <div className="flex flex-col gap-3">
      <label className="flex flex-col gap-1 text-xs">
        <span>
          Max depth ({MAX_DEPTH.min}–{MAX_DEPTH.max})
        </span>
        <Input
          size="sm"
          type="number"
          inputMode="numeric"
          min={MAX_DEPTH.min}
          max={MAX_DEPTH.max}
          value={depth}
          disabled={!canOperate}
          onChange={(event) => setDepth(event.target.value)}
        />
      </label>
      <label className="flex flex-col gap-1 text-xs">
        <span>
          Max active agents ({MAX_ACTIVE.min}–{MAX_ACTIVE.max})
        </span>
        <Input
          size="sm"
          type="number"
          inputMode="numeric"
          min={MAX_ACTIVE.min}
          max={MAX_ACTIVE.max}
          value={active}
          disabled={!canOperate}
          onChange={(event) => setActive(event.target.value)}
        />
      </label>
      <label className="flex flex-col gap-1 text-xs">
        <span>
          Quiet watchdog (minutes, {QUIET_MINUTES.min}–{QUIET_MINUTES.max})
        </span>
        <Input
          size="sm"
          type="number"
          inputMode="numeric"
          min={QUIET_MINUTES.min}
          max={QUIET_MINUTES.max}
          value={quiet}
          disabled={!canOperate}
          onChange={(event) => setQuiet(event.target.value)}
        />
      </label>
      <label className="flex items-center justify-between gap-2 text-xs">
        <span>Allow scripts for leads</span>
        <Switch checked={scripts} disabled={!canOperate} onCheckedChange={setScripts} />
      </label>
      <label className="flex items-center justify-between gap-2 text-xs">
        <span>Role-less children can delegate</span>
        <Switch
          checked={unassigned}
          disabled={!canOperate || !unassignedSupported}
          onCheckedChange={setUnassigned}
        />
      </label>
      {unassignedSupported ? null : (
        <p className="text-xs text-muted-foreground">
          This server is too old to set this. Update it to change who can delegate.
        </p>
      )}
      <label className="flex items-center justify-between gap-2 text-xs">
        <span>Require reviewed plan for implementers</span>
        <Switch
          checked={requireReviewed}
          disabled={!canOperate || !requireReviewedSupported}
          onCheckedChange={setRequireReviewed}
        />
      </label>
      <p className="text-xs text-muted-foreground">
        {requireReviewedSupported
          ? "Implementer, tester and role-less agents start only after a spec-reviewer or you approve the active plan."
          : "This server is too old to set this."}
      </p>
      {message === null ? null : <p className="text-xs text-muted-foreground">{message}</p>}
      <Button size="sm" disabled={busy || !canOperate} onClick={() => void submit()}>
        {busy ? "Saving…" : "Save settings"}
      </Button>
    </div>
  );
}
