import { scopeThreadRef } from "@t3tools/client-runtime/environment";
import type { EnvironmentId, ThreadId } from "@t3tools/contracts";
import { Profiler } from "react";
import { describe, expect, it } from "vite-plus/test";
import { page } from "vite-plus/test/browser";

import { act, render } from "../../../test/render";
import { SidebarProvider } from "~/components/ui/sidebar";
import { installFakeForkStream } from "../orchestration/opsFakeStream";
import { opsStoreFor } from "../orchestration/opsStore";
import { OrchestratorWorkspace } from "../orchestration/OrchestratorWorkspace";

let sequence = 0;
// Atoms are keyed by thread and outlive a test, so each test reads its own thread.
let THREAD = "thread-fronts-0";
let ref = scopeThreadRef("environment-fronts" as EnvironmentId, THREAD as ThreadId);

const item = (id: string, state: "parked" | "needs_owner", revision = 1) => ({
  id,
  title: `Title ${id}`,
  state,
  why: `Why ${id}`,
  unparkCondition: `Condition ${id}`,
  revision,
  createdAt: "2026-01-01T00:00:00.000Z",
  updatedAt: "2026-01-01T00:00:00.000Z",
});

interface Stub {
  items: Array<ReturnType<typeof item>>;
  undelivered: Array<{
    id: string;
    title: string;
    fromRevision: number;
    attempts: number;
    error: string | null;
  }>;
  revision: number;
  listCalls: number;
  posts: Array<{ path: string; body: Record<string, unknown> }>;
  postResponse: { status: number; body: unknown };
  push: (revision: number) => void;
}

const tab = (name: RegExp) => page.getByRole("tab", { name });

const selectTab = async (name: RegExp) => {
  await expect.element(tab(name)).toBeVisible();
  await act(() => (tab(name).element() as HTMLElement).click());
};

// A modal sheet puts an inert layer over the page, which a pointer click cannot cross in CSS-less tests.
const press = async (name: string) => {
  const button = page.getByRole("button", { name, exact: true });
  await expect.element(button).toBeVisible();
  await act(() => (button.element() as HTMLElement).click());
};

const badge = () => document.querySelector('[data-umcode-tab-badge="todos"]');

const json = (status: number, body: unknown) =>
  new Response(JSON.stringify(body), { status, headers: { "content-type": "application/json" } });

// The primary HTTP runtime keeps the fetch it first saw, so one delegating stub serves every test.
let current: Stub | undefined;
const originalFetch = globalThis.fetch;
let installed = false;
let wrapper: typeof fetch = originalFetch;

function installStub(): Stub & Disposable {
  const stub: Stub = {
    items: [],
    undelivered: [],
    revision: 1,
    listCalls: 0,
    posts: [],
    postResponse: { status: 200, body: null },
    push: (revision) => stream.emit({ _tag: "fronts", threadId: THREAD as ThreadId, revision }),
  };
  const stream = installFakeForkStream((input, emit) => {
    // The old stub answered `GET ops` with 404: the thread is in no orchestration.
    for (const { threadId } of input.roots) emit({ _tag: "bound", threadId, rootThreadId: null });
    for (const threadId of input.frontsThreadIds ?? []) {
      emit({ _tag: "fronts", threadId, revision: stub.revision });
    }
  });
  current = stub;
  THREAD = `thread-fronts-${++sequence}`;
  ref = scopeThreadRef("environment-fronts" as EnvironmentId, THREAD as ThreadId);
  const disposable = Object.assign(stub, {
    [Symbol.dispose]: () => {
      stream[Symbol.dispose]();
      globalThis.fetch = originalFetch;
      current = undefined;
    },
  });
  if (installed) {
    globalThis.fetch = wrapper;
    return disposable;
  }
  installed = true;
  wrapper = (async (input: RequestInfo | URL, init?: RequestInit) => {
    const active = current;
    if (active === undefined) return originalFetch(input, init);
    const request = new Request(input, init);
    const url = new URL(request.url);
    if (url.pathname === "/api/fork/fronts" && request.method === "GET") {
      active.listCalls++;
      return json(200, {
        version: 1,
        threadId: url.searchParams.get("threadId"),
        revision: active.revision,
        items: active.items,
        undelivered: active.undelivered,
      });
    }
    if (url.pathname.startsWith("/api/fork/fronts/") && request.method === "POST") {
      active.posts.push({
        path: url.pathname.split("/").at(-1)!,
        body: (await request.json()) as Record<string, unknown>,
      });
      return json(active.postResponse.status, active.postResponse.body);
    }
    return new Response("not found", { status: 404 });
  }) as typeof fetch;
  globalThis.fetch = wrapper;
  return disposable;
}

const mutation = (id: string, revision: number, notify?: unknown) => ({
  version: 1,
  threadId: THREAD,
  id,
  revision: revision + 1,
  threadRevision: revision + 5,
  replayed: false,
  ...(notify === undefined ? {} : { notify }),
});

describe("Todos tab (fronts)", () => {
  const dock = () => (
    <SidebarProvider>
      <OrchestratorWorkspace
        key={THREAD}
        shown={ref}
        root={ref}
        initialFocusThreadId={null}
        background={false}
      />
    </SidebarProvider>
  );
  const mount = async () => {
    localStorage.clear();
    await page.viewport(1440, 900);
    return render(dock());
  };

  it("hides the Todos badge at zero and shows the count when items exist", async () => {
    using stub = installStub();
    await using _screen = await mount();
    await expect.poll(() => stub.listCalls).toBe(1);
    expect(badge()).toBeNull();
    stub.items = [item("a", "parked")];
    stub.revision = 2;
    await act(async () => stub.push(2));
    await expect.element(tab(/^Todos 1$/)).toBeVisible();
    expect(badge()?.textContent).toBe("1");
  });

  it("refetches once per higher revision and not for a repeat", async () => {
    using stub = installStub();
    stub.items = [item("a", "parked")];
    await using _screen = await mount();
    await expect.element(tab(/^Todos 1$/)).toBeVisible();
    expect(stub.listCalls).toBe(1);
    stub.revision = 2;
    await act(async () => stub.push(2));
    await expect.poll(() => stub.listCalls).toBe(2);
    await act(async () => stub.push(2));
    await act(async () => stub.push(2));
    expect(stub.listCalls).toBe(2);
  });

  it("retires with the item's revision and drops it when the change arrives", async () => {
    using stub = installStub();
    stub.items = [item("a", "parked", 4)];
    stub.postResponse = { status: 200, body: mutation("a", 4) };
    await using _screen = await mount();
    await selectTab(/^Todos/);
    await press("Retire");
    await expect
      .poll(() => stub.posts)
      .toEqual([{ path: "retire", body: { threadId: THREAD, id: "a", revision: 4 } }]);
    stub.items = [];
    stub.revision = 2;
    await act(async () => stub.push(2));
    await expect.element(page.getByText("Title a")).not.toBeInTheDocument();
  });

  it("unparks with notifyAgent, lists a pending note, and retries with the same revision", async () => {
    using stub = installStub();
    stub.items = [item("a", "needs_owner", 3)];
    stub.postResponse = {
      status: 200,
      body: mutation("a", 3, { state: "pending", error: "send failed" }),
    };
    await using _screen = await mount();
    await selectTab(/^Todos/);
    await press("Unpark & tell agent");
    await expect
      .poll(() => stub.posts[0]?.body)
      .toEqual({
        threadId: THREAD,
        id: "a",
        revision: 3,
        notifyAgent: true,
      });
    stub.items = [];
    stub.undelivered = [
      { id: "a", title: "Title a", fromRevision: 3, attempts: 1, error: "send failed" },
    ];
    stub.revision = 2;
    await act(async () => stub.push(2));
    await expect.element(page.getByText("Not yet told the agent")).toBeVisible();
    stub.postResponse = { status: 200, body: mutation("a", 3, { state: "sent" }) };
    await press("Retry");
    await expect.poll(() => stub.posts.at(-1)?.body.revision).toBe(3);
    expect(stub.posts).toHaveLength(2);
  });

  it("keeps Retry after switching tabs and after the workspace flips to vertical", async () => {
    using stub = installStub();
    stub.items = [item("a", "needs_owner", 3)];
    stub.postResponse = {
      status: 200,
      body: mutation("a", 3, { state: "pending", error: "Could not send the note to the thread." }),
    };
    await using _screen = await mount();
    await selectTab(/^Todos/);
    await press("Unpark & tell agent");
    await expect.poll(() => stub.posts).toHaveLength(1);
    stub.items = [];
    stub.undelivered = [
      {
        id: "a",
        title: "Title a",
        fromRevision: 3,
        attempts: 1,
        error: "Could not send the note to the thread.",
      },
    ];
    stub.revision = 2;
    await act(async () => stub.push(2));
    await expect.element(page.getByText("Not yet told the agent")).toBeVisible();
    await selectTab(/^Scripts/);
    await selectTab(/^Todos/);
    await expect.element(page.getByText("Not yet told the agent")).toBeVisible();
    await page.viewport(700, 900);
    await expect
      .poll(() =>
        document
          .querySelector("[data-umcode-deck-orientation]")
          ?.getAttribute("data-umcode-deck-orientation"),
      )
      .toBe("vertical");
    await expect.element(page.getByText("Not yet told the agent")).toBeVisible();
    stub.postResponse = { status: 200, body: mutation("a", 3, { state: "sent" }) };
    await press("Retry");
    await expect.poll(() => stub.posts).toHaveLength(2);
    expect(stub.posts[1]!.body.revision).toBe(3);
  });

  it("explains a stale click", async () => {
    using stub = installStub();
    stub.items = [item("a", "parked")];
    stub.postResponse = {
      status: 409,
      body: { error: "stale", message: "x", currentRevision: 9 },
    };
    await using _screen = await mount();
    await selectTab(/^Todos/);
    await press("Retire");
    await expect.element(page.getByText("This front changed since you opened it.")).toBeVisible();
  });

  it("renders nothing again for a repeated revision", async () => {
    using stub = installStub();
    stub.items = [item("a", "parked")];
    await page.viewport(1440, 900);
    let commits = 0;
    await using _screen = await render(
      <>
        <style>{`[data-umcode-orch-workspace="root"], [data-umcode-orch-workspace="root"] > div, [data-umcode-orch-workspace="root"] > div > div { height: 800px; }`}</style>
        <Profiler id="fronts" onRender={() => commits++}>
          {dock()}
        </Profiler>
      </>,
    );
    await selectTab(/^Todos/);
    await expect.element(page.getByText("Title a")).toBeVisible();
    await expect
      .poll(() => {
        const state = opsStoreFor(ref.environmentId).getState();
        return state.bound.has(ref.threadId) && state.fronts.get(ref.threadId) === 1;
      })
      .toBe(true);
    await act(async () => {});
    const before = commits;
    await act(async () => stub.push(1));
    await act(async () => stub.push(1));
    expect(commits).toBe(before);
    expect(stub.listCalls).toBe(1);
  });

  describe("mod+shift+y", () => {
    // Resolves true when the dock consumed the chord.
    const chord = (target: EventTarget, init: KeyboardEventInit = {}): boolean => {
      const event = new KeyboardEvent("keydown", {
        key: "y",
        ctrlKey: true,
        shiftKey: true,
        bubbles: true,
        cancelable: true,
        ...init,
      });
      target.dispatchEvent(event);
      return event.defaultPrevented;
    };
    const dialogOpen = () => document.querySelector('[role="dialog"]') !== null;
    const todosSelected = () =>
      document.querySelector('[role="tab"][aria-label^="Todos"]')?.getAttribute("aria-selected");

    it("selects the Todos tab", async () => {
      using _stub = installStub();
      await using _screen = await mount();
      await selectTab(/^Scripts/);
      expect(todosSelected()).toBe("false");
      await act(async () => void expect(chord(document.body)).toBe(true));
      await expect.poll(todosSelected).toBe("true");
    });

    it("switches mobile view to Ops on the Todos tab", async () => {
      using _stub = installStub();
      localStorage.clear();
      await page.viewport(390, 844);
      await using _screen = await render(dock());
      await expect.element(page.getByRole("button", { name: "Ops", exact: true })).toBeVisible();
      await act(async () => void expect(chord(document.body)).toBe(true));
      await expect.element(page.getByRole("tab", { name: /^Todos/, selected: true })).toBeVisible();
    });

    it("leaves the chord alone without a dock", async () => {
      using _stub = installStub();
      await act(async () => void expect(chord(document.body)).toBe(false));
      expect(dialogOpen()).toBe(false);
    });

    it("ignores the chord inside an input, a textarea, repeats, IME and handled events", async () => {
      using _stub = installStub();
      await using _screen = await mount();
      await selectTab(/^Scripts/);
      const field = document.createElement("input");
      const area = document.createElement("textarea");
      document.body.append(field, area);
      try {
        for (const editable of [field, area]) {
          editable.focus();
          await act(async () => void expect(chord(editable)).toBe(false));
        }
        field.blur();
        await act(async () => void expect(chord(document.body, { repeat: true })).toBe(false));
        await act(async () => void expect(chord(document.body, { isComposing: true })).toBe(false));
        const handled = (event: Event) => event.preventDefault();
        document.addEventListener("keydown", handled);
        try {
          await act(async () => void chord(document.body));
        } finally {
          document.removeEventListener("keydown", handled);
        }
        expect(todosSelected()).toBe("false");
      } finally {
        field.remove();
        area.remove();
      }
    });
  });
});
