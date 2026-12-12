/**
 * The session dashboard must display the latest events of the latest request.
 * Exercise sessionsDashboardHtml through its session cards and refresh controls.
 *
 *   selectSession("a") // 501 events show 501 through 442
 *   selectSession("b") // a late error for a cannot replace b
 *
 * A short page can signal more events, and the same session can be selected
 * twice. Decision by Kevin Frilot (GitHub dungle-scrubs), 2026-12-12:
 * for every successful load of stable history show the newest 60 in reverse
 * order, or all if fewer. For every overlap only the latest request may
 * update the detail pane, including errors.
 * The model sees the whole session and the last requested id. The script
 * sees only server pages and completion order. Read back the displayed rows
 * and session id. While any request is pending, skip automatic detail loads until
 * it settles. User actions take priority (owner decision, 2026-12-12).
 * Count event requests and check the next poll. The DOM and HTTP responses
 * are in memory. Layout and growth during pagination are separate concerns.
 */
import { runInNewContext } from "node:vm";
import { differs, oracleProperty, pass } from "@tanstack/oracles";
import fc from "fast-check";
import { sessionsDashboardHtml } from "../src/ui/sessions-dashboard-html.js";

type Action = "a" | "b" | "refresh" | "auto";
type Observe = (label: string, value: unknown) => void;
type Resource = "events" | "summary" | "tasks";
type Gate = { readonly wait: Promise<boolean>; readonly finish: (fail: boolean) => void };

/** Resolve a pending response explicitly to permute the order of requests. */
function deferred(): Gate {
  let finish = (_fail: boolean) => {};
  const wait = new Promise<boolean>((resolve) => {
    finish = resolve;
  });
  return { wait, finish };
}

/** The page registers its own click handlers. The fake server honors after, limit and a shorter byte-limited page. */
async function dashboard(count: number, pageSize: number) {
  const controls = new Map<string, () => void | Promise<void>>();
  const cards = ["a", "b"].map((id) => ({
    dataset: { id },
    addEventListener: (_: string, fn: () => Promise<void>) => controls.set(id, fn),
  }));
  const elements = new Map<
    string,
    {
      innerHTML: string;
      textContent: string;
      querySelectorAll: () => typeof cards;
      addEventListener: (event: string, fn: () => void) => void;
    }
  >();
  const document = {
    getElementById(id: string) {
      const element = elements.get(id) ?? {
        innerHTML: "",
        textContent: "",
        querySelectorAll: () => cards,
        addEventListener: (_: string, fn: () => void) => controls.set(id, fn),
      };
      elements.set(id, element);
      return element;
    },
  };
  let hold: { resource: Resource; gate: Gate } | undefined;
  let requests = 0;
  async function fetch(path: string) {
    const url = new URL(path, "https://test.invalid");
    const total = count;
    if (hold && url.pathname.endsWith(`/${hold.resource}`)) {
      const { gate } = hold;
      hold = undefined;
      if (await gate.wait) return { ok: false, status: 503 };
    }
    if (!url.pathname.endsWith("/events")) {
      const sessions = cards.map((card) => ({ sessionId: card.dataset.id, eventCount: count }));
      return {
        ok: true,
        json: async () => ({ sessions, summary: {}, participants: [], tasks: [] }),
      };
    }
    if (++requests > 4096) throw new RangeError("pagination failed to progress");
    const after = Number(url.searchParams.get("after") ?? 0);
    const limit = Number(url.searchParams.get("limit") ?? 500);
    const end = Math.min(after + limit, after + pageSize, total);
    const events = Array.from({ length: end - after }, (_, i) => ({
      seq: after + i + 1,
      type: "demo",
      payload: {},
    }));
    return {
      ok: true,
      json: async () => ({
        events,
        pagination: {
          afterSeq: after,
          limit,
          nextAfterSeq: end,
          returned: events.length,
          hasMore: end < total,
        },
      }),
    };
  }
  const script = sessionsDashboardHtml.split('<script type="module">')[1]?.split("</script>")[0];
  if (!script) throw new TypeError("missing dashboard module");
  await runInNewContext(script, {
    document,
    fetch,
    AbortController,
    setInterval(fn: () => void) {
      controls.set("tick", fn);
      return 1;
    },
    clearInterval() {},
  });
  const enable = controls.get("auto") as
    | ((e: { target: { checked: boolean } }) => void)
    | undefined;
  enable?.({ target: { checked: true } });
  return {
    requestCount: () => requests,
    hold(resource: Resource) {
      const gate = deferred();
      hold = { resource, gate };
      return gate;
    },
    setCount(n: number) {
      count = n;
    },
    async click(action: Action) {
      const callback = controls.get(action === "auto" ? "tick" : action);
      if (!callback) throw new TypeError("missing control");
      await callback();
      await new Promise<void>((resolve) => setImmediate(resolve));
    },
    read() {
      const html = document.getElementById("detail").innerHTML;
      return {
        id: html.match(/class="sid">([^<]+)/)?.[1] ?? null,
        error: html.includes("Failed to load session"),
        seqs: [...html.matchAll(/class="seq">#(\d+)/g)].map((match) => Number(match[1])),
      };
    },
  };
}

/** The latest 60 are a suffix of the full input, regardless of page boundaries. */
function latest(size: number) {
  return Array.from({ length: Math.min(60, size) }, (_, i) => size - i);
}
const loads = fc.record({
  count: fc.integer({ min: 0, max: 1200 }),
  page: fc.integer({ min: 1, max: 500 }),
  action: fc.constantFrom<Action>("a", "refresh", "auto"),
});
type Load = typeof loads extends fc.Arbitrary<infer Value> ? Value : never;
const sizes = [0, 1, 59, 60, 61, 499, 500, 501, 1000];
oracleProperty({
  id: "dashboard-recent",
  owns: ["apps/tether/src/ui/sessions-dashboard-html.ts#sessionsDashboardHtml"],
  law: {
    statement:
      "For every successful stable session load display the latest 60 events or all if fewer, newest first.",
    authority:
      "Decision by Kevin Frilot (GitHub dungle-scrubs), 2026-12-12. README, Catch up after a disconnect.",
    limits: "Ordered contiguous sessions, no concurrent appends during a page walk.",
  },
  histories: {
    arbitrary: loads,
    runs: 25,
    fixedSeeds: [1212],
    bases: 1,
    states: sizes.map(String),
    constructed: sizes.map((count) => ({
      name: String(count),
      enters: [String(count)],
      build: (p: Load): Load => ({ ...p, count, page: count === 61 ? 1 : 500 }),
    })),
  },
  reached: (p: Load) => (sizes.includes(p.count) ? [String(p.count)] : []),
  model: (p: Load) => latest(p.count),
  driver: async (p: Load, observe: Observe) => {
    const ui = await dashboard(p.action === "a" ? p.count : 0, p.page);
    await ui.click("a");
    if (p.action !== "a") {
      ui.setCount(p.count);
      await ui.click(p.action);
    }
    observe("rows", ui.read());
  },
  check: (_, trace, seqs) =>
    differs("rows", "latest", trace[0]?.value, { id: "a", error: false, seqs }) ?? pass,
  calibrations: [
    {
      name: "drop newest",
      law: "latest",
      history: { constructed: "1" },
      corrupt: () => [{ checkpoint: "rows", value: { id: "a", error: false, seqs: [] } }],
    },
  ],
});

const overlaps = fc.record({
  target: fc.constantFrom<Action>("a", "b", "refresh", "auto"),
  fail: fc.boolean(),
  latestFails: fc.boolean(),
  resource: fc.constantFrom<Resource>("events", "summary", "tasks"),
  old: fc.integer({ min: 0, max: 20 }),
  added: fc.integer({ min: 1, max: 20 }),
});
type Overlap = typeof overlaps extends fc.Arbitrary<infer Value> ? Value : never;
const targets = ["a", "b", "refresh", "auto"] as const;
oracleProperty({
  id: "dashboard-selection",
  owns: ["apps/tether/src/ui/sessions-dashboard-html.ts#sessionsDashboardHtml"],
  law: {
    statement:
      "For every overlapping detail load only the latest request may update the pane, including errors.",
    authority: "Decision by Kevin Frilot (GitHub dungle-scrubs), 2026-12-12",
    limits: "Two requests, latest finishes first, either response may fail.",
  },
  histories: {
    arbitrary: overlaps,
    runs: 25,
    fixedSeeds: [1212],
    bases: 1,
    states: targets,
    constructed: targets.flatMap((target) =>
      [false, true].map((fail) => ({
        name: target + String(fail),
        enters: [target],
        build: (p: Overlap): Overlap => ({
          ...p,
          target,
          fail,
          latestFails: false,
          resource: fail ? "events" : "summary",
        }),
      })),
    ),
  },
  reached: (p: Overlap) => [p.target],
  model: (p: Overlap) =>
    p.latestFails
      ? { id: null, error: true, seqs: [] }
      : {
          id: p.target === "b" ? "b" : "a",
          error: false,
          seqs: latest(p.old + p.added),
        },
  driver: async (p: Overlap, observe: Observe) => {
    const ui = await dashboard(p.old, 500);
    // A tick cannot interrupt a user request. Exercise the reverse order.
    if (p.target === "auto") await ui.click("a");
    const gate = ui.hold(p.resource);
    const first = ui.click(p.target === "auto" ? "auto" : "a");
    await new Promise<void>((resolve) => setImmediate(resolve));
    ui.setCount(p.old + p.added);
    if (p.latestFails) ui.hold("events").finish(true);
    await ui.click(p.target === "auto" ? "refresh" : p.target);
    observe("latest", ui.read());
    gate.finish(p.fail);
    await first;
    observe("late", ui.read());
  },
  check: (_, trace, owed) =>
    differs("latest", "selection", trace[0]?.value, owed) ??
    differs("late", "selection", trace[1]?.value, owed) ??
    pass,
  calibrations: [
    {
      name: "late error",
      law: "selection",
      history: { constructed: "bfalse" },
      corrupt: (trace) =>
        trace.map((e) => (e.checkpoint === "late" ? { ...e, value: { error: true } } : e)),
    },
  ],
});

const schedules = fc.record({
  size: fc.integer({ min: 1, max: 10 }),
  ticks: fc.integer({ min: 1, max: 8 }),
  priority: fc.constantFrom<"none" | "a" | "b" | "refresh">("none", "a", "b", "refresh"),
  fail: fc.boolean(),
});
type Schedule = typeof schedules extends fc.Arbitrary<infer Value> ? Value : never;
const priorities = ["none", "a", "b", "refresh"] as const;

/** One slow automatic load may span several ticks. A user action must still supersede it immediately. */
oracleProperty({
  id: "dashboard-progress",
  owns: ["apps/tether/src/ui/sessions-dashboard-html.ts#sessionsDashboardHtml"],
  law: {
    statement:
      "While any detail load is pending, ticks start no more detail loads. User requests take priority and polling resumes after settlement.",
    authority: "Owner decision, 2026-12-12, on polling during a slow request",
    limits: "One event page per load, automatic response eventually succeeds or fails.",
  },
  histories: {
    arbitrary: schedules,
    runs: 25,
    fixedSeeds: [1212],
    bases: 1,
    states: priorities,
    constructed: priorities.map((priority) => ({
      name: priority,
      enters: [priority],
      build: (p: Schedule): Schedule => ({ ...p, priority, ticks: 4, fail: false }),
    })),
  },
  reached: (p: Schedule) => [p.priority],
  model: (p: Schedule) => {
    const id = p.priority === "b" ? "b" : "a";
    const interrupted = p.priority !== "none";
    return {
      requests: interrupted ? 2 : 1,
      settled:
        !interrupted && p.fail
          ? { id: null, error: true, seqs: [] }
          : { id, error: false, seqs: latest(p.size + (interrupted ? 2 : 1)) },
      resumed: { id, error: false, seqs: latest(p.size + 3) },
    };
  },
  driver: async (p: Schedule, observe: Observe) => {
    const ui = await dashboard(p.size, 500);
    await ui.click("a");
    const before = ui.requestCount();
    ui.setCount(p.size + 1);
    const gate = ui.hold("summary");
    await ui.click("auto");
    for (let i = 0; i < p.ticks; i++) await ui.click("auto");
    if (p.priority !== "none") {
      ui.setCount(p.size + 2);
      const manual = ui.hold("tasks");
      const click = ui.click(p.priority);
      gate.finish(p.fail);
      await new Promise<void>((resolve) => setImmediate(resolve));
      await ui.click("auto");
      manual.finish(false);
      await click;
      // The Refresh listener returns void. Drain the released response as well.
      await new Promise<void>((resolve) => setImmediate(resolve));
      observe("manual", ui.read());
    } else {
      gate.finish(p.fail);
      await new Promise<void>((resolve) => setImmediate(resolve));
    }
    const requests = ui.requestCount() - before;
    const settled = ui.read();
    ui.setCount(p.size + 3);
    await ui.click("auto");
    observe("poll", { requests, settled, resumed: ui.read() });
  },
  check: (p, trace, owed) =>
    (p.priority !== "none"
      ? differs("manual", "progress", trace[0]?.value, owed.settled)
      : undefined) ??
    differs("poll", "progress", trace.at(-1)?.value, owed) ??
    pass,
  calibrations: [
    {
      name: "extra automatic load",
      law: "progress",
      history: { constructed: "none" },
      corrupt: (trace) =>
        trace.map((entry) => ({
          ...entry,
          value: { ...(entry.value as object), requests: 2 },
        })),
    },
  ],
});
