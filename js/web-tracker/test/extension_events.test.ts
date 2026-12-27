import test from "node:test";
import assert from "node:assert/strict";

import { createDispatcher } from "../src/runtime/dispatcher.ts";
import { createRuntimeState } from "../src/runtime/state.ts";
import { PROPERTY_ID, TRACKER_DOMAIN, makeWindowMock } from "./test-utils.ts";

type Timers = { run: () => void; pending: () => number; ids: () => number[] };

function setup({ fetchNeverResolves = false } = {}) {
  // Timers run only when the test runs them.
  const scheduled = new Map<number, () => void>();
  let nextTimer = 1;
  const w = makeWindowMock({
    setTimeout: (fn: () => void) => {
      scheduled.set(nextTimer, fn);
      return nextTimer++;
    },
    clearTimeout: (id: number) => {
      scheduled.delete(id);
    },
  });
  const timers: Timers = {
    run: () => {
      const due = [...scheduled.values()];
      scheduled.clear();
      for (const fn of due) fn();
    },
    pending: () => scheduled.size,
    ids: () => [...scheduled.keys()],
  };
  if (fetchNeverResolves) {
    w.fetch = (url: string, opts?: unknown) => {
      w.fetchCalls.push({ url, opts });
      return new Promise(() => {});
    };
  }
  const state = createRuntimeState();
  state.propertyIds = [PROPERTY_ID];
  state.propertyConfigs = {
    [PROPERTY_ID]: { server_container_url: `${TRACKER_DOMAIN}/${PROPERTY_ID}/d/c` },
  };
  const d = createDispatcher({ windowRef: w, getState: () => state });
  return { w, d, state, timers };
}

const settle = async () => {
  for (let i = 0; i < 20; i++) await new Promise((r) => setImmediate(r));
};

/** Each fetch waits until the test resolves it; `requests` lists them in start order. */
function controlFetch(w: ReturnType<typeof makeWindowMock>) {
  const requests: Array<{ en: string | null; resolve: (res: { status: number }) => void }> = [];
  w.fetch = (url: string, opts?: unknown) => {
    w.fetchCalls.push({ url, opts });
    return new Promise((resolve) =>
      requests.push({ en: sentParams({ url, opts }).get("en"), resolve }),
    );
  };
  return requests;
}

const sentNames = (w: ReturnType<typeof makeWindowMock>) =>
  w.fetchCalls.map((c) => sentParams(c).get("en"));

/** Runs timers and settles until nothing more is scheduled. */
async function drain(timers: Timers) {
  await settle();
  for (let i = 0; i < 10 && timers.pending() > 0; i++) {
    timers.run();
    await settle();
  }
}

/** Freezes Date.now, so no engagement time accrues (pagehide then adds no user_engagement). */
function freezeClock() {
  const realNow = Date.now;
  const now = realNow();
  Date.now = () => now;
  return () => {
    Date.now = realNow;
  };
}

/** Leaves the page: fires the dispatcher's pagehide listeners. */
function pagehide(w: ReturnType<typeof makeWindowMock>) {
  for (const fn of w.__listeners.get("pagehide") || []) fn();
}

const consentDependent = ({
  analyticsStorageDenied,
}: {
  analyticsStorageDenied: boolean;
}): Record<string, string> =>
  analyticsStorageDenied ? { _bse: "reduced" } : { _bsh: "h", _bse: "full" };

function sentParams(call: { url: string; opts?: unknown }) {
  const body = (call.opts as { body?: string } | undefined)?.body;
  return body != null ? new URLSearchParams(body) : new URL(call.url).searchParams;
}

test("wireParams are sent without the ep. prefix", async () => {
  // given
  const { w, d } = setup();

  // when
  d.enqueueEvent("ext_event", { plain: "x" }, { wireParams: { _xa: "1", _xb: "two" } });
  await d.flushNow();

  // then
  const p = sentParams(w.fetchCalls[0]);
  assert.equal(p.get("en"), "ext_event");
  assert.equal(p.get("_xa"), "1");
  assert.equal(p.get("_xb"), "two");
  assert.equal(p.get("ep.plain"), "x");
  assert.equal(p.get("ep._xa"), null);
});

test("a hit with a long query string is sent in the POST body", async () => {
  // given
  const { w, d } = setup();
  const big = JSON.stringify({ data: "y".repeat(3000) });

  // when
  d.enqueueEvent("short_event", {});
  d.enqueueEvent("long_event", {}, { wireParams: { _xj: big } });
  await d.flushNow();

  // then
  const [shortCall, longCall] = w.fetchCalls;
  assert.equal((shortCall.opts as { body?: string }).body, undefined);
  assert.equal(new URL(shortCall.url).searchParams.get("en"), "short_event");
  assert.equal(longCall.url, `${TRACKER_DOMAIN}/${PROPERTY_ID}/d/c`);
  const p = sentParams(longCall);
  assert.equal(p.get("en"), "long_event");
  assert.equal(p.get("_xj"), big);
  assert.equal(p.get("tid"), PROPERTY_ID);
});

test("an annotation event leaves the engagement time to the next event and sends no _et", async () => {
  // given
  const realNow = Date.now;
  let now = 1_000;
  Date.now = () => now;
  try {
    const { w, d } = setup();
    d.enqueueEvent("page_view", {});
    await d.flushNow();
    now += 4_000;

    // when
    d.enqueueEvent("ext_event", {}, { annotation: true });
    d.enqueueEvent("user_engagement", {});
    await d.flushNow();

    // then
    assert.equal(sentParams(w.fetchCalls[1]).get("_et"), null);
    assert.equal(sentParams(w.fetchCalls[2]).get("_et"), "4000");
  } finally {
    Date.now = realNow;
  }
});

test("an annotation event changes no session, counter or cookie state for the next hit", async () => {
  // given: the same visit with and without an annotation event between two page views
  // (fixed clock and randomness, so both runs generate the same client ID)
  const realNow = Date.now;
  const realRandom = Math.random;
  const visit = async (withAnnotation: boolean) => {
    let now = 1_000;
    Date.now = () => now;
    Math.random = () => 0.5;
    const { w, d } = setup();
    d.enqueueEvent("page_view", {});
    await d.flushNow();
    now += 20 * 60 * 1000;
    if (withAnnotation) {
      d.enqueueEvent("ext_event", {}, { annotation: true });
      await d.flushNow();
    }
    now += 15 * 60 * 1000;
    d.enqueueEvent("page_view", {});
    await d.flushNow();
    const last = sentParams(w.fetchCalls[w.fetchCalls.length - 1]);
    return {
      cookie: w.document.cookie,
      params: Object.fromEntries(
        ["sid", "sct", "seg", "_s", "_et", "cid"].map((k) => [k, last.get(k)]),
      ),
    };
  };
  try {
    // when
    const without = await visit(false);
    const withAnnotation = await visit(true);

    // then: 35 minutes after the first page view the session timed out in both runs, and the
    // annotation 20 minutes in neither kept it alive nor advanced anything
    assert.deepEqual(withAnnotation, without);
  } finally {
    Date.now = realNow;
    Math.random = realRandom;
  }
});

test("an annotation event as the first event writes no cookie", async () => {
  const restoreClock = freezeClock();
  try {
    // given: no ordinary event, so the annotation leaves with the exit flush
    const { w, d } = setup();
    d.attachLifecycleFlush();
    d.enqueueEvent("ext_event", {}, { annotation: true });

    // when
    pagehide(w);
    await settle();

    // then
    assert.equal(w.fetchCalls.length, 1);
    assert.equal(w.document.cookie, "");
    assert.equal(sentParams(w.fetchCalls[0]).get("_s"), "0");
  } finally {
    restoreClock();
  }
});

test("a concurrent flush starts every request before any response", () => {
  // given
  const { w, d } = setup({ fetchNeverResolves: true });
  d.enqueueEvent("a", {});
  d.enqueueEvent("b", {});
  d.enqueueEvent("c", {});

  // when
  void d.flushNow({ concurrent: true });

  // then
  assert.deepEqual(
    w.fetchCalls.map((c) => new URL(c.url).searchParams.get("en")),
    ["a", "b", "c"],
  );
});

test("a regular flush waits for each request before sending the next", () => {
  // given
  const { w, d } = setup({ fetchNeverResolves: true });
  d.enqueueEvent("a", {});
  d.enqueueEvent("b", {});

  // when
  void d.flushNow();

  // then
  assert.equal(w.fetchCalls.length, 1);
});

test("a wireParams function is resolved when sent, with that hit's consent", async () => {
  // given: granted when the event is queued
  const { w, d, state } = setup();
  state.consent = { analytics_storage: "granted" };
  const seen: boolean[] = [];
  d.enqueueEvent(
    "ext_event",
    {},
    {
      wireParams: ({ analyticsStorageDenied }) => {
        seen.push(analyticsStorageDenied);
        return { _xc: analyticsStorageDenied ? "reduced" : "full" };
      },
    },
  );

  // when: denied before the batch is sent
  state.consent = { analytics_storage: "denied" };
  await d.flushNow();

  // then
  const p = sentParams(w.fetchCalls[0]);
  assert.deepEqual(seen, [true]);
  assert.equal(p.get("_xc"), "reduced");
  assert.match(p.get("gcs") || "", /^G1.0$/);
});

test("a wireParams function returning null or throwing drops only that event", async () => {
  // given
  const { w, d, state } = setup();

  // when
  d.enqueueEvent("dropped", {}, { wireParams: () => null });
  d.enqueueEvent(
    "broken",
    {},
    {
      wireParams: () => {
        throw new Error("extension bug");
      },
    },
  );
  d.enqueueEvent("kept", {}, { wireParams: () => ({ _xd: "1" }) });
  await d.flushNow();

  // then
  assert.deepEqual(
    w.fetchCalls.map((c) => sentParams(c).get("en")),
    ["kept"],
  );
  assert.equal(sentParams(w.fetchCalls[0]).get("_s"), "1");
  assert.equal(state.hitCounter, 1);
});

test("consent revoked while a sequential flush is in flight applies to the next event", async () => {
  // given: granted consent, a page view and an extension event in one normal flush, and a
  // request barrier that holds the first request until the test releases it
  const { w, d, state } = setup();
  state.consent = { analytics_storage: "granted" };
  const releases: Array<() => void> = [];
  w.fetch = (url: string, opts?: unknown) => {
    w.fetchCalls.push({ url, opts });
    return new Promise((resolve) => releases.push(() => resolve({ status: 204 })));
  };
  d.enqueueEvent("page_view", {});
  d.enqueueEvent(
    "bot_environment",
    {},
    {
      wireParams: ({ analyticsStorageDenied }): Record<string, string> =>
        analyticsStorageDenied ? { _bse: "reduced" } : { _bsh: "h", _bse: "full" },
    },
  );
  const flushing = d.flushNow();
  while (w.fetchCalls.length < 1) await new Promise((r) => setImmediate(r));

  // when: consent is revoked while the first request is in flight
  state.consent = { analytics_storage: "denied" };
  releases[0]();
  while (w.fetchCalls.length < 2) await new Promise((r) => setImmediate(r));
  releases[1]();
  await flushing;

  // then
  assert.equal(w.fetchCalls.length, 2);
  const first = sentParams(w.fetchCalls[0]);
  const second = sentParams(w.fetchCalls[1]);
  assert.equal(first.get("en"), "page_view");
  assert.match(first.get("gcs") || "", /^G1.1$/);
  assert.equal(second.get("en"), "bot_environment");
  assert.match(second.get("gcs") || "", /^G1.0$/);
  assert.equal(second.get("_bsh"), null);
  assert.equal(second.get("_bse"), "reduced");
  assert.ok(state.anonCid);
  assert.equal(second.get("cid"), state.anonCid);
  assert.notEqual(first.get("cid"), state.anonCid);
});

test("an annotation after consent is granted keeps the page's anonymous cid and writes no cookie", async () => {
  // given: a fresh page under denied consent, then the grant
  const { w, d, state } = setup();
  state.consent = { analytics_storage: "denied" };
  d.enqueueEvent("page_view", {});
  await d.flushNow();
  state.consent = { analytics_storage: "granted" };

  // when
  d.enqueueEvent("ext_event", {}, { annotation: true });
  await d.flushNow();

  // then
  const before = sentParams(w.fetchCalls[0]).get("cid");
  assert.ok(before);
  assert.equal(sentParams(w.fetchCalls[1]).get("cid"), before);
  assert.equal(w.document.cookie, "");
});

test("an annotation under denied consent ignores a client cookie from an earlier visit", async () => {
  const restoreClock = freezeClock();
  try {
    // given
    const { w, d, state } = setup();
    w.document.cookie = "_d8a=C1.1.111.222";
    state.consent = { analytics_storage: "denied" };
    d.attachLifecycleFlush();
    d.enqueueEvent("ext_event", {}, { annotation: true });

    // when: no ordinary event, so it leaves with the exit flush
    pagehide(w);
    await settle();

    // then
    const cid = sentParams(w.fetchCalls[0]).get("cid");
    assert.equal(cid, state.anonCid);
    assert.notEqual(cid, "111.222");
  } finally {
    restoreClock();
  }
});

test("an annotation with consent uses a valid client cookie, else the anonymous cid", async () => {
  const restoreClock = freezeClock();
  try {
    const cases = [
      { cookie: "_d8a=C1.1.111.222", expected: (_anon: string | null) => "111.222" },
      { cookie: "_d8a=not-a-client-cookie", expected: (anon: string | null) => anon },
    ];
    for (const c of cases) {
      // given
      const { w, d, state } = setup();
      w.document.cookie = c.cookie;
      state.consent = { analytics_storage: "granted" };
      d.attachLifecycleFlush();
      d.enqueueEvent("ext_event", {}, { annotation: true });

      // when: no ordinary event, so it leaves with the exit flush
      pagehide(w);
      await settle();

      // then: never sent without a cid
      const cid = sentParams(w.fetchCalls[0]).get("cid");
      assert.ok(cid, c.cookie);
      assert.equal(cid, c.expected(state.anonCid ?? null), c.cookie);
      assert.equal(w.document.cookie, c.cookie, "the cookie is left as it was");
    }
  } finally {
    restoreClock();
  }
});

test("an annotation is not sent before an ordinary send succeeded", async () => {
  // given
  const { w, d, timers } = setup();
  d.enqueueEvent("note", {}, { annotation: true });

  // when
  await d.flushNow();
  await d.flushNow({ concurrent: true });
  timers.run();
  await settle();

  // then: nothing sent and no timer left armed
  assert.equal(w.fetchCalls.length, 0);
  assert.equal(timers.pending(), 0);
});

test("held annotations don't block ordinary events", async () => {
  // given: one event per batch, an annotation queued ahead of the page view
  const { w, d, state } = setup();
  state.propertyConfigs[PROPERTY_ID].max_batch_size = 1;
  d.enqueueEvent("note", {}, { annotation: true });

  // when
  d.enqueueEvent("page_view", {});

  // then: the page view is sent first, the annotation after it
  assert.deepEqual(sentNames(w), ["page_view"]);
  await settle();
  assert.deepEqual(sentNames(w), ["page_view", "note"]);
});

test("a concurrent flush starts no annotation while the first ordinary send is in flight", async () => {
  // given: the page view's request is held
  const { w, d, timers } = setup();
  const requests = controlFetch(w);
  d.enqueueEvent("note1", {}, { annotation: true });
  d.enqueueEvent("page_view", {});
  d.enqueueEvent("note2", {}, { annotation: true });
  void d.flushNow();

  // when
  void d.flushNow({ concurrent: true });
  await settle();

  // then
  assert.deepEqual(sentNames(w), ["page_view"]);

  // and when the page view's request succeeds, the annotations follow in order
  requests[0].resolve({ status: 204 });
  await drain(timers);
  requests[1].resolve({ status: 204 });
  await drain(timers);
  assert.deepEqual(sentNames(w), ["page_view", "note1", "note2"]);
});

test("the first successful destination releases annotations while another is pending", async () => {
  // given: two properties; the page view goes to both
  const { w, d, state, timers } = setup();
  const other = "11111111-2222-3333-4444-555555555555";
  state.propertyIds = [PROPERTY_ID, other];
  state.propertyConfigs[other] = { server_container_url: `${TRACKER_DOMAIN}/${other}/d/c` };
  const requests = controlFetch(w);
  d.enqueueEvent("page_view", {});
  d.enqueueEvent("note", {}, { annotation: true });
  void d.flushNow();
  await settle();
  assert.equal(requests.length, 2);

  // when: the first property's request succeeds, the second stays pending
  requests[0].resolve({ status: 204 });
  await drain(timers);

  // then: an annotation request has started
  assert.ok(requests.slice(2).some((r) => r.en === "note"));
});

test("a failed ordinary send keeps annotations held until a later one succeeds", async () => {
  const failures: Array<{ name: string; fetch: () => Promise<{ status: number }> }> = [
    { name: "a 400 response", fetch: async () => ({ status: 400 }) },
    { name: "exhausted retries", fetch: async () => Promise.reject(new Error("offline")) },
  ];
  for (const failure of failures) {
    // given: the first ordinary send fails
    const { w, d, timers } = setup();
    let failing = true;
    w.fetch = (url: string, opts?: unknown) => {
      w.fetchCalls.push({ url, opts });
      return failing ? failure.fetch() : Promise.resolve({ status: 204 });
    };
    d.enqueueEvent("page_view", {});
    d.enqueueEvent("note", {}, { annotation: true });
    await d.flushNow();
    await drain(timers);
    assert.equal(sentNames(w).filter((n) => n === "note").length, 0, failure.name);
    assert.equal(timers.pending(), 0, failure.name);

    // when: a later ordinary send succeeds
    failing = false;
    d.enqueueEvent("click", {});
    await d.flushNow();
    await drain(timers);

    // then: the annotation is sent once, after it
    const names = sentNames(w);
    assert.deepEqual(names.slice(-2), ["click", "note"], failure.name);
    assert.equal(names.filter((n) => n === "note").length, 1, failure.name);
  }
});

test("a beacon releases annotations only when the browser queued it", async () => {
  for (const queued of [false, true]) {
    // given
    const { w, d, timers } = setup();
    const beacons: string[] = [];
    w.navigator!.sendBeacon = (url: string | URL, data?: unknown) => {
      beacons.push(
        new URLSearchParams(String(data ?? new URL(String(url)).search)).get("en") || "",
      );
      return queued;
    };
    d.enqueueEvent("note", {}, { annotation: true });
    d.enqueueEvent("page_view", {});

    // when
    await d.flushNow({ useBeacon: true });
    await settle();
    await d.flushNow({ useBeacon: true });
    await settle();

    // then
    assert.equal(beacons[0], "page_view");
    assert.equal(beacons.includes("note"), queued, `queued=${queued}`);
    assert.equal(timers.pending(), 0);
  }
});

test("held annotations follow the confirmed page view without another timer", async () => {
  // given
  const { w, d, timers } = setup();
  const requests = controlFetch(w);
  d.enqueueEvent("page_view", {});
  d.enqueueEvent("note1", {}, { annotation: true });
  d.enqueueEvent("note2", {}, { annotation: true });
  timers.run();
  await settle();
  assert.deepEqual(sentNames(w), ["page_view"]);

  // when: the requests succeed one after another, and no timer runs
  requests[0].resolve({ status: 204 });
  await settle();
  requests[1].resolve({ status: 204 });
  await settle();

  // then
  assert.deepEqual(sentNames(w), ["page_view", "note1", "note2"]);
});

test("releasing annotations leaves queued ordinary events on their timer, in order", async () => {
  // given: two clicks are recorded while the page view is in flight
  const { w, d, timers } = setup();
  const requests = controlFetch(w);
  d.enqueueEvent("note", {}, { annotation: true });
  d.enqueueEvent("page_view", {});
  timers.run();
  await settle();
  d.enqueueEvent("click1", {});
  d.enqueueEvent("click2", {});
  const armed = timers.ids();
  assert.equal(armed.length, 1);

  // when
  requests[0].resolve({ status: 204 });
  await settle();

  // then: only the annotation is sent, and the clicks' timer is the same one
  assert.deepEqual(sentNames(w), ["page_view", "note"]);
  assert.deepEqual(timers.ids(), armed);

  // and when it runs
  w.fetch = (url: string, opts?: unknown) => {
    w.fetchCalls.push({ url, opts });
    return Promise.resolve({ status: 204 });
  };
  timers.run();
  await settle();
  assert.deepEqual(sentNames(w), ["page_view", "note", "click1", "click2"]);
});

test("an annotation recorded during the release waits for the timer", async () => {
  // given: two held annotations, the first of them in flight
  const { w, d, timers } = setup();
  const requests = controlFetch(w);
  d.enqueueEvent("page_view", {});
  d.enqueueEvent("note1", {}, { annotation: true });
  d.enqueueEvent("note2", {}, { annotation: true });
  timers.run();
  await settle();
  requests[0].resolve({ status: 204 });
  await settle();
  assert.deepEqual(sentNames(w), ["page_view", "note1"]);

  // when: another one is recorded, then the held ones succeed
  d.enqueueEvent("late", {}, { annotation: true });
  const armed = timers.ids();
  assert.equal(armed.length, 1);
  requests[1].resolve({ status: 204 });
  await settle();
  requests[2].resolve({ status: 204 });
  await settle();

  // then: only the held ones were sent, and the timer is the same one
  assert.deepEqual(sentNames(w), ["page_view", "note1", "note2"]);
  assert.deepEqual(timers.ids(), armed);

  // and when it runs
  timers.run();
  await settle();
  assert.deepEqual(sentNames(w), ["page_view", "note1", "note2", "late"]);
});

test("every held annotation is released once, without a timer, beyond one batch", async () => {
  // given: the maximum held, more than a batch (25)
  const { w, d } = setup();
  const expected = Array.from({ length: 32 }, (_, i) => `note${i}`);
  for (const name of expected) d.enqueueEvent(name, {}, { annotation: true });
  d.enqueueEvent("page_view", {});

  // when: no timer runs
  await d.flushNow();
  for (let i = 0; i < 10; i++) await settle();

  // then
  assert.deepEqual(sentNames(w), ["page_view", ...expected]);
});

test("a page left while the page view is in flight sends each annotation once", async () => {
  const restoreClock = freezeClock();
  try {
    // given
    const { w, d, timers } = setup();
    const requests = controlFetch(w);
    d.attachLifecycleFlush();
    d.enqueueEvent("note1", {}, { annotation: true });
    d.enqueueEvent("note2", {}, { annotation: true });
    d.enqueueEvent("page_view", {});
    void d.flushNow();
    await settle();

    // when: the page is left, then the page view succeeds
    pagehide(w);
    await settle();
    assert.deepEqual(sentNames(w), ["page_view", "note1", "note2"]);
    for (const request of requests) request.resolve({ status: 204 });
    await drain(timers);

    // then
    assert.deepEqual(sentNames(w), ["page_view", "note1", "note2"]);
  } finally {
    restoreClock();
  }
});

test("a page left during the release sends the remaining annotations once", async () => {
  const restoreClock = freezeClock();
  try {
    // given: the page view succeeded and the first annotation is in flight
    const { w, d, timers } = setup();
    const requests = controlFetch(w);
    d.attachLifecycleFlush();
    for (const name of ["note1", "note2", "note3"]) {
      d.enqueueEvent(name, {}, { annotation: true });
    }
    d.enqueueEvent("page_view", {});
    void d.flushNow();
    await settle();
    requests[0].resolve({ status: 204 });
    await settle();
    assert.deepEqual(sentNames(w), ["page_view", "note1"]);

    // when
    pagehide(w);

    // then: the others start at once, and nothing is repeated afterwards
    assert.deepEqual(sentNames(w), ["page_view", "note1", "note2", "note3"]);
    for (const request of requests) request.resolve({ status: 204 });
    await drain(timers);
    assert.deepEqual(sentNames(w), ["page_view", "note1", "note2", "note3"]);
  } finally {
    restoreClock();
  }
});

test("annotations beyond the held limit are dropped", async () => {
  // given: 33 annotations held
  const { w, d, timers } = setup();
  for (let i = 0; i < 33; i++) d.enqueueEvent(`note${i}`, {}, { annotation: true });

  // when
  d.enqueueEvent("page_view", {});
  await d.flushNow();
  await drain(timers);

  // then: the first 32 are sent, the newest is dropped
  const notes = sentNames(w).filter((n) => n?.startsWith("note"));
  assert.equal(notes.length, 32);
  assert.equal(notes[31], "note31");
});

test("pagehide sends held annotations; a hidden tab or a bfcache restore keeps the hold", async () => {
  const restoreClock = freezeClock();
  try {
    // given
    const { w, d } = setup();
    d.attachLifecycleFlush();
    d.enqueueEvent("note1", {}, { annotation: true });

    // when: the tab is hidden
    w.document.hidden = true;
    for (const fn of w.__docListeners.get("visibilitychange") || []) fn();
    await settle();

    // then
    assert.deepEqual(sentNames(w), []);

    // when: the page is left
    pagehide(w);
    await settle();

    // then
    assert.deepEqual(sentNames(w), ["note1"]);

    // when: it is restored from the back/forward cache with no ordinary send yet
    for (const fn of w.__listeners.get("pageshow") || []) fn({ persisted: true });
    w.document.hidden = false;
    d.enqueueEvent("note2", {}, { annotation: true });
    await d.flushNow({ concurrent: true });
    await settle();

    // then
    assert.deepEqual(sentNames(w), ["note1"]);
  } finally {
    restoreClock();
  }
});

test("consent revoked mid-flush applies to an annotation behind the in-flight event", async () => {
  // given: an earlier successful ordinary send, then a click held ahead of an annotation in
  // the same batch
  const { w, d, state } = setup();
  state.consent = { analytics_storage: "granted" };
  const requests = controlFetch(w);
  d.enqueueEvent("page_view", {});
  const priming = d.flushNow();
  await settle();
  requests[0].resolve({ status: 204 });
  await priming;
  d.enqueueEvent("click", {});
  d.enqueueEvent("note", {}, { annotation: true, wireParams: consentDependent });
  const flushing = d.flushNow();
  await settle();
  assert.deepEqual(sentNames(w), ["page_view", "click"]);

  // when: consent is revoked while the click is in flight
  state.consent = { analytics_storage: "denied" };
  requests[1].resolve({ status: 204 });
  await settle();
  requests[2].resolve({ status: 204 });
  await flushing;

  // then: the annotation went in the same flush, with the denied payload
  const note = sentParams(w.fetchCalls[2]);
  assert.equal(note.get("en"), "note");
  assert.match(note.get("gcs") || "", /^G1.0$/);
  assert.equal(note.get("_bse"), "reduced");
  assert.equal(note.get("_bsh"), null);
});

test("consent revoked while an annotation is held applies when it is released", async () => {
  // given: granted; the page view's request is in flight and an annotation is held
  const { w, d, state, timers } = setup();
  state.consent = { analytics_storage: "granted" };
  const requests = controlFetch(w);
  d.enqueueEvent("page_view", {});
  void d.flushNow();
  await settle();
  d.enqueueEvent("note", {}, { annotation: true, wireParams: consentDependent });

  // when: consent is revoked, then the page view's request succeeds
  state.consent = { analytics_storage: "denied" };
  requests[0].resolve({ status: 204 });
  await drain(timers);

  // then
  assert.deepEqual(sentNames(w), ["page_view", "note"]);
  const note = sentParams(w.fetchCalls[1]);
  assert.match(note.get("gcs") || "", /^G1.0$/);
  assert.equal(note.get("_bse"), "reduced");
  assert.equal(note.get("_bsh"), null);
});

test("on exit with the gate closed, ordinary events take the bounded batch first", async () => {
  const restoreClock = freezeClock();
  try {
    // given: two slots per batch and [note1, note2, page_view] queued, none sent yet; the page is
    // gone before any response
    const { w, d, state } = setup({ fetchNeverResolves: true });
    state.propertyConfigs[PROPERTY_ID].max_batch_size = 2;
    d.attachLifecycleFlush();
    d.enqueueEvent("note1", {}, { annotation: true });
    d.enqueueEvent("note2", {}, { annotation: true });
    d.enqueueEvent("page_view", {});

    // when
    pagehide(w);
    await settle();

    // then: the page view first, then one annotation; the other stays queued
    assert.deepEqual(sentNames(w), ["page_view", "note1"]);
  } finally {
    restoreClock();
  }
});

test("on exit with only annotations queued, they fill the bounded batch", async () => {
  const restoreClock = freezeClock();
  try {
    // given
    const { w, d, state } = setup();
    state.propertyConfigs[PROPERTY_ID].max_batch_size = 2;
    d.attachLifecycleFlush();
    for (const name of ["note1", "note2", "note3"]) d.enqueueEvent(name, {}, { annotation: true });

    // when
    pagehide(w);
    await settle();

    // then
    assert.deepEqual(sentNames(w), ["note1", "note2"]);
  } finally {
    restoreClock();
  }
});
