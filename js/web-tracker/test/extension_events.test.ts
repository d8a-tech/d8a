import test from "node:test";
import assert from "node:assert/strict";

import { createDispatcher } from "../src/runtime/dispatcher.ts";
import { createRuntimeState } from "../src/runtime/state.ts";
import { PROPERTY_ID, TRACKER_DOMAIN, makeWindowMock } from "./test-utils.ts";

function setup({ fetchNeverResolves = false } = {}) {
  const w = makeWindowMock({ setTimeout: () => 1 });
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
  return { w, d, state };
}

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
  // given
  const { w, d } = setup();

  // when
  d.enqueueEvent("ext_event", {}, { annotation: true });
  await d.flushNow();

  // then
  assert.equal(w.fetchCalls.length, 1);
  assert.equal(w.document.cookie, "");
  assert.equal(sentParams(w.fetchCalls[0]).get("_s"), "0");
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
  // given
  const { w, d, state } = setup();
  w.document.cookie = "_d8a=C1.1.111.222";
  state.consent = { analytics_storage: "denied" };

  // when
  d.enqueueEvent("ext_event", {}, { annotation: true });
  await d.flushNow();

  // then
  const cid = sentParams(w.fetchCalls[0]).get("cid");
  assert.equal(cid, state.anonCid);
  assert.notEqual(cid, "111.222");
});

test("an annotation with consent uses a valid client cookie, else the anonymous cid", async () => {
  const cases = [
    { cookie: "_d8a=C1.1.111.222", expected: (_anon: string | null) => "111.222" },
    { cookie: "_d8a=not-a-client-cookie", expected: (anon: string | null) => anon },
  ];
  for (const c of cases) {
    // given
    const { w, d, state } = setup();
    w.document.cookie = c.cookie;
    state.consent = { analytics_storage: "granted" };

    // when
    d.enqueueEvent("ext_event", {}, { annotation: true });
    await d.flushNow();

    // then: never sent without a cid
    const cid = sentParams(w.fetchCalls[0]).get("cid");
    assert.ok(cid, c.cookie);
    assert.equal(cid, c.expected(state.anonCid ?? null), c.cookie);
    assert.equal(w.document.cookie, c.cookie, "the cookie is left as it was");
  }
});
