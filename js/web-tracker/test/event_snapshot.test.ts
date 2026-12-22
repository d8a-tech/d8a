import test from "node:test";
import assert from "node:assert/strict";

import { installD8a } from "../src/install.ts";
import { createDispatcher } from "../src/runtime/dispatcher.ts";
import { createRuntimeState } from "../src/runtime/state.ts";
import { PROPERTY_ID, TRACKER_DOMAIN, getD8a, makeWindowMock, tick } from "./test-utils.ts";
import type { WindowMock } from "./test-utils.ts";

const PRODUCT = "https://shop.example.test/product/1";
const THANKS = "https://shop.example.test/thanks";
const SECOND_PROPERTY = "second-property";

/** A window whose timers run only when the test says so, as a page between two flushes. */
function makePage(overrides: Parameters<typeof makeWindowMock>[0] = {}) {
  const timers: Array<() => void> = [];
  const w = makeWindowMock({
    location: { href: PRODUCT, hostname: "shop.example.test", protocol: "https:" },
    setTimeout: ((fn: () => void) => timers.push(fn)) as WindowMock["setTimeout"],
    ...overrides,
    document: { title: "Product 1", ...overrides.document },
  });
  const go = (href: string, title: string) => {
    w.location!.href = href;
    w.document!.title = title;
  };
  const runTimers = async () => {
    for (const fn of timers.splice(0)) fn();
    for (let i = 0; i < 10; i += 1) await tick();
  };
  return { w, go, runTimers };
}

function makeDispatcher(
  w: WindowMock,
  { config = {}, set = {}, propertyIds = [PROPERTY_ID] }: Record<string, any> = {},
) {
  const state = createRuntimeState();
  state.propertyIds = propertyIds;
  state.propertyConfigs = Object.fromEntries(
    propertyIds.map((id: string) => [id, { server_container_url: TRACKER_DOMAIN, ...config }]),
  );
  state.set = set;
  return createDispatcher({ windowRef: w, getState: () => state });
}

/** `[event, URL, title]` of every hit sent. */
const sent = (w: WindowMock) =>
  w.fetchCalls.map(({ url }) => {
    const q = new URL(url).searchParams;
    return [q.get("en"), q.get("dl"), q.get("dt")];
  });

test("an event keeps its page when the visitor navigates before it is sent", async () => {
  // given
  const { w, go, runTimers } = makePage();
  const d = makeDispatcher(w, { propertyIds: [PROPERTY_ID, SECOND_PROPERTY] });

  // when
  d.enqueueEvent("add_to_cart", {});
  go(THANKS, "Thanks");
  await runTimers();

  // then: for every property
  assert.deepEqual(sent(w), [
    ["add_to_cart", PRODUCT, "Product 1"],
    ["add_to_cart", PRODUCT, "Product 1"],
  ]);
});

test("each event of a batch keeps its own page", async () => {
  // given
  const { w, go, runTimers } = makePage();
  const d = makeDispatcher(w);

  // when
  d.enqueueEvent("one", {});
  go(THANKS, "Thanks");
  d.enqueueEvent("two", {});
  go("https://shop.example.test/#/account", "Account");
  d.enqueueEvent("three", {});
  await runTimers();

  // then
  assert.deepEqual(sent(w), [
    ["one", PRODUCT, "Product 1"],
    ["two", THANKS, "Thanks"],
    ["three", "https://shop.example.test/#/account", "Account"],
  ]);
});

test("a title set after the event doesn't change it, on the same URL either", async () => {
  // given
  const { w, runTimers } = makePage();
  const d = makeDispatcher(w);

  // when
  d.enqueueEvent("page_view", {});
  w.document!.title = "Product 1 (in cart)";
  d.enqueueEvent("add_to_cart", {});
  await runTimers();

  // then
  assert.deepEqual(sent(w), [
    ["page_view", PRODUCT, "Product 1"],
    ["add_to_cart", PRODUCT, "Product 1 (in cart)"],
  ]);
});

test("a query string removed after the event stays on it", async () => {
  // given
  const landing = `${PRODUCT}?utm_source=news&utm_campaign=spring`;
  const { w, runTimers } = makePage({ location: { href: landing } });
  const d = makeDispatcher(w);

  // when
  d.enqueueEvent("page_view", {});
  w.history!.replaceState!({}, "", PRODUCT);
  await runTimers();

  // then
  assert.deepEqual(sent(w), [["page_view", landing, "Product 1"]]);
});

for (const { name, config, set, params } of [
  { name: "event", params: { page_location: "https://o.test/", page_title: "O" } },
  { name: "config", config: { page_location: "https://o.test/", page_title: "O" } },
  { name: "set", set: { page_location: "https://o.test/", page_title: "O" } },
]) {
  test(`${name} page_location and page_title win over the event's page`, async () => {
    // given
    const { w, go, runTimers } = makePage();
    const d = makeDispatcher(w, { config, set });

    // when
    d.enqueueEvent("add_to_cart", params || {});
    go(THANKS, "Thanks");
    await runTimers();

    // then
    assert.deepEqual(sent(w), [["add_to_cart", "https://o.test/", "O"]]);
  });
}

test("navigating while an earlier request is in flight doesn't move the next event", async () => {
  // given: a sequential flush waiting for its first response
  const responses: Array<() => void> = [];
  const { w, go, runTimers } = makePage();
  w.fetch = (url) => {
    w.fetchCalls.push({ url });
    return new Promise((ok) => responses.push(() => ok({ status: 204 })));
  };
  const d = makeDispatcher(w);
  d.enqueueEvent("one", {});
  d.enqueueEvent("two", {});
  await runTimers();
  assert.equal(w.fetchCalls.length, 1);

  // when
  go(THANKS, "Thanks");
  responses[0]();
  for (let i = 0; i < 10; i += 1) await tick();

  // then
  assert.deepEqual(sent(w), [
    ["one", PRODUCT, "Product 1"],
    ["two", PRODUCT, "Product 1"],
  ]);
});

test("on exit, a waiting event keeps its page and user_engagement has the current one", (t) => {
  // given
  t.mock.timers.enable({ apis: ["Date"], now: 1_000 });
  const { w, go } = makePage({ document: { hasFocus: () => true } as any });
  const d = makeDispatcher(w);
  d.attachLifecycleFlush();
  d.enqueueEvent("add_to_cart", {});
  go(THANKS, "Thanks");
  t.mock.timers.tick(3_000);

  // when
  for (const fn of w.__listeners.get("pagehide") || []) fn({});

  // then
  assert.deepEqual(sent(w), [
    ["user_engagement", THANKS, "Thanks"],
    ["add_to_cart", PRODUCT, "Product 1"],
  ]);
});

test("a held annotation keeps the page it was queued on", async () => {
  // given: annotations wait for the first successful ordinary send
  const { w, go, runTimers } = makePage();
  const d = makeDispatcher(w);
  d.enqueueEvent("note", {}, { annotation: true });
  go(THANKS, "Thanks");
  d.enqueueEvent("page_view", {});

  // when
  await runTimers();
  await runTimers();

  // then
  assert.deepEqual(sent(w), [
    ["page_view", THANKS, "Thanks"],
    ["note", PRODUCT, "Product 1"],
  ]);
});

test("installed: the automatic page_view keeps the landing page, without the linker's _dl", async () => {
  // given
  const { w, go, runTimers } = makePage({ location: { href: `${PRODUCT}?a=1&_dl=1*x*y` } });
  installD8a({ windowRef: w });
  const d8a = getD8a(w);

  // when
  d8a("js", new Date());
  d8a("config", PROPERTY_ID, { server_container_url: TRACKER_DOMAIN });
  go(THANKS, "Thanks");
  d8a("event", "page_view");
  await runTimers();

  // then
  assert.deepEqual(sent(w), [
    ["page_view", `${PRODUCT}?a=1`, "Product 1"],
    ["page_view", THANKS, "Thanks"],
  ]);
});

/** The query params of every hit sent. */
const hits = (w: WindowMock) => w.fetchCalls.map(({ url }) => new URL(url).searchParams);
const column = (w: WindowMock, ...keys: string[]) =>
  hits(w).map((q) => [q.get("en"), ...keys.map((k) => q.get(k))]);

/** An installed tracker, its timers run by the test. */
function install(overrides: Parameters<typeof makePage>[0] = {}) {
  const page = makePage(overrides);
  const { dispatcher } = installD8a({ windowRef: page.w });
  return { ...page, d8a: getD8a(page.w), dispatcher };
}
const endpoint = { server_container_url: TRACKER_DOMAIN };
const quiet = { ...endpoint, send_page_view: false };

for (const { name, key, wire } of [
  { name: "user ID", key: "user_id", wire: "uid" },
  { name: "client ID", key: "client_id", wire: "cid" },
  { name: "campaign", key: "campaign_name", wire: "cn" },
  { name: "content group", key: "content_group", wire: "ep.content_group" },
  { name: "page location", key: "page_location", wire: "dl" },
  { name: "page title", key: "page_title", wire: "dt" },
  { name: "page referrer", key: "page_referrer", wire: "dr" },
  { name: "language", key: "language", wire: "ul" },
  { name: "custom param", key: "plan", wire: "ep.plan" },
]) {
  test(`set: a ${name} changes only later events`, async () => {
    // given
    const { d8a, w, runTimers } = install();
    d8a("config", PROPERTY_ID, quiet);
    d8a("set", { [key]: "old.1" });

    // when
    d8a("event", "one");
    d8a("set", { [key]: "new.2" });
    d8a("event", "two");
    await runTimers();

    // then
    assert.deepEqual(column(w, wire), [
      ["one", "old.1"],
      ["two", "new.2"],
    ]);
  });
}

test("config: a repeated call changes only later events, per property", async () => {
  // given
  const { d8a, w, runTimers } = install();
  d8a("config", PROPERTY_ID, { ...quiet, user_id: "a1" });
  d8a("config", SECOND_PROPERTY, { ...quiet, user_id: "b1" });

  // when
  d8a("event", "one");
  d8a("config", PROPERTY_ID, { user_id: "a2", send_page_view: false });
  d8a("event", "two");
  await runTimers();

  // then
  assert.deepEqual(column(w, "tid", "uid"), [
    ["one", PROPERTY_ID, "a1"],
    ["one", SECOND_PROPERTY, "b1"],
    ["two", PROPERTY_ID, "a2"],
    ["two", SECOND_PROPERTY, "b1"],
  ]);
});

test("an event before its property's config is sent with that config", async () => {
  // given
  const { d8a, w, runTimers } = install();

  // when
  d8a("event", "early");
  d8a("config", PROPERTY_ID, { ...quiet, user_id: "u1" });
  await runTimers();

  // then
  assert.deepEqual(column(w, "tid", "uid"), [["early", PROPERTY_ID, "u1"]]);
});

const SEARCH = { location: { href: `${PRODUCT}?q=shoes`, search: "?q=shoes" } as any };

test("config, then set in the same code: automatic events have the set values", async () => {
  // given
  const { d8a, w, runTimers } = install(SEARCH);

  // when
  d8a("config", PROPERTY_ID, endpoint);
  d8a("set", { user_id: "u1" });
  w.document!.title = "Shoes";
  await tick();
  d8a("set", { user_id: "later" });
  await runTimers();

  // then
  assert.deepEqual(column(w, "uid", "dt"), [
    ["view_search_results", "u1", "Shoes"],
    ["page_view", "u1", "Shoes"],
  ]);
});

test("commands queued before the tracker loads: automatic events have the set values", async () => {
  // given
  const { w, runTimers } = makePage(SEARCH);
  (w as any).d8aLayer = [
    ["config", PROPERTY_ID, endpoint],
    ["set", { user_id: "u1" }],
  ];

  // when
  installD8a({ windowRef: w });
  await tick();
  await runTimers();

  // then
  assert.deepEqual(
    column(w, "uid").sort(),
    [
      ["page_view", "u1"],
      ["view_search_results", "u1"],
    ].sort(),
  );
});

test("the automatic page_view goes before an event sent in the same code", async () => {
  // given
  const { d8a, w, runTimers } = install();

  // when
  d8a("config", PROPERTY_ID, endpoint);
  d8a("event", "purchase");
  d8a("set", { user_id: "later" });
  await tick();
  await runTimers();

  // then
  assert.deepEqual(column(w, "uid", "_s"), [
    ["page_view", null, "1"],
    ["purchase", null, "2"],
  ]);
});

test("a URL changed in the same code as config: page_view keeps the landing page", async () => {
  // given
  const { d8a, go, w, runTimers } = install();

  // when
  d8a("config", PROPERTY_ID, endpoint);
  go(THANKS, "Thanks");
  await tick();
  await runTimers();

  // then
  assert.deepEqual(sent(w), [["page_view", PRODUCT, "Product 1"]]);
});

test("send_page_view: false sends nothing; each other config call sends one page_view", async () => {
  // given
  const { d8a, w, runTimers } = install();

  // when
  d8a("config", "off", quiet);
  d8a("config", PROPERTY_ID, endpoint);
  d8a("config", SECOND_PROPERTY, endpoint);
  await tick();
  await runTimers();

  // then
  assert.deepEqual(column(w, "tid"), [
    ["page_view", PROPERTY_ID],
    ["page_view", SECOND_PROPERTY],
  ]);
});

test("consent denied after the event applies to it", async () => {
  // given
  const { d8a, w, runTimers } = install();
  d8a("consent", "default", { analytics_storage: "granted" });
  d8a("config", PROPERTY_ID, quiet);

  // when
  d8a("event", "add_to_cart");
  d8a("consent", "update", { analytics_storage: "denied" });
  await runTimers();

  // then
  assert.equal(hits(w)[0].get("gcs"), "G110");
  assert.equal(w.document!.cookie, "");
});

test("endpoint and cookie settings are the ones at sending", async () => {
  // given
  const { d8a, w, runTimers } = install();
  d8a("config", PROPERTY_ID, { ...quiet, cookie_prefix: "old" });

  // when
  d8a("event", "add_to_cart");
  d8a("config", PROPERTY_ID, {
    server_container_url: "https://new.example.test",
    cookie_prefix: "new",
    send_page_view: false,
  });
  await runTimers();

  // then
  assert.match(w.fetchCalls[0].url, /^https:\/\/new\.example\.test/);
  assert.match(String(w.document!.cookie), /^new_d8a/);
});

test("an annotation doesn't end the wait of the automatic page_view", async () => {
  // given
  const { d8a, dispatcher, w, runTimers } = install();

  // when
  d8a("config", PROPERTY_ID, endpoint);
  dispatcher.enqueueEvent("note", {}, { annotation: true });
  d8a("set", { user_id: "u1" });
  await tick();
  await runTimers();

  // then
  assert.deepEqual(column(w, "uid")[0], ["page_view", "u1"]);
});

test("params changed after the event don't change it", async () => {
  // given
  const { d8a, w, runTimers } = install();
  d8a("config", PROPERTY_ID, quiet);
  const params = { step: "one" };

  // when
  d8a("event", "checkout", params);
  params.step = "two";
  await runTimers();

  // then
  assert.equal(hits(w)[0].get("ep.step"), "one");
});

test("a flush in the same code as config sends the automatic page_view", async () => {
  // given
  const { d8a, dispatcher, w } = install();

  // when
  d8a("config", PROPERTY_ID, endpoint);
  await dispatcher.flushNow();

  // then
  assert.deepEqual(column(w, "tid"), [["page_view", PROPERTY_ID]]);
});
