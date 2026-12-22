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

const TWO_CONFIGS = [
  ["config", PROPERTY_ID, { ...endpoint, user_id: "A", page_title: "first" }],
  ["config", PROPERTY_ID, { user_id: "B", page_title: "second", send_page_view: false }],
];
const AUTOMATIC = ["page_view", "view_search_results"];

/** Runs the commands on a page with a search term, before or after the tracker loads. */
async function runCommands(
  when: "live" | "preloaded",
  commands: unknown[][],
  after?: unknown[],
  page = SEARCH,
) {
  const { w, runTimers } = makePage(page);
  if (when === "preloaded") (w as any).d8aLayer = commands.map((c) => c.slice());
  installD8a({ windowRef: w });
  const d8a = getD8a(w);
  if (when === "live") for (const c of commands) d8a(...c);
  await tick();
  if (after) d8a(...after);
  await runTimers();
  return w;
}

for (const when of ["live", "preloaded"] as const) {
  test(`${when}: automatic events keep the values of the config call they come from`, async () => {
    // when
    const w = await runCommands(when, TWO_CONFIGS, ["event", "later"]);

    // then
    assert.deepEqual(
      column(w, "uid", "dt").sort(),
      [["later", "B", "second"], ...AUTOMATIC.map((en) => [en, "A", "first"])].sort(),
    );
  });

  test(`${when}: a set between two config calls reaches the automatic events`, async () => {
    // when
    const w = await runCommands(when, [
      TWO_CONFIGS[0],
      ["set", { content_group: "from-set" }],
      TWO_CONFIGS[1],
    ]);

    // then
    assert.deepEqual(
      column(w, "uid", "ep.content_group").sort(),
      AUTOMATIC.map((en) => [en, "A", "from-set"]),
    );
  });

  test(`${when}: a set right after config doesn't win over the config value`, async () => {
    // when
    const w = await runCommands(when, [
      ["config", PROPERTY_ID, { ...endpoint, user_id: "from-config" }],
      ["set", { user_id: "from-set", page_title: "from-set" }],
    ]);

    // then
    assert.deepEqual(
      column(w, "uid", "dt").sort(),
      AUTOMATIC.map((en) => [en, "from-config", "from-set"]),
    );
  });

  for (const { name, first, second, want } of [
    {
      name: "search parameter",
      first: { site_search_query_params: ["q"] },
      second: { site_search_query_params: ["alt"] },
      want: [["A", "shoes"]],
    },
    {
      name: "search turned on",
      first: { site_search_enabled: false },
      second: { site_search_enabled: true },
      want: [],
    },
    {
      name: "search turned off",
      first: { site_search_enabled: true },
      second: { site_search_enabled: false },
      want: [["A", "shoes"]],
    },
  ]) {
    test(`${when}: a second config doesn't change the search event: ${name}`, async () => {
      // when
      const w = await runCommands(
        when,
        [
          ["config", PROPERTY_ID, { ...quiet, user_id: "A", ...first }],
          ["config", PROPERTY_ID, { user_id: "B", send_page_view: false, ...second }],
        ],
        undefined,
        { location: { href: `${PRODUCT}?q=shoes&alt=boots`, search: "?q=shoes&alt=boots" } as any },
      );

      // then
      assert.deepEqual(
        column(w, "uid", "ep.search_term"),
        want.map((values) => ["view_search_results", ...values]),
      );
    });
  }

  test(`${when}: each property's automatic events have its own first config`, async () => {
    // when
    const w = await runCommands(when, [
      ["config", PROPERTY_ID, { ...endpoint, user_id: "A" }],
      ["config", SECOND_PROPERTY, { ...endpoint, user_id: "B" }],
      ["config", PROPERTY_ID, { user_id: "C", send_page_view: false }],
    ]);

    // then: live, the search event is sent once, for the properties configured by then
    const search = when === "live" ? [[PROPERTY_ID, "A"]] : [[PROPERTY_ID, "A"], [SECOND_PROPERTY, "B"]]; // prettier-ignore
    assert.deepEqual(
      column(w, "tid", "uid").sort(),
      [
        ["page_view", PROPERTY_ID, "A"],
        ["page_view", SECOND_PROPERTY, "B"],
        ...search.map((s) => ["view_search_results", ...s]),
      ].sort(),
    );
  });
}

for (const { name, event = {}, config = {}, set = {}, want } of [
  { name: "event", event: "event", config: "config", set: "set", want: "event" },
  { name: "config", config: "config", set: "set", want: "config" },
  { name: "set", set: "set", want: "set" },
  { name: "browser default", want: "Product 1" },
].map((c) => ({
  name: c.name,
  want: c.want,
  ...Object.fromEntries(
    (["event", "config", "set"] as const).filter((k) => c[k]).map((k) => [k, { page_title: c[k] }]),
  ),
})) as Array<Record<string, any>>) {
  test(`precedence: the ${name} value wins, with set right after config`, async () => {
    // given
    const { d8a, w, runTimers } = install();

    // when
    d8a("config", PROPERTY_ID, { ...endpoint, ...config });
    d8a("set", set);
    d8a("event", "e1", event);
    await runTimers();

    // then: the automatic page_view has no event value
    const automatic = name === "event" ? "config" : want;
    assert.deepEqual(column(w, "dt"), [
      ["page_view", automatic],
      ["e1", want],
    ]);
  });
}

test("one items object changed and sent again: each event has its own quantity", async () => {
  // given
  const { d8a, w, runTimers } = install();
  d8a("config", PROPERTY_ID, quiet);
  const items = [{ item_id: "abc", quantity: 1 }];

  // when
  d8a("event", "add_to_cart", { items });
  items[0].quantity = 2;
  d8a("event", "purchase", { items });
  items[0].quantity = 3;
  items.push({ item_id: "late", quantity: 1 });
  await runTimers();

  // then
  assert.deepEqual(column(w, "pr1", "pr2"), [
    ["add_to_cart", "idabc~qt1", null],
    ["purchase", "idabc~qt2", null],
  ]);
});

test("a send_to array changed after the event doesn't move it to another property", async () => {
  // given
  const { d8a, w, runTimers } = install();
  d8a("config", PROPERTY_ID, quiet);
  d8a("config", SECOND_PROPERTY, quiet);
  const destinations = [PROPERTY_ID];

  // when
  d8a("event", "purchase", { send_to: destinations });
  destinations[0] = SECOND_PROPERTY;
  await runTimers();

  // then
  assert.deepEqual(column(w, "tid"), [["purchase", PROPERTY_ID]]);
});

for (const command of ["set", "config"] as const) {
  test(`${command}: a nested value changed after the call doesn't reach events`, async () => {
    // given
    const { d8a, w, runTimers } = install();
    d8a("config", PROPERTY_ID, quiet);
    const items = [{ item_id: "abc", quantity: 1 }];
    const list = ["x"];

    // when
    if (command === "set") {
      d8a("set", { items });
      d8a("set", "list", list);
    } else {
      d8a("config", PROPERTY_ID, { send_page_view: false, site_search_query_params: list });
    }
    items[0].quantity = 9;
    list.push("y");
    d8a("event", "e1");
    await runTimers();

    // then
    if (command === "set") {
      assert.deepEqual(column(w, "pr1", "ep.list"), [["e1", "idabc~qt1", "x"]]);
    } else {
      const { consumer } = installD8a({ windowRef: w });
      const cfg = consumer.getState().propertyConfigs[PROPERTY_ID];
      assert.deepEqual(cfg.site_search_query_params, ["x"]);
    }
  });
}

test("params that can't be copied are kept as they are and don't break the event", async () => {
  // given
  const { d8a, w, runTimers } = install();
  d8a("config", PROPERTY_ID, quiet);
  const circular: Record<string, unknown> = { name: "loop" };
  circular.self = circular;
  const when = new Date(0);

  // when
  d8a("event", "e1", { circular, callback: () => 1, when, plan: "pro" });
  await runTimers();

  // then
  assert.deepEqual(column(w, "ep.plan", "ep.when"), [["e1", "pro", String(when)]]);
});

test("max_batch_size 1: automatic events are sent once, in order, with the set values", async () => {
  // given
  const { d8a, w, runTimers } = install(SEARCH);

  // when
  d8a("config", PROPERTY_ID, { ...endpoint, max_batch_size: 1 });
  d8a("set", { user_id: "u1" });
  d8a("event", "purchase");
  await runTimers();

  // then
  assert.deepEqual(column(w, "uid"), [
    ["view_search_results", "u1"],
    ["page_view", "u1"],
    ["purchase", "u1"],
  ]);
});

test("a set in a later microtask doesn't reach the automatic page_view", async () => {
  // given
  const { d8a, w, runTimers } = install();

  // when
  d8a("config", PROPERTY_ID, endpoint);
  await Promise.resolve();
  d8a("set", { user_id: "later" });
  await runTimers();

  // then
  assert.deepEqual(column(w, "uid"), [["page_view", null]]);
});
