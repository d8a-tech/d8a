/** Events are recorded as they were when they happened, in real browsers and the built files. */
import { randomUUID } from "node:crypto";
import { expect, test, type Page } from "@playwright/test";

type Hit = Record<string, string>;
type Command = unknown[];

const PROPERTY = "property-1";
const go = (path: string, title: string) =>
  `history.pushState({}, "", ${JSON.stringify(path)}); document.title = ${JSON.stringify(title)};`;

for (const install of ["tag", "npm"]) {
  test.describe(install === "tag" ? "script tag" : "npm package", () => {
    /** Opens the page; `queued` commands wait in the data layer before the tracker loads. */
    async function open(page: Page, { query = "", queued = [] as Command[] } = {}) {
      const run = randomUUID();
      const config = { server_container_url: `/collect/${run}` };
      const withUrl = (c: Command) =>
        c[0] === "config" ? [c[0], c[1], { ...config, ...(c[2] as object) }] : c;
      if (queued.length > 0) {
        await page.addInitScript(
          (commands) => Object.assign(window, { d8aLayer: commands }),
          queued.map(withUrl),
        );
      }
      await page.goto(`/${install}/product${query}`);
      return {
        /** Runs the commands, and any code given as a string, in one task. */
        run: (...steps: Array<Command | string>) =>
          page.evaluate(
            (code) => window.eval(code),
            steps
              .map((s) => (typeof s === "string" ? s : `d8a(...${JSON.stringify(withUrl(s))});`))
              .join("\n") + "\n0;",
          ),
        /** The hits, once all the expected events arrived; engagement pings are left out. */
        hits: async (count: number, ...keys: string[]) => {
          const read = async () => {
            const all: Hit[] = await (await page.request.get(`/hits/${run}`)).json();
            return all.filter((h) => h.en !== "user_engagement");
          };
          await expect.poll(async () => (await read()).length).toBe(count);
          return (await read()).map((h) => [
            h.en,
            ...keys.map((k) => (k === "path" ? new URL(h.dl).pathname : (h[k] ?? null))),
          ]);
        },
      };
    }
    const product = `/${install}/product`;
    const quiet: Command = ["config", PROPERTY, { send_page_view: false }];

    test("events stay on their pages when the visitor navigates", async ({ page }) => {
      const p = await open(page);
      await p.run(quiet, ["event", "add_to_cart"], go("/cart", "Cart"), ["event", "view_cart"]);
      await p.run(go("/thanks", "Thanks"));
      expect(await p.hits(2, "path", "dt")).toEqual([
        ["add_to_cart", product, "Shop"],
        ["view_cart", "/cart", "Cart"],
      ]);
    });

    test("an event before leaving the page is sent with its page", async ({ page }) => {
      const p = await open(page);
      await p.run(quiet, ["event", "add_to_cart"], go("/cart", "Cart"));
      await page.goto("/blank");
      expect(await p.hits(1, "path", "dt")).toEqual([["add_to_cart", product, "Shop"]]);
    });

    test("set in the same code reaches the automatic page_view, later code doesn't", async ({
      page,
    }) => {
      const p = await open(page);
      await p.run(["config", PROPERTY, {}], ["set", { user_id: "u1" }]);
      await p.run(["set", { user_id: "later" }]);
      expect(await p.hits(1, "uid")).toEqual([["page_view", "u1"]]);
    });

    test("a redirect in the same code keeps the landing page", async ({ page }) => {
      const p = await open(page);
      await p.run(["config", PROPERTY, {}], go("/login", "Log in"));
      expect(await p.hits(1, "path", "dt")).toEqual([["page_view", product, "Shop"]]);
    });

    const twoConfigs: Command[] = [
      ["config", PROPERTY, { user_id: "A", page_title: "first", site_search_query_params: ["q"] }],
      [
        "config",
        PROPERTY,
        {
          user_id: "B",
          page_title: "second",
          send_page_view: false,
          site_search_query_params: ["alt"],
        },
      ],
    ];
    const automatic = [
      ["page_view", "A", "first", null],
      ["view_search_results", "A", "first", "shoes"],
    ];

    test("a second config doesn't change the automatic events", async ({ page }) => {
      const p = await open(page, { query: "?q=shoes&alt=boots" });
      await p.run(...twoConfigs);
      expect((await p.hits(2, "uid", "dt", "ep.search_term")).sort()).toEqual(automatic);
    });

    test("nor when both were queued before the tracker loaded", async ({ page }) => {
      const p = await open(page, { query: "?q=shoes&alt=boots", queued: twoConfigs });
      expect((await p.hits(2, "uid", "dt", "ep.search_term")).sort()).toEqual(automatic);
    });

    test("one items object changed between events keeps each quantity", async ({ page }) => {
      const p = await open(page);
      await p.run(
        quiet,
        `const items = [{ item_id: "abc", quantity: 1 }];
         d8a("event", "add_to_cart", { items }); items[0].quantity = 2;
         d8a("event", "purchase", { items }); items[0].quantity = 3;`,
      );
      expect(await p.hits(2, "pr1")).toEqual([
        ["add_to_cart", "idabc~qt1"],
        ["purchase", "idabc~qt2"],
      ]);
    });

    test("consent withdrawn before sending applies to the event", async ({ page }) => {
      const p = await open(page);
      await p.run(
        ["consent", "default", { analytics_storage: "granted" }],
        quiet,
        ["event", "add_to_cart"],
        ["consent", "update", { analytics_storage: "denied" }],
      );
      expect(await p.hits(1, "gcs")).toEqual([["add_to_cart", "G110"]]);
      expect(await page.evaluate(() => document.cookie)).toBe("");
    });
  });
}
