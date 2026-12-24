// Serves the test pages with the built tracker and records the hits it sends.
import { build } from "esbuild";
import { readFileSync } from "node:fs";
import { createServer } from "node:http";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const HERE = dirname(fileURLToPath(import.meta.url));
const ROOT = join(HERE, "../..");

// The script tag loads the copy embedded in the collector, which must be the current build.
const tag = readFileSync(join(ROOT, "../../pkg/protocol/d8a/static/wt.min.js"), "utf8");
if (tag !== readFileSync(join(ROOT, "dist/wt.min.js"), "utf8")) {
  throw new Error("The embedded wt.min.js differs from dist/wt.min.js: run npm run build");
}
const bundled = await build({
  entryPoints: [join(HERE, "npm_entry.ts")],
  bundle: true,
  format: "iife",
  write: false,
});
const SCRIPTS = { "/tag.js": tag, "/npm.js": bundled.outputFiles[0].text };

const page = (install) => `<!doctype html><title>Shop</title>
<script>
  window.d8aLayer = window.d8aLayer || [];
  window.d8a = window.d8a || function () { d8aLayer.push(arguments); };
</script>
<script src="/${install}.js"></script>`;

/** Hits by run id, in the order they arrived. */
const hits = new Map();

createServer((req, res) => {
  const url = new URL(req.url, "http://localhost");
  const [, kind, run] = url.pathname.split("/");
  if (kind === "collect") {
    let body = "";
    req.on("data", (chunk) => (body += chunk));
    req.on("end", () => {
      const list = hits.get(run) || [];
      hits.set(run, list);
      list.push(Object.fromEntries([...url.searchParams, ...new URLSearchParams(body)]));
      res.writeHead(204).end();
    });
  } else if (kind === "hits") {
    res.writeHead(200, { "content-type": "application/json" });
    res.end(JSON.stringify(hits.get(run) || []));
  } else if (SCRIPTS[url.pathname]) {
    res.writeHead(200, { "content-type": "text/javascript", "cache-control": "no-store" });
    res.end(SCRIPTS[url.pathname]);
  } else {
    res.writeHead(200, { "content-type": "text/html" });
    res.end(kind === "blank" ? "<title>blank</title>" : page(kind));
  }
}).listen(Number(process.env.PORT), "127.0.0.1");
