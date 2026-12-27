import { buildGa4CollectQueryParams } from "../ga4/gtag_mapper.ts";
import { resolveTrackingUrl } from "../utils/endpoint.ts";
import { getBrowserContext } from "./browser_context.ts";
import { sendWithRetries } from "../transport/send.ts";
import { createCookieJar } from "../cookies/cookie_jar.ts";
import { ensureClientId } from "../cookies/identity.ts";
import { buildD8aClientCookieName, parseD8aClientCookie } from "../cookies/d8a_cookies.ts";
import { fetchUach, getUachCached, uachToParams } from "./uach.ts";
import { buildGcd, buildGcs } from "../ga4/consent_wire.ts";
import { getOrCreateAnonCid } from "./anon_cid.ts";
import { createEngagementTimer } from "./engagement_timer.ts";
import { getPropertyConfig, getPropertyIds } from "./config_resolver.ts";
import { getConsentParts, getEffectiveConsent } from "./consent_resolver.ts";
import { createDebugLogger } from "./debug_logger.ts";
import { resolveBool, resolveString } from "./param_precedence.ts";
import { resolveCookieSettings } from "../cookies/cookie_settings.ts";
import { updateAndWriteSharedSession } from "../cookies/session_manager.ts";
import { attachD8aCollectMetadata } from "../utils/collect_metadata.ts";
import { copyValue } from "../utils/copy_value.ts";
import { isRecord } from "../utils/is_record.ts";
import { scheduleMicrotask } from "../utils/microtask.ts";
import type { BrowserContext, PropertyConfig, RuntimeState, WindowLike } from "../types.ts";

function normalizeSendTo(v: unknown) {
  if (typeof v === "string" && v.trim()) return [v.trim()];
  if (Array.isArray(v))
    return v.filter((x) => typeof x === "string" && x.trim()).map((x) => String(x).trim());
  return null;
}

const SET_PARAMS_EXCLUDED_FROM_EVENT_MERGE = new Set([
  "send_to",
  "user_id",
  "client_id",
  "campaign_id",
  "campaign_source",
  "campaign_medium",
  "campaign_name",
  "campaign_term",
  "campaign_content",
  "page_location",
  "page_title",
  "page_referrer",
  "content_group",
  "ignore_referrer",
  "language",
  "screen_resolution",
  "cookie_domain",
  "cookie_expires",
  "cookie_flags",
  "cookie_path",
  "cookie_prefix",
  "cookie_update",
  "send_page_view",
  "session_engagement_time_sec",
  "site_search_enabled",
  "site_search_query_params",
  "outbound_clicks_enabled",
  "outbound_exclude_domains",
  "file_downloads_enabled",
  "file_download_extensions",
  "linker",
]);

function getGlobalCustomEventParams(setParams: Record<string, unknown>) {
  const merged: Record<string, unknown> = {};
  for (const [key, value] of Object.entries(setParams || {})) {
    if (SET_PARAMS_EXCLUDED_FROM_EVENT_MERGE.has(key)) continue;
    merged[key] = value;
  }
  return merged;
}

/** What a wire params resolver learns about the hit it is resolved for. */
export type WireParamsContext = {
  /**
   * Effective `analytics_storage` is denied for this hit: the consent read when its dispatch
   * starts, which its `gcs`, cookies and identifiers also use.
   */
  analyticsStorageDenied: boolean;
};

/**
 * Options for events enqueued by tracker extensions.
 * - `wireParams`: sent as-is (no `ep.`/`epn.` prefix), after the standard collect params. A
 *   function is called when the event's dispatch starts, with the consent it is sent with; it
 *   returns the params, or null to drop the event (as does throwing).
 * - `annotation`: the event describes the visit rather than being user activity. It reads the
 *   tracker's state and changes none of it: it takes no engagement time and sends no `_et`, does
 *   not touch the session (no activity time, no new session, no engagement flip, no cookie
 *   write), does not advance the hit counter `_s`, and does not create or refresh the client
 *   cookie. Its `cid` is the explicit client_id, else (with analytics storage consent) a valid
 *   client cookie, else the page's in-memory anonymous ID - without consent no persisted cookie
 *   is read. Servers decide on their own whether such hits count; this only keeps the client
 *   state as if the event had not happened.
 *   Except on pagehide, annotations are held until the transport reports success for an
 *   ordinary send from this dispatcher. At most 32 are held; additional annotations are dropped.
 */
export type EnqueueEventOptions = {
  wireParams?: Record<string, string> | ((ctx: WireParamsContext) => Record<string, string> | null);
  annotation?: boolean;
};

function resolveWireParams(
  wireParams: EnqueueEventOptions["wireParams"],
  ctx: WireParamsContext,
): Record<string, string> | null {
  if (typeof wireParams !== "function") return wireParams || {};
  try {
    return wireParams(ctx);
  } catch {
    return null;
  }
}

// Hits whose query string is longer than this are sent in the POST body instead of the URL.
const MAX_QUERY_LENGTH = 2000;

// Annotations held until the first successful ordinary send; newer ones are dropped.
const MAX_HELD_ANNOTATIONS = 32;

type Page = Pick<BrowserContext, "dl" | "dt">;
type Configs = Record<string, PropertyConfig>;

type QueuedEvent = {
  name: string;
  params: Record<string, unknown>;
  opts?: EnqueueEventOptions;
  /**
   * The page and the `set` and `config` values when the event was recorded, which describe the
   * hit. Without it, the current ones are used. Consent, cookies, the endpoint and destinations
   * are always the ones at sending.
   */
  at?: {
    page: Page;
    set: Record<string, unknown>;
    configs: Configs;
  };
};

const isAnnotation = (ev: QueuedEvent) => ev.opts?.annotation === true;

// Success as far as the transport can tell: an opaque (no-cors) or 2xx fetch response, or a
// beacon the browser queued.
function transportSucceeded(result: Awaited<ReturnType<typeof sendWithRetries>>) {
  if (result.via === "beacon") return result.queued === true;
  const status = result.status;
  return result.ok && status != null && (status === 0 || (status >= 200 && status < 300));
}

export function createDispatcher({
  windowRef,
  getState,
}: {
  windowRef: WindowLike;
  getState: () => RuntimeState;
}) {
  const w = windowRef;
  if (!w) throw new Error("createDispatcher: windowRef is required");

  const queue: QueuedEvent[] = [];
  // Automatic events that wait for the current code to finish, with the page and the `config`
  // values they are about.
  let waiting: Array<{
    name: string;
    params: Record<string, unknown>;
    page: Page;
    configs: Configs;
  }> = [];
  let timerId: number | null = null;
  // Annotations wait for the first successful ordinary send, except on pagehide.
  let ordinarySent = false;
  let exiting = false;
  const holding = () => !ordinarySent && !exiting;
  let lifecycleAttached = false;
  const jar = createCookieJar({ windowRef: w });

  // Kick off UA-CH fetching early, but don't block sends.
  fetchUach(w);

  // Engagement timer for `_et`.
  const engagementTimer = createEngagementTimer({ windowRef: w });
  engagementTimer.start();

  // Avoid emitting user_engagement on every tab switch. Only emit on
  // visibilitychange(hidden) when we have at least N ms of engaged time to flush.
  // Default 10s (configurable via `session_engagement_time_sec`).
  const USER_ENGAGEMENT_VISIBILITY_MIN_MS = 10_000;

  function getPrimaryConfig() {
    const ids = getPropertyIds(getState);
    const primaryId = ids[0] || "";
    return primaryId ? getPropertyConfig(getState, primaryId) : {};
  }

  function isDebugEnabled({ config, setParams }: { config: unknown; setParams: unknown }) {
    const cfg = isRecord(config) ? config : {};
    const sp = isRecord(setParams) ? setParams : {};
    return cfg.debug_mode === true || sp.debug_mode === true;
  }

  function isHttps() {
    try {
      return String(w?.location?.protocol || "").toLowerCase() === "https:";
    } catch {
      return false;
    }
  }

  function ensurePageLoadMs() {
    const s = getState();
    if (!s) return null;
    if (s.pageLoadMs != null) return s.pageLoadMs;
    if (s.jsDate instanceof Date && !Number.isNaN(s.jsDate.getTime())) {
      s.pageLoadMs = s.jsDate.getTime();
      return s.pageLoadMs;
    }
    s.pageLoadMs = Date.now();
    return s.pageLoadMs;
  }

  function currentPage(): Page {
    const { dl, dt } = getBrowserContext(w);
    return { dl, dt };
  }

  function enqueueEvent(name: string, params: Record<string, unknown>, opts?: EnqueueEventOptions) {
    // Events waiting for the current code go first, to keep the order.
    if (opts?.annotation !== true) recordWaiting();
    record(name, params, currentPage(), getState()?.propertyConfigs, opts);
  }

  /**
   * Records an automatic event when the current code has finished, or just before the next
   * event if that comes first, so that `config` followed by `set` includes the `set` values.
   * Its `config` values are the given ones: a later `config` doesn't change them.
   */
  function enqueueAfterTask(name: string, params: Record<string, unknown>, configs: Configs) {
    // `config` replaces a property's entry in the map, so the entries themselves don't change.
    waiting.push({ name, params, page: currentPage(), configs: { ...configs } });
    if (waiting.length === 1) scheduleMicrotask(recordWaiting);
  }

  function recordWaiting() {
    const events = waiting;
    waiting = [];
    for (const { name, params, page, configs } of events) {
      // The current title, unless the same code has already moved to another URL.
      const now = currentPage();
      record(name, params, now.dl === page.dl ? now : page, configs);
    }
  }

  function record(
    name: string,
    params: Record<string, unknown>,
    page: Page,
    configs: Configs,
    opts?: EnqueueEventOptions,
  ) {
    const ev: QueuedEvent = {
      name,
      params: copyValue({ ...params }),
      opts,
      // `set` replaces state.set, and `config` replaces the property's entry.
      at: { page, set: getState()?.set || {}, configs: { ...configs } },
    };
    if (holding() && isAnnotation(ev)) {
      if (queue.filter(isAnnotation).length >= MAX_HELD_ANNOTATIONS) return;
      queue.push(ev);
      return;
    }
    queue.push(ev);

    const cfg = getPrimaryConfig();
    const maxBatchSize = Number(cfg?.max_batch_size ?? 25);
    const sendable = holding() ? queue.filter((e) => !isAnnotation(e)).length : queue.length;
    if (sendable >= maxBatchSize) {
      flush({ useBeacon: false });
      return;
    }

    ensureTimer();
  }

  // One-shot: the first successful ordinary send releases the held annotations. They go out at
  // once, because a visitor may leave before another flush interval passes. Ordinary events wait
  // for their timer, and so does an annotation recorded later. Annotations not started yet stay
  // queued, so an exit flush still sends them.
  async function releaseHeldAnnotations(useBeacon: boolean) {
    if (ordinarySent) return;
    ordinarySent = true;
    for (const ev of queue.filter(isAnnotation)) {
      const i = queue.indexOf(ev);
      // An exit or timer flush may have taken it meanwhile.
      if (i >= 0) await sendBatch(queue.splice(i, 1), { useBeacon });
    }
  }

  // The next batch. Until an ordinary send succeeded, ordinary events are taken first, in order;
  // annotations stay queued, except on exit, where they fill the slots ordinary events left.
  function takeBatch(max: number) {
    if (ordinarySent) return queue.splice(0, max);
    const batch: QueuedEvent[] = [];
    const take = (wanted: (ev: QueuedEvent) => boolean) => {
      for (let i = 0; i < queue.length && batch.length < max;) {
        if (wanted(queue[i])) batch.push(...queue.splice(i, 1));
        else i++;
      }
    };
    take((ev) => !isAnnotation(ev));
    if (exiting) take(isAnnotation);
    return batch;
  }

  function ensureTimer() {
    if (timerId != null) return;
    const cfg = getPrimaryConfig();
    const interval = Number(cfg?.flush_interval_ms ?? 1000);
    timerId = w.setTimeout(() => {
      timerId = null;
      flush({ useBeacon: false });
    }, interval);
  }

  // `concurrent`: start every request before awaiting any (used on page exit, where only
  // requests started synchronously survive). Otherwise events go out one after another,
  // so the collector receives them in order.
  async function flush({
    useBeacon,
    concurrent = false,
  }: {
    useBeacon: boolean;
    concurrent?: boolean;
  }) {
    recordWaiting();
    if (timerId != null) {
      w.clearTimeout(timerId);
      timerId = null;
    }
    if (queue.length === 0) return { sent: 0 };

    const batch = takeBatch(Number(getPrimaryConfig()?.max_batch_size ?? 25));
    // Only held annotations are queued: the next ordinary event arms the timer again.
    if (batch.length === 0) return { sent: 0 };

    const sent = await sendBatch(batch, { useBeacon, concurrent });

    // If there are more events pending, schedule another flush.
    if (queue.length > 0) ensureTimer();
    return { sent };
  }

  // Sends the events and resolves to the number of requests, once all have finished.
  async function sendBatch(
    batch: QueuedEvent[],
    { useBeacon, concurrent = false }: { useBeacon: boolean; concurrent?: boolean },
  ) {
    const propertyIds = getPropertyIds(getState);
    const primaryId = propertyIds[0] || "";
    const cfgPrimary = primaryId ? getPropertyConfig(getState, primaryId) : {};
    const sessionTimeoutMsRaw = cfgPrimary["session_timeout_ms"];
    const sessionTimeoutMs =
      typeof sessionTimeoutMsRaw === "number" ? sessionTimeoutMsRaw : 30 * 60 * 1000;
    const state = getState();
    const pageLoadMs = ensurePageLoadMs();

    const currentSet = state?.set && typeof state.set === "object" ? state.set : {};
    const https = isHttps();
    const debugPrimary = isDebugEnabled({ config: cfgPrimary, setParams: currentSet });
    const engagedThresholdSecRaw =
      cfgPrimary?.session_engagement_time_sec ?? currentSet?.session_engagement_time_sec ?? 10;
    const engagedThresholdSec = Number.isFinite(Number(engagedThresholdSecRaw))
      ? Number(engagedThresholdSecRaw)
      : 10;
    const engagedThresholdMs = Math.max(0, Math.floor(engagedThresholdSec * 1000));

    const logger = createDebugLogger({ enabled: debugPrimary });
    logger.log("[d8a] flush", {
      href: String(w?.location?.href || ""),
      propertyIds,
      cookieHeader: String(w?.document?.cookie || ""),
    });

    function resolveCookiesFor(propertyCfg: PropertyConfig) {
      return resolveCookieSettings({
        propertyCfg,
        setParams: currentSet,
        https,
        state,
        isDebugEnabled,
      });
    }

    let sent = 0;
    const pending: Array<Promise<unknown>> = [];
    for (const ev of batch) {
      const rawParams = isRecord(ev.params) ? ev.params : {};
      const sendTo = normalizeSendTo(rawParams["send_to"]);
      const destinations = sendTo ? sendTo : propertyIds;
      if (!destinations || destinations.length === 0) continue;

      // One consent snapshot per event, read when its dispatch starts: it drives the extension
      // payload, cookies and identifiers, and gcs/gcd alike. In a sequential flush the next
      // event reads it again after this one's requests finished, so consent changed meanwhile
      // applies to every request not started yet.
      const consent = getEffectiveConsent(getState);
      const consentParts = getConsentParts(getState);
      const analyticsStorage = String(consent?.analytics_storage || "").toLowerCase();
      const analyticsDenied = analyticsStorage === "denied";
      logger.log("[d8a] dispatch", {
        event: ev.name,
        analyticsStorage: analyticsStorage || "(unset)",
      });

      // Extension params are resolved with that consent; null drops the event before it takes
      // engagement time or a hit number.
      const wireParams = resolveWireParams(ev.opts?.wireParams, {
        analyticsStorageDenied: analyticsDenied,
      });
      if (wireParams === null) continue;

      // Merge global set() custom params into each event; event payload wins.
      // This mirrors gtag semantics for custom params without changing
      // precedence handling for reserved override keys.
      const setParams = ev.at?.set ?? currentSet;
      const eventParams: Record<string, unknown> = {
        ...getGlobalCustomEventParams(setParams),
        ...rawParams,
      };
      // Remove routing metadata from params so it doesn't end up in `ep.*`.
      delete eventParams["send_to"];

      // Annotation events read the tracker's state without changing it (see EnqueueEventOptions).
      const annotation = ev.opts?.annotation === true;

      // Engagement time `_et`: active+visible+focused time since last reset.
      // We compute this once per event and reuse it:
      // - send as `_et`
      // - accumulate to flip session engagement (`seg`) after N seconds
      // An annotation leaves the time for the next ordinary event and sends no `_et`.
      const engagementTimeMs = annotation ? null : engagementTimer.getAndReset();

      // Shared session update (one per event) to keep per-property cookies identical.
      if (!annotation && !analyticsDenied && state) {
        updateAndWriteSharedSession({
          state,
          destinations,
          jar,
          getPropertyConfig: (pid: string) => getPropertyConfig(getState, pid),
          resolveCookieSettings: resolveCookiesFor,
          sessionTimeoutMs,
          engagementTimeMs: engagementTimeMs ?? 0,
          engagedThresholdMs,
          nowMs: Date.now(),
          log: logger.enabled ? logger.log : null,
        });
      }

      // Maintain GA hit counter `_s` per session (shared). An annotation carries the current value.
      if (!annotation && state) state.hitCounter = (state.hitCounter || 0) + 1;

      // An ordinary send that succeeds releases the held annotations, even while other
      // destinations are still pending.
      const observe = (send: ReturnType<typeof sendWithRetries>) =>
        annotation
          ? send
          : send.then((result) => {
              if (transportSucceeded(result)) void releaseHeldAnnotations(useBeacon);
              return result;
            });
      const sendPromises: Array<Promise<unknown>> = [];
      for (const pid of destinations) {
        const currentCfg = getPropertyConfig(getState, pid);
        const collectBase = resolveTrackingUrl(currentCfg);
        const cs = resolveCookiesFor(currentCfg);
        // A property configured after the event has only its current config.
        const pcfg = ev.at?.configs[pid] ?? currentCfg;

        const resolvedUserId = resolveString({
          key: "user_id",
          eventParams,
          config: pcfg,
          setParams,
        });
        const resolvedClientId = resolveString({
          key: "client_id",
          eventParams,
          config: pcfg,
          setParams,
        });
        const resolvedDebugMode =
          resolveBool({ key: "debug_mode", eventParams, config: pcfg, setParams }) === true;

        const campaign = {
          campaign_id: resolveString({ key: "campaign_id", eventParams, config: pcfg, setParams }),
          campaign_source: resolveString({
            key: "campaign_source",
            eventParams,
            config: pcfg,
            setParams,
          }),
          campaign_medium: resolveString({
            key: "campaign_medium",
            eventParams,
            config: pcfg,
            setParams,
          }),
          campaign_name: resolveString({
            key: "campaign_name",
            eventParams,
            config: pcfg,
            setParams,
          }),
          campaign_term: resolveString({
            key: "campaign_term",
            eventParams,
            config: pcfg,
            setParams,
          }),
          campaign_content: resolveString({
            key: "campaign_content",
            eventParams,
            config: pcfg,
            setParams,
          }),
        };
        const contentGroup = resolveString({
          key: "content_group",
          eventParams,
          config: pcfg,
          setParams,
        });

        const ignoreReferrer =
          resolveBool({ key: "ignore_referrer", eventParams, config: pcfg, setParams }) === true;

        const browser: BrowserContext & Record<string, unknown> = {
          ...getBrowserContext(w),
          ...ev.at?.page,
        };
        const pageLocation = resolveString({
          key: "page_location",
          eventParams,
          config: pcfg,
          setParams,
        });
        const pageTitle = resolveString({
          key: "page_title",
          eventParams,
          config: pcfg,
          setParams,
        });
        const pageReferrer = resolveString({
          key: "page_referrer",
          eventParams,
          config: pcfg,
          setParams,
        });
        const language = resolveString({ key: "language", eventParams, config: pcfg, setParams });
        const screenResolution = resolveString({
          key: "screen_resolution",
          eventParams,
          config: pcfg,
          setParams,
        });

        if (pageLocation) browser.dl = pageLocation;
        if (pageTitle) browser.dt = pageTitle;
        if (pageReferrer != null) browser.dr = pageReferrer;
        if (language) browser.ul = language;
        if (screenResolution) browser.sr = screenResolution;

        // Ensure client cookie exists for this property cookie namespace (if allowed). An
        // annotation only reads the existing cookie.
        if (!annotation && !analyticsDenied) {
          if (cs.debug) {
            const clientCookieName = buildD8aClientCookieName(cs.cookiePrefix);
            const clientCookieBefore = jar.get(clientCookieName);
            const clientRes = ensureClientId({
              jar,
              consent,
              cookieDomain: cs.cookieDomain,
              cookiePrefix: cs.cookiePrefix,
              cookiePath: cs.cookiePath,
              cookieSameSite: cs.cookieSameSite,
              cookieSecure: cs.cookieSecure,
              cookieMaxAgeSeconds: cs.cookieMaxAgeSeconds ?? undefined,
              cookieUpdate: cs.cookieUpdate,
              forceCookieAttrsWrite: cs.forceCookieAttrsWrite,
            });

            const clientCookieAction = !clientRes?.wrote
              ? "no write"
              : clientCookieBefore
                ? "attrs update"
                : "create";
            logger.log(`[d8a] set client cookie (${clientCookieAction})`, {
              pid,
              cookiePrefix: cs.cookiePrefix,
              result: clientRes,
              cookieName: clientCookieName,
              cookieBefore: clientCookieBefore,
              cookieReadBack: jar.get(clientCookieName),
              documentCookie: String(w?.document?.cookie || ""),
            });
          } else {
            ensureClientId({
              jar,
              consent,
              cookieDomain: cs.cookieDomain,
              cookiePrefix: cs.cookiePrefix,
              cookiePath: cs.cookiePath,
              cookieSameSite: cs.cookieSameSite,
              cookieSecure: cs.cookieSecure,
              cookieMaxAgeSeconds: cs.cookieMaxAgeSeconds ?? undefined,
              cookieUpdate: cs.cookieUpdate,
              forceCookieAttrsWrite: cs.forceCookieAttrsWrite,
            });
          }
        }

        // An annotation never writes the client cookie, so it must not rely on one existing: with
        // consent it uses a valid client cookie, otherwise (and always without consent, as any
        // cookieless hit) the page's in-memory anonymous ID. It joins an earlier session only when
        // that was the earlier hits' cid and the session is still open.
        const annotationClientId = annotation
          ? (!analyticsDenied
              ? parseD8aClientCookie(jar.get(buildD8aClientCookieName(cs.cookiePrefix)))?.cid
              : null) || getOrCreateAnonCid({ windowRef: w, state })
          : null;

        const q = buildGa4CollectQueryParams({
          propertyId: pid,
          eventName: ev.name,
          eventParams,
          cookieHeader: analyticsDenied ? "" : String(w.document?.cookie || ""),
          clientId:
            resolvedClientId ||
            annotationClientId ||
            (analyticsDenied ? getOrCreateAnonCid({ windowRef: w, state }) : null),
          userId: resolvedUserId,
          cookiePrefix: cs.cookiePrefix,
          browser,
          ignoreReferrer,
          pageLoadMs: pageLoadMs != null ? Number(pageLoadMs) : null,
          hitCounter: state?.hitCounter ?? null,
          engagementTimeMs: engagementTimeMs != null ? Number(engagementTimeMs) : null,
          uachParams: uachToParams(getUachCached(w)),
          campaign,
          contentGroup: contentGroup || null,
          consentParams: {
            gcs: buildGcs({ consent: consentParts.consent }),
            gcd: buildGcd({
              consentDefault: consentParts.consentDefault,
              consentUpdate: consentParts.consentUpdate,
            }),
          },
          debugMode: resolvedDebugMode,
        });
        attachD8aCollectMetadata(q);
        for (const [k, v] of Object.entries(wireParams)) q.set(k, v);
        const query = q.toString();
        if (query.length > MAX_QUERY_LENGTH) {
          sendPromises.push(
            observe(sendWithRetries({ url: collectBase, body: query, windowRef: w, useBeacon })),
          );
        } else {
          sendPromises.push(
            observe(sendWithRetries({ url: `${collectBase}?${query}`, windowRef: w, useBeacon })),
          );
        }
      }
      sent += sendPromises.length;
      if (concurrent) pending.push(...sendPromises);
      else if (sendPromises.length > 0) await Promise.all(sendPromises);
    }
    if (pending.length > 0) await Promise.all(pending);
    return sent;
  }

  function flushNow({
    useBeacon = false,
    concurrent = false,
  }: { useBeacon?: boolean; concurrent?: boolean } = {}) {
    return flush({ useBeacon: useBeacon === true, concurrent: concurrent === true });
  }

  function attachLifecycleFlush() {
    if (!w?.addEventListener) return;
    if (lifecycleAttached) return;
    lifecycleAttached = true;

    w.addEventListener("pagehide", () => {
      // The page is leaving: held annotations go with the exit flush.
      exiting = true;
      // Ensure user_engagement carries the accumulated engagement time.
      try {
        const ids = getPropertyIds(getState);
        if (ids.length > 0 && engagementTimer.peek() > 0) {
          queue.unshift({ name: "user_engagement", params: {} });
        }
      } catch {
        // ignore
      }
      flush({ useBeacon: false, concurrent: true });
    });

    // Restored from the back/forward cache: the hold applies again.
    w.addEventListener("pageshow", (event: unknown) => {
      if ((event as { persisted?: boolean } | undefined)?.persisted) exiting = false;
    });

    if (w.document?.addEventListener) {
      w.document.addEventListener("visibilitychange", () => {
        if (w.document.hidden) {
          try {
            const ids = getPropertyIds(getState);
            if (ids.length > 0 && engagementTimer.peek() >= USER_ENGAGEMENT_VISIBILITY_MIN_MS) {
              queue.unshift({ name: "user_engagement", params: {} });
            }
          } catch {
            // ignore
          }
          // Always use fetch(keepalive) on lifecycle flushes (no sendBeacon/ping).
          flush({ useBeacon: false, concurrent: true });
        }
      });
    }
  }

  return { enqueueEvent, enqueueAfterTask, flush, flushNow, attachLifecycleFlush };
}
