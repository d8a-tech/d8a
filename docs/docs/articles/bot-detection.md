---
title: Bot and agent detection
sidebar_position: 3
description: d8a.tech Cloud labels every session as human, AI agent or bot, with the client name, a confidence, how the name was established and the evidence behind the verdict.
---

# Bot and agent detection

d8a.tech Cloud labels every session with who drove it: a person, an AI agent acting for a person, or a bot. Each session also gets the client's name when the evidence identifies one, a confidence, how the name was established and the reasons behind the verdict.

:::info Cloud only
Bot and agent detection is part of every [d8a.tech Cloud](https://app.d8a.tech) plan, at no extra cost: Cloud Dashboard and Cloud Warehouse (your own BigQuery or ClickHouse). It is not part of self-hosted d8a.tech yet. The open-source pipeline only flags bots it recognises by user agent: `device_category` is `bot`, with the bot's name in `device_mobile_brand_name`.
:::

:::tip Best accuracy
Use the d8a protocol with the extended web tracker, `wtx.min.js`. It adds the browser evidence that catches scripted browsers and AI browser assistants. With GA4 or Matomo tracking only the server evidence applies, so accuracy is lower. For the most complete data in your own warehouse, combine the extended tracker with Cloud Warehouse, for example into BigQuery.
:::

It labels sessions. It doesn't block, challenge or slow down anyone, and nobody sees a CAPTCHA.

## Actor types

| Type | Meaning | Examples |
| --- | --- | --- |
| `human` | A person in a browser, or a session with no sufficient evidence of automation. | Human-like input (medium confidence); no evidence either way (low confidence) |
| `agent` | An assistant acting for one person: it fetched or browsed the page because someone asked it to. | `ChatGPT-User`, `Claude-User`, `Perplexity-User`, `MistralAI-User`, Gemini Deep Research, NotebookLM, Claude in Chrome |
| `bot` | Automation with no person waiting on the answer. | Googlebot, Bingbot, GPTBot, ClaudeBot, PerplexityBot, CCBot, link previews, headless and scripted browsers |

A session labelled `human` with `low` confidence is a session with no evidence either way. It is not a verified person.

## Session columns

Detection adds six session columns. On Cloud Dashboard they are available as dimensions in the dashboard, in Ask AI and through the [MCP connector](/articles/mcp). On Cloud Warehouse they are written to the sessions in your own BigQuery or ClickHouse, under the same names.

| Column | Values |
| --- | --- |
| `session_actor_type` | `human`, `agent` or `bot`. Empty for sessions recorded before detection existed. |
| `session_actor_category` | The function of the agent or bot, when the evidence supports one: `search_crawler`, `seo_crawler`, `social_preview`, `ai_crawler`, `ai_search`, `user_requested_fetch`, `browser_assistant`, `automated_browser`. |
| `session_actor_name` | The named client, such as `Googlebot`, `GPTBot`, `ChatGPT-User` or `Claude in Chrome`. Empty when the evidence names no client. |
| `session_actor_confidence` | `low`, `medium` or `high`: how strong the evidence for the actor type is. It is a level, not a percentage, and it says nothing about the name. |
| `session_actor_identification_method` | How the name was established: `declared` (the client named itself, unverified), `ip` (the client's published address range and its claim on the same request) or `inferred` (a client-specific marker seen in the browser). Empty when there is no name. |
| `session_actor_reasons` | The evidence behind the actor type, in a fixed order: `self_declared`, `verified_crawler_ip`, `browser_agent_marker`, `automation_tools`, `human_like_input`. The identification method only explains a name; reasons explain every verdict, including sessions with no name. |

## How a session is classified

Evidence is collected on the server for every hit, and in the browser when the site uses the extended tracker. It is combined when the session closes.

### On the server

This works with any tracking: the d8a.tech web tracker, GA4 tags or Matomo tracking.

- **User agent.** Clients that name themselves are matched by the device detector and a curated list of crawlers, AI fetchers and assistants. A named client is `declared`, with `medium` confidence. Other detected bots and Headless Chrome are generic automation (`medium`).
- **Published IP ranges.** Some operators publish the address ranges their clients use. When a client claims a name and the same request comes from that operator's range, the name is verified by IP (`ip`, `high` confidence, reason `verified_crawler_ip`).

| Operator | Clients that can be verified by IP |
| --- | --- |
| Google | Googlebot |
| OpenAI | GPTBot, OAI-SearchBot, ChatGPT-User |
| Perplexity | PerplexityBot, Perplexity-User |
| Common Crawl | CCBot |

Some clients stay `declared` only. Anthropic publishes one range for ClaudeBot, Claude-User and Claude-SearchBot together, so an address in it can't confirm which client sent a hit. Bing's published list is out of date. Cloud provider ranges (AWS, Google Cloud, Azure and others) are not used, because they contain real users and customer applications.

### In the browser

Browser evidence needs the extended web tracker, `wtx.min.js`. It is the [d8a.tech web tracker](/articles/sources/web-tracker/) with bot signals added, served from your property's tracking endpoint at `/d/wtx.min.js`, next to `wt.min.js`. It is planned to become the default tracker for d8a.tech Cloud properties.

- **Automation tools** (`automation_tools`, `bot`, `high`): `navigator.webdriver`, the `HeadlessChrome` brand, and the globals and page events that Playwright, Puppeteer and Selenium leave behind.
- **AI browser assistants** (`browser_agent_marker`, `agent`): the overlay an assistant draws while it drives the browser, such as Claude in Chrome's. `medium` confidence, or `high` when the same page also shows presses shorter than 10 ms.
- **Human-like input** (`human_like_input`, `human`, `medium`): typed or pasted text, wheel, touch or keyboard scrolling, or a trusted click after a real pointer approach.

### Deciding

When a session has more than one kind of evidence, the most specific wins:

1. A named client or a browser assistant.
2. Generic automation.
3. Human-like input.

Within the same level, higher confidence wins, then verification by IP. A session with no evidence is `human` with `low` confidence.

Some signals are collected but never decide a verdict on their own, because real visitors produce them too: an open DevTools panel, pasted or dictated text, browser extensions, unusual hardware, GPU or client-hint mismatches, and attribute names on the page (a site's own attributes can contain `selenium` or `webdriver`). Alone, they never make a session a bot or an agent.

## Consent

The extended tracker follows the tracker's effective `analytics_storage` consent, including updates from gtag or GTM consent mode.

- **Granted:** the full set of signals is sent, within a budget per browser tab kept in `sessionStorage`, so a long visit doesn't send signals on every page.
- **Denied or not set:** only a reduced, cookieless set of signals is sent. Nothing is stored in the browser: no cookies, `sessionStorage` or `localStorage`. The user agent string, languages, time zone, hardware details, screen geometry and font lists are not sent.

Bot signals are annotations: they never become events in your reports and never extend a session.

## Using the data

- **Reports and funnels.** Add **Actor type** as a dimension or filter to see people, agents and bots apart. Break down by **Actor name** and **Identification method** to see which clients visited and how they were identified.
- **Funnels without the noise.** Break a funnel down by **Actor type**: bots and agents often enter a funnel but almost never convert, so the human rate is the one to report.

  ![A funnel from the pricing page to sign up, broken down by actor type: humans 19.4%, agents 0.8%, bots 0%, overall 14.6%](/img/bot-detection-funnel.webp)

- **AI visibility.** Filter on the `ai_crawler`, `ai_search` and `user_requested_fetch` categories to see which pages AI crawlers index and which pages assistants fetch when someone asks about you.
- **Your warehouse.** On Cloud Warehouse, group or filter by `session_actor_type`, `session_actor_name` and `session_actor_category` in SQL, for example to keep conversion reports on human sessions or to list the pages AI crawlers read.
- **Ask AI and your AI chat.** Ask in plain language, for example "How much of last week's traffic was AI agents, and which pages did they read?" or "Which bots visited the pricing page this month?".

## Limits

- Sessions are labelled when they close, not in real time.
- Bot signals are kept per session up to a budget that grows with the session's activity, so long sessions keep their evidence. A client that sends signals without any page views or events gets a small fixed budget.
- Traffic filters can't drop sessions by actor type yet. Segment them in reports for now; session-level filtering is planned.
- Browser evidence needs `wtx.min.js`. With GA4 or Matomo tracking, only the user agent and IP evidence apply. Clients that don't run JavaScript, such as most crawlers and AI fetchers, appear only when hits are sent from your server or CDN.
- A client can lie about its user agent. That's why `declared` names have medium confidence and only IP-verified names have high confidence.
- Request signatures (Web Bot Auth) are coming soon. Until then they aren't verified; the `signature` identification method is reserved for them.
