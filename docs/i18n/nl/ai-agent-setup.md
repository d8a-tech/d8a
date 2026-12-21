---
title: Installatiegids voor AI-coding agents
sidebar_position: 3
description: Stapsgewijze instructies voor AI-coding agents (Claude Code en andere) om self-hosted d8a.tech-analytics aan een website toe te voegen, met afhandeling van toestemming en belangrijke events.
---

# Installatiegids voor AI-coding agents

Deze pagina is geoptimaliseerd voor AI-coding agents, zoals Claude Code, die namens een persoon analytics aan een website toevoegen. Ben je een persoon die d8a.tech zelf instelt, begin dan bij [Aan de slag](/getting-started). Deze gids is voor self-hosted d8a.tech; gebruik voor d8a.tech Cloud de [Cloud-versie](/cloud/ai-agent-setup).

Het resultaat: de site stuurt events naar de d8a.tech-instantie van de persoon, belangrijke events worden in code getrackt, toestemming wordt gerespecteerd en de data komt in het warehouse terecht.

## Wat je van de persoon nodig hebt {#what-you-need-from-the-person}

Je hebt twee waarden nodig. Kijk eerst in de repository en het gesprek, en vraag alleen naar wat ontbreekt.

1. **Property-ID**: de `property.id` in `config.yaml`.
2. **Tracking-URL**: de host van de d8a.tech-instantie plus het pad voor het protocol (zie de tabel hieronder).

Is d8a.tech nog niet ingesteld, verwijs de persoon dan naar [Aan de slag](/getting-started). Het property-ID is een willekeurige string die als `property.id` in `config.yaml` staat. We raden een UUID v4 in kleine letters aan, bijvoorbeeld uit `uuidgen | tr A-Z a-z`.

## Tracking-URL per protocol {#tracking-url-by-protocol}

De instantie gebruikt de sleutel `protocol` in `config.yaml` (standaard `ga4`, of `d8a` of `matomo`). Gebruik het endpoint dat daarbij hoort. De web tracker werkt met zowel `/d/c` als `/g/collect`; stel voor een nieuwe opstelling `protocol: d8a` in om `/d/c` te gebruiken.

| Protocol | Tracking-URL | Details |
| --- | --- | --- |
| d8a | `https://<host>/d/c` | [Web tracker](/articles/sources/web-tracker/) |
| GA4 (standaard) | `https://<host>/g/collect` | [Google Analytics 4](/articles/sources/ga4) |
| Matomo | `https://<host>/matomo.php` | [Matomo](/articles/sources/matomo) |

Vervang in de snippets hieronder `<tracking_url>` door de URL uit deze tabel.

## Kies de installatiemethode {#pick-the-install-method}

| De site nu | Gebruik | Waarom |
| --- | --- | --- |
| Nog geen analytics | Optie A: de d8a web tracker | API in GA4-stijl, geen door Google gehoste tags. |
| GA4 geïnstalleerd met `gtag` in de HTML | Optie B: een tweede `gtag('config')`-aanroep | GA4 blijft werken; d8a.tech ontvangt een kopie van elk verzoek. |
| GA4 geïnstalleerd via Google Tag Manager | De GA4-duplicatortag in GTM | Vereist toegang tot de GTM-container. Heb je die niet, geef de persoon dan de stappen uit [Google Analytics 4](/articles/sources/ga4). |
| Matomo geïnstalleerd | Een tweede Matomo-tracker | Zie [Matomo](/articles/sources/matomo). |

Verwijder of wijzig een bestaande GA4- of Matomo-opstelling niet, tenzij de persoon erom vraagt.

## Optie A: d8a web tracker {#option-a-d8a-web-tracker}

Plaats dit zo hoog mogelijk in de `<head>`. Vervang `<property_id>` en `<tracking_url>`.

```html
<script>
  window.d8aLayer = window.d8aLayer || [];
  window.d8a = window.d8a || function () { d8aLayer.push(arguments); };
  d8a('js', new Date());
  d8a('config', '<property_id>', {
    server_container_url: '<tracking_url>'
  });
</script>
<script async src="https://cdn.jsdelivr.net/npm/@d8a-tech/wt/dist/wt.min.js"></script>
```

Of met npm:

```bash
npm install @d8a-tech/wt
```

```javascript
import { installD8a } from '@d8a-tech/wt';

installD8a();
const d8a = window.d8a;
d8a('js', new Date());
d8a('config', '<property_id>', {
  server_container_url: '<tracking_url>'
});
```

Zie [Web tracker](/articles/sources/web-tracker/) voor alle opties.

## Optie B: de site draait al GA4 met gtag {#option-b-site-already-runs-ga4-with-gtag}

Laat de bestaande `gtag('config', 'G-…')`-aanroep staan en voeg een tweede toe met een ander `G-`-ID, zoals `G-DUPLICATE`. gtag negeert ID's zonder Google-prefix, en het GA4-ID van de site hergebruiken zou de hits omleiden in plaats van ze te kopiëren. d8a slaat dit ID op als measurement-ID van elk event; de property komt uit `property.id`.

Stel `server_container_url` in op de host van de instantie, `https://<host>`, **zonder** `/g/collect`. Google voegt `/g/collect` zelf toe.

```html
<script>
  // Bestaande GA4-destination, ongewijzigd
  gtag('config', 'G-XXXXXXX');

  // Kopie naar d8a.tech
  gtag('config', 'G-DUPLICATE', {
    server_container_url: 'https://<host>'
  });
</script>
```

Events die je met `gtag('event', …)` verstuurt, bereiken nu zowel GA4 als d8a.tech.

## Toestemming {#consent}

Toestemming voor analytics is de beslissing van de eigenaar van de site. Heeft de site een toestemmingsbanner, of bedient ze bezoekers in de EU (daar aanbevolen), voeg dan vóór de `config`-aanroep een standaardwaarde voor toestemming toe:

```javascript
d8a('consent', 'default', { analytics_storage: 'denied' });
```

- Wanneer de bezoeker akkoord gaat, roep je `d8a('consent', 'update', { analytics_storage: 'granted' })` aan (of `gtag('consent', 'update', …)`). De d8a-tracker leest ook `gtag('consent', …)` uit `dataLayer`, en geeft daar de voorkeur aan als beide zijn ingesteld.
- Met `analytics_storage` geweigerd schrijft de d8a-tracker geen cookies en gebruikt hij een client-ID in het geheugen. Zie [Cookies](/articles/sources/web-tracker/cookies).
- Weet je niet zeker wat de eigenaar wil, voeg dan de standaardwaarde toe en vertel het de persoon.

## Events {#events}

**Automatisch verzameld** door de web tracker: `page_view`, `user_engagement`, uitgaande `click`, `file_download` en `view_search_results`. `session_start` en `first_visit` worden in de backend afgeleid. Verstuur deze niet zelf. Zie [Automatisch verzamelde events](/articles/sources/web-tracker/automatically-collected-events). Met GA4-duplicatie ontvangt d8a.tech wat GA4 al verstuurt.

**Voeg in code toe** de zakelijke acties die ertoe doen, op de plek waar de actie slaagt, niet met kliklisteners op CSS-selectors. Gebruik de [door GA4 aanbevolen eventnamen](https://support.google.com/analytics/answer/9267735) en parameters, zodat rapporten en attributie zonder mapping werken:

| Wanneer | Event en belangrijkste parameters |
| --- | --- |
| Aanmelding voor account of nieuwsbrief | `sign_up`: `method` (bijv. `'email'`, `'newsletter'`) |
| Contact- of demoformulier verstuurd | `generate_lead`: `value`, `currency` |
| Artikel aan winkelwagen toegevoegd | `add_to_cart`: `items`, `value`, `currency` |
| Afrekenen gestart | `begin_checkout`: `items`, `value`, `currency` |
| Bestelling afgerond | `purchase`: `transaction_id`, `value`, `currency`, `items` |

```javascript
// Nadat het versturen van het formulier is gelukt, niet bij de klik op de knop
d8a('event', 'generate_lead', { value: 0, currency: 'EUR' });
```

Gebruik bij optie B `gtag('event', …)` met dezelfde namen en parameters. Vraag de persoon welke acties als conversie tellen voordat je er meer dan deze toevoegt.

## Controleren of het werkt {#check-that-it-works}

1. Open de site met DevTools, tabblad Network, en filter op de trackinghost.
2. Geef toestemming als er een banner is, laad dan een pagina en activeer elk belangrijk event.
3. Elke actie moet een verzoek naar de tracking-URL sturen met de juiste parameter `en` (eventnaam).
4. Controleer of de rijen in het warehouse aankomen.

Data verschijnt wanneer elke sessie sluit, niet direct.

## Vertel de persoon wat je hebt gedaan {#tell-the-person-what-you-did}

Sluit af met een korte samenvatting:

- De installatiemethode en waar de snippet in de code staat.
- De belangrijke events die je hebt toegevoegd en het bestand voor elk ervan.
- Hoe toestemming wordt afgehandeld.
- Waar de data te zien is: de tabellen in het warehouse.
