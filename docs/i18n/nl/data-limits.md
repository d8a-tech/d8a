# Datalimieten

Dit artikel beschrijft de datalimieten die op velden in d8a worden toegepast.

## Limieten voor stringvelden

Alle stringvelden in d8a zijn onderworpen aan een hardcoded maximale lengte van **8.192 tekens**. Deze limiet wordt consistent afgedwongen over alle warehouse-backends (ClickHouse en BigQuery) om dataportabiliteit en voorspelbaar gedrag te garanderen.

Wanneer een stringwaarde deze limiet overschrijdt:
- De waarde wordt afgekapt tot 8.192 tekens
- Er wordt geen fout gegenereerd
- Het afkappen gebeurt voordat de data het warehouse bereikt


## Limieten voor hitgrootte

Individuele hits (trackingverzoeken) zijn onderworpen aan een configureerbare maximale groottelimiet. Deze limiet bepaalt de totale grootte van een enkel tracking-event, inclusief:
- URL- en queryparameters
- Request headers
- Request body
- Metadata
 

## Verzoeklimieten

Twee configureerbare limieten gelden voor een heel trackingverzoek. Een verzoek dat een van beide overschrijdt, wordt geweigerd met `413 Payload Too Large` en er wordt niets van opgeslagen:
- `--receiver-max-hits-per-request` (standaard 2000): het maximale aantal hits in één verzoek, bijvoorbeeld de regels van een GA4-batch of de items van een Matomo-bulkverzoek. Een verzoek met precies dit aantal hits wordt geaccepteerd.
- `--receiver-max-request-kbytes` (standaard 4096): de maximale grootte van de request body in kilobytes. Een body van precies deze grootte wordt geaccepteerd.

## Gerelateerde configuratie

Zie het artikel [Configuratie](/nl/articles/config) voor details over de beschikbare configuratieopties.
