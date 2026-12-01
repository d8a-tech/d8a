# Verkeersfiltering

Met traffic filtering kun je tracking-events uitsluiten of toestaan op basis van voorwaarden die tijdens de hitverwerking worden geëvalueerd, vóórdat er naar het warehouse wordt geschreven.

## Structuur van een filtervoorwaarde

Elke filtervoorwaarde bestaat uit:
- **name**: String-identifier
- **type**: `exclude` (blokkeer overeenkomend verkeer) of `allow` (sta alleen overeenkomend verkeer toe)
- **target**: `event` (standaard) of `session`, zie [Event- en sessiefilters](#event--en-sessiefilters)
- **test_mode**: Wanneer `true`, stelt dit de kolomwaarde `traffic_filter_name` in zonder events op te nemen of uit te sluiten
- **expression**: Expressie die wordt geëvalueerd tegen de beschikbare velden

Wanneer er een `allow`-filter bestaat, wordt alleen verkeer verwerkt dat aan ten minste één allow-voorwaarde voldoet. Exclude-filters blokkeren overeenkomend verkeer.

## Configuratie

### YAML-configuratiebestand

```yaml
filters:
  fields:
    - ip_address

  conditions:
    - name: "internal_traffic"
      type: exclude
      test_mode: false
      expression: 'ip_address startsWith "192.168"'
```

### Inline flags (CLI/omgevingsvariabelen)

```bash
export FILTERS_FIELDS="ip_address"
export FILTERS_CONDITIONS='{"name":"internal_traffic","type":"exclude","test_mode":false,"expression":"ip_address startsWith \"192.168\""}'
```

Of via de CLI:
```bash
./tracker-api run --filters-conditions '{"name":"internal_traffic","type":"exclude","test_mode":false,"expression":"ip_address == \"10.0.0.1\""}'
```

### Voorrangsregels

Wanneer zowel YAML als inline flags worden opgegeven:
- `filters.fields`: De flag-waarde vervangt de YAML-waarde
- `filters.conditions`: De flag-waarden worden toegevoegd aan de YAML-voorwaarden

## Beschikbare velden

De configuratie `filters.fields` bepaalt welke event-kolommen in de expressie-omgeving van eventfilters worden geïnjecteerd. Sessiefilters lezen de sessiekolommen die hun expressie noemt.

Gebruik `session_total_events`, `$env.session_total_events` of `$env["session_total_events"]` om naar een sessiekolom te verwijzen. Sessiefilters vereisen een vaste kolomnaam: `$env[key]` wordt afgewezen.

## Event- en sessiefilters

Filters werken in twee stappen:

1. **Eventfilters** (`target: event` of geen target) worden op elk event toegepast na het splitsen van sessies en vóórdat sessiekolommen worden berekend. Veldwaarden worden als tekst vergeleken; een ontbrekend veld geldt als lege string.
2. **Sessiefilters** (`target: session`) worden op elke afgeronde sessie toegepast nadat de sessiekolommen zijn berekend uit de events die de eventstap heeft behouden. Een sessie die niet door het filter komt, wordt met al haar events weggelaten; een sessie die er wel door komt, wordt ongewijzigd geschreven, zodat sessietotalen en eerste en laatste waarden altijd de geschreven events beschrijven.

Verkeer moet door beide stappen komen, en geen van beide stappen herstelt wat de andere heeft weggelaten. Binnen een stap is het voldoende om aan één live `allow`-filter te voldoen, wint een overeenkomend live `exclude`-filter, en zetten filters in testmodus nooit allowlisting aan.

Waarden in sessiefilters behouden hun kolomtype: getallen worden als getallen vergeleken, booleans als `true` of `false`, en lijsten ondersteunen lidmaatschap met `in`. Een sessiefilter dat verwijst naar een sessiekolom die ontbreekt of null is, komt niet overeen, ook niet met `!=`. Een lege string is wel een waarde. In beide stappen wordt een filter dat niet kan worden geëvalueerd, bijvoorbeeld omdat het tekst met een getal vergelijkt, gelogd en komt het niet overeen; bij een live `allow`-filter valt dan weg wat geen ander allow-filter toelaat.

Wanneer een sessie overeenkomt met een sessiefilter in testmodus, krijgt elk event in die sessie de naam van dat filter in `traffic_filter_name`, in plaats van een eventuele naam van een eventfilter. Anders behouden events de naam van hun eventfilter.

## Expressie-interpreter

Filterexpressies worden geëvalueerd met [expr-lang](https://expr-lang.org/), een snelle expressietaal voor Go. Zie de [expr language definition](https://expr-lang.org/docs/language-definition) voor de volledige syntaxisreferentie.

## API-referentie

d8a biedt de volgende custom functie voor filterexpressies. Alle standaard expr-lang-operatoren en stringfuncties zijn ook beschikbaar — zie [expr-lang string functions](https://expr-lang.org/docs/language-definition#string-functions) voor de volledige referentie.

### Netwerkfuncties

#### `inCidr(ip string, cidr string) bool`
Geeft `true` terug als IP-adres `ip` binnen het CIDR-bereik `cidr` valt. Ondersteunt zowel IPv4 als IPv6.

```yaml
expression: 'inCidr(ip_address, "10.0.0.0/8")'
```

### Standaard expr-operatoren

Alle standaard expr-lang-operatoren zijn beschikbaar, waaronder:
- Vergelijking: `==`, `!=`, `<`, `>`, `<=`, `>=`
- Logisch: `&&` (and), `||` (or), `!` (not)
- Rekenkundig: `+`, `-`, `*`, `/`, `%`
- Ternair: `condition ? true_value : false_value`
- String: `contains`, `startsWith`, `endsWith`, `matches` (regex)

Voorbeelden:

```yaml
expression: 'ip_address startsWith "192.168"'
expression: 'hostname endsWith ".internal"'
expression: 'ip_address matches "^10\\.0\\.0\\.[0-9]{1,3}$"'
expression: 'user_agent contains "bot"'
```

Zie de [expr-lang language definition](https://expr-lang.org/docs/language-definition) voor de volledige syntaxis- en functiereferentie.

## Voorbeelden

### Intern verkeer blokkeren
```yaml
- name: "internal_traffic"
  type: exclude
  test_mode: false
  expression: 'inCidr(ip_address, "192.168.0.0/16") || inCidr(ip_address, "10.0.0.0/8")'
```

### Test mode voor kantoorverkeer
```yaml
- name: "office_traffic"
  type: exclude
  test_mode: true  # Stelt traffic_filter_name in zonder uit te sluiten
  expression: 'ip_address == "203.0.113.50"'
```

### Alleen specifieke events toestaan
```yaml
- name: "page_views_only"
  type: allow
  test_mode: false
  expression: 'event_name == "page_view" || event_name == "screen_view"' # vereist event_name in filters.fields
```

### Sessies met weinig events weglaten
```yaml
- name: "single_event_sessions"
  type: exclude
  target: session
  test_mode: false
  expression: 'session_total_events < 2'
```

### Alleen sessies uit één campagne behouden
```yaml
- name: "spring_campaign"
  type: allow
  target: session
  test_mode: false
  expression: 'session_utm_campaign == "spring"'
```

### Complexe voorwaarde met meerdere velden
```yaml
filters:
  fields:
    - ip_address
    - user_id

  conditions:
    - name: "internal_test_users"
      type: exclude
      test_mode: false
      expression: 'user_id startsWith "test_" && inCidr(ip_address, "10.0.0.0/8")'
```

## Gerelateerde configuratie

Zie de [Configuratie](/nl/articles/config)-referentie voor alle beschikbare configuratieopties.
