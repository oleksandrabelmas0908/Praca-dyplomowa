# 6.7 Opóźnienie pętli zdarzeń (E5)

## Pytanie badawcze

Jak opóźnienie pętli zdarzeń asynchronicznej usługi catalog zmienia się wraz z obciążeniem aż do nasycenia i jak przekłada się na czas odpowiedzi?

## Metoda

- Scenariusz `catalog.js` (k6, model otwarty, `constant-arrival-rate`):
  - `async-w1`: obciążenie 400, 800, 1 200, 1 600 żąd./s
  - rozgrzewka 60 s, pomiar 180 s, każdy przebieg od pustych wolumenów
  - powtórzenia na komórkę: 5
- Powtórzenia z danymi na punkt: 5; przebiegów w runs.csv: 5
- Każdy punkt to mediana z powtórzeń, rozrzut to rozstęp międzykwartylowy (Q1–Q3). Percentyle czasu odpowiedzi pochodzą z k6, zasoby i opóźnienia kolejek z Prometheusa (średnia i maksimum w oknie pomiaru), czasy sagi z bazy danych.

## Konfiguracja

### Warianty

Wszystkie komórki mają te same flagi.

### Flagi wspólne dla wszystkich wariantów

| Flaga | Wartość |
|---|---|
| `DB_DRIVER` | async |
| `UVICORN_WORKERS` | 1 |
| `CACHE_ENABLED` | false |
| `CACHE_TTL_SECONDS` | 60 |
| `TRANSPORT` | kafka |
| `KAFKA_PARTITIONS` | 3 |
| `INVENTORY_REPLICAS` | 1 |
| `PAYMENTS_REPLICAS` | 1 |
| `BILLING_WORKER_REPLICAS` | 1 |
| `CELERY_CONCURRENCY` | 2 |

### Stałe (z `.env` w chwili przebiegu)

Brak danych w runs.csv: przebiegi wykonane przed zapisem tych kolumn.

### Limity kontenerów

Brak danych w runs.csv: przebiegi wykonane przed zapisem tych kolumn.

### Środowisko

Brak danych w runs.csv: przebiegi wykonane przed zapisem tych kolumn.

### Sesje pomiarowe

| Początek (UTC) | Koniec (UTC) | Przebiegi | Wersja kodu | CPU innych procesów hosta, mediana / maks. [rdzenie] |
|---|---|---:|---|---|
| 2026-11-13 11:25 | 2026-11-13 11:49 | 5 | brak danych | brak danych |

Stałe zapisane w kodzie (opóźnienie symulowanego dostawcy płatności, rozmiar pamięci podręcznej, parametry outboxa) są opisane w `docs/PLAN.md`, sekcja *Constants*.

## Wyniki

![e5_opoznienie_petli](../../../../thesis/figures/e5_opoznienie_petli.png)

*Opóźnienie pętli zdarzeń usługi catalog: średnia i maksimum w oknie pomiaru (sterownik async, jeden proces, pamięć podręczna wyłączona). Punkty: mediana (n = 5), obszar i wąsy: rozstęp międzykwartylowy (Q1–Q3).*

![e5_czas_odpowiedzi](../../../../thesis/figures/e5_czas_odpowiedzi.png)

*Czas odpowiedzi odczytów katalogu przy tym samym obciążeniu. Punkty: mediana (n = 5), obszar i wąsy: rozstęp międzykwartylowy (Q1–Q3).*

![e5_cpu](../../../../thesis/figures/e5_cpu.png)

*Zużycie procesora przez kontener catalog (średnia w oknie pomiaru). Punkty: mediana (n = 5), obszar i wąsy: rozstęp międzykwartylowy (Q1–Q3).*

**Opóźnienie pętli zdarzeń, czas odpowiedzi i zużycie CPU usługi catalog. Wartości: mediana (Q1–Q3); [n=…] przy mniejszej niż planowana liczbie powtórzeń.**

| Wskaźnik | 400 żąd./s |
|---|---:|
| Opóźnienie pętli, średnia [ms] | 0,17 (0,16–0,26) |
| Opóźnienie pętli, maksimum [ms] | 0,63 (0,48–0,78) |
| Czas odpowiedzi p95 [ms] | 3,93 (3,87–4,00) |
| Czas odpowiedzi p99 [ms] | 4,80 (4,73–13,8) |
| Zużycie CPU catalog [rdzenie] | 0,22 (0,22–0,22) |


### Ostrzeżenia dotyczące danych

- async-w1-400: duży rozrzut event_loop_lag_seconds_catalog_mean (średnia): IQR 0,09 przy medianie 0,17, 52 % mediany
- async-w1-400: duży rozrzut event_loop_lag_seconds_catalog_max (maksimum (najgorsze 15 s)): IQR 0,30 przy medianie 0,63, 47 % mediany
- async-w1-400: duży rozrzut k6_latency_ms_p99 (p99): IQR 9,04 przy medianie 4,80, 188 % mediany

## Wnioski

- Usługa catalog nie nasyca się w badanym zakresie (do 400 żąd./s).
- 400 żąd./s: najgorsze 15 s opóźnienia pętli 0,63 ms przy p99 czasu odpowiedzi 4,80 ms.

## Ograniczenia

- Opóźnienie mierzy zadanie, które co stały interwał (EVENT_LOOP_LAG_INTERVAL_SECONDS w shared/metrics.py) usypia i notuje, o ile później się obudziło; krótsze blokady pętli między pomiarami nie są widoczne pojedynczo.
- Średnia i maksimum pochodzą z okien rate() w Prometheusie, więc maksimum to najgorsze okno, a nie najgorsze pojedyncze opóźnienie.
- Badana jest tylko usługa catalog z jednym procesem Uvicorn i sterownikiem async.
- Wariant z measurements.md (praca obliczeniowa w async def wobec przekazania jej do Celery, mierzona p99 niezwiązanego endpointu) nie został zbudowany.
- Metryka opóźnienia działa zawsze, także poza tym eksperymentem; jej narzut nie jest mierzony.

## Pliki dla pracy

Wygenerowane z `results/runs.csv` przez `analyze.py`; tabele wymagają pakietu `booktabs`.

- `\input{figures/e5_opoznienie_petli}`
- `\input{figures/e5_czas_odpowiedzi}`
- `\input{figures/e5_cpu}`
- `\input{tables/e5_podsumowanie}`
