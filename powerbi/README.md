# Power BI report on the gold layer

Power BI Project (PBIP) with a home page, three report pages and three detail pages on the gold
tables. It's stored as text, so it diffs in Git: **TMDL** for the semantic model and **PBIR** for the
report. To learn how to use the report, see the [user guide (PDF)](USER_GUIDE.pdf).

```
powerbi/
├── ChicagoTaxi.pbip              # open this file in Power BI Desktop
├── ChicagoTaxi.SemanticModel/    # tables, relationships, DAX measures
├── ChicagoTaxi.Report/           # pages, visuals, bookmarks, theme
├── Template/                     # source PNGs of the page design
├── docs/screenshots/             # images for the README
└── USER_GUIDE.pdf                # how to use the report
```

## Open it

**You need:** a recent Power BI Desktop on Windows (built against the September 2026 release), and
the stack running with the DAG finished (`docker compose up -d`). The heatmap on **Demande** uses the
**HTML Content (lite)** visual from Microsoft AppSource, so Desktop also needs internet access and
your organisation must allow that visual.

1. Open `ChicagoTaxi.pbip` in Power BI Desktop. From WSL, the path is
   `\\wsl.localhost\<distro>\<path-to-repo>\powerbi\ChicagoTaxi.pbip`.
2. The repo holds no data, so the visuals are empty at first. Select **Home > Refresh**.
3. When Desktop asks for credentials, choose **Database** and enter `analytics` / `analytics`.
4. If Desktop says it can't connect with encryption, accept the unencrypted connection. The local
   Postgres container has no SSL.

Credentials and the local data cache stay on your machine: Desktop keeps the credentials in your
Windows profile, and `.gitignore` excludes `cache.abf` and `localSettings.json`.

To point at another server, change the `PgServer` and `PgDatabase` parameters in
**Transform data > Edit parameters**. If a PostgreSQL installed on Windows already uses port 5432,
`localhost` reaches that server and the login fails. Use the WSL address instead (`hostname -I`).

## Data model

The source is the Postgres serving copy of gold (`analytics.gold.*`), because Power BI can't read
Delta tables on MinIO directly. All tables are in Import mode.

| Table | Grain | Source |
|---|---|---|
| `daily_kpis` | day | `gold.daily_kpis` |
| `hourly_demand` | month x weekday x hour | `gold.hourly_demand` |
| `pickup_zones` | month x pickup area | `gold.pickup_zones` |
| `payment_mix` | month x payment type | `gold.payment_mix` |
| `Dim_Date` | day | distinct `trip_date` values from `gold.daily_kpis` |
| `Dim_Mois` | month | hidden; distinct `trip_month` values, links `Dim_Date` to the monthly tables |
| `Dim_TypeJour` | day type | Semaine and Week-end, defined in the model |
| `_Actualisation` | one row | hidden; the time of the last Power BI refresh |
| `_Mesures` | none | holds all the DAX measures, grouped in folders by page |

`Dim_Date` filters `daily_kpis` by day. It reaches `hourly_demand`, `pickup_zones` and `payment_mix`
through `Dim_Mois`, because those tables only have a month. `daily_kpis` and `hourly_demand` also
join `Dim_TypeJour`.

Power Query adds three group columns that aren't in gold: `day_type`, `day_period` (Nuit, Matin,
Après-midi, Soir) and `payment_group` (Carte, Espèces, Mobile, Autre).

Gold rows are already aggregated, so the measures never average an average: means are weighted by
trips and rates are computed as a ratio of sums.

## Pages

| Page | Content |
|---|---|
| **Accueil** | Menu with a link to each main page |
| **Vue d'ensemble** | KPI cards, daily revenue with 7-day average, top 10 pickup zones, trips by payment type |
| **Demande** | KPI cards, weekday x hour heatmap, trips and average speed by hour |
| **Zones et paiement** | KPI cards, revenue by side of the city and by payment type, detail tables |

Each KPI card's **Voir Tout** link opens a full-page table, and the arrow at the top left returns to
the previous page. These pages are hidden from the page tabs.

| Detail page | Grain | Opened from |
|---|---|---|
| **Voir tout - Jours** | day | all Vue d'ensemble cards |
| **Voir tout - Heures** | weekday x hour | Nombre de trajets and Vitesse moyenne on Demande |
| **Voir tout - Zones** | pickup area | all Zones et paiement cards |

## Design

The PNGs in `Template/` are drawn as page backgrounds, and the report's copies are in
`ChicagoTaxi.Report/StaticResources/RegisteredResources/`. Visuals sit on top with transparent
backgrounds, using the `ChicagoTaxi.json` theme.

- **Navigation:** transparent buttons sit over the menu drawn in each template. The logo returns to
  **Accueil**.
- **Button states:** **Filtres** and the panel's **Fermer**, **Réinitialiser** and **Appliquer** have
  a default, hover and press look. The menu, logo, **Voir Tout**, back arrow and **Accueil** rows are
  fully transparent with no states, so only the template shows.
- **Report settings:** `useStylableVisualContainerHeader` must stay on. Without it, Power BI keeps a
  fixed margin above the visuals, so they stop lining up with the template.
- **KPI cards:** titles and values are buttons with no action, because a button's text aligns inside
  its own box at any window size. Each value comes from a text measure such as `Trajets texte`.
- **Filtres:** a button with the [Lucide](https://lucide.dev) filter icon. It opens the
  `Panneau des filtres` group through one open and one close bookmark per
  page. Select **Fermer**, **Appliquer** or the grey image outside the panel to close it. In Desktop,
  Ctrl+click these.
- **Last Updated:** the last Power BI refresh, not the last date in the data, which ends in March 2023.

## Filters

All pages have the same nine slicers, synced across pages. Dropdown slicers have a search box. A
slicer only filters visuals built on its own table, because gold has no finer link between them.

| Slicer | Filters |
|---|---|
| Date | `daily_kpis` by day; the monthly tables by every month the range touches |
| Type de jour | `daily_kpis` and `hourly_demand` |
| Jour de la semaine, Période de la journée, Heure | `hourly_demand` |
| Secteur, Zone | `pickup_zones` |
| Groupe de paiement, Type de paiement | `payment_mix` |

For example, a range from 10 to 20 January filters daily visuals to those days, while zone, payment
and hourly visuals show all of January.

## Expected values

After a refresh with the default Q1 2023 period, the report should show:

| KPI | All of Q1 | February 2023 |
|---|---|---|
| Nombre de trajets | 1,415,256 | 437,247 |
| Revenu total | $36,453,538 | $10,894,877 |
| Revenu moyen par trajet | $25.76 | $24.92 |
| Durée moyenne par trajet | 18.7 min | 18.3 min |
| Taux de pourboire | 12.4% | 12.2% |

These come from SQL on `analytics.gold`. Trips and revenue reconcile across the gold tables.

Trips by group, for all of Q1:

| Group | Values |
|---|---|
| Type de jour | Semaine 1,115,937; Week-end 299,319 |
| Période de la journée | Nuit 75,622; Matin 383,566; Après-midi 572,369; Soir 383,699 |
| Groupe de paiement | Carte 697,962; Espèces 403,543; Mobile 228,634; Autre 85,117 |

## Reading the numbers

- **Tip rate:** the card covers all payment types, including cash trips, which record almost no
  tips (about 0.01%, against about 22% for credit cards). Its monthly rise mostly reflects a growing
  share of card and mobile payments, not better tipping.
- **Top 10 zones:** the chart leaves out `Unknown / outside Chicago`, which isn't a zone. That
  bucket is about 6% of trips and stays in the detail table and the shares.
- **Revenue:** it's `trip_total`, so it includes tips, tolls and extras.
- **Weekday heatmap:** it shows total trips, not trips per day, so a weekday that occurs more often
  in a month looks busier.
- **Average speed:** it averages per-trip speeds, and silver has no upper limit on speed, so a few
  bad records can inflate some cells. January is the most affected, and **Voir tout - Heures** shows
  these cells directly (for example 57.5 mph on Tuesdays at 01h across Q1).
