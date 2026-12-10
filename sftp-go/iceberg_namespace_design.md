# Iceberg Warehouse Namespace Design: Single `dwh` vs. Domain Namespaces

## Short answer

Don't use a single flat `dwh` namespace, and don't split the warehouse into one namespace per department either. The pattern that cloud vendors, dbt and the Kimball methodology all point to has three parts:

> **One Iceberg catalog → namespaces split by layer, and by source or domain within each layer → shared (conformed) dimensions in one place → BI tools see only the curated layer.**

```
lakehouse                          ← ONE Iceberg catalog = ONE Trino catalog = ONE BI connection
├── raw_crm, raw_erp, raw_hr ...   ← bronze: one namespace per SOURCE SYSTEM (ELT lands here)
├── stg_crm, stg_erp ...           ← silver: cleaned/typed, still per source (often views)
├── int / core                     ← integration: conformed dims (dim_customer, dim_date, dim_product)
├── mart_finance, mart_sales ...   ← gold: business-facing facts/marts per DOMAIN
├── ds_features (+ ds_sandbox_*)   ← data science feature tables / scratch space
└── (dev/test go in a SEPARATE catalog or warehouse, not in namespaces)
```

## Why: what the research shows

### 1. Namespaces cost nothing for joins, but catalogs can cost a lot

In Iceberg a namespace is just a metadata grouping. Joining `lakehouse.mart_sales.fact_orders` with `lakehouse.core.dim_customer` is an ordinary query in Trino, because tables are addressed as `catalog.schema.table` ([Arenadata Trino/Iceberg docs](https://docs.arenadata.io/en/ADH/current/how-to/trino/trino-connector-iceberg.html)). The "we join everything" requirement doesn't argue for one namespace. It argues for **one catalog**, because the BI tools have limits at the connection level:

- **Metabase** can't join across database connections ([Metabase: combining data from different databases](https://www.metabase.com/learn/metabase-basics/querying-and-dashboards/questions/cross-db-joins)). Its own staff recommend splitting data into schemas on one connection instead ([Metabase forum](https://discourse.metabase.com/t/join-between-mysql-schemas/3657)). With Trino, one Metabase connection maps to one Trino catalog, so all namespaces must live in that one catalog.
- **Superset**: tables joined in SQL Lab or in virtual datasets can come from different schemas of the same database ([Preset table joins docs](https://docs.preset.io/docs/table-joins)), and Trino handles them with fully qualified names ([Superset committer on the Starburst forum](https://www.starburst.io/community/forum/t/how-to-join-two-tables-in-trino-from-apache-superset/49)).

### 2. Industry practice splits raw data by source and curated data by business area

- dbt Labs' official guide says staging models are best grouped to reflect the source systems, and marts are business-centric ([dbt: How we structure our projects](https://docs.getdbt.com/best-practices/how-we-structure/1-guide-overview), [staging](https://docs.getdbt.com/best-practices/how-we-structure/2-staging.md)).
- Medallion guidance puts bronze schemas per source (`staging_sap` and similar) and organizes silver and gold by entity or business use ([Databricks medallion](https://docs.databricks.com/lakehouse/medallion), [Microsoft medallion decision guide](https://techcommunity.microsoft.com/t5/azure-architecture-blog/designing-a-medallion-framework-a-decision-guide/ba-p/4514349)).
- Databricks Unity Catalog: catalogs are the isolation boundary, often one per environment. Small teams don't need business-unit splits up front, and it suggests bronze/silver/gold schemas per project ([UC best practices](https://docs.databricks.com/aws/en/data-governance/unity-catalog/best-practices), [governance strategy for small orgs](https://docs.databricks.com/aws/en/getting-started/starter-journey/data-governance-strategy/small-organizations)). A community post warns against creating a catalog for every project ([Databricks community](https://community.databricks.com/t5/technical-blog/how-to-structure-unity-catalog-like-a-pro-real-world-hierarchy/ba-p/120125)).

### 3. Cross-domain joins need conformed dimensions, not one shared namespace

Kimball's bus architecture integrates business processes through conformed dimensions that are built once and reused by every fact table ([Kimball Group: EDW bus architecture](https://www.kimballgroup.com/data-warehouse-business-intelligence-resources/kimball-techniques/dimensional-modeling-techniques/enterprise-data-warehouse-bus-architecture/), [Enterprise bus matrix](https://en.wikipedia.org/wiki/Enterprise_bus_matrix)). Without that governance, marts drift into silos with inconsistent definitions ([arXiv comparison](https://arxiv.org/pdf/2606.27571)). That's why the layout has a single `core` namespace for `dim_customer`, `dim_date` and so on, rather than a copy in each domain.

### 4. Access control and storage work at the namespace level

- Apache Polaris grants privileges per namespace through catalog roles, for example `polaris privileges namespace grant --namespace ...` ([Polaris access control](https://polaris.apache.org/docs/access-control), [CLI](https://polaris.apache.org/releases/1.7.0/command-line-interface/)). With a single `dwh` namespace you'd have to grant table by table. With layered namespaces, BI users get read access on `mart_*` and `core` only, data scientists also get `stg_*`, and only ELT service accounts can write to `raw_*`.
- A namespace's location sets the default storage path for its tables ([Google Lakehouse: create namespace](https://docs.cloud.google.com/lakehouse/docs/create-namespace?authuser=1)). That lets you apply bucket or prefix policies, retention and GDPR deletes per source.

### 5. Getting it wrong is expensive to undo

- Some catalogs don't support moving a table across namespaces. The REST rename endpoint can return 406 "Operation not supported" ([REST catalog rename overview](https://amdatalakehouse.substack.com/p/iceberg-rest-catalog-overview-13)), and AWS Glue's REST endpoint doesn't support RenameTable for S3-backed tables ([Glue limitations](https://docs.aws.amazon.com/glue/latest/dg/limitation-glue-iceberg-rest-api.html)).
- Even where a rename works, the data files stay under the old path, and every Superset dataset or Metabase question that references `schema.table` breaks.
- So refactoring a flat `dwh` namespace later means copying the data and rebuilding dashboards. Choose the layout before you load production data.

## Practical rules

1. **Use flat, single-level names with prefixes** (`raw_crm`, `mart_finance`) rather than nested ones (`raw.crm`). Nested namespaces are in the Iceberg spec, but support varies: S3 Tables supports only one level ([S3 Tables docs](https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-tables-integrating-open-source.html)), and Polaris advises against dots in names ([Snowflake Open Catalog](https://docs.snowflake.com/en/user-guide/opencatalog/organize-catalog-content)). As far as I know (not verified in this research), Trino only reads nested REST namespaces behind an opt-in setting, so check your version.
2. **Name raw namespaces after the source system, not the department.** Sources rarely change. Org charts often do, and one source frequently serves several departments.
3. **Name gold namespaces after business domains.** Keep conformed dimensions in `core` so every domain can join on the same keys.
4. **Point BI tools only at `core` and the `mart_*` namespaces.** Superset's schema dropdown and Metabase's table list stay clean, and analysts can't build dashboards on raw tables that you'll later need to change. If you want a stable interface while tables evolve underneath, expose views.
5. **Keep environments in separate catalogs or warehouses, not namespace prefixes.** That way dev ELT can never write into prod, and the BI connection only ever sees prod.
6. **Add standard metadata columns in raw**, such as `_source_system`, `_ingested_at` and `_batch_id` ([medallion naming guide](https://dev.to/datanestdigital/medallion-architecture-guide-naming-conventions-cheatsheet-2688)).

## Caveats

- I didn't find an Apache Iceberg document that explicitly says "one namespace vs. many". The recommendation combines catalog vendor docs, dbt, Kimball and the BI tools' constraints, and the sources are consistent.
- Metabase's own docs don't clearly confirm that its visual query builder joins across schemas on one connection. Native SQL works. Test the query builder against Trino before you commit.
- How namespace-level grants and cross-namespace renames behave depends on the catalog: Polaris, Nessie, Glue, S3 Tables or Lakekeeper. Check the one you pick.
