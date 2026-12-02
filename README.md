# Swift serverless policy demo

The main job lands files and runs a triggered Spark Declarative Pipeline through
Gold. A separate dbt and Designer walkthrough demonstrates the policy joins.
The policy events are fictional. The county flood-insurance take-up rate comes
from OpenFEMA's NFIP Residential Penetration Rates API.

| Layer | Unity Catalog contents |
|---|---|
| Bronze | Managed landing volume, append-only policy events, and the OpenFEMA county reference |
| Silver | `policy_current` (SCD Type 1) and `policy_history` (SCD Type 2) |
| Gold | Lakeflow `policy_portfolio_by_county` materialized view. The separate dbt job publishes `fct_policy`. |

## Deploy

Use a Swift serverless CLI profile with access to `dbw_swift_bricks_sbx` and
the configured serverless SQL warehouse. Set `developer` to a lowercase
identifier unique to the deployment. Development mode adds the deploying
user's prefix to the resource names and uses that user's workspace bundle root.
Check inherited catalog grants when demonstrating access isolation.

```powershell
$env:DATABRICKS_BUNDLE_ENGINE = "direct"
databricks bundle deploy -t dev -p swift_serverless_snbx --var developer=vd
databricks bundle run -t dev -p swift_serverless_snbx --var developer=vd policy_demo -- --batch=1
databricks bundle run -t dev -p swift_serverless_snbx --var developer=vd policy_demo -- --batch=2
```

Run the batches in order against a fresh deployment. Each batch writes a
distinct file. Repeating a batch reuses its file and still runs dbt.

## Demo

Open the [walkthrough notebook](src/policy_demo_walkthrough.py) after both
batches. It shows the landing files, Bronze event sequence, quality metrics,
the actual Silver result alongside its input events, SCD Type 2 history,
and the Gold materialized view.
Set the widgets to match your deployment.

1. Run batch 1 and show two Bronze events, two Silver policies, and the
   Harris County reference. Gold shows two policies and an annual premium total of 800.
2. Run batch 2. Bronze should have seven events from two files. The pipeline
   expectation `policy_id_present` drops one blank key from the CDC input.
   Silver should show `P100` at 650 and new policy `P300` at 475. The older
   update to `P100` loses by sequence, and the explicit void removes `P200`.
3. Query `policy_history` and show sequence boundaries for prior versions and
   the end sequence for the deleted policy. Gold still has two policies and
   now totals 1,125 in annual premium. The Gold view warns for unmatched county
   references and fails a refresh if a published portfolio total is invalid.
4. For a second developer, deploy with that developer's authenticated profile
   and unique `developer` value. Compare the job, pipeline, schemas, and schema
   grants across the two sessions.

## Standalone SQL AUTO CDC walkthrough

For a focused SQL demo, open [AUTO CDC in SQL](src/customer_cdc_walkthrough.sql)
and run the bundle's `cdc_sql_demo` pipeline after each insert. The
[pipeline SQL](src/customer_cdc_pipeline.sql) shows Type 1, full Type 2,
selective history tracking, and column exclusion side by side.

## Separate dbt and Designer walkthrough

Run `dbt_policy_demo` after the Lakeflow job produces its inputs. Show the
native dbt build and the published `fct_policy`, then open the Designer
canvas to walk the four source tables through four staging SQL operators
and the final join. The SQL operators are read-only previews.

Export a Designer canvas with a table Source and connected SQL node. Download
the dbt artifacts from the target's completed native dbt task. With PyYAML
installed, run the generator using the matching manifest and compiled SQL.
Import the resulting `.designer.ipynb` into the same workspace. Regenerate
it for each developer so the input relations resolve in their Gold schema.

```powershell
python scripts/generate_designer_canvas.py template.designer.ipynb target/manifest.json target/compiled/policy_lineage_pilot Policy_models.designer.ipynb
```

The API landing flow adapts [Lakehouse Lab 02](https://github.com/datapreplab/lakehouse-lab-resources/blob/main/labs/02-api-autoloader-ingestion.md).
The seed data, policy join, and canvas generator adapt the
[dbt lineage POC](https://github.com/wittyvenugopal/databricks-dbt-dabster-lineage).
