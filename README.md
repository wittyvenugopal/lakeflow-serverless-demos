# Swift serverless policy demo

One job lands files, runs a triggered Spark Declarative Pipeline, and runs the
native dbt task. The policy events are fictional. The county flood-insurance
take-up rate comes from OpenFEMA's NFIP Residential Penetration Rates API.

| Layer | Unity Catalog contents |
|---|---|
| Bronze | Managed landing volume, append-only policy events, and the OpenFEMA county reference |
| Silver | Current policy state maintained by AUTO CDC |
| Gold | dbt staging views, customer and quote seeds, and the tested `fct_policy` table |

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
the actual Silver result alongside its input events, and Gold write history.
Set the widgets to match your deployment.

1. Run batch 1 and show two Bronze events, two Silver policies, and the
   Harris County reference. Open the native dbt task to show its build and tests.
2. Run batch 2. Bronze should have seven events from two files. The pipeline
   expectation `policy_id_present` drops one blank key from the CDC input.
   Silver should show `P100` at 650 and new policy `P300` at 475. The older
   update to `P100` loses by sequence, and the explicit void removes `P200`.
3. Open the generated Designer canvas, preview the joined rows from the SQL
   node, and inspect the four inputs. The canvas ends at its SQL result and the
   native dbt task publishes the mart.
4. Inspect `fct_policy` in Catalog Explorer and correlate the upstream graph
   and `DESCRIBE HISTORY` with the native dbt run. Run the job with
   `--only build_policy_mart` and compare the rows with the previous version.
5. For a second developer, deploy with that developer's authenticated profile
   and unique `developer` value. Compare the job, pipeline, schemas, and schema
   grants across the two sessions.

## Generate the Designer preview

Export a Designer canvas with a table Source and connected SQL node. Download
the dbt artifacts from the target's completed native dbt task. With PyYAML
installed, run the generator using the matching manifest and compiled SQL.
Import the resulting `.designer.ipynb` into the same workspace. Regenerate
it for each developer so the input relations resolve in their Gold schema.

```powershell
python scripts/generate_designer_canvas.py template.designer.ipynb target/manifest.json target/compiled/policy_lineage_pilot/models/marts/fct_policy.sql Policy_preview.designer.ipynb
```

The API landing flow adapts [Lakehouse Lab 02](https://github.com/datapreplab/lakehouse-lab-resources/blob/main/labs/02-api-autoloader-ingestion.md).
The seed data, policy join, and canvas generator adapt the
[dbt lineage POC](https://github.com/wittyvenugopal/databricks-dbt-dabster-lineage).
