"""Build a Designer experiment from an exported Designer Source and connected SQL template."""

import argparse
import copy
import json
from pathlib import Path
from uuid import uuid4

import yaml


NOTEBOOK_METADATA = "application/vnd.databricks.v1+notebook"
CELL_METADATA = "application/vnd.databricks.v1+cell"


def split_cell(cell):
    prefix, metadata, body = "".join(cell["source"]).split('"""', 2)
    assert not prefix.strip()
    return yaml.safe_load(metadata), body


def block(body, start, end, replacement):
    left = body.index(start)
    right = body.index(end, left)
    return body[:left] + replacement + body[right:]


def make_cell(template, metadata, body):
    cell = copy.deepcopy(template)
    cell["metadata"][CELL_METADATA]["nuid"] = str(uuid4())
    cell["outputs"] = []
    cell["execution_count"] = None
    header = yaml.safe_dump(metadata, sort_keys=False, width=1000)
    cell["source"] = ('"""\n' + header + '"""' + body).splitlines(keepends=True)
    compile("".join(cell["source"]), metadata["id"], "exec")
    return cell


def generate(template, manifest, compiled_dir):
    model_key = "model.policy_lineage_pilot.fct_policy"
    nodes = {**manifest["sources"], **manifest["nodes"]}
    operators = {}
    cells = []
    templates = [(cell, *split_cell(cell)) for cell in template["cells"]]
    source_template = next(item for item in templates if item[1]["template"] == "source")
    sql_template = next(item for item in templates if item[1]["template"] == "sql" and item[1].get("input"))

    def add_operator(key):
        if key in operators:
            return operators[key]

        node = nodes[key]
        name = node.get("alias") or node["name"]
        if node["resource_type"] in {"source", "seed"}:
            cell, original, body = source_template
            metadata = copy.deepcopy(original)
            operator_id = f"source_{len(cells)}"
            table = node["relation_name"].replace("`", "")
            table_config = metadata["config"]["table_source"]
            body = body.replace(table_config["tableName"], table)
            body = body.replace(f'"{original["id"]}', f'"{operator_id}')
            table_config["tableName"] = table
            port = "data"
            depth = 0
        else:
            parents = [(parent, add_operator(parent)) for parent in manifest["parent_map"][key]]
            cell, original, body = sql_template
            metadata = copy.deepcopy(original)
            operator_id = f"sql_{len(cells)}"
            query = (compiled_dir / node["original_file_path"]).read_text(encoding="utf-8")
            inputs = []
            for parent, operator in parents:
                relation = nodes[parent]["relation_name"]
                if not relation or relation not in query:
                    raise ValueError(f"Compiled {name} is missing dependency {parent}")
                query = query.replace(relation, operator["name"])
                inputs.append({"node": operator["id"], "output_port": operator["port"],
                               "name": operator["name"], "df_name": operator["name"]})
            metadata["config"]["query"] = query.strip()
            metadata["input"] = [
                {"node": item["node"], "input_port": "data", "output_port": item["output_port"]}
                for item in inputs
            ]
            body = body.replace(f'"{original["id"]}', f'"{operator_id}')
            body = block(body, "config = {", 'config["meta_state"]',
                         f'config = {json.dumps(metadata["config"])}\n')
            contexts = ", ".join(f'ctx["{item["node"]}.{item["output_port"]}"]' for item in inputs)
            body = block(body, "inputs = {\n", 'if config["meta_state"]["is_disabled"]',
                         f'inputs = {{"data": [{contexts}], "data__sources": {json.dumps(inputs)}}}\n')
            port = "result"
            depth = 1 + max(operator["depth"] for _, operator in parents)

        metadata.pop("description", None)
        row = sum(operator["depth"] == depth for operator in operators.values())
        metadata.update(id=operator_id, name=name, position={"x": 80 + 340 * depth, "y": 100 + 165 * row})
        cells.append(make_cell(cell, metadata, body))
        operators[key] = {"id": operator_id, "name": name, "port": port, "depth": depth}
        return operators[key]

    add_operator(model_key)
    canvas = copy.deepcopy(template)
    canvas["metadata"][NOTEBOOK_METADATA]["notebookName"] = "Policy_models.designer.ipynb"
    canvas["cells"] = cells
    return canvas


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("template", type=Path)
    parser.add_argument("manifest", type=Path)
    parser.add_argument("compiled_dir", type=Path, help="Directory containing compiled models/")
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    canvas = generate(
        json.loads(args.template.read_text(encoding="utf-8")),
        json.loads(args.manifest.read_text(encoding="utf-8")),
        args.compiled_dir,
    )
    args.output.write_text(json.dumps(canvas, indent=2), encoding="utf-8")
    print(f"Generated {len(canvas['cells'])} Designer operators: {args.output}")

if __name__ == "__main__":
    main()
