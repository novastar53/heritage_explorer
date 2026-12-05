"""Compile the published Xatra map definitions for browser-side loading."""

import argparse
import ast
import json
import re
from pathlib import Path
from urllib.request import Request, urlopen

from xatra import Map, territory_library

ROOT = Path(__file__).resolve().parent
HUB = "https://xatra.indike.org/api/hub"
DATASET = "https://huggingface.co/datasets/srajma/xatra-data/resolve/b3dba6cd5e22ecabd55a351b8679e0628f6d6ddd/data/"
TERRITORIES = {"ind": "indic_lib", "iran": "iran_lib"}
OPERATORS = {ast.BitOr: "union", ast.BitAnd: "intersection", ast.Sub: "difference"}


def read(url):
    request = Request(url, headers={"User-Agent": "HeritageExplorer/1.0"})
    with urlopen(request, timeout=30) as response:
        return json.load(response)


def source(kind, name):
    return json.loads(read(f"{HUB}/{kind}/{name}/alpha")["content"])


def file_for(key, level, disputed):
    root = key.split(".")[0]
    country = next((row["file_country"] for row in disputed.get(root, []) if row["level"] == level), root)
    return f"gadm41_{country}_{level}.json"


class Territories:
    def __init__(self, libraries, disputed):
        self.libraries = libraries
        self.disputed = disputed
        self.nodes = []
        self.indices = {}
        self.references = {}

    def node(self, *value):
        key = json.dumps(value, separators=(",", ":"))
        if key not in self.indices:
            self.indices[key] = len(self.nodes)
            self.nodes.append(value)
        return self.indices[key]

    def reference(self, namespace, name):
        key = (namespace, name)
        if key not in self.references:
            self.references[key] = self.expression(self.libraries[namespace][name], namespace)
        return self.references[key]

    def expression(self, value, namespace=None):
        if isinstance(value, ast.Name):
            return self.reference(namespace, value.id)
        if isinstance(value, ast.Attribute) and isinstance(value.value, ast.Name):
            return self.reference(value.value.id, value.attr)
        if isinstance(value, ast.BinOp) and type(value.op) in OPERATORS:
            kind = OPERATORS[type(value.op)]
            return self.node(kind, self.expression(value.left, namespace), self.expression(value.right, namespace))
        if isinstance(value, ast.Call) and isinstance(value.func, ast.Name):
            if value.func.id == "gadm" and len(value.args) == 1 and not value.keywords:
                key = ast.literal_eval(value.args[0])
                if not re.fullmatch(r"(?:[A-Z]{3}|Z[0-9]{2})(?:\.[0-9]+)*", key):
                    raise ValueError(f"Unsupported GADM key: {key}")
                level = key.count(".")
                return self.node("gadm", file_for(key, level, self.disputed), key, level)
            if value.func.id == "polygon" and len(value.args) == 1 and not value.keywords:
                ring = [[lng, lat] for lat, lng in ast.literal_eval(value.args[0])]
                if ring[0] != ring[-1]:
                    ring.append(ring[0])
                return self.node("polygon", [ring])
        raise ValueError(f"Unsupported territory expression: {ast.unparse(value)}")


def named_territories(code, *, allow_imports=False):
    named = {}
    for statement in ast.parse(code).body:
        if allow_imports and isinstance(statement, (ast.Import, ast.ImportFrom, ast.Expr)):
            continue
        if not isinstance(statement, ast.Assign) or len(statement.targets) != 1 or not isinstance(statement.targets[0], ast.Name):
            raise ValueError(f"Unsupported territory definition: {ast.unparse(statement)}")
        named[statement.targets[0].id] = statement.value
    return named


def declarations(code, kind):
    for statement in ast.parse(code).body:
        call = statement.value if isinstance(statement, ast.Expr) else None
        if not isinstance(call, ast.Call) or ast.unparse(call.func) != f"xatra.{kind}" or call.args:
            raise ValueError(f"Unsupported map instruction: {ast.unparse(statement)}")
        yield {keyword.arg: keyword.value for keyword in call.keywords}


def build(inputs, disputed):
    libraries = {
        namespace: named_territories(inputs[name]["predefined_code"])
        for namespace, name in TERRITORIES.items()
    }
    libraries["disp"] = named_territories(Path(territory_library.__file__).read_text(), allow_imports=True)
    territories = Territories(libraries, disputed)
    historical = Map()
    # The source only needs the Xatra colour and label assignment at build time.
    # The placeholder keeps the territory lazy until the browser loads the real source.
    from xatra.loaders import gadm
    placeholder = gadm("IND")
    flags = []
    for terms in declarations(inputs["nations_indic"]["map_code"], "Flag"):
        geometry = territories.expression(terms.pop("value"))
        historical.Flag(value=placeholder, **{key: ast.literal_eval(value) for key, value in terms.items()})
        flag = historical._flags[-1]
        flags.append({"label": flag.label, "display_label": flag.display_label, "color": flag.color,
                      "classes": flag.classes, "geometry": geometry})

    districts = Map()
    for terms in declarations(inputs["admin_india_2"]["map_code"], "Admin"):
        districts.Admin(**{key: ast.literal_eval(value) for key, value in terms.items()})
    admins = [{"gadm_key": admin.gadm_key, "level": admin.level,
               "file": file_for(admin.gadm_key, admin.level, disputed), "color_by_level": admin.color_by_level}
              for admin in districts._admins]
    return {"data": DATASET + "gadm/", "nations_indic": {"nodes": territories.nodes, "flags": flags},
            "admin_india_2": {"admins": admins,
                              "colors": [districts._admin_color_sequence[i].hex for i in range(256)]}}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--inputs", type=Path, help="Directory containing local XatraHub responses and disputed.json.")
    args = parser.parse_args()
    kinds = {name: "lib" for name in TERRITORIES.values()} | {"nations_indic": "map", "admin_india_2": "map"}
    if args.inputs:
        suffix = {"lib": ".alpha.json", "map": ".map-meta"}
        inputs = {name: json.loads(json.loads((args.inputs / (name + suffix[kind])).read_text())["content"])
                  for name, kind in kinds.items()}
        disputed = json.loads((args.inputs / "disputed.json").read_text())
    else:
        inputs = {name: source(kind, name) for name, kind in kinds.items()}
        disputed = read(DATASET + "disputed_territories/disputed_mapping.json")
    (ROOT / "xatra-sources.json").write_text(json.dumps(build(inputs, disputed), ensure_ascii=False, separators=(",", ":")) + "\n")


if __name__ == "__main__":
    main()
