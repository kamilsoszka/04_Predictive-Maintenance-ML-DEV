# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# CELL ********************

import base64
import json
import urllib.request

REPO = "kamilsoszka/03_fabric-nyc-taxi-advanced-analytics"
GITHUB_TOKEN = ""  # zostaw puste dla publicznego repo; dla prywatnego wklej token PAT


def gh_get(url):
    headers = {
        "Accept": "application/vnd.github+json",
        "User-Agent": "fabric-reader",
    }
    if GITHUB_TOKEN:
        headers["Authorization"] = f"Bearer {GITHUB_TOKEN}"
    req = urllib.request.Request(url, headers=headers)
    with urllib.request.urlopen(req, timeout=20) as resp:
        return json.loads(resp.read().decode("utf-8"))


info = gh_get(f"https://api.github.com/repos/{REPO}")
branch = info["default_branch"]
print(f"REPO: {info['full_name']} | BRANCH: {branch}")
print(f"DESC: {info.get('description')}\n")

tree = gh_get(
    f"https://api.github.com/repos/{REPO}/git/trees/{branch}?recursive=1"
)
print("=== PLIKI W REPO ===")
for item in tree.get("tree", []):
    if item["type"] == "blob":
        print(" -", item["path"])

print("\n=== README.md ===")
try:
    readme = gh_get(f"https://api.github.com/repos/{REPO}/readme")
    print(base64.b64decode(readme["content"]).decode("utf-8"))
except Exception as e:
    print(f"Błąd odczytu README: {e}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import mlflow

exp = mlflow.get_experiment_by_name("03_model_training_fabric")
runs = mlflow.search_runs(
    experiment_ids=[exp.experiment_id],
    order_by=["start_time DESC"],
    max_results=3,
)
print(
    runs.filter(regex="run_id|status|metrics\\.|params\\.|tags\\.").to_string()
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import base64, json, urllib.request

url = "https://api.github.com/repos/kamilsoszka/04_Predictive-Maintenance-ML-DEV/contents/02_feature_engineering_fabric.Notebook/notebook-content.py"
req = urllib.request.Request(url, headers={"User-Agent": "fabric-reader"})
data = json.loads(urllib.request.urlopen(req, timeout=20).read().decode("utf-8"))
print(base64.b64decode(data["content"]).decode("utf-8"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import base64, json, urllib.request

url = "https://api.github.com/repos/kamilsoszka/04_Predictive-Maintenance-ML-DEV/contents/04_batch_scoring_fabric.Notebook/notebook-content.py"
req = urllib.request.Request(url, headers={"User-Agent": "fabric-reader"})
data = json.loads(urllib.request.urlopen(req, timeout=20).read().decode("utf-8"))
print(base64.b64decode(data["content"]).decode("utf-8"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import base64, json, urllib.request

REPO = "kamilsoszka/04_Predictive-Maintenance-ML-DEV"
PATHS = [
    "05_reporting_layer_fabric.Notebook/notebook-content.py",
    "Predictive Maintenance Analytics.SemanticModel/definition/relationships.tmdl",
    "Predictive Maintenance Analytics.SemanticModel/definition/tables/gold_maintenance_risk_current.tmdl",
]

for p in PATHS:
    url = f"https://api.github.com/repos/{REPO}/contents/{urllib.request.quote(p)}"
    req = urllib.request.Request(url, headers={"User-Agent": "fabric-reader"})
    data = json.loads(urllib.request.urlopen(req, timeout=20).read().decode("utf-8"))
    print(f"\n=== {p} ===")
    print(base64.b64decode(data["content"]).decode("utf-8"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import base64, json, urllib.request

REPO = "kamilsoszka/04_Predictive-Maintenance-ML-DEV"
PATHS = [
    "05_reporting_layer_fabric.Notebook/notebook-content.py",
    "Predictive Maintenance Analytics.SemanticModel/definition/relationships.tmdl",
]

for p in PATHS:
    url = f"https://api.github.com/repos/{REPO}/contents/{urllib.request.quote(p)}"
    req = urllib.request.Request(url, headers={"User-Agent": "fabric-reader"})
    data = json.loads(urllib.request.urlopen(req, timeout=20).read().decode("utf-8"))
    print(f"\n=== {p} ===")
    print(base64.b64decode(data["content"]).decode("utf-8"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import base64, json, urllib.request

url = "https://api.github.com/repos/kamilsoszka/04_Predictive-Maintenance-ML-DEV/contents/PredictiveMaintenanceReport_Designer.Notebook/notebook-content.py"
req = urllib.request.Request(url, headers={"User-Agent": "fabric-reader"})
data = json.loads(urllib.request.urlopen(req, timeout=20).read().decode("utf-8"))
print(base64.b64decode(data["content"]).decode("utf-8"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import base64, json, time, requests

WS = "62823219-97ec-413a-b9df-33901ded29df"
REP = "c56764af-f044-43e4-87cd-b1f2db6b7fa7"
API = "https://api.fabric.microsoft.com/v1"
H = {"Authorization": f"Bearer {notebookutils.credentials.getToken('pbi')}", "Content-Type": "application/json"}

def get_def(url):
    r = requests.post(url, headers=H, timeout=120)
    if r.status_code == 202:
        op = r.headers["x-ms-operation-id"]
        loc = r.headers.get("Location", f"{API}/operations/{op}")
        while True:
            time.sleep(int(r.headers.get("Retry-After", "3")))
            st = requests.get(loc, headers=H, timeout=60).json()
            if st.get("status", "").lower() == "succeeded":
                r = requests.get(f"{API}/operations/{op}/result", headers=H, timeout=120)
                break
            if st.get("status", "").lower() in {"failed", "cancelled"}:
                raise RuntimeError(st)
    r.raise_for_status()
    return {
        p["path"]: base64.b64decode(p["payload"]).decode("utf-8") if p.get("payloadType") == "InlineBase64" else p["payload"]
        for p in r.json().get("definition", r.json()).get("parts", [])
    }

# 1. Pola używane na raporcie
rep_parts = get_def(f"{API}/workspaces/{WS}/reports/{REP}/getDefinition")
used_fields = set()
for k, v in rep_parts.items():
    if k.lower().endswith("/visual.json"):
        qs = json.loads(v).get("visual", {}).get("query", {}).get("queryState", {})
        for role, rd in qs.items():
            for pr in rd.get("projections", []):
                used_fields.add(pr.get("queryRef") or pr.get("nativeQueryRef"))
print("=== REPORT FIELDS ===", sorted(f for f in used_fields if f))

# 2. Aktualny Semantic Model (ID + TMDL)
sms = requests.get(f"{API}/workspaces/{WS}/semanticModels", headers=H, timeout=60).json()["value"]
sm = next(s for s in sms if s["displayName"] == "Predictive Maintenance Analytics")
print("\n=== SM_ID ===", sm["id"])
sm_parts = get_def(f"{API}/workspaces/{WS}/semanticModels/{sm['id']}/getDefinition")
for path in sorted(sm_parts):
    if path.endswith(".tmdl"):
        print(f"\n--- {path} ---\n{sm_parts[path]}")

# 3. Schematy nowych tabel z Lakehouse
for tbl in ["gold_dim_machine", "gold_dim_date", "gold_failure_predictions_history"]:
    print(f"\n=== SCHEMA {tbl} ===", spark.table(tbl).dtypes)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import base64, time, requests

WS = "62823219-97ec-413a-b9df-33901ded29df"
SM = "3b616ad5-0384-497a-92ca-16099f3d34d4"
LH = "6a34805e-db4c-43fa-853e-c8cf68b8b23a"
API = "https://api.fabric.microsoft.com/v1"
H = {"Authorization": f"Bearer {notebookutils.credentials.getToken('pbi')}", "Content-Type": "application/json"}

r = requests.post(f"{API}/workspaces/{WS}/semanticModels/{SM}/getDefinition", headers=H, timeout=120)
if r.status_code == 202:
    op = r.headers["x-ms-operation-id"]
    loc = r.headers.get("Location", f"{API}/operations/{op}")
    while True:
        time.sleep(int(r.headers.get("Retry-After", "3")))
        st = requests.get(loc, headers=H, timeout=60).json()
        if st.get("status", "").lower() == "succeeded":
            r = requests.get(f"{API}/operations/{op}/result", headers=H, timeout=120)
            break
r.raise_for_status()
parts = {p["path"]: base64.b64decode(p["payload"]).decode("utf-8") if p.get("payloadType") == "InlineBase64" else p["payload"]
         for p in r.json().get("definition", r.json()).get("parts", [])}
print("--- gold_maintenance_risk_current.tmdl ---")
print(parts["definition/tables/gold_maintenance_risk_current.tmdl"])

base = f"abfss://{WS}@onelake.dfs.fabric.microsoft.com/{LH}/Tables"
for tbl in ["gold_dim_machine", "gold_dim_date", "gold_failure_predictions_history"]:
    try:
        df = spark.read.format("delta").load(f"{base}/dbo/{tbl}")
    except Exception:
        df = spark.read.format("delta").load(f"{base}/{tbl}")
    print(f"\n=== {tbl} ===", df.dtypes)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import base64, json, re, time, uuid, requests

WS = "62823219-97ec-413a-b9df-33901ded29df"
SM = "3b616ad5-0384-497a-92ca-16099f3d34d4"
API = "https://api.fabric.microsoft.com/v1"
H = {"Authorization": f"Bearer {notebookutils.credentials.getToken('pbi')}", "Content-Type": "application/json"}

def uid():
    return str(uuid.uuid4())

def wait_op(resp):
    if resp.status_code == 200:
        return None
    if resp.status_code != 202:
        raise RuntimeError(f"HTTP {resp.status_code}: {resp.text}")
    op = resp.headers["x-ms-operation-id"]
    loc = resp.headers.get("Location", f"{API}/operations/{op}")
    while True:
        time.sleep(int(resp.headers.get("Retry-After", "3")))
        st = requests.get(loc, headers=H, timeout=60).json()
        s = st.get("status", "").lower()
        if s == "succeeded":
            return op
        if s in {"failed", "cancelled"}:
            raise RuntimeError(json.dumps(st, indent=2))

# 1. Pobierz aktualną definicję
r = requests.post(f"{API}/workspaces/{WS}/semanticModels/{SM}/getDefinition", headers=H, timeout=120)
op = wait_op(r)
if op:
    r = requests.get(f"{API}/operations/{op}/result", headers=H, timeout=120)
r.raise_for_status()
parts = {
    p["path"]: base64.b64decode(p["payload"]).decode("utf-8") if p.get("payloadType") == "InlineBase64" else p["payload"]
    for p in r.json().get("definition", r.json()).get("parts", [])
}

# 2. Usuń gold_failure_predictions_history z PBI_RemovedChildren w expressions.tmdl
expr = parts["definition/expressions.tmdl"]
m = re.search(r"(annotation PBI_RemovedChildren = )(\[.*\])", expr)
if m:
    kept = [x for x in json.loads(m.group(2)) if x.get("remoteItemId", {}).get("analysisServicesObject", {}).get("sourceLineageTag") != "[dbo].[gold_failure_predictions_history]"]
    parts["definition/expressions.tmdl"] = expr[:m.start(2)] + json.dumps(kept, separators=(",", ":")) + expr[m.end(2):]

# 3. Helper do tabel DirectLake TMDL
def build_table(name, cols, measures=None):
    lines = [
        f"table {name}",
        f"\tlineageTag: {uid()}",
        f"\tsourceLineageTag: [dbo].[{name}]",
        "",
    ]
    for m_name, dax, fmt in (measures or []):
        lines += [
            f"\tmeasure '{m_name}' = {dax}",
            f"\t\tformatString: {fmt}",
            f"\t\tlineageTag: {uid()}",
            "",
        ]
    for col, dtype, extra in cols:
        lines += [f"\tcolumn {col}", f"\t\tdataType: {dtype}"]
        if extra.get("fmt"):
            lines.append(f"\t\tformatString: {extra['fmt']}")
        if extra.get("isKey"):
            lines.append("\t\tisKey")
        lines += [
            f"\t\tlineageTag: {uid()}",
            f"\t\tsourceLineageTag: {col}",
        ]
        if extra.get("sortBy"):
            lines.append(f"\t\tsortByColumn: {extra['sortBy']}")
        lines += [
            f"\t\tsummarizeBy: {extra.get('sum', 'none')}",
            f"\t\tsourceColumn: {col}",
            "",
            "\t\tannotation SummarizationSetBy = Automatic",
            "",
        ]
    lines += [
        f"\tpartition {name} = entity",
        "\t\tmode: directLake",
        "\t\tsource",
        f"\t\t\tentityName: {name}",
        "\t\t\tschemaName: dbo",
        "\t\t\texpressionSource: 'DirectLake - lh_predictive_maintenance'",
        "",
    ]
    return "\n".join(lines)

parts["definition/tables/gold_dim_machine.tmdl"] = build_table("gold_dim_machine", [
    ("machine_id", "string", {"isKey": True}),
    ("machine_type", "string", {}),
    ("manufacturer", "string", {}),
    ("location", "string", {}),
    ("installation_date", "dateTime", {"fmt": "Short Date"}),
])

parts["definition/tables/gold_dim_date.tmdl"] = build_table("gold_dim_date", [
    ("date_key", "dateTime", {"isKey": True, "fmt": "Short Date"}),
    ("year", "int64", {"fmt": "0"}),
    ("month_number", "int64", {"fmt": "0"}),
    ("month_name", "string", {"sortBy": "month_number"}),
    ("year_month", "string", {}),
    ("day_of_week_num", "int64", {"fmt": "0"}),
    ("day_of_week_name", "string", {"sortBy": "day_of_week_num"}),
    ("is_weekend", "int64", {"fmt": "0"}),
])

parts["definition/tables/gold_failure_predictions_history.tmdl"] = build_table(
    "gold_failure_predictions_history",
    [
        ("machine_id", "string", {}),
        ("feature_date", "dateTime", {"fmt": "Short Date"}),
        ("failure_probability", "double", {}),
        ("model_alert", "int64", {"fmt": "0"}),
        ("risk_level", "string", {}),
        ("model_name", "string", {}),
        ("model_version", "string", {}),
        ("deployment_status", "string", {}),
        ("decision_threshold", "double", {}),
        ("prediction_timestamp_utc", "dateTime", {"fmt": "General Date"}),
    ],
    measures=[
        ("History Scored Records 28d", "COUNTROWS(gold_failure_predictions_history)", "#,0"),
        ("History Alerts 28d", "SUM(gold_failure_predictions_history[model_alert])", "#,0"),
        ("History Alert Rate 28d", "DIVIDE([History Alerts 28d], [History Scored Records 28d], 0)", "0.0%"),
        ("History High Risk Predictions 28d", 'CALCULATE(COUNTROWS(gold_failure_predictions_history), gold_failure_predictions_history[risk_level] IN {"HIGH", "CRITICAL"})', "#,0"),
        ("History Avg Failure Probability 28d", "AVERAGE(gold_failure_predictions_history[failure_probability])", "0.0%"),
        ("History Machines With Alerts 28d", "CALCULATE(DISTINCTCOUNT(gold_failure_predictions_history[machine_id]), gold_failure_predictions_history[model_alert] = 1)", "#,0"),
    ],
)

# 4. Nowe miary w gold_maintenance_risk_current (bez usuwania istniejących)
risk_tmdl = parts["definition/tables/gold_maintenance_risk_current.tmdl"]
if "measure 'Active Alerts Current'" not in risk_tmdl:
    new_measures = "\n".join([
        f"\tmeasure 'Active Alerts Current' = SUM(gold_maintenance_risk_current[model_alert])\n\t\tformatString: 0\n\t\tlineageTag: {uid()}\n",
        f"\tmeasure 'Critical Risk Machines Current' = CALCULATE(DISTINCTCOUNT(gold_maintenance_risk_current[machine_id]), gold_maintenance_risk_current[risk_level] = \"CRITICAL\")\n\t\tformatString: 0\n\t\tlineageTag: {uid()}\n",
        f"\tmeasure 'Avg Failure Probability Current' = AVERAGE(gold_maintenance_risk_current[failure_probability])\n\t\tformatString: 0.0%\n\t\tlineageTag: {uid()}\n",
        f"\tmeasure 'Total Maintenance Cost 30d' = SUM(gold_maintenance_risk_current[maintenance_cost_30d])\n\t\tformatString: #,0.00\n\t\tlineageTag: {uid()}\n",
        f"\tmeasure 'Avg Maintenance Cost 30d' = AVERAGE(gold_maintenance_risk_current[maintenance_cost_30d])\n\t\tformatString: #,0.00\n\t\tlineageTag: {uid()}\n",
        f"\tmeasure 'Machine Risk Rank' = IF(NOT ISBLANK(MAX(gold_maintenance_risk_current[failure_probability])), RANKX(ALLSELECTED(gold_dim_machine[machine_id]), CALCULATE(MAX(gold_maintenance_risk_current[failure_probability])), , DESC, DENSE))\n\t\tformatString: 0\n\t\tlineageTag: {uid()}\n",
    ])
    parts["definition/tables/gold_maintenance_risk_current.tmdl"] = risk_tmdl.replace(
        "\tpartition gold_maintenance_risk_current = entity",
        new_measures + "\n\tpartition gold_maintenance_risk_current = entity",
    )

# 5. Relacje gwiazdy 1:* (Single)
rels = [
    ("gold_maintenance_risk_current.machine_id", "gold_dim_machine.machine_id"),
    ("gold_failure_predictions_history.machine_id", "gold_dim_machine.machine_id"),
    ("gold_machine_features_daily.machine_id", "gold_dim_machine.machine_id"),
    ("gold_failure_predictions.machine_id", "gold_dim_machine.machine_id"),
    ("gold_maintenance_risk_current.feature_date", "gold_dim_date.date_key"),
    ("gold_failure_predictions_history.feature_date", "gold_dim_date.date_key"),
    ("gold_machine_features_daily.feature_date", "gold_dim_date.date_key"),
    ("gold_failure_predictions.feature_date", "gold_dim_date.date_key"),
]
parts["definition/relationships.tmdl"] = "\n".join(
    f"relationship {uid()}\n\tfromColumn: {f}\n\ttoColumn: {t}\n" for f, t in rels
)

# 6. model.tmdl (dopisz nowe ref table)
model_tmdl = parts["definition/model.tmdl"]
for tbl in ["gold_dim_machine", "gold_dim_date", "gold_failure_predictions_history"]:
    if f"ref table {tbl}" not in model_tmdl:
        model_tmdl = model_tmdl.rstrip() + f"\nref table {tbl}\n"
parts["definition/model.tmdl"] = model_tmdl + "\n"

# 7. Zapis definicji (createOrReplace przez updateDefinition) + refresh
payload = {
    "definition": {
        "parts": [
            {"path": k, "payload": base64.b64encode(v.encode("utf-8")).decode("ascii"), "payloadType": "InlineBase64"}
            for k, v in sorted(parts.items())
        ]
    }
}
upd = requests.post(f"{API}/workspaces/{WS}/semanticModels/{SM}/updateDefinition?updateMetadata=true", headers=H, json=payload, timeout=180)
wait_op(upd)
print("updateDefinition: SUCCEEDED")

ref = requests.post(f"https://api.powerbi.com/v1.0/myorg/groups/{WS}/datasets/{SM}/refreshes", headers=H, json={"notifyOption": "NoNotification"}, timeout=60)
print("Dataset refresh status:", ref.status_code, ref.text)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import base64, json, time, requests

WS = "62823219-97ec-413a-b9df-33901ded29df"
REP = "c56764af-f044-43e4-87cd-b1f2db6b7fa7"
API = "https://api.fabric.microsoft.com/v1"
H = {"Authorization": f"Bearer {notebookutils.credentials.getToken('pbi')}", "Content-Type": "application/json"}

r = requests.post(f"{API}/workspaces/{WS}/reports/{REP}/getDefinition", headers=H, timeout=120)
if r.status_code == 202:
    op = r.headers["x-ms-operation-id"]
    loc = r.headers.get("Location", f"{API}/operations/{op}")
    while True:
        time.sleep(int(r.headers.get("Retry-After", "3")))
        st = requests.get(loc, headers=H, timeout=60).json()
        if st.get("status", "").lower() == "succeeded":
            r = requests.get(f"{API}/operations/{op}/result", headers=H, timeout=120)
            break
parts = {p["path"]: base64.b64decode(p["payload"]).decode("utf-8") if p.get("payloadType") == "InlineBase64" else p["payload"]
         for p in r.json().get("definition", r.json()).get("parts", [])}

print("=== PATHS ===", sorted(parts.keys()))
for p in sorted(parts):
    if p.endswith(("pages.json", "page.json")) or any(vid in p for vid in ["440087b4470e00312987", "2ab7aaa12a461325c619", "b2540045072b2017b5e9"]):
        print(f"\n--- {p} ---\n{parts[p]}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import base64, time, requests

WS = "62823219-97ec-413a-b9df-33901ded29df"
REP = "c56764af-f044-43e4-87cd-b1f2db6b7fa7"
API = "https://api.fabric.microsoft.com/v1"
H = {"Authorization": f"Bearer {notebookutils.credentials.getToken('pbi')}", "Content-Type": "application/json"}

r = requests.post(f"{API}/workspaces/{WS}/reports/{REP}/getDefinition", headers=H, timeout=120)
if r.status_code == 202:
    op = r.headers["x-ms-operation-id"]
    loc = r.headers.get("Location", f"{API}/operations/{op}")
    while True:
        time.sleep(int(r.headers.get("Retry-After", "3")))
        st = requests.get(loc, headers=H, timeout=60).json()
        if st.get("status", "").lower() == "succeeded":
            r = requests.get(f"{API}/operations/{op}/result", headers=H, timeout=120)
            break
parts = {p["path"]: base64.b64decode(p["payload"]).decode("utf-8") if p.get("payloadType") == "InlineBase64" else p["payload"]
         for p in r.json().get("definition", r.json()).get("parts", [])}

for p in ["definition/pages/pages.json", "definition/pages/1124d2711ed2b24d0b80/visuals/1b189b5d6b67e98846b0/visual.json"]:
    print(f"\n--- {p} ---\n{parts[p]}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import base64, json, time, requests

WS = "62823219-97ec-413a-b9df-33901ded29df"
REP = "c56764af-f044-43e4-87cd-b1f2db6b7fa7"
API = "https://api.fabric.microsoft.com/v1"
H = {"Authorization": f"Bearer {notebookutils.credentials.getToken('pbi')}", "Content-Type": "application/json"}

def wait_op(resp):
    if resp.status_code == 200:
        return None
    if resp.status_code != 202:
        raise RuntimeError(f"HTTP {resp.status_code}: {resp.text}")
    op = resp.headers["x-ms-operation-id"]
    loc = resp.headers.get("Location", f"{API}/operations/{op}")
    while True:
        time.sleep(int(resp.headers.get("Retry-After", "3")))
        st = requests.get(loc, headers=H, timeout=60).json()
        s = st.get("status", "").lower()
        if s == "succeeded":
            return op
        if s in {"failed", "cancelled"}:
            raise RuntimeError(json.dumps(st, indent=2))

r = requests.post(f"{API}/workspaces/{WS}/reports/{REP}/getDefinition", headers=H, timeout=120)
op = wait_op(r)
if op:
    r = requests.get(f"{API}/operations/{op}/result", headers=H, timeout=120)
r.raise_for_status()
parts = {
    p["path"]: base64.b64decode(p["payload"]).decode("utf-8") if p.get("payloadType") == "InlineBase64" else p["payload"]
    for p in r.json().get("definition", r.json()).get("parts", [])
}

for path, content in list(parts.items()):
    if not path.endswith("/visual.json"):
        continue
    v = json.loads(content)
    vtype = v.get("visual", {}).get("visualType")

    if vtype == "slicer":
        v["visual"].setdefault("objects", {})["header"] = [{"properties": {"show": {"expr": {"Literal": {"Value": "false"}}}}}]
        y = 12.0 if v["position"]["y"] < 50 else 86.0
        v["position"].update({"y": y, "height": 70.0})
        parts[path] = json.dumps(v, ensure_ascii=False, indent=2)

    elif vtype == "tableEx" and "54432192f9a2407c81b0" in path:
        objs = v["visual"].setdefault("objects", {})
        objs["columnHeaders"][0]["properties"]["defaultColumnWidth"] = {"expr": {"Literal": {"Value": "80D"}}}
        objs["columnWidth"] = [
            {"properties": {"value": {"expr": {"Literal": {"Value": "115D"}}}}, "selector": {"metadata": "gold_dim_machine.machine_type"}}
        ]
        parts[path] = json.dumps(v, ensure_ascii=False, indent=2)

payload = {
    "definition": {
        "parts": [
            {"path": k, "payload": base64.b64encode(v.encode("utf-8")).decode("ascii"), "payloadType": "InlineBase64"}
            for k, v in sorted(parts.items())
        ]
    }
}
upd = requests.post(f"{API}/workspaces/{WS}/reports/{REP}/updateDefinition", headers=H, json=payload, timeout=180)
wait_op(upd)
print("Slicers & table fixed: SUCCEEDED")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import urllib.request
print(urllib.request.urlopen("https://raw.githubusercontent.com/kamilsoszka/04_Predictive-Maintenance-ML-DEV/main/README.md").read().decode("utf-8"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
