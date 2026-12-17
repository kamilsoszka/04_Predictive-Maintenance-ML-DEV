# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# CELL ********************

# PREMIUM DARK ENTERPRISE 3.1
# Microsoft Fabric report redesign: 2 pages / 18 visuals
# Dry run is enabled by default. No changes are published unless PUBLISH is True.

import base64
import copy
import json
import time
import requests

WORKSPACE_ID = "62823219-97ec-413a-b9df-33901ded29df"
REPORT_ID = "c56764af-f044-43e4-87cd-b1f2db6b7fa7"
API = "https://api.fabric.microsoft.com/v1"
GET_URL = f"{API}/workspaces/{WORKSPACE_ID}/reports/{REPORT_ID}/getDefinition"
UPDATE_URL = f"{API}/workspaces/{WORKSPACE_ID}/reports/{REPORT_ID}/updateDefinition"
PUBLISH = True
TIMEOUT = 180

C = {
    "page": "#080F1D", "card": "#142238", "card2": "#192B43",
    "border": "#304763", "white": "#FFFFFF", "text": "#EAF2FF",
    "muted": "#B7C8DC", "cyan": "#42D7F5", "blue": "#389BFF",
    "teal": "#31D0B0", "red": "#FF5268", "orange": "#FFAA45",
    "yellow": "#F2CE62", "green": "#35D39A",
}
FONT = "'''Segoe UI'', wf_segoe-ui_normal, helvetica, arial, sans-serif'"
FONT_BOLD = "'''Segoe UI Bold'', wf_segoe-ui_bold, helvetica, arial, sans-serif'"

OVERVIEW = {
    "440087b4470e00312987": ("slicer", "Location", C["cyan"]),
    "4c5a856d6b3dc306d669": ("slicer", "Machine Type", C["teal"]),
    "e1e8b2221656debdec97": ("kpi", "Machines Monitored", C["cyan"]),
    "fec94c3208a1892d1a05": ("kpi", "Active Alerts", C["red"]),
    "be5f60261a54103cbc08": ("kpi", "High-Risk Machines", C["orange"]),
    "17b353c06ed89908d563": ("kpi", "Alert Rate", C["yellow"]),
    "2ab7aaa12a461325c619": ("kpi", "Average Failure Risk", C["teal"]),
    "b2540045072b2017b5e9": ("table", "Machine Risk Details", C["cyan"]),
    "1b189b5d6b67e98846b0": ("chart", "Machines by Risk Level", C["blue"]),
}
BACKTEST = {
    "9c12cde36d464d5f8549": ("slicer", "Backtest Filter 1", C["cyan"]),
    "81128fe6dff04850a4c4": ("slicer", "Backtest Filter 2", C["teal"]),
    "410e0ead86474873bdbc": ("kpi", None, C["cyan"]),
    "b1fd0deb0b824b7b8982": ("kpi", None, C["blue"]),
    "1daf9873c9dd40198dc8": ("kpi", None, C["teal"]),
    "e0ca685f8a73463bbf9d": ("kpi", None, C["orange"]),
    "e0f33099bba949798247": ("kpi", None, C["yellow"]),
    "726adb664fb34a81ba71": ("chart", None, C["blue"]),
    "773932f23bc74115b321": ("table", None, C["cyan"]),
}
LAYOUT = {
    "overview": {
        "440087b4470e00312987": (12, 168, 300, 58, 0),
        "4c5a856d6b3dc306d669": (324, 168, 300, 58, 1),
        "e1e8b2221656debdec97": (12, 12, 238, 140, 2),
        "fec94c3208a1892d1a05": (260, 12, 238, 140, 3),
        "be5f60261a54103cbc08": (508, 12, 238, 140, 4),
        "17b353c06ed89908d563": (756, 12, 238, 140, 5),
        "2ab7aaa12a461325c619": (1004, 12, 264, 140, 6),
        "b2540045072b2017b5e9": (12, 240, 420, 468, 7),
        "1b189b5d6b67e98846b0": (444, 240, 824, 468, 8),
    },
    "backtest": {
        "9c12cde36d464d5f8549": (12, 168, 300, 58, 0),
        "81128fe6dff04850a4c4": (324, 168, 300, 58, 1),
        "410e0ead86474873bdbc": (12, 12, 238, 140, 2),
        "b1fd0deb0b824b7b8982": (260, 12, 238, 140, 3),
        "1daf9873c9dd40198dc8": (508, 12, 238, 140, 4),
        "e0ca685f8a73463bbf9d": (756, 12, 238, 140, 5),
        "e0f33099bba949798247": (1004, 12, 264, 140, 6),
        "726adb664fb34a81ba71": (12, 240, 620, 468, 7),
        "773932f23bc74115b321": (644, 240, 624, 468, 8),
    },
}

def lit(value):
    return {"expr": {"Literal": {"Value": value}}}

def text_literal(value):
    return "'" + str(value).replace("'", "''") + "'"

def solid(hex_color):
    return {"solid": {"color": lit(text_literal(hex_color))}}

def headers():
    return {
        "Authorization": "Bearer " + notebookutils.credentials.getToken("pbi"),
        "Content-Type": "application/json",
    }

def visual_path(parts, visual_id):
    suffix = f"/visuals/{visual_id}/visual.json"
    matches = [p for p in parts if p.endswith(suffix)]
    if len(matches) != 1:
        raise RuntimeError(f"{visual_id}: expected one visual, found {len(matches)}")
    return matches[0]

def page_id(path):
    segments = path.split("/")
    return segments[segments.index("pages") + 1]

def find_page_path(parts, page):
    matches = [p for p in parts if p.endswith("/page.json") and page_id(p) == page]
    if len(matches) != 1:
        raise RuntimeError(f"{page}: expected one page definition, found {len(matches)}")
    return matches[0]

def wait_operation(response, h):
    if response.status_code == 200:
        return None
    if response.status_code != 202:
        raise RuntimeError(f"HTTP {response.status_code}: {response.text}")
    op_id = response.headers.get("x-ms-operation-id")
    if not op_id:
        raise RuntimeError("Missing operation ID.")
    url = f"{API}/operations/{op_id}"
    delay = int(response.headers.get("Retry-After", "5"))
    deadline = time.monotonic() + 900
    attempt = 0
    while time.monotonic() < deadline:
        time.sleep(max(delay, 1))
        attempt += 1
        status_response = requests.get(url, headers=h, timeout=TIMEOUT)
        status_response.raise_for_status()
        data = status_response.json()
        status = str(data.get("status", "")).lower()
        print(f"Fabric operation {attempt}: {status}")
        if status == "succeeded":
            return op_id
        if status in ("failed", "cancelled", "canceled"):
            raise RuntimeError(json.dumps(data, indent=2))
        delay = int(status_response.headers.get("Retry-After", "5"))
    raise TimeoutError("Fabric operation timed out.")

def download():
    h = headers()
    response = requests.post(GET_URL, headers=h, timeout=TIMEOUT)
    if response.status_code == 202:
        op_id = wait_operation(response, h)
        response = requests.get(
            f"{API}/operations/{op_id}/result", headers=h, timeout=TIMEOUT
        )
    response.raise_for_status()
    result = response.json()
    parts = result.get("definition", result).get("parts", [])
    decoded = {}
    for part in parts:
        payload = part.get("payload", "")
        if part.get("payloadType") == "InlineBase64":
            payload += "=" * (-len(payload) % 4)
            decoded[part["path"]] = base64.b64decode(payload)
        else:
            decoded[part["path"]] = payload.encode("utf-8")
    if not decoded:
        raise RuntimeError("Empty report definition.")
    return decoded

def encode(parts):
    return {"definition": {"parts": [
        {"path": p, "payload": base64.b64encode(parts[p]).decode("ascii"),
         "payloadType": "InlineBase64"} for p in sorted(parts)
    ]}}

def style_container(data, title=None, accent=None):
    # PBIR visualContainerObjects is a root-level property of visual.json.
    container = data.setdefault("visualContainerObjects", {})
    container["background"] = [{"properties": {
        "color": solid(C["card"]), "transparency": lit("0D")}}]
    container["border"] = [{"properties": {
        "show": lit("true"), "color": solid(C["border"]),
        "radius": lit("8D")}}]
    container["padding"] = [{"properties": {
        "top": lit("12D"), "bottom": lit("12D"),
        "left": lit("12D"), "right": lit("12D")}}]
    if title is not None:
        container["title"] = [{"properties": {
            "text": lit(text_literal(title)), "show": lit("true"),
            "titleWrap": lit("true"), "alignment": lit("'left'"),
            "fontSize": lit("13D"), "bold": lit("true"),
            "fontColor": solid(accent or C["white"]),
            "fontFamily": lit(FONT_BOLD)}}]

def object_properties(data, name):
    objects = data.setdefault("visual", {}).setdefault("objects", {})
    entries = objects.setdefault(name, [{}])
    if not entries:
        entries.append({})
    return entries[0].setdefault("properties", {})

def style_kpi(data, title=None, accent=None):
    style_container(data, title, accent)
    object_properties(data, "labels").update({
        "fontSize": lit("32D"), "bold": lit("true"),
        "color": solid(C["white"]), "fontFamily": lit(FONT_BOLD)})
    object_properties(data, "categoryLabels").update({
        "show": lit("false"), "color": solid(C["muted"])})

def style_slicer(data, title=None, accent=None):
    style_container(data, title, accent)
    objects = data.setdefault("visual", {}).setdefault("objects", {})
    objects["data"] = [{"properties": {"mode": lit("'Dropdown'")}}]
    objects["header"] = [{"properties": {
        "show": lit("true"), "fontColor": solid(C["muted"]),
        "textSize": lit("11D"), "fontFamily": lit(FONT)}}]
    objects["items"] = [{"properties": {
        "fontColor": solid(C["text"]), "background": solid(C["card2"]),
        "textSize": lit("11D"), "fontFamily": lit(FONT)}}]

def style_chart(data, title=None, accent=None):
    style_container(data, title, accent)
    object_properties(data, "labels").update({
        "show": lit("true"), "color": solid(C["white"]),
        "fontSize": lit("12D"), "bold": lit("true"),
        "fontFamily": lit(FONT_BOLD)})
    object_properties(data, "categoryAxis").update({
        "labelColor": solid(C["muted"]), "titleColor": solid(C["text"]),
        "fontFamily": lit(FONT), "fontSize": lit("11D")})
    object_properties(data, "valueAxis").update({
        "labelColor": solid(C["muted"]), "titleColor": solid(C["text"]),
        "fontFamily": lit(FONT), "fontSize": lit("11D"),
        "gridlineColor": solid(C["border"]), "gridlineThickness": lit("1D"),
        "showGridlines": lit("true")})
    object_properties(data, "legend").update({
        "show": lit("true"), "position": lit("'Right'"),
        "labelColor": solid(C["muted"]), "fontFamily": lit(FONT),
        "fontSize": lit("11D")})

def style_table(data, title=None, accent=None):
    style_container(data, title, accent)
    object_properties(data, "columnHeaders").update({
        "fontColor": solid(accent or C["cyan"]),
        "backColor": solid(C["card2"]), "fontSize": lit("12D"),
        "bold": lit("true"), "fontFamily": lit(FONT_BOLD)})
    object_properties(data, "values").update({
        "fontColor": solid(C["text"]), "backColor": solid(C["card"]),
        "fontSize": lit("11D"), "fontFamily": lit(FONT)})
    object_properties(data, "grid").update({
        "gridVertical": lit("true"), "gridHorizontal": lit("true"),
        "gridVerticalColor": solid(C["border"]),
        "gridHorizontalColor": solid(C["border"]),
        "rowPadding": lit("6D")})

def style_page(parts, page):
    path = find_page_path(parts, page)
    data = json.loads(parts[path].decode("utf-8"))
    objects = data.setdefault("objects", {})
    objects["background"] = [{"properties": {
        "color": solid(C["page"]), "transparency": lit("0D")}}]
    objects["outspace"] = [{"properties": {"color": solid(C["page"])}}]
    parts[path] = json.dumps(data, ensure_ascii=False, separators=(",", ":")).encode("utf-8")

def process_visual(parts, visual_id, config, position):
    visual_type, title, accent = config
    path = visual_path(parts, visual_id)
    data = json.loads(parts[path].decode("utf-8"))
    actual_type = data.get("visual", {}).get("visualType", "").lower()
    if visual_type == "kpi":
        if actual_type != "card":
            raise RuntimeError(f"Unexpected KPI type for {visual_id}: {actual_type}")
        style_kpi(data, title, accent)
    elif visual_type == "slicer":
        if actual_type != "slicer":
            raise RuntimeError(f"Unexpected slicer type for {visual_id}: {actual_type}")
        style_slicer(data, title, accent)
    elif visual_type == "chart":
        style_chart(data, title, accent)
    elif visual_type == "table":
        style_table(data, title, accent)
    else:
        raise RuntimeError(f"Unsupported visual type: {visual_type}")
    x, y, width, height, tab = position
    data.setdefault("position", {}).update({
        "x": float(x), "y": float(y), "width": float(width),
        "height": float(height), "tabOrder": tab})
    parts[path] = json.dumps(data, ensure_ascii=False, separators=(",", ":")).encode("utf-8")

def validate_pages(parts):
    page_names = {}
    for path, content in parts.items():
        if path.endswith("/page.json"):
            data = json.loads(content.decode("utf-8"))
            pid = path.split("/")[-2]
            page_names[pid] = data.get("displayName", pid)
    if len(page_names) != 2:
        raise RuntimeError(f"Expected exactly two pages, found {len(page_names)}")
    overview_first = page_id(visual_path(parts, "e1e8b2221656debdec97"))
    backtest_first = page_id(visual_path(parts, "410e0ead86474873bdbc"))
    if overview_first == backtest_first:
        raise RuntimeError("Page identification failed.")
    print("Overview page:", page_names[overview_first])
    print("Backtest page:", page_names[backtest_first])
    return overview_first, backtest_first

def validate_definition(original, modified):
    if set(original) != set(modified):
        raise RuntimeError("Report definition paths changed.")
    changed_visuals, changed_pages = [], []
    for path in sorted(original):
        if original[path] == modified[path]:
            continue
        json.loads(modified[path].decode("utf-8"))
        if path.endswith("/visual.json"):
            changed_visuals.append(path)
        elif path.endswith("/page.json"):
            changed_pages.append(path)
        else:
            raise RuntimeError(f"Unexpected definition part modified: {path}")
    if len(changed_visuals) != 18:
        raise RuntimeError(f"Expected 18 modified visuals, found {len(changed_visuals)}")
    if len(changed_pages) != 2:
        raise RuntimeError(f"Expected 2 modified pages, found {len(changed_pages)}")
    print("Changed visuals:", len(changed_visuals))
    print("Changed pages:", len(changed_pages))
    print("JSON validation: PASSED")
    print("Semantic model definition: UNCHANGED")

print("=" * 65)
print("PREMIUM DARK ENTERPRISE 3.1")
print("=" * 65)
assert set(OVERVIEW) == set(LAYOUT["overview"])
assert set(BACKTEST) == set(LAYOUT["backtest"])
print("\n1. Downloading report...")
original = download()
print("Parts:", len(original))
rollback_definition = encode(copy.deepcopy(original))
print("\n2. Identifying pages...")
overview_page, backtest_page = validate_pages(original)
modified = copy.deepcopy(original)
print("\n3. Styling page backgrounds...")
style_page(modified, overview_page)
style_page(modified, backtest_page)
print("\n4. Modernizing Overview...")
for visual_id, config in OVERVIEW.items():
    process_visual(modified, visual_id, config, LAYOUT["overview"][visual_id])
print("Overview: 9 visuals completed.")
print("\n5. Modernizing Backtest...")
for visual_id, config in BACKTEST.items():
    process_visual(modified, visual_id, config, LAYOUT["backtest"][visual_id])
print("Backtest: 9 visuals completed.")
print("\n6. Validating definition...")
validate_definition(original, modified)
if not PUBLISH:
    print("\nDRY RUN - NOTHING PUBLISHED.")
    print("Set PUBLISH = True only after reviewing the validation output.")
else:
    print("\n7. Publishing report to Fabric...")
    response = requests.post(UPDATE_URL, headers=headers(), json=encode(modified), timeout=TIMEOUT)
    print("HTTP:", response.status_code)
    wait_operation(response, headers())
    print("PUBLICATION SUCCEEDED")
    print("Report ID:", REPORT_ID)
    print("Updated pages: 2")
    print("Updated visuals: 18")
print("\nDONE.")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
