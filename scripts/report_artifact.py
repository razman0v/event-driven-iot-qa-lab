"""Validate report files and generate HTML from the validated Allure input only."""

import hashlib
import json
import os
import re
import shutil
import subprocess
from pathlib import PurePosixPath
from stat import S_ISDIR, S_ISREG

from report_projection import STATUSES, ReportError, check_path, read_json

ALLURE_VERSION = "2.34.1"
EXPORT = re.compile(r"export-(?:[a-f0-9]{32}|ci-(?:quality|regression|failures)-[0-9]+-[0-9]+)\Z")
UUID = r"[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}"
RESULT = re.compile(rf"({UUID})-result\.json\Z")
ATTACHMENT = re.compile(rf"{UUID}-attachment\.json\Z")
HTML_DYNAMIC = re.compile(r"data/(?:attachments|test-cases)/[0-9a-f]{1,40}\.json\Z")
HTML_STATIC = {
    "index.html", "app.js", "styles.css", "favicon.ico",
    "data/suites.json", "data/categories.json", "data/behaviors.json", "data/packages.json",
    "data/timeline.json", "data/suites.csv", "data/categories.csv", "data/behaviors.csv",
    "export/mail.html", "export/influxDbData.txt", "export/prometheusData.txt",
    "history/history.json", "history/history-trend.json", "history/duration-trend.json",
    "history/retry-trend.json", "history/categories-trend.json",
    "widgets/summary.json", "widgets/suites.json", "widgets/behaviors.json",
    "widgets/categories.json", "widgets/environment.json", "widgets/executors.json",
    "widgets/launch.json", "widgets/severity.json", "widgets/status-chart.json",
    "widgets/history-trend.json", "widgets/duration-trend.json", "widgets/retry-trend.json",
    "widgets/categories-trend.json", "widgets/duration.json",
    "plugin/behaviors/index.js", "plugin/packages/index.js",
    "plugin/screen-diff/index.js", "plugin/screen-diff/styles.css",
}
HTML_DIRECTORIES = {
    "data", "data/attachments", "data/test-cases", "history", "widgets", "export",
    "plugin", "plugin/behaviors", "plugin/packages", "plugin/screen-diff",
}
RESULT_KEYS = {"uuid", "name", "fullName", "historyId", "status", "stage", "labels",
               "steps", "attachments"}
TIME_KEYS = {"start", "stop"}
SUMMARY = "summary.json"
SAFETY = "export-safety.json"


def history_id(suite, name):
    identity = name if suite == "pytest" else f"{suite}:{name}"
    return hashlib.sha256(identity.encode()).hexdigest()


def write_json(path, data):
    path.write_text(json.dumps(data, indent=2, ensure_ascii=False, allow_nan=False) + "\n",
                    encoding="utf-8")


def export_directory(runs, name, *, create=False):
    if not EXPORT.fullmatch(name):
        raise ReportError("invalid_export_directory")
    check_path(runs, S_ISDIR)
    destination = runs / name
    if create:
        destination.mkdir(mode=0o700)
    check_path(destination, S_ISDIR)
    return destination


def walk(directory, allowed_directories):
    for path in directory.iterdir():
        mode = path.lstat().st_mode
        if S_ISDIR(mode) and path.name in allowed_directories:
            descendants = {name.split("/", 1)[1] for name in allowed_directories
                           if name.startswith(path.name + "/")}
            yield from walk(path, descendants)
        elif S_ISREG(mode) and path.lstat().st_nlink == 1:
            yield path
        else:
            raise ReportError("unsafe_artifact_path")


def validate_result(data, identity):
    if (set(data) not in (RESULT_KEYS, RESULT_KEYS | TIME_KEYS)
            or data["uuid"] != identity or data["status"] not in STATUSES
            or data["stage"] != "finished" or not isinstance(data["name"], str)
            or not isinstance(data["labels"], list) or len(data["labels"]) != 1
            or not isinstance(data["labels"][0], dict)
            or set(data["labels"][0]) != {"name", "value"}
            or data["labels"][0]["name"] != "suite"):
        raise ReportError("invalid_allure_result")
    suite = data["labels"][0]["value"]
    if suite not in ("host", "pytest", "regression", "failures", "ci"):
        raise ReportError("invalid_allure_result")
    full_name = f"{suite}:{data['name']}"
    if data["fullName"] != full_name or data["historyId"] != history_id(suite, data["name"]):
        raise ReportError("invalid_allure_result")
    if not isinstance(data["steps"], list):
        raise ReportError("invalid_allure_step")
    for step in data["steps"]:
        keys = {"name", "status"}
        if (not isinstance(step, dict) or set(step) not in (keys, keys | TIME_KEYS)
                or not isinstance(step["name"], str) or step["status"] not in STATUSES):
            raise ReportError("invalid_allure_step")
    links = data["attachments"]
    if links == []:
        return None
    expected = f"{identity}-attachment.json"
    if links != [{"name": "Structured evidence", "type": "application/json", "source": expected}]:
        raise ReportError("unsafe_attachment_reference")
    return expected


def html_attachment_refs(value):
    if isinstance(value, dict):
        for key, child in value.items():
            if key == "attachments" and isinstance(child, list):
                for link in child:
                    if not isinstance(link, dict) or not isinstance(link.get("source"), str):
                        raise ReportError("unsafe_html_attachment_reference")
                    yield link["source"]
            else:
                yield from html_attachment_refs(child)
    elif isinstance(value, list):
        for child in value:
            yield from html_attachment_refs(child)


def inventory(destination, *, expected_sources=None, require_summary=True):
    check_path(destination, S_ISDIR)
    check_path(destination / "allure-results", S_ISDIR)
    allowed = {"allure-results", "allure-report",
               *(f"allure-report/{name}" for name in HTML_DIRECTORIES)}
    files, sources = {}, {}
    raw_attachments, raw_links = set(), set()
    html_attachments, html_links = {}, set()
    for path in walk(destination, allowed):
        relative = path.relative_to(destination).as_posix()
        if relative in (SUMMARY, SAFETY):
            if relative == SAFETY:
                continue
            read_json(path)
        elif relative.startswith("allure-results/"):
            name = path.name
            if relative != f"allure-results/{name}":
                raise ReportError("unexpected_source_file")
            if match := RESULT.fullmatch(name):
                link = validate_result(read_json(path), match[1])
                if link:
                    raw_links.add(link)
            elif ATTACHMENT.fullmatch(name):
                read_json(path)
                raw_attachments.add(name)
            else:
                raise ReportError("unexpected_source_file")
            sources[name] = hashlib.sha256(path.read_bytes()).hexdigest()
            files[relative] = sources[name]
            continue
        elif relative.startswith("allure-report/"):
            name = relative.removeprefix("allure-report/")
            if name not in HTML_STATIC and not HTML_DYNAMIC.fullmatch(name):
                raise ReportError("unexpected_html_file")
            if name.startswith("data/attachments/"):
                html_attachments[path.name] = hashlib.sha256(path.read_bytes()).hexdigest()
            if name.startswith("data/test-cases/"):
                html_links.update(html_attachment_refs(read_json(path)))
        else:
            raise ReportError("unexpected_artifact_file")
        files[relative] = hashlib.sha256(path.read_bytes()).hexdigest()
    if require_summary and SUMMARY not in files:
        raise ReportError("missing_artifact_summary")
    if raw_links != raw_attachments or expected_sources is not None and sources != expected_sources:
        raise ReportError("unsafe_allure_results")
    if html_links != html_attachments.keys():
        raise ReportError("unsafe_html_attachment_reference")
    if (destination / "allure-report").exists():
        required = {"allure-report/index.html", "allure-report/app.js", "allure-report/styles.css"}
        if (not required <= files.keys()
                or set(html_attachments.values()) != {sources[name] for name in raw_attachments}):
            raise ReportError("incomplete_html_report")
    return files


def verify(runs, destination):
    if ".." in destination.parts or destination.absolute().parent != runs:
        raise ReportError("invalid_export_directory")
    path = export_directory(runs, destination.name)
    data = read_json(path / SAFETY)
    if set(data) != {"status", "files"} or data["status"] != "passed":
        raise ReportError("export_safety_failed")
    check = data["files"]
    if not isinstance(check, dict) or any(
        not isinstance(name, str) or PurePosixPath(name).is_absolute() or ".." in PurePosixPath(name).parts
        for name in check
    ):
        raise ReportError("invalid_export_inventory")
    if check != inventory(path):
        raise ReportError("artifact_modified_after_validation")


def generate_html(results, output, runs, *, cli=None):
    cli = cli or runs / "tools" / f"allure-{ALLURE_VERSION}" / "bin" / "allure"
    if not cli.is_file():
        return "allure_cli_unavailable"
    # Give the CLI a clean workspace and only variables needed to start Java and the shell.
    env = {"PATH": os.defpath, "HOME": str(output.parent),
           "TMPDIR": str(output.parent), "ALLURE_NO_ANALYTICS": "true"}
    if java_home := os.environ.get("JAVA_HOME"):
        java = os.path.join(java_home, "bin", "java")
    else:
        java = shutil.which("java")
        if java is not None:
            env["PATH"] = os.pathsep.join((os.path.dirname(java), os.defpath))
    if java is None:
        return "java_17_unavailable"
    try:
        version = subprocess.run([java, "-version"], cwd=output.parent, env=env,
                                 capture_output=True, timeout=15, check=False)
        if version.returncode or not re.search(rb'\bversion "17(?:[.+-]|")', version.stderr + version.stdout):
            return "java_17_unavailable"
        if java_home:
            env["JAVA_HOME"] = java_home
        status = subprocess.run([str(cli), "generate", str(results), "-o", str(output)],
                                cwd=output.parent, env=env, stdout=subprocess.DEVNULL,
                                stderr=subprocess.DEVNULL, timeout=180, check=False)
    except (OSError, subprocess.TimeoutExpired):
        return "allure_generation_failed"
    if status.returncode != 0 or not output.is_dir():
        return "allure_generation_failed"
    return None
