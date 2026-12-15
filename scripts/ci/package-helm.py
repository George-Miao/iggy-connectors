# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

import argparse
import hashlib
import os
import re
import shutil
import subprocess
import tempfile
import tomllib
from pathlib import Path

import yaml


RELEASE = r"(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)"


class BlockYamlDumper(yaml.SafeDumper):
    pass


def represent_str(dumper, data):
    style = "|" if "\n" in data else None
    return dumper.represent_scalar("tag:yaml.org,2002:str", data, style=style)


BlockYamlDumper.add_representer(str, represent_str)


def dump_yaml(data):
    return yaml.dump(data, Dumper=BlockYamlDumper, sort_keys=False)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("output", type=Path)
    channel = parser.add_mutually_exclusive_group(required=True)
    channel.add_argument("--tag")
    channel.add_argument("--edge")
    args = parser.parse_args()
    with open("runtime/Cargo.toml", "rb") as manifest:
        app = tomllib.load(manifest)["package"]["version"]
    if args.tag is not None:
        if not re.fullmatch(RELEASE, app) or args.tag != f"connectors-{app}":
            parser.error(f"{args.tag} does not match the stable runtime version {app}")
        version = image = app
    else:
        if not re.fullmatch(r"[1-9][0-9]*\.[1-9][0-9]*", args.edge):
            parser.error("Expected an edge run number and attempt")
        version = f"{app.split('-')[0]}-edge.{args.edge}"
        image = "edge"

    output = args.output
    output.mkdir(parents=True, exist_ok=True)
    if any(output.iterdir()):
        parser.error("Use an empty package directory")
    with tempfile.TemporaryDirectory() as work:
        chart = Path(work) / "iggy-connectors"
        shutil.copytree("helm/charts/iggy-connectors", chart)
        for filename in ("LICENSE", "NOTICE"):
            shutil.copyfile(filename, chart / filename)
        chart_yaml = chart / "Chart.yaml"
        raw_chart = chart_yaml.read_text()
        metadata = yaml.safe_load(raw_chart)
        metadata["version"] = version
        metadata["appVersion"] = image
        annotations = metadata.setdefault("annotations", {})
        annotations["artifacthub.io/license"] = "Apache-2.0"
        annotations["artifacthub.io/images"] = yaml.safe_dump(
            [{"name": "iggy-connectors", "image": f"apache/iggy-connect:{image}"}],
            sort_keys=False,
        )
        if args.edge:
            annotations["artifacthub.io/prerelease"] = "true"
        else:
            annotations.pop("artifacthub.io/prerelease", None)
        chart_yaml.write_text(
            raw_chart.split("apiVersion:", 1)[0] + dump_yaml(metadata)
        )
        if args.edge:
            values = chart / "values.yaml"
            source = values.read_text()
            if source.count("pullPolicy: IfNotPresent") != 1:
                raise ValueError("Expected one pullPolicy: IfNotPresent in values.yaml")
            values.write_text(
                source.replace("pullPolicy: IfNotPresent", "pullPolicy: Always")
            )
        example = chart / "examples/random-stdout.yaml"
        subprocess.run(["helm", "lint", "--strict", chart, "-f", example], check=True)
        timestamp = int(os.environ.get("SOURCE_DATE_EPOCH", 0))
        for path in chart.rglob("*"):
            os.utime(path, (timestamp, timestamp))
        subprocess.run(["helm", "package", chart, "--destination", output], check=True)
        archive = output / f"iggy-connectors-{version}.tgz"
        manifests = subprocess.check_output(
            ["helm", "template", "demo", archive, "-f", example]
        )
        workload = next(
            doc
            for doc in yaml.safe_load_all(manifests)
            if doc and doc["kind"] == "StatefulSet"
        )
        (container,) = workload["spec"]["template"]["spec"]["containers"]
        if container["image"] != f"apache/iggy-connect:{image}":
            raise ValueError(f"{archive} does not deploy the expected image")
        expected_pull_policy = "Always" if args.edge else "IfNotPresent"
        if container["imagePullPolicy"] != expected_pull_policy:
            raise ValueError(
                f"{archive} must use imagePullPolicy {expected_pull_policy}"
            )

    checksum = hashlib.sha512(archive.read_bytes()).hexdigest()
    archive.with_suffix(".tgz.sha512").write_text(f"{checksum}  {archive.name}\n")
    if args.edge:
        subprocess.run(["helm", "repo", "index", output], check=True)


if __name__ == "__main__":
    main()
