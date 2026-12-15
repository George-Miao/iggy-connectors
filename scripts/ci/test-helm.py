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

import hashlib
import json
import os
import subprocess
import sys
import tarfile
import tempfile
import tomllib
import unittest
from pathlib import Path
from shutil import copy, copytree

import yaml


CHART = Path("helm/charts/iggy-connectors")
DEMO = CHART / "examples/random-stdout.yaml"
SECRETS = CHART / "examples/existing-secrets.yaml"
PACKAGE = Path("scripts/ci/package-helm.py").resolve()


class ConnectorsChart(unittest.TestCase):
    def render(self, example, *args, chart=CHART):
        subprocess.run(["helm", "lint", "--strict", chart, "-f", example], check=True)
        data = subprocess.check_output(
            ["helm", "template", "demo", chart, "-f", example, *args]
        )
        docs = {doc["kind"]: doc for doc in yaml.safe_load_all(data) if doc}
        self.assertNotIn("Deployment", docs)
        workload = docs["StatefulSet"]["spec"]
        self.assertEqual(workload["replicas"], 1)
        service = docs["Service"]
        self.assertEqual(workload["serviceName"], service["metadata"]["name"])
        self.assertRegex(workload["serviceName"], r"^[a-z]([-a-z0-9]*[a-z0-9])?$")
        self.assertLessEqual(len(workload["serviceName"]), 63)
        self.assertEqual(service["spec"]["clusterIP"], "None")
        self.assertEqual(
            service["spec"]["selector"], workload["selector"]["matchLabels"]
        )
        self.assertFalse(service["spec"].get("ports"))
        template = workload["template"]
        pod = template["spec"]
        (container,) = pod["containers"]
        self.assertFalse(pod["automountServiceAccountToken"])
        self.assertNotIn("Secret", docs)
        for probe in ("startupProbe", "livenessProbe", "readinessProbe"):
            shell, options, script = container[probe]["exec"]["command"]
            self.assertEqual((shell, options), ("/bin/bash", "-ec"))
            self.assertIn(f"read -r -t {container[probe]['timeoutSeconds']} ", script)
            self.assertIn("GET /health ", script)
            subprocess.run(["bash", "-n", "-c", script], check=True)
        mounts = {v["name"]: v for v in container["volumeMounts"]}
        self.assertTrue(mounts["connectors"]["readOnly"])
        self.assertEqual(mounts["connectors"]["mountPath"], "/connectors")
        self.env = {v["name"]: v for v in container["env"]}
        self.assertEqual(
            self.env["IGGY_CONNECTORS_CONNECTORS_CONFIG_DIR"]["value"], "/connectors"
        )
        self.volumes = {v["name"]: v for v in pod["volumes"]}
        if self.env.get("IGGY_CONNECTORS_STATE_STORAGE", {}).get("value") == "http":
            self.assertNotIn("state", mounts)
            self.assertNotIn("state", self.volumes)
            self.assertNotIn("IGGY_CONNECTORS_STATE_PATH", self.env)
        else:
            self.assertEqual(mounts["state"]["mountPath"], "/app/local_state")
            self.assertEqual(
                self.env["IGGY_CONNECTORS_STATE_PATH"]["value"], "/app/local_state"
            )
        self.image = container["image"]
        self.pull_policy = container["imagePullPolicy"]
        return docs

    def test_runtime_defaults(self):
        manifest = tomllib.loads(Path("runtime/Cargo.toml").read_text())
        metadata = yaml.safe_load((CHART / "Chart.yaml").read_text())
        self.assertEqual(metadata["appVersion"], manifest["package"]["version"])
        http = tomllib.loads(Path("runtime/config.toml").read_text())["http"]
        self.assertTrue(http["enabled"])
        self.assertFalse(http["tls"]["enabled"])
        self.assertEqual(http["address"], "127.0.0.1:8081")
        host, port = http["address"].split(":")
        docs = self.render(DEMO, "--kube-version", "1.19.0")
        self.assertEqual(self.image, "apache/iggy-connect:" + metadata["appVersion"])
        (container,) = docs["StatefulSet"]["spec"]["template"]["spec"]["containers"]
        for probe in ("startupProbe", "livenessProbe", "readinessProbe"):
            self.assertIn(
                f"/dev/tcp/{host}/{port}\n", container[probe]["exec"]["command"][2]
            )

    def test_examples(self):
        docs = self.render(DEMO)
        self.assertEqual(
            self.volumes["connectors"]["configMap"]["name"],
            docs["ConfigMap"]["metadata"]["name"],
        )
        self.assertIn("emptyDir", self.volumes["state"])
        for field in ("username", "password"):
            ref = self.env[f"IGGY_CONNECTORS_IGGY_{field.upper()}"]["valueFrom"][
                "secretKeyRef"
            ]
            self.assertEqual(ref, {"name": "iggy-root-credentials", "key": field})
        for name, reference in [
            ("random", "random_source_v1"),
            ("stdout", "stdout_sink"),
        ]:
            plugin = tomllib.loads(docs["ConfigMap"]["data"][name + ".toml"])
            fixture = Path(f"runtime/example_config/connectors/{reference}.toml")
            expected = tomllib.loads(fixture.read_text())
            expected["path"] = Path(expected["path"]).name
            for key in ["benchmark", "verbose"]:
                expected.pop(key, None)
            self.assertEqual(plugin, expected)

    def test_secret_and_state(self):
        docs = self.render(SECRETS)
        self.assertNotIn("ConfigMap", docs)
        self.assertEqual(
            self.volumes["connectors"]["secret"]["secretName"], "connector-files"
        )
        self.assertEqual(
            self.volumes["state"]["persistentVolumeClaim"]["claimName"],
            "connector-state",
        )
        self.assertNotIn("IGGY_CONNECTORS_IGGY_PASSWORD", self.env)
        self.assertNotIn("IGGY_CONNECTORS_IGGY_USERNAME", self.env)
        token = self.env["IGGY_CONNECTORS_IGGY_TOKEN"]["valueFrom"]["secretKeyRef"]
        self.assertEqual(token, {"name": "iggy-credentials", "key": "token"})

    def test_demo_with_persistent_state(self):
        self.render(
            DEMO, "--set", "state.ephemeral=false,state.existingClaim=connector-state"
        )
        self.assertNotIn("emptyDir", self.volumes["state"])
        self.assertEqual(
            self.volumes["state"]["persistentVolumeClaim"]["claimName"],
            "connector-state",
        )

    def test_http_state_and_metrics(self):
        env = [
            {"name": "IGGY_CONNECTORS_STATE_STORAGE", "value": "http"},
            {
                "name": "IGGY_CONNECTORS_STATE_HTTP_URL",
                "value": "https://state.example.org",
            },
            {"name": "IGGY_CONNECTORS_HTTP_METRICS_ENABLED", "value": "true"},
            {"name": "IGGY_CONNECTORS_HTTP_METRICS_ENDPOINT", "value": "/metrics"},
            {
                "name": "IGGY_CONNECTORS_HTTP_API_KEY",
                "valueFrom": {"secretKeyRef": {"name": "runtime", "key": "api-key"}},
            },
            {"name": "TOKIO_WORKER_THREADS", "value": "2"},
        ]
        self.render(
            DEMO,
            "--set",
            "state.ephemeral=false",
            "--set-json",
            "env=" + json.dumps(env),
        )
        for entry in env:
            self.assertEqual(self.env[entry["name"]], entry)

    def test_startup_probe_timing(self):
        def probes(*args):
            workload = self.render(DEMO, *args)["StatefulSet"]
            return workload["spec"]["template"]["spec"]["containers"][0]

        original = probes()
        defaults = original["startupProbe"]
        self.assertEqual(defaults["periodSeconds"], 5)
        self.assertEqual(defaults["failureThreshold"], 30)
        self.assertEqual(defaults["timeoutSeconds"], 3)
        changed = probes(
            "--set",
            "startupProbe.periodSeconds=10,startupProbe.failureThreshold=60,startupProbe.timeoutSeconds=6",
        )
        self.assertEqual(changed["startupProbe"]["periodSeconds"], 10)
        self.assertEqual(changed["startupProbe"]["failureThreshold"], 60)
        self.assertEqual(changed["startupProbe"]["timeoutSeconds"], 6)
        for key in ("livenessProbe", "readinessProbe"):
            self.assertEqual(changed[key], original[key])

    def test_security_contexts(self):
        workload = self.render(DEMO)["StatefulSet"]
        pod = workload["spec"]["template"]["spec"]
        context = pod["securityContext"]
        self.assertTrue(context["runAsNonRoot"])
        self.assertEqual(context["seccompProfile"]["type"], "RuntimeDefault")
        for field in ("runAsUser", "runAsGroup", "fsGroup"):
            self.assertEqual(context[field], 10001)
        container = pod["containers"][0]["securityContext"]
        self.assertTrue(container["readOnlyRootFilesystem"])
        self.assertFalse(container["allowPrivilegeEscalation"])
        self.assertEqual(container["capabilities"]["drop"], ["ALL"])

        workload = self.render(
            DEMO,
            "--set",
            "podSecurityContext.runAsUser=null,podSecurityContext.runAsGroup=null,podSecurityContext.fsGroup=null",
        )["StatefulSet"]
        context = workload["spec"]["template"]["spec"]["securityContext"]
        for field in ("runAsUser", "runAsGroup", "fsGroup"):
            self.assertNotIn(field, context)
        self.assertTrue(context["runAsNonRoot"])

        workload = self.render(
            DEMO,
            "--set",
            "podSecurityContext.fsGroup=2000,securityContext.runAsUser=2001",
        )["StatefulSet"]
        pod = workload["spec"]["template"]["spec"]
        self.assertEqual(pod["securityContext"]["fsGroup"], 2000)
        container = pod["containers"][0]["securityContext"]
        self.assertEqual(container["runAsUser"], 2001)
        self.assertTrue(container["readOnlyRootFilesystem"])

    def test_string_names_and_selectors(self):
        self.render(DEMO, "--set-string", "fullnameOverride=" + "a" * 52)
        docs = self.render(
            DEMO,
            "--set-string",
            "fullnameOverride=123,nameOverride=true,serviceAccount.name=on",
        )
        workload = docs["StatefulSet"]
        self.assertEqual(workload["metadata"]["name"], "123")
        self.assertEqual(docs["ConfigMap"]["metadata"]["name"], "123")
        self.assertEqual(self.volumes["connectors"]["configMap"]["name"], "123")
        template = workload["spec"]["template"]
        self.assertEqual(template["spec"]["serviceAccountName"], "on")
        selector = workload["spec"]["selector"]["matchLabels"]
        self.assertEqual(selector["app.kubernetes.io/name"], "true")
        for key, value in selector.items():
            self.assertEqual(template["metadata"]["labels"][key], value)

    def test_rollout_on_file_change(self):
        def checksum(docs):
            return docs["StatefulSet"]["spec"]["template"]["metadata"]["annotations"][
                "checksum/connectors"
            ]

        before = self.render(DEMO)
        after = self.render(
            DEMO,
            "--set-string",
            r"connectors.files.extra\.toml=enabled = false",
            "--is-upgrade",
        )
        self.assertNotEqual(checksum(before), checksum(after))

    def test_optional_volumes_service_account_and_overrides(self):
        data = subprocess.check_output(
            [
                "helm",
                "template",
                "demo",
                CHART,
                "-f",
                SECRETS,
                "--set",
                "fullnameOverride=custom-connectors",
                "--set",
                "additionalLabels.team=streaming",
                "--set",
                "podLabels.tier=ingestion",
                "--set",
                "serviceAccount.create=true",
                "--set",
                "serviceAccount.automountServiceAccountToken=true",
                "--set",
                r"serviceAccount.annotations.eks\.amazonaws\.com/role-arn=arn:aws:iam::123456789012:role/iggy",
                "--set-json",
                'extraVolumes=[{"name":"ca-bundle","secret":{"secretName":"iggy-ca"}}]',
                "--set-json",
                'extraVolumeMounts=[{"name":"ca-bundle","mountPath":"/etc/iggy/ca","readOnly":true}]',
            ]
        )
        docs = {doc["kind"]: doc for doc in yaml.safe_load_all(data) if doc}
        self.assertIn("ServiceAccount", docs)
        sa = docs["ServiceAccount"]
        self.assertEqual(sa["metadata"]["name"], "custom-connectors")
        self.assertEqual(sa["metadata"]["labels"]["team"], "streaming")
        self.assertTrue(sa["automountServiceAccountToken"])
        workload = docs["StatefulSet"]
        self.assertEqual(workload["metadata"]["name"], "custom-connectors")
        self.assertEqual(
            workload["spec"]["template"]["metadata"]["labels"]["tier"], "ingestion"
        )
        pod = workload["spec"]["template"]["spec"]
        self.assertEqual(pod["serviceAccountName"], "custom-connectors")
        self.assertTrue(pod["automountServiceAccountToken"])
        self.assertIn("ca-bundle", {v["name"] for v in pod["volumes"]})
        self.assertIn(
            "/etc/iggy/ca",
            {m["mountPath"] for m in pod["containers"][0]["volumeMounts"]},
        )

    def test_invalid_settings(self):
        for args in [
            [],
            ["--set", "iggy.existingSecret.name=auth"],
            ["-f", DEMO, "-f", SECRETS],
            ["-f", DEMO, "--set", "iggy.address="],
            ["-f", DEMO, "--set", "replicaCount=2"],
            ["-f", DEMO, "--set-string", "fullnameOverride=" + "a" * 53],
            ["-f", DEMO, "--set-string", "nameOverride=" + "a" * 48],
            ["-f", DEMO, "--set", "startupProbe.periodSeconds=0"],
            ["-f", DEMO, "--set", "startupProbe.failureThreshold=-1"],
            ["-f", DEMO, "--set", "startupProbe.timeoutSeconds=null"],
            ["-f", DEMO, "--set", "startupProbe.httpGet.path=/health"],
            ["-f", SECRETS, "--set", "state.existingClaim="],
            ["-f", SECRETS, "--set", "state.ephemeral=true"],
            ["-f", DEMO, "--set", "state.ephemeral=false"],
            ["-f", DEMO, "--set-string", "state.ephemeral=false"],
            ["-f", DEMO, "--set", "env[0].name=LOG,env[1].name=LOG"],
            [
                "-f",
                DEMO,
                "--set",
                "env[0].name=IGGY_CONNECTORS_STATE_STORAGE,env[0].value=http",
            ],
            *[
                ["-f", DEMO, "--set", f"env[0].name=IGGY_CONNECTORS_{key}"]
                for key in (
                    "CONFIG_PATH",
                    "ENV_PATH",
                    "CONNECTORS_CONFIG_TYPE",
                    "CONNECTORS_CONFIG_DIR",
                    "IGGY_ADDRESS",
                    "IGGY_USERNAME",
                    "IGGY_PASSWORD",
                    "IGGY_TOKEN",
                    "HTTP_ENABLED",
                    "HTTP_ADDRESS",
                    "HTTP_TLS_ENABLED",
                    "STATE_PATH",
                )
            ],
            ["-f", DEMO, "--set", r"podLabels.app\.kubernetes\.io/instance=other"],
            ["-f", DEMO, "--set", r"additionalLabels.app\.kubernetes\.io/name=other"],
            ["-f", DEMO, "--set", "additionalLabels.team=a,podLabels.team=b"],
            [
                "-f",
                DEMO,
                "--set",
                "extraVolumeMounts[0].name=state,extraVolumeMounts[0].mountPath=/other",
            ],
            [
                "-f",
                DEMO,
                "--set",
                "extraVolumeMounts[0].name=missing,extraVolumeMounts[0].mountPath=/other",
            ],
            ["-f", DEMO, "--set", r"connectors.files.bad\.json=file"],
            ["-f", DEMO, "--set", r"connectors.files.Cargo\.toml=file"],
            [
                "-f",
                DEMO,
                "--set-json",
                'extraVolumes=[{"name":"state","emptyDir":{}}]',
            ],
            [
                "-f",
                DEMO,
                "--set-json",
                'extraVolumes=[{"name":"extra","emptyDir":{}}]',
                "--set-json",
                'extraVolumeMounts=[{"name":"extra","mountPath":"/connectors/./"}]',
            ],
            [
                "-f",
                DEMO,
                "--set-json",
                'extraVolumes=[{"name":"extra","emptyDir":{}}]',
                "--set-json",
                'extraVolumeMounts=[{"name":"extra","mountPath":"/etc/test"},{"name":"extra","mountPath":"/etc/test/"}]',
            ],
        ]:
            with self.subTest(args=args):
                result = subprocess.run(
                    ["helm", "template", "demo", CHART, *args], capture_output=True
                )
                self.assertNotEqual(result.returncode, 0)

    def test_channels(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            copytree(CHART, root / CHART)
            for filename in ["LICENSE", "NOTICE"]:
                copy(filename, root)
            (root / "runtime").mkdir()
            (root / "runtime/Cargo.toml").write_text('[package]\nversion = "0.7.0"\n')

            def package(folder, *args):
                return subprocess.run(
                    [sys.executable, PACKAGE, folder, *args],
                    cwd=root,
                    env={**os.environ, "SOURCE_DATE_EPOCH": "1720000000"},
                    capture_output=True,
                )

            for tag in [
                "connectors-0.8.0",
                "connectors-sdk-0.7.0",
                "connectors-0.7.0-rc.1",
            ]:
                self.assertNotEqual(package("bad", "--tag", tag).returncode, 0)
            for channel, arg, version, image in [
                ("edge", "15.1", "0.7.0-edge.15.1", "edge"),
                ("tag", "connectors-0.7.0", "0.7.0", "0.7.0"),
            ]:
                result = package(channel, "--" + channel, arg)
                self.assertEqual(result.returncode, 0, result.stderr.decode())
                directory = root / channel
                archive = directory / f"iggy-connectors-{version}.tgz"
                sha = archive.with_suffix(".tgz.sha512").read_text().split()[0]
                self.assertEqual(sha, hashlib.sha512(archive.read_bytes()).hexdigest())
                with tarfile.open(archive) as tar:
                    self.assertEqual({item.mtime for item in tar}, {1720000000})
                    for member in (
                        "LICENSE",
                        "NOTICE",
                        "README.md",
                        "examples/random-stdout.yaml",
                    ):
                        self.assertGreater(
                            tar.getmember(f"iggy-connectors/{member}").size, 0
                        )
                self.assertEqual((directory / "index.yaml").exists(), channel == "edge")
                metadata = yaml.safe_load(
                    subprocess.check_output(["helm", "show", "chart", archive])
                )
                annotations = metadata["annotations"]
                self.assertEqual(
                    annotations["artifacthub.io/category"], "streaming-messaging"
                )
                self.assertEqual(annotations["artifacthub.io/license"], "Apache-2.0")
                self.assertTrue(metadata["icon"].startswith("https://"))
                self.assertTrue(metadata["maintainers"])
                if channel == "edge":
                    self.assertEqual(annotations["artifacthub.io/prerelease"], "true")
                else:
                    self.assertNotIn("artifacthub.io/prerelease", annotations)
                self.render(DEMO, chart=archive)
                self.assertEqual(self.image, "apache/iggy-connect:" + image)
                self.assertEqual(
                    self.pull_policy, "Always" if channel == "edge" else "IfNotPresent"
                )


if __name__ == "__main__":
    unittest.main()
