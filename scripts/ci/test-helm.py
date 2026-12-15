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
        workload = docs["Deployment"]["spec"]
        self.assertEqual(workload["replicas"], 1)
        self.assertEqual(workload["strategy"]["type"], "Recreate")
        template = workload["template"]
        pod = template["spec"]
        (container,) = pod["containers"]
        self.assertFalse(pod["automountServiceAccountToken"])
        self.assertNotIn("Service", docs)
        self.assertNotIn("Secret", docs)
        for probe in ("startupProbe", "livenessProbe", "readinessProbe"):
            shell, options, script = container[probe]["exec"]["command"]
            self.assertEqual((shell, options), ("/bin/bash", "-ec"))
            self.assertIn("/dev/tcp/127.0.0.1/8081", script)
            self.assertIn("GET /health ", script)
            subprocess.run(["bash", "-n", "-c", script], check=True)
        self.assertTrue(container["securityContext"]["readOnlyRootFilesystem"])
        mounts = {v["name"]: v for v in container["volumeMounts"]}
        self.assertTrue(mounts["connectors"]["readOnly"])
        self.assertEqual(mounts["connectors"]["mountPath"], "/connectors")
        self.assertEqual(mounts["state"]["mountPath"], "/app/local_state")
        self.env = {v["name"]: v for v in container["env"]}
        self.assertEqual(
            self.env["IGGY_CONNECTORS_CONNECTORS_CONFIG_DIR"]["value"], "/connectors"
        )
        self.volumes = {v["name"]: v for v in pod["volumes"]}
        self.image = container["image"]
        self.pull_policy = container["imagePullPolicy"]
        return docs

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

    def test_string_names_and_selectors(self):
        docs = self.render(
            DEMO,
            "--set-string",
            "fullnameOverride=123,nameOverride=true,serviceAccount.name=on",
        )
        deployment = docs["Deployment"]
        self.assertEqual(deployment["metadata"]["name"], "123")
        self.assertEqual(docs["ConfigMap"]["metadata"]["name"], "123")
        self.assertEqual(self.volumes["connectors"]["configMap"]["name"], "123")
        template = deployment["spec"]["template"]
        self.assertEqual(template["spec"]["serviceAccountName"], "on")
        selector = deployment["spec"]["selector"]["matchLabels"]
        self.assertEqual(selector["app.kubernetes.io/name"], "true")
        for key, value in selector.items():
            self.assertEqual(template["metadata"]["labels"][key], value)

    def test_rollout_on_file_change(self):
        def checksum(docs):
            return docs["Deployment"]["spec"]["template"]["metadata"]["annotations"][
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
        dep = docs["Deployment"]
        self.assertEqual(dep["metadata"]["name"], "custom-connectors")
        self.assertEqual(
            dep["spec"]["template"]["metadata"]["labels"]["tier"], "ingestion"
        )
        pod = dep["spec"]["template"]["spec"]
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
            ["-f", DEMO, "--set", "env[0].name=IGGY_CONNECTORS_HTTP_ADDRESS"],
            ["-f", DEMO, "--set", "env[0].name=IGGY_CONNECTORS_IGGY_PASSWORD"],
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
