import json
import os
import tempfile
import unittest
from types import SimpleNamespace
from unittest import mock

import inesdata_local_deploy


class InesdataLocalDeployTests(unittest.TestCase):
    def test_resolve_manifest_prefers_persistent_canonical_manifest(self):
        with tempfile.TemporaryDirectory() as project_root, tempfile.TemporaryDirectory() as temp_manifest_root:
            persistent_dir = os.path.join(project_root, ".inesdata-local", "manifests")
            os.makedirs(persistent_dir, exist_ok=True)
            persistent_manifest = os.path.join(persistent_dir, "images-fast-step1.tsv")
            temp_manifest = os.path.join(temp_manifest_root, "images-fast-step1.tsv")

            with open(persistent_manifest, "w", encoding="utf-8") as handle:
                handle.write("persistent")
            with open(temp_manifest, "w", encoding="utf-8") as handle:
                handle.write("temporary")

            with mock.patch.object(inesdata_local_deploy, "project_dir", return_value=project_root), mock.patch.object(
                inesdata_local_deploy,
                "manifests_dir",
                return_value=temp_manifest_root,
            ):
                self.assertEqual(
                    inesdata_local_deploy.resolve_manifest_path(""),
                    persistent_manifest,
                )

    def test_fast_step1_script_is_not_retried_after_build_failure(self):
        self.assertFalse(
            inesdata_local_deploy._is_retryable_command(
                "bash adapters/inesdata/scripts/fast_step1_images.sh --mode initial"
            )
        )

    def test_docker_hub_mirror_refs_add_library_namespace_for_official_images(self):
        self.assertEqual(
            inesdata_local_deploy._docker_hub_mirror_refs("nginx:alpine"),
            [
                "mirror.gcr.io/library/nginx:alpine",
                "public.ecr.aws/docker/library/nginx:alpine",
            ],
        )

    def test_docker_hub_mirror_refs_uses_configured_mirrors(self):
        with mock.patch.dict(
            os.environ,
            {"INESDATA_DOCKER_HUB_MIRRORS": "registry.internal:5000, mirror.example"},
        ):
            self.assertEqual(
                inesdata_local_deploy._docker_hub_mirror_refs("node:20.11-alpine"),
                [
                    "registry.internal:5000/library/node:20.11-alpine",
                    "mirror.example/library/node:20.11-alpine",
                ],
            )

    @mock.patch.object(inesdata_local_deploy, "_tag_image", return_value=True)
    @mock.patch.object(inesdata_local_deploy, "_pull_image_with_retries", return_value=True)
    def test_pull_image_from_mirrors_tags_successful_mirror_image(self, mock_pull, mock_tag):
        self.assertTrue(inesdata_local_deploy._pull_image_from_mirrors("nginx:alpine"))

        mock_pull.assert_called_once_with(
            "mirror.gcr.io/library/nginx:alpine",
            attempts=2,
        )
        mock_tag.assert_called_once_with(
            "mirror.gcr.io/library/nginx:alpine",
            "nginx:alpine",
        )

    def test_select_manifest_recovers_from_deployed_images(self):
        args = SimpleNamespace(
            namespace="demo",
            manifest="",
            local_registry_host="local",
            local_namespace="inesdata",
        )

        deployment_payload = {
            "items": [
                {
                    "spec": {
                        "template": {
                            "spec": {
                                "containers": [
                                    {"image": "local/inesdata/inesdata-registration-service:dev"},
                                    {"image": "local/inesdata/inesdata-public-portal-backend:dev"},
                                    {"image": "local/inesdata/inesdata-public-portal-frontend:dev"},
                                ]
                            }
                        }
                    }
                }
            ]
        }

        with tempfile.TemporaryDirectory() as project_root, tempfile.TemporaryDirectory() as temp_manifest_root:
            with mock.patch.object(inesdata_local_deploy, "project_dir", return_value=project_root), mock.patch.object(
                inesdata_local_deploy,
                "manifests_dir",
                return_value=temp_manifest_root,
            ), mock.patch.object(
                inesdata_local_deploy,
                "run",
                return_value=json.dumps(deployment_payload),
            ):
                manifest_path = inesdata_local_deploy._select_manifest_for_deploy(args, "", "dataspace")

                self.assertTrue(os.path.isfile(manifest_path))
                self.assertTrue(
                    {
                        "registration-service",
                        "public-portal-backend",
                        "public-portal-frontend",
                    }.issubset(inesdata_local_deploy._manifest_components(manifest_path))
                )

    def test_step_4_connectors_requires_backend_health(self):
        args = SimpleNamespace(namespace="demo")
        adapter_bootstrap = mock.Mock()
        adapter_bootstrap.deploy_connectors.return_value = ["conn-a", "conn-b"]
        adapter_bootstrap.validate_connectors_deployment.return_value = False

        with mock.patch.object(
            inesdata_local_deploy,
            "_select_manifest_for_deploy",
            return_value="/tmp/manifest.tsv",
        ), mock.patch.object(inesdata_local_deploy, "run_local_image_deploy"), mock.patch.object(
            inesdata_local_deploy,
            "_force_restart_connector_deployments",
        ) as restart_mock:
            with self.assertRaisesRegex(RuntimeError, "connector backend health checks failed"):
                inesdata_local_deploy.step_4_connectors(args, adapter_bootstrap, "")

        restart_mock.assert_called_once_with(args, ["conn-a", "conn-b"])
        adapter_bootstrap.validate_connectors_deployment.assert_called_once_with(["conn-a", "conn-b"])

    def test_step_4_connectors_restarts_before_backend_health_check(self):
        args = SimpleNamespace(namespace="demo")
        adapter_bootstrap = mock.Mock()
        adapter_bootstrap.deploy_connectors.return_value = ["conn-a", "conn-b"]
        call_order = []

        def record_restart(*_args, **_kwargs):
            call_order.append("restart")

        def record_validate(_connectors):
            call_order.append("validate")
            return True

        adapter_bootstrap.validate_connectors_deployment.side_effect = record_validate

        with mock.patch.object(
            inesdata_local_deploy,
            "_select_manifest_for_deploy",
            return_value="/tmp/manifest.tsv",
        ), mock.patch.object(inesdata_local_deploy, "run_local_image_deploy"), mock.patch.object(
            inesdata_local_deploy,
            "_force_restart_connector_deployments",
            side_effect=record_restart,
        ):
            manifest_path = inesdata_local_deploy.step_4_connectors(args, adapter_bootstrap, "")

        self.assertEqual(manifest_path, "/tmp/manifest.tsv")
        self.assertEqual(call_order, ["restart", "validate"])

    def test_step_5_validation_recovery_restarts_connectors_before_retry(self):
        args = SimpleNamespace(
            namespace="demo",
            skip_validation=False,
            manual_check_timeout=5,
            manual_ready=True,
        )
        adapter = mock.Mock()
        adapter_bootstrap = mock.Mock()
        adapter_bootstrap.deploy_connectors.return_value = ["conn-a", "conn-b"]
        call_order = []

        def ensure_side_effect(*_args, **_kwargs):
            call_order.append("ensure")
            if call_order.count("ensure") == 1:
                raise RuntimeError("backends not healthy")
            return None

        with mock.patch.object(
            inesdata_local_deploy,
            "_ensure_validation_prerequisites",
            side_effect=ensure_side_effect,
        ), mock.patch.object(
            inesdata_local_deploy,
            "_ensure_manual_prerequisites_for_recovery",
        ), mock.patch.object(
            inesdata_local_deploy,
            "_select_manifest_for_deploy",
            return_value="/tmp/manifest.tsv",
        ), mock.patch.object(
            inesdata_local_deploy,
            "run_local_image_deploy",
        ), mock.patch.object(
            inesdata_local_deploy,
            "_force_restart_connector_deployments",
            side_effect=lambda *_args, **_kwargs: call_order.append("restart"),
        ) as restart_mock, mock.patch.object(
            inesdata_local_deploy,
            "run_validation_pipeline",
        ):
            inesdata_local_deploy.step_5_validation(args, adapter, adapter_bootstrap, "")

        restart_mock.assert_called_once_with(args, ["conn-a", "conn-b"])
        self.assertEqual(call_order, ["ensure", "restart", "ensure"])

    def test_ensure_validation_prerequisites_requires_healthy_backends(self):
        args = SimpleNamespace(namespace="demo")
        adapter = mock.Mock()
        adapter.load_deployer_config.return_value = {"KC_URL": "http://keycloak.example.test"}
        adapter.get_cluster_connectors.return_value = ["conn-a", "conn-b"]
        adapter.validate_connectors_deployment.return_value = False
        response = mock.Mock(status_code=200)

        with mock.patch.object(inesdata_local_deploy.requests, "get", return_value=response):
            with self.assertRaisesRegex(RuntimeError, "healthy connector backends"):
                inesdata_local_deploy._ensure_validation_prerequisites(args, adapter)

        adapter.validate_connectors_deployment.assert_called_once_with(["conn-a", "conn-b"])


if __name__ == "__main__":
    unittest.main()
