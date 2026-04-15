from __future__ import annotations

import argparse
import json
from copy import deepcopy
from pathlib import Path
from typing import Any

import yaml


ROOT_DIR = Path(__file__).resolve().parents[2]
BASE_COMPOSE_PATH = ROOT_DIR / "docker" / "kafka-docker-compose.yml"
GENERATED_DIR = ROOT_DIR / "deploy" / "multi_machine" / "generated"
GENERATED_COMPOSE_PATHS = {
    "core": ROOT_DIR / "docker" / "compose.core.generated.yml",
    "edge": ROOT_DIR / "docker" / "compose.edge.generated.yml",
    "attacker": ROOT_DIR / "docker" / "compose.attacker.generated.yml",
}
OVERLAY_IN_CONTAINER = "/app/deploy/multi_machine/generated/shared.overlay.yaml"
OVERLAY_OUTPUT_PATH = GENERATED_DIR / "shared.overlay.yaml"
SUMMARY_OUTPUT_PATH = GENERATED_DIR / "summary.md"

ROLE_SERVICES = {
    "core": {
        "zookeeper",
        "kafka",
        "kafka-ui",
        "mongodb",
        "redis",
        "elasticsearch",
        "mlflow",
        "flink-jobmanager",
        "flink-taskmanager",
        "inference-api",
        "flink-pipeline",
        "inference-worker",
        "prediction-consumer",
        "dashboard",
        "traffic-producer",
        "continuous-learning",
        "kafka-init",
    },
    "edge": {
        "protected-web",
        "gateway",
        "sensor",
    },
    "attacker": {
        "attacker",
        "attack-console",
    },
}

CONFIG_CONSUMER_SERVICES = {
    "sensor",
    "inference-api",
    "flink-pipeline",
    "inference-worker",
    "prediction-consumer",
    "traffic-producer",
    "continuous-learning",
}


def _load_yaml(path: Path) -> dict[str, Any]:
    with path.open("r", encoding="utf-8") as f:
        data = yaml.safe_load(f) or {}
    if not isinstance(data, dict):
        raise ValueError(f"Expected mapping in {path}")
    return data


def _dump_yaml(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="\n") as f:
        yaml.safe_dump(payload, f, sort_keys=False, allow_unicode=False)


def _ensure_mapping(service: dict[str, Any], key: str) -> dict[str, Any]:
    value = service.get(key)
    if value is None:
        service[key] = {}
        return service[key]
    if not isinstance(value, dict):
        raise ValueError(f"Expected '{key}' to be a mapping for service")
    return value


def _prune_dependencies(services: dict[str, Any]) -> None:
    available = set(services.keys())
    for service in services.values():
        depends_on = service.get("depends_on")
        if isinstance(depends_on, dict):
            service["depends_on"] = {name: value for name, value in depends_on.items() if name in available}
            if not service["depends_on"]:
                service.pop("depends_on", None)
        elif isinstance(depends_on, list):
            filtered = [name for name in depends_on if name in available]
            if filtered:
                service["depends_on"] = filtered
            else:
                service.pop("depends_on", None)


def _default_protected_assets(inventory: dict[str, Any]) -> list[dict[str, Any]]:
    edge_ip = inventory["machines"]["edge"]["ip"]
    gateway_port = int(inventory["ports"]["gateway"])
    protected_host_cidr = inventory["network"]["protected_host_cidr"]
    return [
        {
            "asset_id": "protected-web",
            "name": "Protected Web via Gateway",
            "scope_type": "host",
            "cidr": protected_host_cidr,
            "service_type": "web",
            "enabled": True,
            "priority": 100,
            "display_url": f"http://{edge_ip}:{gateway_port}",
        }
    ]


def _default_attack_targets(inventory: dict[str, Any]) -> list[dict[str, Any]]:
    edge_ip = inventory["machines"]["edge"]["ip"]
    gateway_port = int(inventory["ports"]["gateway"])
    return [
        {
            "asset_id": "protected-web",
            "name": "Protected Web via Gateway",
            "attack_type": "http_flood",
            "target_url": f"http://{edge_ip}:{gateway_port}/",
            "target_ip": edge_ip,
            "target_port": gateway_port,
        }
    ]


def _build_overlay(inventory: dict[str, Any]) -> dict[str, Any]:
    network = inventory["network"]
    protected_assets = inventory.get("protected_assets") or _default_protected_assets(inventory)
    return {
        "sensor": {
            "asn_mappings": [
                {
                    "cidr": network["hotspot_cidr"],
                    "asn": 64512,
                    "label": "hotspot-external",
                },
                {
                    "cidr": network["protected_cidr"],
                    "asn": 64513,
                    "label": "lab-protected",
                },
                {
                    "cidr": "127.0.0.0/8",
                    "asn": 64514,
                    "label": "localhost",
                },
            ]
        },
        "protected_assets": protected_assets,
    }


def _compose_for_role(base: dict[str, Any], role: str, inventory: dict[str, Any]) -> dict[str, Any]:
    compose = deepcopy(base)
    requested_services = set(ROLE_SERVICES[role])
    options = inventory.get("options", {})
    if not options.get("include_traffic_producer", False):
        requested_services.discard("traffic-producer")
    if not options.get("include_continuous_learning", False):
        requested_services.discard("continuous-learning")

    compose["services"] = {
        name: service
        for name, service in compose.get("services", {}).items()
        if name in requested_services
    }

    services = compose["services"]
    core_ip = inventory["machines"]["core"]["ip"]
    gateway_port = int(inventory["ports"]["gateway"])
    kafka_external_port = int(inventory["ports"]["kafka_external"])

    if "kafka" in services:
        kafka_env = _ensure_mapping(services["kafka"], "environment")
        kafka_env["KAFKA_ADVERTISED_LISTENERS"] = (
            f"PLAINTEXT://kafka:29092,PLAINTEXT_HOST://{core_ip}:{kafka_external_port}"
        )

    for service_name in CONFIG_CONSUMER_SERVICES:
        service = services.get(service_name)
        if not service:
            continue
        env = _ensure_mapping(service, "environment")
        env["NIDS_CONFIG_OVERLAY"] = OVERLAY_IN_CONTAINER

    if "sensor" in services:
        sensor_env = _ensure_mapping(services["sensor"], "environment")
        sensor_env["NIDS_KAFKA_BOOTSTRAP"] = f"{core_ip}:{kafka_external_port}"

    if "prediction-consumer" in services:
        pred_env = _ensure_mapping(services["prediction-consumer"], "environment")
        pred_env["NIDS_DASHBOARD_URL"] = "http://dashboard:3000"

    if "attack-console" in services:
        attack_console_env = _ensure_mapping(services["attack-console"], "environment")
        attack_console_env["ATTACKER_BASE_URL"] = "http://attacker:8010"
        attack_console_env["ATTACK_CONSOLE_TARGETS"] = json.dumps(
            inventory.get("attack_console_targets") or _default_attack_targets(inventory),
            separators=(",", ":"),
        )

    if role == "attacker":
        services.get("attacker", {}).pop("depends_on", None)

    _prune_dependencies(services)

    compose["name"] = f"nids-{inventory['deployment']['name']}-{role}"
    return compose


def _firewall_script(role: str, inventory: dict[str, Any]) -> str:
    ports = inventory["ports"]
    lines = [
        '$ErrorActionPreference = "Stop"',
        'netsh advfirewall firewall add rule name="Allow ICMPv4 Echo" dir=in action=allow protocol=icmpv4:8,any',
    ]

    if role == "core":
        mappings = [
            ("NIDS Dashboard Private", ports["dashboard"]),
            ("NIDS Inference Private", ports["inference_api"]),
            ("NIDS Kafka Private", ports["kafka_external"]),
            ("NIDS Kafka UI Private", ports["kafka_ui"]),
            ("NIDS Flink UI Private", ports["flink_ui"]),
            ("NIDS MLflow Private", ports["mlflow"]),
        ]
    elif role == "edge":
        mappings = [
            ("NIDS Gateway Private", ports["gateway"]),
        ]
    else:
        mappings = [
            ("NIDS Attack Console Private", ports["attack_console"]),
        ]

    for name, port in mappings:
        lines.append(
            f'netsh advfirewall firewall add rule name="{name}" dir=in action=allow protocol=TCP localport={int(port)} profile=private'
        )

    return "\n".join(lines) + "\n"


def _write_text(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="\n") as f:
        f.write(content)


def _summary_markdown(inventory: dict[str, Any]) -> str:
    machines = inventory["machines"]
    ports = inventory["ports"]
    deployment_name = inventory["deployment"]["name"]
    return "\n".join(
        [
            f"# Multi-machine generated config for `{deployment_name}`",
            "",
            "## Machines",
            "",
            f"- Core: `{machines['core']['ip']}`",
            f"- Edge: `{machines['edge']['ip']}`",
            f"- Attacker: `{machines['attacker']['ip']}`",
            "",
            "## Generated files",
            "",
            f"- Shared overlay: `{OVERLAY_OUTPUT_PATH.relative_to(ROOT_DIR)}`",
            "- Core compose: `docker/compose.core.generated.yml`",
            "- Edge compose: `docker/compose.edge.generated.yml`",
            "- Attacker compose: `docker/compose.attacker.generated.yml`",
            "- Firewall script: `deploy/multi_machine/generated/core-firewall.ps1`",
            "- Firewall script: `deploy/multi_machine/generated/edge-firewall.ps1`",
            "- Firewall script: `deploy/multi_machine/generated/attacker-firewall.ps1`",
            "",
            "## Access URLs",
            "",
            f"- Dashboard: `http://{machines['core']['ip']}:{ports['dashboard']}`",
            f"- Inference API: `http://{machines['core']['ip']}:{ports['inference_api']}`",
            f"- Kafka UI: `http://{machines['core']['ip']}:{ports['kafka_ui']}`",
            f"- Flink UI: `http://{machines['core']['ip']}:{ports['flink_ui']}`",
            f"- MLflow: `http://{machines['core']['ip']}:{ports['mlflow']}`",
            f"- Gateway: `http://{machines['edge']['ip']}:{ports['gateway']}`",
            f"- Attack Console: `http://{machines['attacker']['ip']}:{ports['attack_console']}`",
            "",
            "## Launch commands",
            "",
            "Run on each machine from `NIDS-RealTime-System/docker`:",
            "",
            "```powershell",
            "docker compose -f compose.core.generated.yml up --build -d",
            "docker compose -f compose.edge.generated.yml up --build -d",
            "docker compose -f compose.attacker.generated.yml up --build -d",
            "```",
            "",
            "Only run the compose file that matches that machine's role.",
            "",
        ]
    )


def generate(inventory_path: Path) -> None:
    inventory = _load_yaml(inventory_path)
    base_compose = _load_yaml(BASE_COMPOSE_PATH)

    GENERATED_DIR.mkdir(parents=True, exist_ok=True)
    _dump_yaml(OVERLAY_OUTPUT_PATH, _build_overlay(inventory))

    for role, output_path in GENERATED_COMPOSE_PATHS.items():
        compose_payload = _compose_for_role(base_compose, role, inventory)
        _dump_yaml(output_path, compose_payload)
        _write_text(GENERATED_DIR / f"{role}-firewall.ps1", _firewall_script(role, inventory))

    _write_text(SUMMARY_OUTPUT_PATH, _summary_markdown(inventory))


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate multi-machine config from one inventory YAML.")
    parser.add_argument(
        "--inventory",
        type=Path,
        default=Path(__file__).with_name("inventory.example.yaml"),
        help="Path to the central inventory YAML.",
    )
    args = parser.parse_args()
    generate(args.inventory.resolve())


if __name__ == "__main__":
    main()
