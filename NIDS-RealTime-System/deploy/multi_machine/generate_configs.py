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
DEFAULT_NETWORK = {
    "hotspot_cidr": "172.20.10.0/28",
    "protected_cidr": "192.168.1.0/24",
    "protected_host_cidr": "192.168.1.10/32",
}
DEFAULT_PORTS = {
    "kafka_external": 9092,
    "dashboard": 3000,
    "inference_api": 8000,
    "gateway": 8088,
    "attack_console": 3001,
    "kafka_ui": 8080,
    "flink_ui": 8081,
    "mlflow": 5000,
}
DEFAULT_OPTIONS = {
    "include_traffic_producer": False,
    "include_continuous_learning": False,
}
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


def _deep_merge(base: dict[str, Any], overlay: dict[str, Any]) -> dict[str, Any]:
    merged = deepcopy(base)
    for key, value in overlay.items():
        current = merged.get(key)
        if isinstance(current, dict) and isinstance(value, dict):
            merged[key] = _deep_merge(current, value)
        else:
            merged[key] = deepcopy(value)
    return merged


def _load_yaml(path: Path) -> dict[str, Any]:
    with path.open("r", encoding="utf-8") as f:
        data = yaml.safe_load(f) or {}
    if not isinstance(data, dict):
        raise ValueError(f"Expected mapping in {path}")
    return data


def _normalize_inventory(payload: dict[str, Any]) -> dict[str, Any]:
    defaults = {
        "deployment": {"name": "hotspot-demo"},
        "machines": {
            "core": {},
            "edge": {},
            "attacker": {},
        },
        "network": DEFAULT_NETWORK,
        "ports": DEFAULT_PORTS,
        "options": DEFAULT_OPTIONS,
    }
    return _deep_merge(defaults, payload)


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


def _machine_ip(inventory: dict[str, Any], role: str) -> str | None:
    machine = inventory.get("machines", {}).get(role, {})
    if not isinstance(machine, dict):
        return None
    raw_ip = machine.get("ip")
    if raw_ip is None:
        return None
    value = str(raw_ip).strip()
    return value or None


def _default_protected_assets(inventory: dict[str, Any]) -> list[dict[str, Any]]:
    edge_ip = _machine_ip(inventory, "edge") or "127.0.0.1"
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
    edge_ip = _machine_ip(inventory, "edge")
    if edge_ip is None:
        raise ValueError("machines.edge.ip is required when attack_console_targets are not provided")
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


def _validate_inventory(inventory: dict[str, Any], roles: list[str]) -> None:
    missing: list[str] = []
    core_ip = _machine_ip(inventory, "core")
    attack_targets = inventory.get("attack_console_targets")

    if "core" in roles and core_ip is None:
        missing.append("machines.core.ip")

    if "edge" in roles and core_ip is None:
        missing.append("machines.core.ip")

    if "attacker" in roles and attack_targets is None and _machine_ip(inventory, "edge") is None:
        missing.append("machines.edge.ip or attack_console_targets")

    if missing:
        formatted = ", ".join(dict.fromkeys(missing))
        raise ValueError(f"Inventory is missing required fields for roles {', '.join(roles)}: {formatted}")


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
    core_ip = _machine_ip(inventory, "core")
    kafka_external_port = int(inventory["ports"]["kafka_external"])

    if "kafka" in services:
        if core_ip is None:
            raise ValueError("machines.core.ip is required to generate the core compose file")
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
        if core_ip is None:
            raise ValueError("machines.core.ip is required to point the edge sensor at Kafka")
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


def _summary_markdown(inventory: dict[str, Any], roles: list[str]) -> str:
    ports = inventory["ports"]
    deployment_name = inventory["deployment"]["name"]
    core_ip = _machine_ip(inventory, "core") or "not set"
    edge_ip = _machine_ip(inventory, "edge") or "not set"
    attacker_ip = _machine_ip(inventory, "attacker") or "not set"
    generated_files = [f"- Shared overlay: `{OVERLAY_OUTPUT_PATH.relative_to(ROOT_DIR)}`"]
    launch_commands = []
    access_urls = []

    if "core" in roles:
        generated_files.extend(
            [
                "- Core compose: `docker/compose.core.generated.yml`",
                "- Firewall script: `deploy/multi_machine/generated/core-firewall.ps1`",
            ]
        )
        access_urls.extend(
            [
                f"- Dashboard: `http://{core_ip}:{ports['dashboard']}`",
                f"- Inference API: `http://{core_ip}:{ports['inference_api']}`",
                f"- Kafka UI: `http://{core_ip}:{ports['kafka_ui']}`",
                f"- Flink UI: `http://{core_ip}:{ports['flink_ui']}`",
                f"- MLflow: `http://{core_ip}:{ports['mlflow']}`",
            ]
        )
        launch_commands.append("docker compose -f compose.core.generated.yml up --build -d")

    if "edge" in roles:
        generated_files.extend(
            [
                "- Edge compose: `docker/compose.edge.generated.yml`",
                "- Firewall script: `deploy/multi_machine/generated/edge-firewall.ps1`",
            ]
        )
        access_urls.append(f"- Gateway: `http://{edge_ip}:{ports['gateway']}`")
        launch_commands.append("docker compose -f compose.edge.generated.yml up --build -d")

    if "attacker" in roles:
        generated_files.extend(
            [
                "- Attacker compose: `docker/compose.attacker.generated.yml`",
                "- Firewall script: `deploy/multi_machine/generated/attacker-firewall.ps1`",
            ]
        )
        access_urls.append(f"- Attack Console: `http://{attacker_ip}:{ports['attack_console']}`")
        launch_commands.append("docker compose -f compose.attacker.generated.yml up --build -d")

    return "\n".join(
        [
            f"# Multi-machine generated config for `{deployment_name}`",
            "",
            f"## Roles",
            "",
            f"- Selected roles: `{', '.join(roles)}`",
            "",
            "## Machines",
            "",
            f"- Core: `{core_ip}`",
            f"- Edge: `{edge_ip}`",
            f"- Attacker: `{attacker_ip}`",
            "",
            "## Generated files",
            "",
            *generated_files,
            "",
            "## Access URLs",
            "",
            *access_urls,
            "",
            "## Launch commands",
            "",
            "Run on each machine from `NIDS-RealTime-System/docker`:",
            "",
            "```powershell",
            *launch_commands,
            "```",
            "",
            "Only run the compose file that matches that machine's role.",
            "",
        ]
    )


def generate(inventory_path: Path, roles: list[str] | None = None) -> None:
    selected_roles = roles or list(GENERATED_COMPOSE_PATHS.keys())
    inventory = _normalize_inventory(_load_yaml(inventory_path))
    _validate_inventory(inventory, selected_roles)
    base_compose = _load_yaml(BASE_COMPOSE_PATH)

    GENERATED_DIR.mkdir(parents=True, exist_ok=True)
    _dump_yaml(OVERLAY_OUTPUT_PATH, _build_overlay(inventory))

    for role in selected_roles:
        output_path = GENERATED_COMPOSE_PATHS[role]
        compose_payload = _compose_for_role(base_compose, role, inventory)
        _dump_yaml(output_path, compose_payload)
        _write_text(GENERATED_DIR / f"{role}-firewall.ps1", _firewall_script(role, inventory))

    _write_text(SUMMARY_OUTPUT_PATH, _summary_markdown(inventory, selected_roles))


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate multi-machine config from one inventory YAML.")
    parser.add_argument(
        "--inventory",
        type=Path,
        default=Path(__file__).with_name("inventory.example.yaml"),
        help="Path to the central inventory YAML.",
    )
    parser.add_argument(
        "--role",
        dest="roles",
        action="append",
        choices=sorted(GENERATED_COMPOSE_PATHS.keys()),
        help="Generate only the selected role. Repeat the flag to generate multiple roles.",
    )
    args = parser.parse_args()
    generate(args.inventory.resolve(), roles=args.roles)


if __name__ == "__main__":
    main()
