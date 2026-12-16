
from pathlib import Path
import yaml

# Locate the project and configuration directory
PROJECT_ROOT = Path(__file__).resolve().parents[1]
CONFIG_DIR = PROJECT_ROOT / "configs" / "ingestion"


def load_all_configs():

    config_files = sorted(CONFIG_DIR.glob("*.yaml"))

    if not config_files:
        raise FileNotFoundError("No YAML configurations found!")

    configs = []

    for config_path in config_files:

        with open(config_path, "r") as file:
            config = yaml.safe_load(file)

        if not isinstance(config, dict):
            raise ValueError(f"Invalid YAML: {config_path.name}")

        # Basic configuration validation
        required_fields = [
            "table_name",
            "source",
            "target",
            "ingestion"
        ]

        for field in required_fields:
            if field not in config:
                raise ValueError(
                    f"{field} missing in {config_path.name}"
                )

        configs.append(config)

    return configs


if __name__ == "__main__":

    configurations = load_all_configs()

    print(f"Total configurations loaded: {len(configurations)}")

    for config in configurations:
        print(
            f"Table: {config['table_name']} | "
            f"Source: {config['source']['file']} | "
            f"Target: {config['target']['database']}."
            f"{config['target']['table']}"
        )
