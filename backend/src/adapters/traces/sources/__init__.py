def get_source(name: str, origin_key: str, params: dict | None = None):
    """Frame-level trace sources by name. Add new ones here (RPC, own node, SonarX)."""
    if name == "aws_eth":
        from src.adapters.traces.sources.aws_eth import AwsEthTraceSource

        return AwsEthTraceSource(origin_key, params)
    raise ValueError(f"Unknown trace source '{name}'")
