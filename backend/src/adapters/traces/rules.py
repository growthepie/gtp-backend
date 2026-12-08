"""Ruleset constants for trace aggregation.

Everything here is a protocol-level constant (singleton deployments, function selectors). OLI labels are never used
during aggregation; they are joined at read time only.

Bump RULESET_VERSION whenever a rule or constant changes the output. The version is stored per (origin_key, date)
in sys_trace_runs, so days computed with an older ruleset can be found and re-run.
"""

from dataclasses import dataclass, field

RULESET_VERSION = "v2"  # v2: pure transfers to contracts count as usage

# ERC-4337 EntryPoint singletons (same address on every EVM chain)
ENTRYPOINTS = {
    "v0.6": "0x5FF137D4b0FDCD49DcA30c7CF57E578a026d2789",
    "v0.7": "0x0000000071727De22E5E9d8BAf0edAc6f37da032",
    "v0.8": "0x4337084D9E255Ff0702461CF8895CE9E3b5Ff108",
}

# validateUserOp(UserOperation,bytes32,uint256) [v0.6] and validateUserOp(PackedUserOperation,bytes32,uint256) [v0.7+]
# The callee of such a call made by an EntryPoint is the smart account of that user operation.
VALIDATE_USEROP_SELECTORS = ["0x3a871cdd", "0x19822f7c"]

# Safe singletons (mastercopies). A contract that delegatecalls one of these is a Safe proxy.
SAFE_SINGLETONS = {
    "Safe 1.0.0": "0xb6029EA3B2c51D09a50B53CA8012FeEB05bDa35A",
    "Safe 1.1.1": "0x34CfAC646f301356fAa8B21e94227e3583Fe3F5F",
    "Safe 1.2.0": "0x6851D6fDFAfD08c0295C392436245E5bc78B0185",
    "Safe 1.3.0": "0xd9Db270c1B5E3Bd161E8c8503c55cEABeE709552",
    "Safe 1.3.0 (eip155)": "0x69f4D1788e39c87893C980c06EdF4b7f686e2938",
    "SafeL2 1.3.0": "0x3E5c63644E683549055b9Be8653de26E0B4CD36E",
    "SafeL2 1.3.0 (eip155)": "0xfb1bffC9d739B8D520DaF37dF666da4C687191EA",
    "Safe 1.4.1": "0x41675C099F32341bf84BFc5382aF534df5C7461a",
    "SafeL2 1.4.1": "0x29fcB43b46531BcA003ddC8FCB67FFE91900C762",
    "Safe 1.5.0": "0xFf51A5898e281Db6DfC7855790607438dF2ca44b",
    "SafeL2 1.5.0": "0xEdd160fEBBD92E350D4D398fb636302fccd67C7e",
}
# To find new versions: delegatecall targets of execTransaction (selector 0x6a761202) frames that are not in this
# list, ranked by distinct callers. On 2026-11-30 the list above covered all but 4 single-proxy custom singletons.

# Safe's MultiSendCallOnly helpers. Safes delegatecall them (handled by the delegatecall rule), but they can also be
# called directly to batch several Safe transactions, where they work like Multicall3: a pass-through, not an app.
# (The plain MultiSend contracts revert unless delegatecalled, so they don't need to be listed.)
MULTISEND_CALL_ONLY = {
    "MultiSendCallOnly 1.3.0": "0x40A2aCCbd92BCA938b02010E17A5b8929b49130D",
    "MultiSendCallOnly 1.4.1": "0x9641d764fc13c8B624c04430C7356C1C7C8102e2",
    "MultiSendCallOnly 1.5.0": "0xA83c336B20401Af773B6219BA5027174338D1836",
}

# Calls to addresses up to this value are precompiles (0x01..0x11, P256VERIFY at 0x100) and are dropped.
PRECOMPILE_MAX = 0x100

ZERO_ADDRESS = "0x" + "00" * 20


def _blob(addr: str) -> str:
    """DuckDB BLOB literal for a hex address / selector."""
    return "from_hex('" + addr[2:].lower() + "')"


def _blob_list(addrs) -> str:
    return "(" + ", ".join(_blob(a) for a in addrs) + ")"


@dataclass
class Ruleset:
    version: str = RULESET_VERSION
    entrypoints: list = field(default_factory=lambda: list(ENTRYPOINTS.values()))
    validate_selectors: list = field(default_factory=lambda: list(VALIDATE_USEROP_SELECTORS))
    safe_singletons: list = field(default_factory=lambda: list(SAFE_SINGLETONS.values()))
    # generic batching contracts that are passed through: Multicall3, Safe MultiSendCallOnly
    batchers: list = field(default_factory=list)
    precompile_max: int = PRECOMPILE_MAX
    # Pure native transfers (a call with empty calldata and nothing called below it):
    #   'contracts' - count as usage when the recipient is a contract, drop when it is an EOA or a wallet (default)
    #   'drop'      - never count
    #   'all'       - always count (every ETH recipient becomes a row: about doubles the usage table on Ethereum)
    # "Is a contract" is read from the same day's frames (the address made a call of its own or was created that
    # day), because trace data carries no code. A proxy is always recognised (its own delegatecall is such a call);
    # a plain contract that only receives that day, without calling anything, is missed.
    # EOAs never count under 'contracts', labelled ones included (e.g. an exchange hot wallet).
    pure_transfers: str = "contracts"
    # Indirect entry-usage rows / call edges with fewer distinct txs are merged into a remainder row per callee
    # (entry / caller = zero address). 0 = keep every row.
    min_tx: int = 0

    def sql(self) -> dict:
        """SQL fragments for aggregate.py."""
        return {
            "entrypoints": _blob_list(self.entrypoints),
            "validate_selectors": _blob_list(self.validate_selectors),
            "safe_singletons": _blob_list(self.safe_singletons),
            "batchers": _blob_list(self.batchers),
            "precompile_max": _blob("0x" + format(self.precompile_max, "040x")),
            "zero": _blob(ZERO_ADDRESS),
        }


def get_ruleset(origin_key: str, **overrides) -> Ruleset:
    """Ruleset for a chain. All constants are canonical cross-chain deployments today; chain-specific
    additions (e.g. zkSync Safe deployments) go here."""
    from src.adapters.adapter_stables_balances import MULTICALL3_ADDRESS  # single source of truth for Multicall3

    rules = Ruleset(batchers=[MULTICALL3_ADDRESS] + list(MULTISEND_CALL_ONLY.values()))
    for key, value in overrides.items():
        if not hasattr(rules, key):
            raise ValueError(f"Unknown ruleset parameter '{key}'")
        setattr(rules, key, value)
    if rules.pure_transfers not in ("contracts", "drop", "all"):
        raise ValueError(f"pure_transfers must be 'contracts', 'drop' or 'all', not '{rules.pure_transfers}'")
    return rules
