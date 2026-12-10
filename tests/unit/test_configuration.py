"""Configuration models and start-up validation (Reconciliation note Section 3).

Section 3 requires the service to refuse to start when:
  * a file has an unknown field,
  * a tool is not in the catalogue,
  * a rule type is unknown,
  * a threshold is inconsistent (ask above deny),
  * an agent has a money, delete or external-message tool with no rule that covers it.
"""

from __future__ import annotations

from collections.abc import Callable
from datetime import time, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest
from pydantic import ValidationError

from sme_agent_framework.applications import credit_control
from sme_agent_framework.core.configuration import ConfigurationError, load_configuration
from sme_agent_framework.core.models import Risk

EXAMPLE_CONFIG = Path(credit_control.__file__).parent / "config"

Edit = Callable[[str, Callable[[dict[str, Any]], None]], None]

AGENT = "agents/credit_control.yaml"
POLICY = "policy/credit-v1.yaml"
CLIENT = "client.yaml"


def load(root: Path, catalogue: dict[str, Risk]):  # type: ignore[no-untyped-def]
    return load_configuration(root, "credit_control", catalogue)


def problems_of(root: Path, catalogue: dict[str, Risk]) -> str:
    with pytest.raises(ConfigurationError) as exc_info:
        load(root, catalogue)
    return "\n".join(exc_info.value.problems)


# ---------------------------------------------------------------------------------------------
# The example from Section 3 loads, with the right types
# ---------------------------------------------------------------------------------------------


class TestExampleConfiguration:
    def test_example_loads(self, catalogue: dict[str, Risk]) -> None:
        config = load(EXAMPLE_CONFIG, catalogue)
        assert config.agent.agent == "credit_control"
        assert config.agent.enabled is False
        assert config.agent.policy == config.policy.policy_version == "credit-v1"
        assert config.agent.tools == [
            "xero.find_invoice",
            "xero.list_payments",
            "gmail.reply",
            "gmail.send_reminder",
        ]
        assert "credit-control assistant" in config.instructions_text

    def test_money_is_decimal(self, catalogue: dict[str, Risk]) -> None:
        config = load(EXAMPLE_CONFIG, catalogue)
        assert config.agent.limits.max_llm_spend_eur == Decimal("0.50")
        assert isinstance(config.agent.limits.max_llm_spend_eur, Decimal)
        tv = next(r for r in config.policy.rules if r.type == "transaction_value")
        assert tv.ask_over_eur == Decimal(300) and tv.deny_over_eur == Decimal(5000)

    def test_rules_parsed_by_type(self, catalogue: dict[str, Risk]) -> None:
        config = load(EXAMPLE_CONFIG, catalogue)
        assert [r.type for r in config.policy.rules] == [
            "external_message",
            "transaction_value",
            "working_hours",
            "rate_limit",
        ]

    def test_client_settings_parsed(self, catalogue: dict[str, Risk]) -> None:
        client = load(EXAMPLE_CONFIG, catalogue).client
        assert client.working_hours.days == frozenset({0, 1, 2, 3, 4})
        assert client.working_hours.start == time(8, 0)
        assert client.working_hours.end == time(18, 0)
        assert client.tz.key == "Europe/Dublin"
        assert client.unattended.wait_per_approver == timedelta(hours=4)
        assert client.roles["finance_manager"].deputy == "office@client.ie"

    def test_models_are_frozen(self, catalogue: dict[str, Risk]) -> None:
        config = load(EXAMPLE_CONFIG, catalogue)
        with pytest.raises(ValidationError):
            config.agent.enabled = True


# ---------------------------------------------------------------------------------------------
# Section 3 rejection cases
# ---------------------------------------------------------------------------------------------


class TestUnknownFieldsRejected:
    @pytest.mark.parametrize(
        ("file", "path"),
        [
            (AGENT, []),
            (AGENT, ["limits"]),
            (AGENT, ["model"]),
            (POLICY, []),
            (CLIENT, []),
            (CLIENT, ["unattended"]),
            (CLIENT, ["roles", "finance_manager"]),
        ],
    )
    def test_unknown_field(
        self,
        file: str,
        path: list[str],
        config_root: Path,
        edit_yaml: Edit,
        catalogue: dict[str, Risk],
    ) -> None:
        def change(data: dict[str, Any]) -> None:
            target = data
            for key in path:
                target = target[key]
            target["surprise"] = 1

        edit_yaml(file, change)
        assert "surprise: Extra inputs are not permitted" in problems_of(config_root, catalogue)

    def test_unknown_field_in_rule(
        self, config_root: Path, edit_yaml: Edit, catalogue: dict[str, Risk]
    ) -> None:
        edit_yaml(POLICY, lambda d: d["rules"][1].update(currency="EUR"))
        assert "currency: Extra inputs are not permitted" in problems_of(config_root, catalogue)

    def test_old_impl_limit_names_rejected(
        self, config_root: Path, edit_yaml: Edit, catalogue: dict[str, Risk]
    ) -> None:
        # D7: max_steps / max_cost_eur from Impl. Ch. 5 are replaced.
        edit_yaml(AGENT, lambda d: d["limits"].update(max_steps=25))
        assert "max_steps: Extra inputs are not permitted" in problems_of(config_root, catalogue)


class TestToolNotInCatalogue:
    def test_agent_tool_missing_from_catalogue(
        self, config_root: Path, edit_yaml: Edit, catalogue: dict[str, Risk]
    ) -> None:
        edit_yaml(AGENT, lambda d: d["tools"].append("xero.void_invoice"))
        assert "'xero.void_invoice' is not in the tool catalogue" in problems_of(
            config_root, catalogue
        )

    def test_rule_target_missing_from_catalogue(
        self, config_root: Path, edit_yaml: Edit, catalogue: dict[str, Risk]
    ) -> None:
        edit_yaml(POLICY, lambda d: d["rules"][0]["applies_to"].append("gmail.forward"))
        assert "applies to 'gmail.forward', which is not in the tool catalogue" in problems_of(
            config_root, catalogue
        )

    def test_non_canonical_tool_name(
        self, config_root: Path, edit_yaml: Edit, catalogue: dict[str, Risk]
    ) -> None:
        # D5: canonical dotted names only; the runtime name never appears in configuration.
        edit_yaml(AGENT, lambda d: d["tools"].__setitem__(0, "xero__find_invoice"))
        assert "tools.0: String should match pattern" in problems_of(config_root, catalogue)

    def test_duplicate_tool(
        self, config_root: Path, edit_yaml: Edit, catalogue: dict[str, Risk]
    ) -> None:
        edit_yaml(AGENT, lambda d: d["tools"].append("gmail.reply"))
        assert "tools listed more than once: gmail.reply" in problems_of(config_root, catalogue)


class TestUnknownRuleType:
    def test_unknown_rule_type(
        self, config_root: Path, edit_yaml: Edit, catalogue: dict[str, Risk]
    ) -> None:
        edit_yaml(
            POLICY, lambda d: d["rules"].append({"type": "amount_limit", "applies_to": ["money"]})
        )
        assert "'amount_limit'" in problems_of(config_root, catalogue)

    def test_rule_without_type(
        self, config_root: Path, edit_yaml: Edit, catalogue: dict[str, Risk]
    ) -> None:
        edit_yaml(POLICY, lambda d: d["rules"][0].pop("type"))
        assert "rules.0" in problems_of(config_root, catalogue)

    def test_unknown_risk_in_applies_to(
        self, config_root: Path, edit_yaml: Edit, catalogue: dict[str, Risk]
    ) -> None:
        edit_yaml(POLICY, lambda d: d["rules"][0].update(applies_to=["email"]))
        assert "rules.0.external_message.applies_to.0" in problems_of(config_root, catalogue)


class TestInconsistentThresholds:
    def test_ask_above_deny(
        self, config_root: Path, edit_yaml: Edit, catalogue: dict[str, Risk]
    ) -> None:
        edit_yaml(POLICY, lambda d: d["rules"][1].update(ask_over_eur=6000, deny_over_eur=5000))
        assert "ask_over_eur (6000) is above deny_over_eur (5000)" in problems_of(
            config_root, catalogue
        )

    def test_ask_equal_to_deny_allowed(
        self, config_root: Path, edit_yaml: Edit, catalogue: dict[str, Risk]
    ) -> None:
        edit_yaml(POLICY, lambda d: d["rules"][1].update(ask_over_eur=5000, deny_over_eur=5000))
        load(config_root, catalogue)

    def test_one_threshold_is_enough(
        self, config_root: Path, edit_yaml: Edit, catalogue: dict[str, Risk]
    ) -> None:
        edit_yaml(POLICY, lambda d: d["rules"][1].pop("ask_over_eur"))
        assert load(config_root, catalogue).policy.rules[1].ask_over_eur is None

    def test_no_threshold_rejected(
        self, config_root: Path, edit_yaml: Edit, catalogue: dict[str, Risk]
    ) -> None:
        def change(d: dict[str, Any]) -> None:
            d["rules"][1].pop("ask_over_eur")
            d["rules"][1].pop("deny_over_eur")

        edit_yaml(POLICY, change)
        assert "set ask_over_eur, deny_over_eur or both" in problems_of(config_root, catalogue)

    def test_negative_threshold_rejected(
        self, config_root: Path, edit_yaml: Edit, catalogue: dict[str, Risk]
    ) -> None:
        edit_yaml(POLICY, lambda d: d["rules"][1].update(ask_over_eur=-1))
        assert "ask_over_eur" in problems_of(config_root, catalogue)

    def test_decimal_threshold_is_exact(
        self, config_root: Path, edit_yaml: Edit, catalogue: dict[str, Risk]
    ) -> None:
        edit_yaml(POLICY, lambda d: d["rules"][1].update(ask_over_eur=300.10))
        rule = load(config_root, catalogue).policy.rules[1]
        assert rule.ask_over_eur == Decimal("300.10")


class TestHighRiskToolMustBeCovered:
    def test_external_message_tool_uncovered(
        self, config_root: Path, edit_yaml: Edit, catalogue: dict[str, Risk]
    ) -> None:
        # Leave only the money rule: gmail.reply and gmail.send_reminder are now uncovered.
        edit_yaml(POLICY, lambda d: d.update(rules=[d["rules"][1]]))
        problems = problems_of(config_root, catalogue)
        assert "'gmail.reply' has risk 'external_message' but no policy rule covers it" in problems
        assert "'gmail.send_reminder' has risk 'external_message'" in problems

    def test_money_tool_uncovered(
        self, config_root: Path, edit_yaml: Edit, catalogue: dict[str, Risk]
    ) -> None:
        def change(d: dict[str, Any]) -> None:
            d["rules"] = [r for r in d["rules"] if "money" not in r["applies_to"]]

        edit_yaml(AGENT, lambda d: d["tools"].append("bank.pay"))
        edit_yaml(POLICY, change)
        assert "'bank.pay' has risk 'money' but no policy rule covers it" in problems_of(
            config_root, catalogue
        )

    def test_delete_tool_uncovered(
        self, config_root: Path, edit_yaml: Edit, catalogue: dict[str, Risk]
    ) -> None:
        catalogue["xero.delete_contact"] = "delete"
        edit_yaml(AGENT, lambda d: d["tools"].append("xero.delete_contact"))
        assert "'xero.delete_contact' has risk 'delete'" in problems_of(config_root, catalogue)

    def test_rule_naming_the_tool_covers_it(
        self, config_root: Path, edit_yaml: Edit, catalogue: dict[str, Risk]
    ) -> None:
        catalogue["xero.delete_contact"] = "delete"
        edit_yaml(AGENT, lambda d: d["tools"].append("xero.delete_contact"))
        edit_yaml(
            POLICY,
            lambda d: d["rules"].append(
                {"type": "working_hours", "applies_to": ["xero.delete_contact"], "outside": "deny"}
            ),
        )
        load(config_root, catalogue)

    def test_read_and_internal_tools_need_no_rule(
        self, config_root: Path, edit_yaml: Edit, catalogue: dict[str, Risk]
    ) -> None:
        # D8: reads and internal writes are allowed by default.
        catalogue["xero.create_draft"] = "write_internal"
        edit_yaml(AGENT, lambda d: d.update(tools=["xero.find_invoice", "xero.create_draft"]))
        edit_yaml(POLICY, lambda d: d.update(rules=[]))
        load(config_root, catalogue)

    def test_money_tool_not_listed_for_agent_needs_no_rule(
        self, config_root: Path, edit_yaml: Edit, catalogue: dict[str, Risk]
    ) -> None:
        # bank.pay is in the catalogue but not given to the agent: the allowlist denies it (E3).
        edit_yaml(POLICY, lambda d: d.update(rules=[d["rules"][0]]))
        load(config_root, catalogue)


# ---------------------------------------------------------------------------------------------
# References between the three files, and other field checks
# ---------------------------------------------------------------------------------------------


class TestCrossFileReferences:
    def test_policy_version_mismatch(
        self, config_root: Path, edit_yaml: Edit, catalogue: dict[str, Risk]
    ) -> None:
        edit_yaml(POLICY, lambda d: d.update(policy_version="credit-v2"))
        assert "runs under policy 'credit-v1', but the policy file is 'credit-v2'" in problems_of(
            config_root, catalogue
        )

    def test_missing_policy_file(
        self, config_root: Path, edit_yaml: Edit, catalogue: dict[str, Risk]
    ) -> None:
        edit_yaml(AGENT, lambda d: d.update(policy="credit-v9"))
        assert "credit-v9.yaml: file not found" in problems_of(config_root, catalogue)

    def test_owner_role_not_in_client_file(
        self, config_root: Path, edit_yaml: Edit, catalogue: dict[str, Risk]
    ) -> None:
        edit_yaml(AGENT, lambda d: d.update(owner="managing_director"))
        assert "owner role 'managing_director' is not defined" in problems_of(
            config_root, catalogue
        )

    def test_policy_approver_not_in_client_file(
        self, config_root: Path, edit_yaml: Edit, catalogue: dict[str, Risk]
    ) -> None:
        edit_yaml(POLICY, lambda d: d.update(approved_by="developer"))
        assert "approver role 'developer' is not defined" in problems_of(config_root, catalogue)

    def test_agent_name_must_match_file(
        self, config_root: Path, edit_yaml: Edit, catalogue: dict[str, Risk]
    ) -> None:
        edit_yaml(AGENT, lambda d: d.update(agent="payments"))
        assert "the names must match" in problems_of(config_root, catalogue)

    def test_missing_instructions_file(self, config_root: Path, catalogue: dict[str, Risk]) -> None:
        (config_root / "prompts" / "credit_control.md").unlink()
        assert "instructions file 'prompts/credit_control.md' not found" in problems_of(
            config_root, catalogue
        )

    @pytest.mark.parametrize("path", ["/etc/passwd", "../secrets.md"])
    def test_instructions_outside_root_rejected(
        self, path: str, config_root: Path, edit_yaml: Edit, catalogue: dict[str, Risk]
    ) -> None:
        edit_yaml(AGENT, lambda d: d.update(instructions=path))
        assert "inside the configuration root" in problems_of(config_root, catalogue)

    def test_all_problems_reported_together(
        self, config_root: Path, edit_yaml: Edit, catalogue: dict[str, Risk]
    ) -> None:
        def change(d: dict[str, Any]) -> None:
            d["owner"] = "nobody"
            d["tools"].append("xero.void_invoice")

        edit_yaml(AGENT, change)
        edit_yaml(POLICY, lambda d: d.update(rules=[]))
        with pytest.raises(ConfigurationError) as exc_info:
            load(config_root, catalogue)
        assert len(exc_info.value.problems) == 4  # owner, unknown tool, two uncovered gmail tools


class TestFieldChecks:
    @pytest.mark.parametrize(
        ("file", "change", "expected"),
        [
            (AGENT, {"style": "plan_then_execute"}, "style"),
            (AGENT, {"version": 1.0}, "version"),
            (AGENT, {"enabled": "maybe"}, "enabled"),
            (AGENT, {"tools": []}, "tools"),
            (AGENT, {"model": {"provider": "acme", "name": "m"}}, "model.provider"),
            (
                AGENT,
                {"limits": {"max_llm_calls": 0, "max_tool_calls": 20, "max_llm_spend_eur": 0.5}},
                "limits.max_llm_calls",
            ),
            (
                AGENT,
                {"limits": {"max_llm_calls": 25, "max_tool_calls": 20, "max_llm_spend_eur": 0}},
                "limits.max_llm_spend_eur",
            ),
            (AGENT, {"triggers": [{"cron": "* * * * *"}]}, "triggers.0"),
            (POLICY, {"approved_on": "<date>"}, "approved_on"),
            (CLIENT, {"client": "<client-id>"}, "client"),
            (CLIENT, {"timezone": "Europe/Atlantis"}, "unknown time zone"),
            (CLIENT, {"working_hours": "weekdays 9-5"}, "expected '<days> HH:MM-HH:MM'"),
            (CLIENT, {"working_hours": "fri-mon 08:00-18:00"}, "runs backwards"),
            (CLIENT, {"working_hours": "mon-fri 18:00-08:00"}, "start must be before end"),
            (CLIENT, {"roles": {}}, "roles"),
            (CLIENT, {"roles": {"finance_manager": {"approver": "not-an-email"}}}, "approver"),
        ],
    )
    def test_bad_value(
        self,
        file: str,
        change: dict[str, Any],
        expected: str,
        config_root: Path,
        edit_yaml: Edit,
        catalogue: dict[str, Risk],
    ) -> None:
        edit_yaml(file, lambda d: d.update(change))
        assert expected in problems_of(config_root, catalogue)

    @pytest.mark.parametrize(
        ("field", "value"),
        [
            ("wait_per_approver", "4 hours"),
            ("wait_per_approver", "0h"),
            ("resting_state", "send_anyway"),
            ("on_no_answer", "proceed"),
            ("limit_extension", "unlimited"),
        ],
    )
    def test_bad_unattended_setting(
        self, field: str, value: str, config_root: Path, edit_yaml: Edit, catalogue: dict[str, Risk]
    ) -> None:
        edit_yaml(CLIENT, lambda d: d["unattended"].update({field: value}))
        assert f"unattended.{field}" in problems_of(config_root, catalogue)

    def test_working_hours_comma_list(
        self, config_root: Path, edit_yaml: Edit, catalogue: dict[str, Risk]
    ) -> None:
        edit_yaml(CLIENT, lambda d: d.update(working_hours="mon,wed-fri 09:00-17:30"))
        hours = load(config_root, catalogue).client.working_hours
        assert hours.days == frozenset({0, 2, 3, 4}) and hours.end == time(17, 30)

    def test_not_a_mapping(self, config_root: Path, catalogue: dict[str, Risk]) -> None:
        (config_root / CLIENT).write_text("- just\n- a list\n")
        assert "expected a mapping at the top level" in problems_of(config_root, catalogue)

    def test_invalid_yaml(self, config_root: Path, catalogue: dict[str, Risk]) -> None:
        (config_root / CLIENT).write_text("client: [unclosed\n")
        assert "not valid YAML" in problems_of(config_root, catalogue)
