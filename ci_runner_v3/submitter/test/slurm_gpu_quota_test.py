"""Test the Slurm configuration and account quota checks."""

import unittest

from slurm_gpu_quota import (
    Quota_AssociationArgs, Quota_ConfigArgs, Quota_VerifyAssociation, Quota_VerifyConfig,
)


CONFIG = """Configuration data as of today
ClusterName             = example
AccountingStorageEnforce = associations,limits
AccountingStorageType   = accounting_storage/slurmdbd
AccountingStorageTRES   = cpu,gres/gpu,gres/gpu:example-gpu
"""


class Quota_VerifyTest(unittest.TestCase):
    def test_quota_config_requires_native_limit_enforcement(self):
        self.assertEqual(Quota_ConfigArgs(), ("scontrol", "show", "config"))
        self.assertEqual(Quota_VerifyConfig(CONFIG), "example")
        self.assertEqual(Quota_VerifyConfig(CONFIG.replace("associations,limits", "safe")), "example")
        for configuration in (
            CONFIG.replace("associations,limits", "associations,qos"),
            CONFIG.replace("accounting_storage/slurmdbd", "accounting_storage/none"),
            CONFIG.replace("ClusterName", "Unknown"),
        ):
            with self.assertRaisesRegex(ValueError, "requires SlurmDBD"):
                Quota_VerifyConfig(configuration)

    def test_quota_requires_live_tracking_for_untyped_and_each_typed_gres(self):
        self.assertEqual(Quota_VerifyConfig(CONFIG, models={"Example-GPU": 3}), "example")
        with self.assertRaisesRegex(ValueError, "does not track the required GPU types"):
            Quota_VerifyConfig(CONFIG, models={"other-gpu": 1})
        with self.assertRaisesRegex(ValueError, "does not track the required GPU types"):
            Quota_VerifyConfig(CONFIG.replace("gres/gpu,", ""), models={"example-gpu": 3})

    def test_account_limits_include_total_and_each_model(self):
        arguments = Quota_AssociationArgs("compute-example", "example")
        self.assertEqual(arguments[0], "sacctmgr")
        self.assertIn("cluster=example", arguments)
        self.assertIn("account=compute-example", arguments)
        models = {"Example-GPU": 3, "other-gpu": 1}
        Quota_VerifyAssociation(
            "compute-example|||cpu=80,gres/gpu:other-gpu=1,gres/gpu=3,gres/gpu:example-gpu=3\n"
            "compute-example|runner||\n", "compute-example", 3, models,
        )
        for tres in (
            "gres/gpu=4,gres/gpu:example-gpu=3,gres/gpu:other-gpu=1",
            "gres/gpu=3,gres/gpu:example-gpu=3",
            "gres/gpu=3,gres/gpu:example-gpu=2,gres/gpu:other-gpu=1",
            "gres/gpu=3,gres/gpu:example-gpu=3,gres/gpu:other-gpu=1,gres/gpu:extra-type=1",
        ):
            with self.subTest(tres=tres), self.assertRaisesRegex(ValueError, "do not match"):
                Quota_VerifyAssociation("compute-example|||" + tres, "compute-example", 3, models)

    def test_user_or_partition_association_does_not_prove_an_account_limit(self):
        for output in ("compute-example|runner||gres/gpu=1", "compute-example||cpu|gres/gpu=1"):
            with self.subTest(output=output), self.assertRaisesRegex(ValueError, "requires one account-level association"):
                Quota_VerifyAssociation(output, "compute-example", 1, {})

    def test_malformed_or_duplicate_tres_cannot_authorize_submission(self):
        for output in ("compute-example|||gres/gpu=3,gres/gpu=3", "compute-example|||gres/gpu=3+"):
            with self.subTest(output=output), self.assertRaisesRegex(ValueError, "response is malformed"):
                Quota_VerifyAssociation(output, "compute-example", 3, {})


if __name__ == "__main__":
    unittest.main()
