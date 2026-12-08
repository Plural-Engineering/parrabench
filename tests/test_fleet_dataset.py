import unittest

from fleet_dataset import HANDOFF_STRUCTURE, licence_allowed


class LicenceGateTest(unittest.TestCase):
    def test_only_allowlisted_licences_are_eligible(self):
        for allowed in ("MIT", "BSD-2-Clause", "BSD-3-Clause", "Apache-2.0", "ISC"):
            with self.subTest(licence=allowed):
                self.assertTrue(licence_allowed(allowed))
        for excluded in ("GPL-2.0-or-later", "AGPL-3.0-only", "Matplotlib", None, "unknown"):
            with self.subTest(licence=excluded):
                self.assertFalse(licence_allowed(excluded))

    def test_handoff_payload_fields_are_outside_structure_allowlist(self):
        payload_fields = {"rendered_prompt", "handoff_json", "checkpoint_json",
                          "summary_json", "metadata_json", "validation_json", "timings_json"}
        for table, fields in HANDOFF_STRUCTURE.items():
            with self.subTest(table=table):
                self.assertTrue(payload_fields.isdisjoint(fields))
