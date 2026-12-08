"""Tests of the BFE scheme definitions."""

from collections import Counter
import re

import pytest

from src.plugins.fix_installed_capacity.bfe_hydro_storage.bfe_schemes import (
    BFE_SCHEMES,
    BfeScheme,
    BfeStage,
)
from src.plugins.fix_installed_capacity.errors import CapacityDataError


class TestBfeScheme:
    def test_rejects_a_stage_unit_that_is_not_counted(self):
        # Arrange
        stage = BfeStage("any stage", 1.0, ("any_uncounted_unit",))

        # Act & Assert
        with pytest.raises(CapacityDataError, match=re.escape(
            "Scheme any scheme: stage units ['any_uncounted_unit'] are not in counted_gen_names."
        )):
            BfeScheme("any scheme", 1.0, ("any_counted_unit",), (stage,))


class TestBfeSchemes:
    def test_no_unit_counts_towards_two_schemes(self):
        """fix_installed_capacity rejects a file that selects one unit twice in a year."""
        # Arrange
        counted_gen_names = [
            gen_name for scheme in BFE_SCHEMES for gen_name in scheme.counted_gen_names
        ]

        # Act
        repeated = [name for name, count in Counter(counted_gen_names).items() if count > 1]

        # Assert
        assert repeated == []
