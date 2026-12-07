"""Tests for the technology registry: keys, aliases, labels and prices."""

import dataclasses
import logging
import re
from pathlib import Path

import pandas as pd
import pytest

from src.plugins.pv_climatedata_processor import climate_data_processor as processor
from src.plugins.pv_climatedata_processor import technologies

from ..conftest import no_default

COST_TABLE = Path(processor.__file__).parent / "configuration_data" / "pv_investment_costs.csv"


@pytest.fixture
def synthetic_registry(monkeypatch: pytest.MonkeyPatch) -> None:
    """Replace the shipped registry by one technology, `synthetic`, alias `any-alias`."""
    monkeypatch.setattr(
        technologies, "TECHNOLOGIES", {"synthetic": no_default(aliases=("any-alias",))}
    )


class TestTheTechnologyRegistry:
    def test_a_profile_cannot_be_changed_once_registered(self) -> None:
        """Every run in the process shares the registry's one instance."""
        # Arrange
        sut = technologies.TECHNOLOGIES["rooftop"]

        # Act & Assert
        with pytest.raises(AttributeError):
            sut.default_historic_reference = "somewhere_else.nc"

    @pytest.mark.parametrize(
        ("technologies_value", "expected_error", "message"),
        [
            ([], ValueError, "technologies must name at least one technology"),
            # A bare string would be iterated letter by letter.
            ("rooftop", TypeError, "technologies must be a list, got 'rooftop'"),
            (["rooftop", "Rooftop"], ValueError, "technologies names ['rooftop'] more than once"),
            (["rooftop", "rooftop"], ValueError, "technologies names ['rooftop'] more than once"),
        ],
    )
    def test_an_invalid_technologies_list_is_refused(
        self, technologies_value, expected_error: type[Exception], message: str
    ) -> None:
        # Act & Assert
        with pytest.raises(expected_error, match=re.escape(message)):
            processor.Config(technologies=technologies_value)

    def test_an_unknown_technology_is_refused(self, synthetic_registry: None) -> None:
        # Act & Assert
        with pytest.raises(
            ValueError,
            match=re.escape(
                "Unknown technology 'any_unknown_technology'; accepted: any-alias, synthetic"
            ),
        ):
            processor.Config(technologies=["any_unknown_technology"])

    @pytest.mark.parametrize(
        ("references", "expected_error", "message"),
        [
            (
                ["rooftop.nc"],
                TypeError,
                "path_technology_references must map a technology to a file, got ['rooftop.nc']",
            ),
            (
                {"rooftop": ""},
                ValueError,
                "path_technology_references gives no file for ['rooftop']; leave a "
                "technology out to use its default historic reference",
            ),
            (
                {"rooftop": "   "},
                ValueError,
                "path_technology_references gives no file for ['rooftop']; leave a "
                "technology out to use its default historic reference",
            ),
        ],
    )
    def test_an_invalid_reference_mapping_is_refused(
        self, references, expected_error: type[Exception], message: str
    ) -> None:
        # Act & Assert
        with pytest.raises(expected_error, match=re.escape(message)):
            processor.Config(path_technology_references=references)


class TestTechnologyLabels:
    """Other people's names for a technology, read into the registry's key."""

    @pytest.mark.parametrize(
        ("label", "key"),
        [
            ("rooftop", "rooftop"),
            ("Rooftop", "rooftop"),
            ("ROOFTOP", "rooftop"),
            ("Rooftop PV", "rooftop"),
            ("rooftop_pv", "rooftop"),
            ("PV-roof", "rooftop"),
            (" roof ", "rooftop"),
            ("(Rooftop)", "rooftop"),
            ("openfield", "openfield"),
            ("Open Field", "openfield"),
            ("open_field", "openfield"),
            ("PV-open", "openfield"),
            ("agri", "agri"),
            ("Agri PV", "agri"),
            ("AgriPV", "agri"),
            ("agri_pv", "agri"),
            ("PV-agri", "agri"),
            ("alpine", "alpine"),
            ("Alpine PV", "alpine"),
            ("alpine_pv", "alpine"),
            ("PV-alpine", "alpine"),
        ],
    )
    def test_every_accepted_spelling_selects_its_technology(self, label: str, key: str) -> None:
        # Act
        result = technologies.get_technology_key(label)

        # Assert
        assert result == key

    def test_a_run_names_each_technology_by_its_key(self) -> None:
        """Config stores the key, so every output uses the one spelling."""
        # Act
        sut = processor.Config(technologies=["Rooftop PV", "Open Field"])

        # Assert
        assert sut.technologies == ["rooftop", "openfield"]

    @pytest.mark.parametrize("label", ["rooftop", "Rooftop PV"])
    def test_a_reference_may_be_declared_under_any_spelling(
        self, tmp_path: Path, label: str
    ) -> None:
        # Arrange
        reference = tmp_path / "anything.nc"
        reference.touch()

        # Act
        sut = processor.Config(path_technology_references={label: str(reference)})

        # Assert
        assert sut.path_technology_references == {"rooftop": str(reference)}

    def test_two_spellings_of_one_reference_are_refused(self, tmp_path: Path) -> None:
        # Arrange
        reference = tmp_path / "anything.nc"
        reference.touch()

        # Act & Assert
        with pytest.raises(
            ValueError,
            match=re.escape("path_technology_references names 'rooftop' twice, once as 'PV-roof'"),
        ):
            processor.Config(
                path_technology_references={
                    "rooftop": str(reference), "PV-roof": str(reference),
                }
            )

    @pytest.mark.parametrize(
        "label",
        [
            "any_unknown_label",
            # Normalised, not fuzzy: a near miss is still a miss.
            "synthetics",
        ],
    )
    def test_an_unknown_label_lists_every_accepted_spelling(
        self, synthetic_registry: None, label: str
    ) -> None:
        # Act & Assert
        with pytest.raises(
            ValueError,
            match=re.escape(f"Unknown technology {label!r}; accepted: any-alias, synthetic"),
        ):
            technologies.get_technology_key(label)

    def test_a_non_canonical_spelling_is_logged_with_its_key(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        # Act
        with caplog.at_level(logging.INFO, logger=technologies.logger.name):
            technologies.get_technology_key("Rooftop PV")

        # Assert
        assert "'Rooftop PV' read as 'rooftop'" in caplog.text

    def test_a_spelling_naming_two_technologies_is_refused(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Otherwise the playlist's meaning would depend on registry order."""
        # Arrange
        monkeypatch.setitem(
            technologies.TECHNOLOGIES, "facade",
            dataclasses.replace(
                technologies.TECHNOLOGIES["rooftop"], key="facade", aliases=("Roof",)
            ),
        )

        # Act & Assert
        with pytest.raises(
            ValueError, match=re.escape("'Roof' would name both 'rooftop' and 'facade'")
        ):
            technologies._get_technology_labels()

    def test_a_key_not_in_normal_form_is_refused(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """It could never be typed back: every label is normalised first."""
        # Arrange
        monkeypatch.setitem(
            technologies.TECHNOLOGIES, "Agri PV",
            dataclasses.replace(
                technologies.TECHNOLOGIES["rooftop"], key="Agri PV", aliases=()
            ),
        )

        # Act & Assert
        with pytest.raises(
            ValueError,
            match=re.escape("technology key 'Agri PV' is not in normal form; register it as 'agri-pv'"),
        ):
            technologies._get_technology_labels()

    def test_a_reference_for_a_registered_technology_not_run_is_refused(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        # Arrange
        monkeypatch.setitem(technologies.TECHNOLOGIES, "synthetic", no_default())
        reference = tmp_path / "synthetic.nc"
        reference.touch()

        # Act & Assert
        with pytest.raises(
            ValueError,
            match=re.escape(
                "path_technology_references names ['synthetic'], which this run "
                "neither processes nor reads; technologies is ['rooftop']"
            ),
        ):
            processor.Config(path_technology_references={"synthetic": str(reference)})


class TestEachTechnologyIsPricedByItsOwnRows:
    @pytest.mark.parametrize(
        ("key", "installation_class", "row"),
        [
            ("rooftop", "1-10kW", "1-10kW"),
            ("openfield", "open", "PV_Openfield"),
            ("alpine", "alpine", "PV-alpine"),
            ("agri", "T1", "PV-agri-T1"),
            ("agri", "T2", "PV-agri-T2"),
            ("agri", "T3", "PV-agri-T3"),
            ("agri", "T4", "PV-agri-T4"),
        ],
    )
    def test_each_class_is_priced_by_a_row_of_the_committed_table(
        self, key: str, installation_class: str, row: str
    ) -> None:
        # Arrange
        priced_rows = set(pd.read_csv(COST_TABLE)["PV_Size_Class"])

        # Act
        result = technologies.TECHNOLOGIES[key].get_cost_key(installation_class)

        # Assert
        assert result == row
        assert result in priced_rows

    @pytest.mark.parametrize(
        ("key", "message"),
        [
            ("openfield", "open-field has one class, 'open'; got 'any_unknown_class'"),
            ("alpine", "alpine has one class, 'alpine'; got 'any_unknown_class'"),
            (
                "agri",
                "agri's classes are its types ['T1', 'T2', 'T3', 'T4']; got 'any_unknown_class'",
            ),
        ],
    )
    def test_a_class_that_is_not_the_technologys_is_refused(self, key: str, message: str) -> None:
        # Act & Assert
        with pytest.raises(ValueError, match=re.escape(message)):
            technologies.TECHNOLOGIES[key].get_cost_key("any_unknown_class")
