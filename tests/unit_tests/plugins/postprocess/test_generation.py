from unittest.mock import MagicMock, patch

from src.plugins.postprocess.legacy import Generation


class TestGetYearDic:

    def test_map_each_year_to_its_annual_targets_config_id(self) -> None:
        # Arrange
        connection = MagicMock()
        connection.cursor.return_value.fetchall.return_value = [(3, 2040), (5, 2050)]

        # Act
        with patch.object(Generation.pymysql, "connect", return_value=connection) as connect:
            year_to_config_id = Generation.get_year_dic("any_host", "any_db", "any_user", "any_password")

        # Assert
        connect.assert_called_once_with(
            host="any_host", database="any_db", user="any_user", password="any_password"
        )
        assert year_to_config_id == {2040: 3, 2050: 5}
