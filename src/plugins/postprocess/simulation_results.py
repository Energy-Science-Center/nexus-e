import os
import logging
import shutil

import pandas as pd

class SimulationResults():

    def __init__(self, results_path: str):
        # Absolute, so the paths stay valid after CentivPostprocess changes the current directory.
        self.__path = os.path.abspath(results_path)
        self.__postprocess_output_folder = os.path.join(
            self.__path,
            "postprocess"
        )

    @property
    def path(self):
        return self.__path

    @property
    def postprocess_path(self):
        return self.__postprocess_output_folder

    def get_metadata(
        self,
        scenario_description: str = "",
    ) -> pd.DataFrame:
        """
            Metadata fields: 
            - simulation_submission_time (Temporarily removed because this
                info is unknown if Nexus-e is executed locally)
            - reference_year (placeholder)
            - simulated_years
            - scenario_name
            - scenario_short_name
            Some fields are just placeholders, where we need to fill it up manually.
        """
        simulated_years = self.get_simulated_years()
        output = pd.DataFrame.from_dict(
            {
                # "simulation_submission_time": submission_time,
                "reference_year": "2015", # could be left empty
                "simulated_years": ",".join(map(str, simulated_years)),
                "scenario_description": scenario_description,
                # scenario_short_name doesn't seem to be used but must exist
                # TODO:
                # actually, it's the name displayed in the webviewer interface,
                # it would be nice to add it again, as a plugin parameter
                "scenario_short_name": ""
            },
            orient='index',
            columns=["info"]
        )
        output.index.name = "name"
        return output

    def get_simulated_years(self) -> list[int]:
        if not os.path.isdir(self.__path):
            return []
        results_folders = [
            element 
            for element in os.listdir(self.__path)
            if os.path.isdir(
                os.path.join(self.__path, element)
            )
        ]
        simulated_years = [
            int(yearly_result_folder)
            for yearly_result_folder in [
                result_folder.split("_")[-1]
                for result_folder in results_folders
            ]
            if yearly_result_folder.isdigit()
        ]
        unique_simulated_years = list(set(simulated_years))
        unique_simulated_years.sort()
        return unique_simulated_years

    def get_postprocess_output_folder(self, subfolder: str = "") -> str:
        return os.path.join(self.postprocess_path, subfolder)

    def write_csv_in_postprocess(
        self,
        data_to_write: pd.DataFrame,
        file_name: str,
        subfolder: str = "",
        index: bool = True
    ) -> None:
        output_folder = self.get_postprocess_output_folder(subfolder)
        os.makedirs(output_folder, exist_ok=True)
        output_path = os.path.join(output_folder, file_name)
        data_to_write.to_csv(output_path, index=index)
        logging.info(f"Writing file {output_path}")

    def create_postprocess_folder(self) -> None:
        os.makedirs(self.__postprocess_output_folder, exist_ok=True)

    def copy_plot_config(self, plot_config_file_path: str) -> None:
        self.create_postprocess_folder()
        shutil.copyfile(
            src=plot_config_file_path,
            dst=os.path.join(
                self.__postprocess_output_folder,
                os.path.basename(plot_config_file_path)
            )
        )