""" Here should be re-implemented the following logic taken from postProcess.m:

    disp('---------------- CentIv -----------------')
        try
             cd(workingDir);
            % Generate output files for CentiV results with Latex using Cascades results.
            disp("Executing Generation")
            command = ['python Generation.py'...
               sprintf(' --simuname=%s', simuName),   ...
                sprintf(' --DBname=%s', DBname) ];
            system(ACTIVATE_ENVIRONMENT + command);

            disp("Executing Curtailments...")
            command = ['python Curtailments.py'...
                sprintf(' --simuname=%s', simuName),   ...
                sprintf(' --DBname=%s', DBname)];
            system(ACTIVATE_ENVIRONMENT + command);

            disp("Executing Capacity...")
            command = ['python Capacity.py'...
                sprintf(' --simuname=%s', simuName),   ...
                sprintf(' --DBname=%s', DBname)];
            system(ACTIVATE_ENVIRONMENT + command);

            disp("Executing ElectricityPrice...")
            command = ['python ElectricityPrice.py'...
                sprintf(' --simuname=%s', simuName),   ...
                sprintf(' --DBname=%s', DBname)];
            system(ACTIVATE_ENVIRONMENT + command);

            disp("Executing Storage...")
            command = ['python Storage.py'...
                sprintf(' --simuname=%s', simuName),   ...
                sprintf(' --DBname=%s', DBname)];
            system(ACTIVATE_ENVIRONMENT + command);

            disp("Executing Revenue & Profit calculation")
            command = ['python revenue_profit.py'...
                sprintf(' --simuname=%s', simuName),   ...
                sprintf(' --DBname=%s', DBname)];
            system(ACTIVATE_ENVIRONMENT + command);

            disp("Executing System Cost script")
            command = ['python system_costs.py'...
                sprintf(' --simuname=%s', simuName),   ...
                sprintf(' --DBname=%s', DBname)];
            system(ACTIVATE_ENVIRONMENT + command);

            disp("Executing Emission calculation")
            command = ['python emissions.py'...
                sprintf(' --simuname=%s', simuName),   ...
                sprintf(' --DBname=%s', DBname)];
            system(ACTIVATE_ENVIRONMENT + command);

            disp("Executing Demand calculation")
            command = ['python demand.py'...
                sprintf(' --simuname=%s', simuName),   ...
                sprintf(' --DBname=%s', DBname)];
            system(ACTIVATE_ENVIRONMENT + command);

            disp("Executing Cross Country Flow script")
            command = ['python cross_country_flow.py'...
                sprintf(' --simuname=%s', simuName),   ...
                sprintf(' --DBname=%s', DBname)];
            system(ACTIVATE_ENVIRONMENT + command);

            disp("Executing Power Flow Map script")
            command = ['python power_flow_map.py'...
                sprintf(' --simuname=%s', simuName),   ...
                sprintf(' --DBname=%s', DBname)];
            system(ACTIVATE_ENVIRONMENT + command);

        catch
            disp("FAILED to process CentIv results.")
        end
"""
import logging
import os

from .legacy import Capacity as postprocess_capacity
from .legacy import cross_country_flow as postprocess_cross_country_flow
from .legacy import Curtailments as postprocess_curtailments
from .legacy import demand as postprocess_demand
from .legacy import ElectricityPrice as postprocess_electricity_price
from .legacy import emissions as postprocess_emissions
from .legacy import Generation as postprocess_generation
from .legacy import power_flow_map as postprocess_power_flow_map
from .legacy import revenue_profit as postprocess_revenue_profit
from .legacy import roi as postprocess_roi
from .legacy import Storage as postprocess_storage
from .legacy import system_costs as postprocess_system_costs
from .legacy import eu_postprocess as postprocess_eu

from .simulation_results import SimulationResults

class CentivPostprocess():

    def __init__(
        self,
        results_path: str,
        input_data_name: str,
        input_host: str,
        input_user: str,
        input_password: str,
        single_electric_node: bool,
        simulation_results: SimulationResults
    ):
        self.__results_path = results_path
        self.__input_data_name = input_data_name
        self.__input_host = input_host
        self.__input_user = input_user
        self.__input_password = input_password
        self.__single_electric_node = single_electric_node
        self.__simulation_results = simulation_results


    def run(self):
        logging.info("Start of CentIv postprocess")

        # The current directory should be the base nexus-e-framework folder.
        # We should get rid of this directory navigation in the future by
        # making the executed scripts usable with any path.
        current_directory = os.getcwd()
        os.chdir(self.__results_path)

        try:
            logging.info("Executing Demand calculation")
            postprocess_demand.main(
                database=self.__input_data_name,
                host=self.__input_host,
                user=self.__input_user,
                password=self.__input_password
            )
            logging.info("DONE")
            
            logging.info("Executing Generation...")
            postprocess_generation.main()
            logging.info("DONE")
            
            logging.info("Executing Curtailments...")
            postprocess_curtailments.main()
            logging.info("DONE")
            
            logging.info("Executing Capacity...")
            postprocess_capacity.main(
                database=self.__input_data_name,
                host=self.__input_host,
                user=self.__input_user,
                password=self.__input_password
            )
            logging.info("DONE")
                
            logging.info("Executing ElectricityPrice...")
            postprocess_electricity_price.main(
                single_electric_node=self.__single_electric_node,
            )
            logging.info("DONE")
            
            logging.info("Executing Storage...")
            postprocess_storage.main(
                database=self.__input_data_name,
                host=self.__input_host,
                user=self.__input_user,
                password=self.__input_password
            )
            logging.info("DONE")
            
            logging.info("Executing Revenue & Profit calculation")
            postprocess_revenue_profit.main(
                database=self.__input_data_name,
                host=self.__input_host,
                user=self.__input_user,
                password=self.__input_password
            )
            logging.info("DONE")
            
            # Optional: the ROI of new Swiss RES units is an extra output, so a failure here (e.g. a run
            # without RES candidates or with an unexpected file layout) must not stop the rest of the postprocess.
            logging.info("Executing ROI calculation")
            try:
                postprocess_roi.main()
                logging.info("DONE")
            except Exception:
                logging.exception("ROI calculation failed, continuing without it")

            logging.info("Executing System Cost script")
            postprocess_system_costs.main(
                database=self.__input_data_name,
                host=self.__input_host,
                user=self.__input_user,
                password=self.__input_password
            )
            logging.info("DONE")
            
            logging.info("Executing Emission calculation")
            postprocess_emissions.main(
                database=self.__input_data_name,
                host=self.__input_host,
                user=self.__input_user,
                password=self.__input_password
            )
            logging.info("DONE")
            
            logging.info("Executing Cross Country Flow script")
            postprocess_cross_country_flow.main(
                database=self.__input_data_name,
                host=self.__input_host,
                user=self.__input_user,
                password=self.__input_password
            )
            logging.info("DONE")
            
            logging.info("Executing Power Flow Map script")
            postprocess_power_flow_map.main(
                database=self.__input_data_name,
                host=self.__input_host,
                user=self.__input_user,
                password=self.__input_password
            )
            logging.info("DONE")

            logging.info("Executing EU postprocess")
            postprocess_eu.main(
                simulation_results=self.__simulation_results,
                database=self.__input_data_name,
                host=self.__input_host,
                user=self.__input_user,
                password=self.__input_password,
            )
            logging.info("DONE")

            logging.info("End of CentIv postprocess")

        finally:
            os.chdir(current_directory)
        