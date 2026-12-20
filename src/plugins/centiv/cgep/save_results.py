import os
import json
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pyomo.environ as pyo
from pyomo.opt import SolverStatus, TerminationCondition
import logging

import plugins.centiv.cgep.fleet_capacity as fleet_capacity
import plugins.centiv.cgep.matrix_handover as matrix_handover
import plugins.centiv.cgep.min_local_gen as min_local_gen

LABELLED_SUFFIX = "_labelled"
"""Distinguishes these tables from the raw dump beside them: that writes
`<stem>.parquet` per Pyomo object, in the same folder and in a different shape.
Appended to the native file's name (extension stripped), so stripping it recovers
that name."""

LABELS_METADATA_KEY = b"centiv_labels"
"""Parquet metadata key holding the column labels as JSON. Its PRESENCE marks a
labelled table: the older all-string transcriptions are also .parquet, so the file
extension cannot tell the two apart."""


class ExportSettingsError(ValueError):
    """The export_* settings would leave results that are written nowhere."""


class SaveResults:
    def __init__(self, results_folder: str, export_excel: bool) -> None:
        self.__results_folder = results_folder
        self.__export_excel = export_excel

    def saveExcelOrParquet(
        self, table_to_write: pd.DataFrame, filename_stem: str, sheet_name: str = "Sheet1",
    ) -> None:
        """Write a table that CentIv writes in one file only: as <stem>.xlsx, or, when
        export_excel is False, as <stem>.parquet with the index as column 0. A repeated
        column name gets the ending pd.read_excel gives it: 0, 0.1, 0.2."""
        if self.__export_excel:
            with pd.ExcelWriter(os.path.join(self.__results_folder, f"{filename_stem}.xlsx"),
                                engine="xlsxwriter") as writer:
                table_to_write.to_excel(writer, sheet_name=sheet_name)
            return
        frame_with_index = table_to_write.reset_index()
        # parquet column names are strings; CentIv heads nodal and branch columns with integer ids
        column_names = pd.Series([str(column) for column in frame_with_index.columns])
        repeat_counts = column_names.groupby(column_names).cumcount()
        frame_with_index.columns = column_names.where(
            repeat_counts == 0, column_names + "." + repeat_counts.astype(str))
        frame_with_index.to_parquet(os.path.join(self.__results_folder, f"{filename_stem}.parquet"),
                                    index=False, compression="zstd")

    def saveLoadGenerationTimeseriesNames_Excel(self, ts, filename, sheet_name, row1, row2):
        df = pd.DataFrame(ts)
        df_row1 = pd.DataFrame(row1)
        df_row2 = pd.DataFrame(row2)
        df_concat = pd.concat([df_row1,df_row2,df])
        writer = pd.ExcelWriter(
            os.path.join(
                self.__results_folder,
                filename
            ),
            engine='xlsxwriter',
            #use zip64 writer method for large excel files
            engine_kwargs={'options': {'use_zip64': True}}
        )
        df_concat.to_excel(writer, sheet_name=sheet_name)
        writer.close()
    
    def saveLoadGenerationTimeseriesNamesPlus_Excel(self, ts, filename, sheet_name, row1, row2, row3):
        df = pd.DataFrame(ts)
        df_row1 = pd.DataFrame(row1)
        df_row2 = pd.DataFrame(row2)
        df_row3 = pd.DataFrame(row3)
        df_concat = pd.concat([df_row1,df_row2,df_row3,df])
        writer = pd.ExcelWriter(
            os.path.join(
                self.__results_folder,
                filename
            ),
            engine='xlsxwriter',
            #use zip64 writer method for large excel files
            engine_kwargs={'options': {'use_zip64': True}}
        )
        df_concat.to_excel(writer, sheet_name=sheet_name)
        writer.close()
        
    def saveLoadGenerationTimeseries_Excel(self, ts, filename, sheet_name):
        df = pd.DataFrame(ts)
        writer = pd.ExcelWriter(
            os.path.join(
                self.__results_folder,
                filename
            ),
            engine='xlsxwriter',
            #use zip64 writer method for large excel files
            engine_kwargs={'options': {'use_zip64': True}}
        )
        df.to_excel(writer, sheet_name=sheet_name)
        writer.close()

    def saveLoadGenerationTimeseriesNames_CSV(self, ts, filename, row1, row2):
        df = pd.DataFrame(ts)
        df_row1 = pd.DataFrame(row1)
        df_row2 = pd.DataFrame(row2)
        df_concat = pd.concat([df_row1,df_row2,df])
        df_concat.to_csv(
            os.path.join(
                self.__results_folder,
                filename
            ),
            header=True
        )
            
    def saveLoadGenerationTimeseries_CSV(self, ts, filename):
        df = pd.DataFrame(ts)
        df.to_csv(
            os.path.join(
                self.__results_folder,
                filename
            ),
            header=True
        )  
        
    def savePriceTimeseries(self, ts, filename):
        df = pd.DataFrame(ts)
        writer = pd.ExcelWriter(
            os.path.join(
                self.__results_folder,
                filename
            ),
            engine='xlsxwriter'
        )
        df.to_excel(writer, sheet_name='CHF_per_MWh')
        writer.close()
            
    def saveExportsImportsMultiple_Excel(self, df_list, sheet_list, file_name):
        writer = pd.ExcelWriter(
            os.path.join(
                self.__results_folder,
                file_name
            ),
            engine='xlsxwriter'
        )
        for dataframe, sheet in zip(df_list, sheet_list):
            dataframe.to_excel(writer, sheet_name=sheet, startrow=0 , startcol=0)
        writer.close()

    def savePlainFrame(self, frame: pd.DataFrame, parquet_filename: str,
                       unit: str | None = None) -> None:
        """Write one already-named frame as parquet: hour as column 0, then its own
        columns. Unlike saveLabelledTable there are no label rows to relocate -- these
        frames come from saveExportsImportsMultiple_Excel, which writes them as-is with
        their columns already named.
        """
        numeric_frame = frame.reset_index(names="hour")
        numeric_frame.columns = [str(c) for c in numeric_frame.columns]
        table = pa.Table.from_pandas(numeric_frame, preserve_index=False)
        metadata = {} if unit is None else {
            LABELS_METADATA_KEY: json.dumps({"unit": unit}).encode("utf-8")}
        pq.write_table(table.replace_schema_metadata(metadata),
                       os.path.join(self.__results_folder, parquet_filename),
                       compression="zstd")

    def saveLabelledTable(self, series_by_column: dict[int, list[float]],
                          filename: str, unit: str | None,
                          labels_by_name: dict[str, list[dict]],
                          write_columns_without_data: bool = True) -> None:
        """Write an hourly result table as `<filename without extension>_labelled.parquet`:
        the numbers as typed columns -- `hour` (int32) first so any reader can check
        it, then one float64 column per generator/bus/branch -- and the column labels
        as JSON under the `centiv_labels` metadata key (a parquet column has one
        type, so the xlsx's label rows cannot sit above the data). Labels match data
        columns BY KEY; an unlabelled data column raises. No series (e.g. no candidate
        battery once all are closed) writes no file.

        series_by_column: hourly values keyed by the model's integer object ids.
        unit: e.g. 'MWh'; None omits the key (absence = unknown, not a default).
        labels_by_name: label name ('country', ...) -> [{column id: value}]. The
            one-element list is how the xlsx writers take it (pandas turns a list
            of one dict into the single label row above the data); callers reuse
            those same objects here.
        write_columns_without_data: False drops the labelled columns with no series;
            True keeps them as NaN, matching the xlsx of the same data.
        """
        if not series_by_column:
            logging.info("%s: no series to write, so no labelled parquet.", filename)
            return
        hours = len(next(iter(series_by_column.values())))
        # Unwrap: every label set becomes a plain {column id: value} dict.
        label_map_by_name = {name: wrapped[0] for name, wrapped in labels_by_name.items()}

        # Column ids the label sets agree on; e.g. in perGen tables: generator ids [0, 1, ..., 1530].
        labelled_columns = _validatedLabelColumns(filename, label_map_by_name, series_by_column)

        columns = labelled_columns if write_columns_without_data else list(series_by_column)

        numeric_columns = {"hour": pa.array(range(hours), type=pa.int32())}
        for column in columns:
            values = (np.asarray(series_by_column[column], dtype=float)
                      if column in series_by_column else np.full(hours, np.nan))
            numeric_columns[str(column)] = pa.array(values)

        json_safe_labels = {name: [_labelValue(label_map[c]) for c in columns]
                            for name, label_map in label_map_by_name.items()}
        labels_metadata = {
            "hour_column": "hour",
            "labels": json_safe_labels,
            }
        if unit is not None:
            labels_metadata["unit"] = unit

        file_content = pa.table(numeric_columns).replace_schema_metadata(
            {LABELS_METADATA_KEY: json.dumps(labels_metadata).encode("utf-8")})
        filename_without_extension = os.path.splitext(filename)[0]
        pq.write_table(
            file_content,
            os.path.join(self.__results_folder, f"{filename_without_extension}{LABELLED_SUFFIX}.parquet"),
            compression="zstd",
        )


def _validatedLabelColumns(filename: str, label_map_by_name: dict,
                           series_by_column: dict) -> list[int]:
    """Raise unless every label set covers the same columns and no data column is
    unlabelled; return the column ids the label sets agree on. One set (arbitrarily
    the first) is the reference the others must match. Today's callers satisfy this
    by construction; the guard exists for future edits to the far-apart code that
    builds labels and data in create_scenario_fast."""
    reference_label_name = next(iter(label_map_by_name))            # e.g. 'country'
    reference_label_map = label_map_by_name[reference_label_name]   # {column id: value}
    for name, label_map in label_map_by_name.items():
        if list(label_map) != list(reference_label_map):
            raise ValueError(
                f"{filename}: labels {reference_label_name!r} and {name!r} cover different "
                f"columns ({len(reference_label_map)} vs {len(label_map)}). One of them does not "
                f"describe this table, and choosing either would mislabel it.")
    unlabelled = [c for c in series_by_column if c not in reference_label_map]
    if unlabelled:
        raise ValueError(
            f"{filename}: {len(unlabelled)} data column(s) have no label "
            f"(ids: {unlabelled}). The label source no longer covers the "
            f"data; labelling by position instead would mislabel every column "
            f"after the first gap.")
    return list(reference_label_map)


def _labelValue(value: object) -> str | int | float | bool | None:
    """One label value reduced to something json.dumps accepts.

    Labels are not all strings (BranchFlows carries a numeric rateA) and arrive as
    numpy scalars or NaN. NaN becomes None: a bare NaN token is not valid JSON.
    """
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return None
    if hasattr(value, "item"):        # numpy scalar -> python scalar
        return value.item()
    if isinstance(value, (str, int, float, bool)):
        return value
    return str(value)


def saveVarParDuals(model: pyo.ConcreteModel, results_folder: str, export_duals_all: bool = False):
    """
    Dump a solved Pyomo model's variables, parameters and selected constraint
    duals, zstd-compressed. Per variable/parameter one ``<name>.parquet``; per
    dual both ``<constraint>_dual.parquet`` and a ``<constraint>_dual.csv``
    companion, so previous post processing readers  keep working. Variables
    and parameters get no companion (as no previous post processing readers
    use them).

    Parameters
    ----------
    model : pyo.ConcreteModel
        The Pyomo model containing variables and parameters to be saved.
    results_folder : str
        The folder where the parquet files will be saved.
    export_duals_all : bool, default False
        If False, export duals only for the curated ``constraint_names_to_export``
        list. If True, export the dual of every active constraint instead (can be
        large). Variables and parameters are always dumped regardless.
    """
    # Parameters ----------------------------------------------------
    constraint_names_to_export = [  # List of constraints to export duals for
        "NodalConstraint", 
        "NodalConstraint_one_CH",
        "SoCHydroCon1",     # hydro *
        "SoCHydroDamCon",   # hydro *
        "SoCBattCandCon",   # battery ?
        "SoCCon",           # battery x
        "SoCBattCon",       # battery ?
        "SoCDSMCon",        # DSM x
        "SoCHydrogenCandCon",  # hydrogen x
        "SoCH2CandCon",        # hydrogen x
        "SoCHydroDayCon1",  # hydro *
        "EqualAnnualExportImportCon",  # cross-border lines *
        "EqualWinterExportImportCon",  # cross-border lines *
        "CO2Limit",  # CO2 emissions *
        "RESCon",  # Swiss RES target (CHF/MWh premium) *
        "HydroReserveCon",  # Swiss hydro reserve floor, see hydro_reserve.py

        # "storage_soc_limit",
        # "lineATClimit",
    ]   

    

    # Main code --------------------------------------------------------
    # create results folder if it does not exist
    if not os.path.exists(results_folder):
        os.makedirs(results_folder)
    # Extract variables---------------
    # create a list of all variables in the model
    var_list = [
        v
        for v in model.component_objects(
            ctype=pyo.Var, active=True, descend_into=True
        )
    ]

    # Extract Parameters---------------
    # create a list of all parameters in the model
    par_list = [
        v
        for v in model.component_objects(
            ctype=pyo.Param, active=True, descend_into=True
        )
    ]
    
    # merge var_list and par_list
    var_par_list = var_list + par_list
    
    # Export variables to CSV files ---------
    for variable in var_par_list:
        # extract data
        extracted_info = variable.extract_values()

        # if not empty, export file with data
        if extracted_info != {}:
            # convert to DataFrame
            result_values = pd.DataFrame(
                index=extracted_info.keys(), data=extracted_info.values()
            )

            result_values.columns = ["value"] + result_values.columns.tolist()[1:]

            # extract names of the domain sets
            idx_set = variable.index_set()
            if not hasattr(idx_set, '_implicit_subsets') or idx_set._implicit_subsets is None:
                header_list = [
                    idx_set.name if hasattr(idx_set, 'name') else str(variable.name) + '_index',
                ]
            else:
                header_list = [
                    variable.__dict__["_implicit_subsets"][domain_counter].name
                    for domain_counter in range(
                        len(variable.__dict__["_implicit_subsets"])
                    )
                ]

            # Convert DataFrame to include the set names as the first row
            result_values.index.names = header_list

            # Materialise the index (the domain-set names) as columns so the
            # parquet file is self-describing, then write zstd-compressed parquet.
            result_values.reset_index().to_parquet(
                os.path.join(results_folder, variable.name + ".parquet"),
                compression="zstd",
                index=False,
            )

        # export empty file
        else:
            pd.DataFrame(columns=["value"]).to_parquet(
                os.path.join(results_folder, variable.name + ".parquet"),
                compression="zstd",
                index=False,
            )

    # Export duals of selected constraints -----------
    # Keep only the constraints that are really active. By default only the curated
    # list; with export_duals_all, every active constraint (can be large).
    if export_duals_all:
        logging.warning(
            "export_duals_all=True: exporting the dual of EVERY active constraint. "
            "This can produce many large files (constraints indexed over "
            "units/nodes x timeperiods). Only the LP market re-solve yields valid duals."
        )
    constraint_list = [
        v
        for v in model.component_objects(
            ctype=pyo.Constraint, active=True, descend_into=True
        )
        if export_duals_all or v.name in constraint_names_to_export
    ]
    result_duals_dict = {}
    
    for constraint in constraint_list:
        # export dual values in an ScalarConstraint object
        data = {}
        counter = 0
        # logging.debug(constraint)
        try: 
            for index in constraint:
                if constraint.dim() == 0:
                    data[counter] = [constraint.name] + [
                        model.dual[constraint[index]]
                    ]  # NOTE: there will be so may constraints for limited energy plants, because every duration has its own constraint
                elif constraint.dim() != 1:
                    data[counter] = [i for i in index] + [model.dual[constraint[index]]]
                else:
                    data[counter] = [index] + [model.dual[constraint[index]]]
                counter = counter + 1
                # data
                # result_duals.loc[len(result_duals)] = [[i for i in index], model.dual[constraint[index]]]
            result_duals = pd.DataFrame.from_dict(data, orient="index")

            # extract names of the domain sets
            if constraint._implicit_subsets is None:
                header_list = [
                    constraint.name,
                ]
            else:
                header_list = [
                    constraint.__dict__["_implicit_subsets"][domain_counter].name
                    for domain_counter in range(
                        len(constraint.__dict__["_implicit_subsets"])
                    )
                ]

            # Convert DataFrame to include the set names as the first row
            result_duals.columns = header_list + ["value"]
            result_duals.to_parquet(
                os.path.join(results_folder, constraint.name + "_dual.parquet"),
                compression="zstd",
                index=False,
            )
            # Companion CSV: character for character the call master made before the
            # parquet switch, so an existing *_dual.csv reader gets the same bytes it
            # always got. Do NOT add float_format -- %.17g round-trips better but stops
            # reproducing that input, and the parquet beside it is already the exact
            # copy (CSV is ~0.5 ULP on 21% of values, as it has always been).
            # Every dual, both regimes: the curated set costs ~57 MB and ~3.5 s per
            # stage, ~90% NodalConstraint, cheaper than a skip-list's surprises.
            result_duals.to_csv(
                os.path.join(results_folder, constraint.name + "_dual.csv"),
                index=False,
            )

            result_duals_dict[constraint.name] = result_duals
        except:
            logging.debug(f"Error in exporting duals for {constraint.name}")
def saveMappingFiles(data_dict, results_folder: str):
    """
    Create mapping files for all model elements to help with post-processing analysis.
    
    Args:
        data_dict: Dictionary containing all data structures to create mappings for
        results_folder: Base folder where mappings subfolder will be created
    """
    mappings_folder = os.path.join(results_folder, "mappings")            
    # Create mappings subfolder
    os.makedirs(mappings_folder, exist_ok=True)
    
    # Define key attributes for each element type
    key_attributes = {
        'generators': ['Country', 'Technology', 'BusName', 'GenType', 'UnitType', 'GenName', 'FuelType', 'SubRegion'],
        'buses': ['Country', 'BusName', 'SubRegion'],
        'lines': ['FromCountry', 'ToCountry', 'LineName', 'FromBusName', 'ToBusName'],
        'transformers': ['FromCountry', 'ToCountry', 'TrafoName', 'FromBusName', 'ToBusName'],
        'loads_busnodes': ['Country', 'BusName', 'LoadType'],
        'emobilityloads_busnodes': ['Country', 'BusName', 'LoadType'],
        'heatpumploads_busnodes': ['Country', 'BusName', 'LoadType'],
        'H2loads_busnodes': ['Country', 'BusName', 'LoadType'],
        'gens_busnodes': ['Country', 'BusName', 'Technology', 'GenName'],
        'distivinj_busnodes': ['Country', 'BusName']
    }
    
    logging.debug("Creating mapping files...")
    
    for element_name, element_data in data_dict.items():
        if element_name in key_attributes and element_data:
            logging.debug(f"  Processing {element_name}...")
            _createElementMappings(element_data, element_name, key_attributes[element_name], mappings_folder)
    
    logging.info(f"Mapping files created in: {mappings_folder}")


def _createElementMappings(element_data, element_name, key_attributes, mappings_folder):
    """
    Create mapping files for a specific element type.
    
    Args:
        element_data: List of dictionaries containing element data
        element_name: Name of the element type (e.g., 'generators', 'buses')
        key_attributes: List of attribute names to create mappings for
        mappings_folder: Folder to save mapping files
    """
    
    # Create DataFrame from element data
    df = pd.DataFrame(element_data)
    # if some of the values look like integer but are float (like 140.0), turn them to integer
    df = df.applymap(lambda x: int(x) if isinstance(x, float) and x.is_integer() else x)
    
    if df.empty:
        logging.debug(f"    Warning: No data for {element_name}")
        return
    
    # Save complete data
    complete_file = os.path.join(mappings_folder, f"Data_{element_name}.csv")
    df.to_csv(complete_file, index=True)
    
    # Determine the ID column 
    id_col = 'ID'
    df_with_id = df.reset_index().rename(columns={'index': id_col})
    
    # Create forward and reverse mappings for each key attribute
    available_attrs = []
    for attr in key_attributes:
        if attr in df_with_id.columns:
            available_attrs.append(attr)
            # Forward mapping: ID -> Attribute
            forward_mapping = df_with_id[[id_col, attr]].dropna()
            if not forward_mapping.empty:
                forward_file = os.path.join(mappings_folder, f"Map_{element_name}_{attr.lower()}.csv")
                forward_mapping.to_csv(forward_file, index=False)
                
                # Reverse mapping: Attribute -> IDs
                reverse_mapping = _createReverseMapping(forward_mapping, id_col, attr)
                reverse_file = os.path.join(mappings_folder, f"Map_{attr.lower()}_{element_name}.csv")
                reverse_mapping.to_csv(reverse_file, index=False)
                
            else:
                logging.debug(f"    Warning: No valid data for attribute {attr} in {element_name}")
        else:
            logging.debug(f"    Warning: Attribute {attr} not found in {element_name}")
    
    if available_attrs:
        logging.debug(f"    Available attributes in {element_name}: {available_attrs}")
    else:
        logging.debug(f"    Warning: No requested attributes found in {element_name}")
        logging.debug(f"    Actual columns in {element_name}: {list(df.columns)[:10]}...")  # Show first 10 columns

def _createReverseMapping(mapping_df, id_col, value_col):
    """
    Create reverse mapping from attribute values to IDs.
    Each attribute value gets one row with multiple columns for each ID.
    
    Args:
        mapping_df: DataFrame with ID and value columns
        id_col: Name of the ID column
        value_col: Name of the value column
    
    Returns:
        DataFrame with one row per attribute value and separate columns for each ID
    """  
    # Group by value and get list of IDs for each
    grouped = mapping_df.groupby(value_col)[id_col].apply(list).reset_index()
    
    # Find the maximum number of IDs for any attribute value
    max_ids = grouped[id_col].apply(len).max()
    
    # Create result DataFrame
    result_data = []
    for _, row in grouped.iterrows():
        attribute_value = row[value_col]
        ids = row[id_col]
        
        # Create a row with the attribute value and all its IDs in separate columns
        row_data = {value_col: attribute_value}
        for i, id_val in enumerate(ids):
            row_data[f"{id_col}_{i+1}"] = id_val
        
        # Fill remaining columns with empty values if this attribute has fewer IDs
        for i in range(len(ids), max_ids):
            row_data[f"{id_col}_{i+1}"] = ""
        
        result_data.append(row_data)
    
    result_df = pd.DataFrame(result_data)
    
    return result_df

def saveSelectedStats(opt, duration_log_dict: dict[str, float], results_folder: str,
                      run_settings: dict[str, str | int | bool],
                      handover_report: matrix_handover.SolveReport | None) -> None:
    """
    Save selected statistics of the model, the run's own settings, and the duration log.

    `run_settings` is how a reader learns what this run did. It cannot be recovered
    from the results tree: CentIv_<year> holds whichever stage ran LAST, so its name
    identifies a folder and not a solve, and "did the operation re-solve run" cannot
    be inferred from the presence of a dual dump either - with export_raw_model_details
    off, the re-solve leaves no trace at all. So the run states it here.

    Parameters
    ----------
    opt : SystemState
        The SystemState instance containing the model and solver results.
    duration_log_dict : dict
        Dictionary containing the duration log of the model.
    results_folder : str
        The folder where the CSV files will be saved.
    run_settings : dict
        The run's own configuration - at minimum which stage wrote this folder.
    handover_report : matrix_handover.SolveReport or None
        Gurobi's figures of the last solve when it went through the matrix hand-over;
        None when it went through Pyomo, whose results are in opt.results.
    """
    model = opt.model
    results = opt.results
    if handover_report is not None:
        # matrix_handover.solve raises unless Gurobi ends optimal
        solve_stats = {
            "Termination_Condition": str(TerminationCondition.optimal),
            "Solver_Status": str(SolverStatus.ok),
            "Objective_Value": handover_report.objective_value,
            "solve_time": handover_report.runtime_s,
            "barrier_iterations": handover_report.barrier_iterations,
        }
    else:
        solve_stats = {
            "Termination_Condition": str(results.solver.termination_condition) if results else None,
            "Solver_Status": str(results.solver.status) if results else None,
            "Objective_Value": pyo.value(model.obj) if hasattr(model, 'obj') else None,
            "solve_time": results.solver.wallclock_time if results else None,
            "barrier_iterations": None,  # Pyomo's results hold no iteration count
        }

    selected_stats = dict(run_settings)
    selected_stats.update(solve_stats)
    selected_stats.update({
        "NO_Variables": len([v for v in model.component_data_objects(pyo.Var)]),
        "NO_Constraints": len([c for c in model.component_data_objects(pyo.Constraint)]),
    })

    # Merge the duration log with the selected statistics
    selected_stats.update(duration_log_dict)

    # Convert the statistics to a DataFrame
    stats_df = pd.DataFrame.from_dict(selected_stats, orient='index', columns=['Value'])

    # Save the DataFrame to a CSV file
    stats_df.to_csv(
        os.path.join(results_folder, "selected_stats.csv"),
        header=True
    )

def saveFleetCapacityDuals(rows: list[fleet_capacity.FleetDual],
                           results_folder: str,
                           export_parquet: bool = True) -> None:
    """Write fleet_capacity.collect_duals output as MaxFleetCapacityDual -- one row
    per fleet, MW with the dual in CHF/MW/yr. CSV always, parquet alongside when
    export_parquet is on. No rows means no fleet was configured; nothing is
    written, because an empty file would read as "configured but never bound"."""
    if not rows:
        return

    os.makedirs(results_folder, exist_ok=True)
    duals_frame = pd.DataFrame([row.as_row() for row in rows])
    duals_frame.to_csv(
        os.path.join(results_folder, "MaxFleetCapacityDual.csv"), index=False)

    if export_parquet:
        duals_table = pa.Table.from_pandas(duals_frame, preserve_index=False)
        metadata = {LABELS_METADATA_KEY: json.dumps(
            {"unit": "MW; dual in CHF/MW/yr"}).encode("utf-8")}
        pq.write_table(duals_table.replace_schema_metadata(metadata),
                       os.path.join(results_folder, "MaxFleetCapacityDual.parquet"),
                       compression="zstd")


def saveMinLocalGenDuals(rows: list[min_local_gen.FloorOutcome],
                         results_folder: str,
                         export_parquet: bool = True) -> None:
    """Write min_local_gen.collect_duals output as MinLocalGenerationDual -- the
    target, the potential that met it, headroom, the dual in CHF/MWh and the
    split by source. CSV always, parquet alongside when export_parquet is on.
    No rows means no floor was configured, so nothing is written."""
    if not rows:
        return

    os.makedirs(results_folder, exist_ok=True)
    duals_frame = pd.DataFrame([row.as_row() for row in rows])
    duals_frame.to_csv(
        os.path.join(results_folder, "MinLocalGenerationDual.csv"), index=False)

    if export_parquet:
        duals_table = pa.Table.from_pandas(duals_frame, preserve_index=False)
        metadata = {LABELS_METADATA_KEY: json.dumps(
            {"unit": "MWh; dual in CHF/MWh"}).encode("utf-8")}
        pq.write_table(duals_table.replace_schema_metadata(metadata),
                       os.path.join(results_folder, "MinLocalGenerationDual.parquet"),
                       compression="zstd")
