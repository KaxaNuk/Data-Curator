"""
KaxaNuk Data Curator: Request, combine and save financial data from different provider web services.

Requires an entry script that injects the required dependencies
cf. __main__.py on the GitHub repository root

Functions
---------
main:
    Receives injected dependencies and runs the system
"""

import inspect
import logging
import os
import traceback
import types

from kaxanuk.data_curator.data_blocks.base_data_block import BaseDataBlock
from kaxanuk.data_curator.entities import (
    BaseDataEntity,
    Configuration,
)
from kaxanuk.data_curator.exceptions import (
    ApiEndpointError,
    ColumnBuilderCalculationError,
    ColumnBuilderCircularDependenciesError,
    ColumnBuilderClockError,
    ColumnBuilderCustomFunctionNotFoundError,
    ColumnBuilderMasterClockRowsError,
    ColumnBuilderUnavailableEntityFieldError,
    DataBlockRowEntityErrorGroup,
    DataProviderApiError,
    DataProviderPaymentError,
    EntityProcessingError,
    IdentifierDataRetrievalError,
    InjectedDependencyError,
    PassedArgumentError,
)
from kaxanuk.data_curator.data_providers import DataProviderInterface
from kaxanuk.data_curator.features import calculations
from kaxanuk.data_curator.modules.error_note import ErrorNote
from kaxanuk.data_curator.output_handlers import OutputHandlerInterface
from kaxanuk.data_curator.services.column_builder import ColumnBuilder


def main(
    *,  # Force user to call function with keyword arguments
    configuration: Configuration,
    data_block_providers: dict[type[BaseDataBlock], DataProviderInterface],
    output_handlers: list[OutputHandlerInterface],
    custom_calculation_modules: list[types.ModuleType]|None = None,
    logger_level: int = logging.WARNING,
    logger_format: str = "[%(levelname)s] %(message)s",
    logger_file: str | os.PathLike | None = None,
    master_clock_data_block: type[BaseDataBlock] | None = None,
) -> None:
    """
    Run the data curator system.

    Parameters
    ----------
    configuration
        Assembled Configuration entity containing the user's selected configurations
    data_block_providers
        Map of each data block class to the data provider object instance that will supply its data.
        The same data provider can be assigned to any number of data blocks. Any custom data block shadows
        each built-in data block sharing its prefixes, replacing it for the whole run.
    output_handlers
        Objects that will handle the columnar data output, will be run one by one per each main_identifier
    custom_calculation_modules
        List of modules containing custom column calculation functions. Modules will be searched in order,
        with the function taken from the first module that declares it. If not found, the function will be
        searched in kaxanuk.data_curator.features.calculations
    logger_level
        All logs of priority logger_level or higher will be printed to stderr
    logger_format
        The format for the logger messages. will be injected to logging.basicConfig()
    logger_file
        An optional logger file to write the logging messages to. Accepts the same argument types as `os.fspath`
    master_clock_data_block
        The data block whose dates all the other data blocks' rows will be synced against, and which must be one
        of the data_block_providers keys. Defaults to the built-in market daily data block, or to the custom data
        block that shadowed it. The identifiers for which it has no rows, or any row without usable data, get skipped.

    Returns
    -------
    None
    """
    if not isinstance(configuration, Configuration):
        msg = "Incorrect Configuration passed to main"

        raise InjectedDependencyError(msg)

    if not _is_valid_log_level(logger_level):
        msg = "Incorrect logger_level passed to main"

        raise PassedArgumentError(msg)

    logging.basicConfig(
        format=logger_format,
        level=logger_level,
        filename=logger_file
    )

    if not isinstance(data_block_providers, dict):
        msg = " ".join([
            "The data_block_providers passed to main is not a dict of data block classes to data providers:",
            repr(data_block_providers),
        ])

        raise PassedArgumentError(msg)

    if len(data_block_providers) < 1:
        msg = "The data_block_providers passed to main is empty, so there's no data to process"

        raise PassedArgumentError(msg)

    invalid_data_block_names = []
    for data_block in data_block_providers:
        if (
            inspect.isclass(data_block)
            and issubclass(data_block, BaseDataBlock)
        ):
            continue

        if inspect.isclass(data_block):
            invalid_data_block_names.append(data_block.__name__)
        else:
            invalid_data_block_names.append(
                repr(data_block)
            )

    if len(invalid_data_block_names) > 0:
        msg = " ".join([
            "The following data_block_providers keys passed to main are not data block classes:",
            ", ".join(invalid_data_block_names),
        ])

        raise PassedArgumentError(msg)

    if master_clock_data_block is not None:
        if (
            not inspect.isclass(master_clock_data_block)
            or not issubclass(master_clock_data_block, BaseDataBlock)
        ):
            msg = " ".join([
                "The master_clock_data_block passed to main is not a data block class:",
                repr(master_clock_data_block),
            ])

            raise PassedArgumentError(msg)

        if master_clock_data_block not in data_block_providers:
            passed_data_block_names = ", ".join(
                passed_data_block.__name__
                for passed_data_block in data_block_providers
            )
            msg = " ".join([
                f"The master_clock_data_block passed to main, {master_clock_data_block.__name__}, needs a data",
                "provider assigned to it in data_block_providers, which only has these data blocks:",
                passed_data_block_names,
            ])

            raise PassedArgumentError(msg)

    invalid_provider_descriptions = []
    for (data_block, data_provider) in data_block_providers.items():
        if isinstance(data_provider, DataProviderInterface):
            continue

        invalid_provider_descriptions.append(
            f"{data_block.__name__}: {type(data_provider).__name__}"
        )

    if len(invalid_provider_descriptions) > 0:
        msg = " ".join([
            "The following data_block_providers data providers passed to main",
            "don't implement DataProviderInterface:",
            ", ".join(invalid_provider_descriptions),
        ])

        raise InjectedDependencyError(msg)

    unsupplied_data_block_descriptions = []
    for (data_block, data_provider) in data_block_providers.items():
        if data_block in data_provider.get_data_block_endpoint_tag_map():
            continue

        unsupplied_data_block_descriptions.append(
            f"{data_block.__name__}: {type(data_provider).__name__}"
        )

    if len(unsupplied_data_block_descriptions) > 0:
        msg = " ".join([
            "The following data_block_providers data blocks passed to main can't be supplied by the data",
            "providers they were assigned to:",
            ", ".join(unsupplied_data_block_descriptions),
        ])

        raise PassedArgumentError(msg)

    if (
        len(output_handlers) < 1
        or not all(
            isinstance(output_handler, OutputHandlerInterface)
            for output_handler in output_handlers
        )
    ):
        msg = "One or more output handlers passed to main don't implement OutputHandlerInterface"

        raise InjectedDependencyError(msg)

    if custom_calculation_modules is None:
        custom_calculation_modules = []

    calculation_modules = [
        *custom_calculation_modules,
        calculations
    ]

    # @todo: make async using asyncio
    try:
        ColumnBuilder.initialize_data_blocks(
            calculation_modules=calculation_modules,
            configuration=configuration,
            data_blocks=list(data_block_providers.keys()),
            master_clock_data_block=master_clock_data_block,
        )

        # a data provider assigned to several data blocks only needs to be initialized once
        unique_data_providers = set(data_block_providers.values())
        for data_provider in unique_data_providers:
            data_provider.initialize(configuration=configuration)

        for main_identifier in configuration.identifiers:
            logging.getLogger(__name__).info(
                "Loading data for: %s",
                main_identifier
            )
            try:
                # keyed by their data blocks, as several data blocks can share the same main entity
                data_block_entities: dict[type[BaseDataBlock], BaseDataEntity] = {}
                for (data_block, data_provider) in data_block_providers.items():
                    retrieval_note = " ".join([
                        f"while retrieving the {data_block.__name__} data of {main_identifier}",
                        f"from the {type(data_provider).__name__} data provider",
                    ])
                    # The note is for the errors stopping the run, as the logs of the handled ones below already
                    # name the identifier, and their messages the data
                    with ErrorNote(retrieval_note):
                        data_block_entities[data_block] = data_provider.get_data_block_data(
                            main_identifier=main_identifier,
                            data_block=data_block,
                            configuration=configuration,
                        )
            except IdentifierDataRetrievalError as error:
                msg = "\n  ".join([
                    f"{main_identifier} skipping output as it presented the following error during data retrieval:",
                    str(error)
                ])
                logging.getLogger(__name__).error(msg)

                continue
            except EntityProcessingError as error:
                error_messages = _get_nested_exception_messages(error)
                msg = "\n  ".join([
                    f"{main_identifier} skipping output as it presented the following error during data assembly:",
                    ": ".join(error_messages)
                ])
                logging.getLogger(__name__).error(msg)

                continue
            except DataProviderPaymentError as error:
                msg = "\n  ".join([
                    f"{main_identifier} skipping output as it presented the following data provider error:",
                    str(error)
                ])
                logging.getLogger(__name__).error(msg)

                continue
            except DataBlockRowEntityErrorGroup as error_group:
                msg = "\n  ".join([
                    f"{main_identifier} skipping output as it presented the following errors during data assembly:",
                    str(error_group),
                    *[
                        str(error)
                        for error in error_group.exceptions
                    ]
                ])
                logging.getLogger(__name__).error(msg)

                continue

            # Only the errors left unhandled get the note, as the handled ones already name the identifier
            with ErrorNote(f"while building the columns of {main_identifier}"):
                # The clock and calculation errors stop the run, as they need fixing in the data provider or the
                # calculation raising them, unlike the master clock rows without usable data, already logged by their
                # data provider, which only cost their own identifier
                try:
                    column_builder = ColumnBuilder(
                        data_block_entities=data_block_entities,
                    )
                    output_columns = column_builder.process_columns(configuration.columns)
                except ColumnBuilderClockError as error:
                    data_provider = data_block_providers[error.data_block]
                    msg = "\n  ".join([
                        " ".join([
                            f"{main_identifier} {error.data_block.__name__} data from the",
                            f"{type(data_provider).__name__} data provider can't be synced to the master clock,",
                            "which the data provider needs to handle. Stopping the run:",
                        ]),
                        str(error),
                    ])
                    logging.getLogger(__name__).critical(msg)

                    return
                except ColumnBuilderMasterClockRowsError as error:
                    msg = "\n  ".join([
                        f"{main_identifier} skipping output as its master clock data presented the following error:",
                        str(error),
                    ])
                    logging.getLogger(__name__).error(msg)

                    continue
                except ColumnBuilderCalculationError as error:
                    msg = _format_calculation_error_message(
                        error,
                        custom_calculation_modules=custom_calculation_modules,
                        main_identifier=main_identifier,
                    )
                    logging.getLogger(__name__).critical(msg)

                    return

            for output_handler in output_handlers:
                output_note = " ".join([
                    f"while outputting the columns of {main_identifier}",
                    f"through the {type(output_handler).__name__} output handler",
                ])
                with ErrorNote(output_note):
                    output_handler.output_data(
                        main_identifier=main_identifier,
                        columns=output_columns
                    )

            logging.getLogger(__name__).info(
                "Output processed for: %s",
                main_identifier
            )
    except (
        ApiEndpointError,
        ColumnBuilderCircularDependenciesError,
        ColumnBuilderCustomFunctionNotFoundError,
        ColumnBuilderUnavailableEntityFieldError,
        # a provider's request that still fails after its retries, or that retrying can't fix, like a rejected key
        DataProviderApiError,
    ) as error:
        logging.getLogger(__name__).critical(
            ErrorNote.format_exception(error)
        )
    else:
        logging.getLogger(__name__).info("Finished processing data!")


def _format_calculation_error_message(
    error: ColumnBuilderCalculationError,
    *,
    custom_calculation_modules: list[types.ModuleType],
    main_identifier: str,
) -> str:
    """
    Format the message reporting a failed calculation, telling the custom calculations from the built-in ones.

    When the calculation raised an error of its own, its traceback starts from the calculation function, leaving out
    the frames of the Data Curator calling it, so it doesn't look like an error of the Data Curator itself.

    Parameters
    ----------
    error
        The error reporting the failed calculation, chained from the calculation's own error if it raised one
    custom_calculation_modules
        The modules with the custom calculation functions passed to main
    main_identifier
        The identifier whose columns were being calculated

    Returns
    -------
    The message reporting the failed calculation
    """
    calculation_module = error.calculation_module
    is_custom_calculation = any(
        calculation_module is custom_calculation_module
        for custom_calculation_module in custom_calculation_modules
    )
    calculation_kind = (
        "Custom calculation"
        if is_custom_calculation
        else "Built-in calculation"
    )
    calculation_location = getattr(
        calculation_module,
        '__file__',
        calculation_module.__name__,
    )
    header = " ".join([
        f"{calculation_kind} {error.column} in {calculation_location}",
        f"failed for {main_identifier}, stopping the run:",
    ])
    calculation_error = error.__cause__
    if calculation_error is None:

        return "\n  ".join([
            header,
            str(error),
        ])

    # The traceback's first frame is the Data Curator's call to the calculation function
    calculation_traceback = (
        calculation_error.__traceback__.tb_next
        if calculation_error.__traceback__ is not None
        else None
    )
    formatted_calculation_error = traceback.format_exception(
        type(calculation_error),
        calculation_error,
        calculation_traceback,
    )

    return "\n".join([
        header,
        "".join(formatted_calculation_error).rstrip(),
    ])


def _get_nested_exception_messages(
    nested_exception: Exception
) -> list[str]:
    """
    Unravels the nested exception, and creates a flat list of all the nested exception messages.

    Parameters
    ----------
    nested_exception
        A nested exception

    Returns
    -------
    The nested exception messages in a flat list
    """
    messages = []
    remaining_exception: Exception | BaseException | None = nested_exception
    while remaining_exception:
        messages.append(
            str(remaining_exception)
        )
        remaining_exception = remaining_exception.__cause__

    return messages


def _is_valid_log_level(level: int) -> bool:
    """
    Check if the received log level is valid.

    Parameters
    ----------
    level
        The level to check

    Returns
    -------
    Whether the received log level is valid
    """
    level_name = logging.getLevelName(level)

    return not level_name.startswith('Level ')
