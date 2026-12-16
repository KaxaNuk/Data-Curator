"""
Context manager adding a note to the exceptions leaving a block of code, and a helper formatting them with their notes.

Notes give an exception the context its own message lacks, like what was being processed when it was raised, without
handling the exception or changing its type. Tracebacks show them, but an exception's string leaves them out.
"""

import traceback
import types
import typing


class ErrorNote:
    """
    Context manager adding a note to any exception leaving its block, without handling the exception.

    Parameters
    ----------
    note
        The note to add
    """

    def __init__(
        self,
        note: str,
    ):
        self._note = note

    def __enter__(self) -> None:
        """
        Enter the block, which needs nothing set up.
        """

    def __exit__(
        self,
        exception_type: type[BaseException] | None,
        exception: BaseException | None,
        exception_traceback: types.TracebackType | None,
    ) -> typing.Literal[False]:
        """
        Add the note to the exception leaving the block, if any, and let it carry on.

        Parameters
        ----------
        exception_type
            The class of the exception leaving the block, or None if there's none
        exception
            The exception leaving the block, or None if there's none
        exception_traceback
            The traceback of the exception leaving the block, or None if there's none

        Returns
        -------
        False, so the exception isn't suppressed
        """
        if exception is not None:
            exception.add_note(self._note)

        return False    # the exception is never suppressed, so it carries on as if there were no block

    @staticmethod
    def format_exception(exception: BaseException) -> str:
        """
        Format an exception with its class and its notes, which its string leaves out.

        Parameters
        ----------
        exception
            The exception

        Returns
        -------
        The exception's class and message, followed by its notes, one per line
        """
        formatted_exception = "".join(
            traceback.format_exception_only(exception)
        )

        return formatted_exception.rstrip()
