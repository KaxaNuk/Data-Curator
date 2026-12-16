import contextlib

import pytest

from kaxanuk.data_curator.modules.error_note import ErrorNote


class TestDunderExit:
    def test_exception_handled_inside_block_gets_no_note(self) -> None:
        error = RuntimeError("Test error")
        with (
            ErrorNote("test note"),
            contextlib.suppress(RuntimeError),
        ):
            raise error

        # the attribute only exists once a note has been added
        assert not hasattr(error, '__notes__')

    def test_exception_leaving_block_gets_note(self) -> None:
        msg = "Test error"
        with (
            pytest.raises(RuntimeError) as error_info,
            ErrorNote("test note"),
        ):
            raise RuntimeError(msg)

        assert error_info.value.__notes__ == [
            "test note",
        ]

    def test_exception_leaving_block_is_raised_as_is(self) -> None:
        error = RuntimeError("Test error")
        with (
            pytest.raises(RuntimeError) as error_info,
            ErrorNote("test note"),
        ):
            raise error

        assert error_info.value is error

    def test_nested_blocks_add_notes_from_inner_to_outer(self) -> None:
        msg = "Test error"
        with (
            pytest.raises(RuntimeError) as error_info,
            ErrorNote("outer note"),
            ErrorNote("inner note"),
        ):
            raise RuntimeError(msg)

        assert error_info.value.__notes__ == [
            "inner note",
            "outer note",
        ]


class TestFormatException:
    def test_exception_with_notes(self) -> None:
        error = RuntimeError("Test error")
        error.add_note("first note")
        error.add_note("second note")
        result = ErrorNote.format_exception(error)
        expected = "\n".join([
            "RuntimeError: Test error",
            "first note",
            "second note",
        ])

        assert result == expected

    def test_exception_without_notes(self) -> None:
        error = RuntimeError("Test error")
        result = ErrorNote.format_exception(error)

        assert result == "RuntimeError: Test error"
