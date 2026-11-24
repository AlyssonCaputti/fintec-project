from pathlib import Path

import pytest

from finflow.common.errors import AnotherRunInProgressError
from finflow.ops.step_lock import StepLock


def test_second_holder_of_the_same_step_is_refused_br_run_04(tmp_path: Path) -> None:
    with StepLock(tmp_path, "extract"):
        competing_lock = StepLock(tmp_path, "extract")

        with pytest.raises(AnotherRunInProgressError) as error_info:
            competing_lock.acquire()

    assert error_info.value.step_name == "extract"
    assert "em andamento" in str(error_info.value)
    assert not competing_lock.is_held


def test_lock_is_free_again_after_release(tmp_path: Path) -> None:
    with StepLock(tmp_path, "bronze"):
        pass

    with StepLock(tmp_path, "bronze") as next_lock:
        assert next_lock.is_held


def test_different_steps_do_not_block_each_other(tmp_path: Path) -> None:
    with (
        StepLock(tmp_path, "extract") as extraction_lock,
        StepLock(tmp_path, "bronze") as bronze_lock,
    ):
        assert extraction_lock.is_held
        assert bronze_lock.is_held


def test_lock_is_released_when_the_step_raises(tmp_path: Path) -> None:
    with pytest.raises(RuntimeError), StepLock(tmp_path, "extract"):
        raise RuntimeError("falha no meio da etapa")

    with StepLock(tmp_path, "extract") as next_lock:
        assert next_lock.is_held


def test_lock_file_is_kept_after_release(tmp_path: Path) -> None:
    step_lock = StepLock(tmp_path / "locks", "silver")

    with step_lock:
        pass

    assert step_lock.lock_path == tmp_path / "locks" / "silver.lock"
    assert step_lock.lock_path.exists()


def test_acquiring_twice_with_the_same_object_is_a_bug(tmp_path: Path) -> None:
    with StepLock(tmp_path, "extract") as step_lock, pytest.raises(RuntimeError):
        step_lock.acquire()


def test_releasing_a_lock_that_is_not_held_does_nothing(tmp_path: Path) -> None:
    step_lock = StepLock(tmp_path, "extract")

    step_lock.release()

    assert not step_lock.is_held


@pytest.mark.parametrize("invalid_step_name", ["", "Extract", "../extract", "extract.lock"])
def test_step_name_must_be_a_simple_identifier(tmp_path: Path, invalid_step_name: str) -> None:
    with pytest.raises(ValueError):
        StepLock(tmp_path, invalid_step_name)
