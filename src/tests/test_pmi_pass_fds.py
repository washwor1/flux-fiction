"""The replica broker keeps the PMI descriptor its job shell gave it."""
import os

from flux_fiction.cli.run_ff import pmi_pass_fds


def test_no_pmi():
    assert pmi_pass_fds({}) == ()


def test_open_pmi_fd_is_passed():
    r, w = os.pipe()
    try:
        assert pmi_pass_fds({"PMI_FD": str(r)}) == (r,)
    finally:
        os.close(r)
        os.close(w)


def test_closed_or_bad_pmi_fd_is_not_passed():
    r, w = os.pipe()
    os.close(r)
    os.close(w)
    assert pmi_pass_fds({"PMI_FD": str(r)}) == ()
    assert pmi_pass_fds({"PMI_FD": "x"}) == ()
