import pytest

from hdx.scraper.acled.changed_pcodes import blank_changed_pcodes

CONFIGURATION = {
    "changed_pcodes": {"MLI": ["MLI.001", "MLI.001.001", "MLI.004.002"]},
    "changed_pcodes_other_admin1": ["MLI.004.002"],
}


@pytest.mark.parametrize(
    "admin_level,codes,expected",
    [
        # Unchanged admin 2 in a changed admin 1
        (2, ["MLI.001", "MLI.001.003"], ["MLI.001", "MLI.001.003"]),
        # Changed admin 2, whose admin 1 is kept unless it is mostly elsewhere
        (2, ["MLI.001", "MLI.001.001"], ["MLI.001", ""]),
        (2, ["MLI.004", "MLI.004.002"], ["", ""]),
        # Admin 2 not matched so not known if it has changed
        (2, ["MLI.001", ""], ["MLI.001", ""]),
        (1, ["MLI.001", ""], ["", ""]),
        (1, ["MLI.004", ""], ["MLI.004", ""]),
    ],
)
def test_blank_changed_pcodes(admin_level, codes, expected):
    names = [f"Name of {code}" if code else "" for code in codes]
    blank_changed_pcodes(CONFIGURATION, "MLI", admin_level, codes, names)
    assert codes == expected
    assert names == [f"Name of {code}" if code else "" for code in expected]
