from collections.abc import Mapping


def blank_changed_pcodes(
    configuration: Mapping,
    countryiso3: str,
    admin_level: int,
    adm_codes: list,
    adm_names: list,
) -> None:
    """Blank adm_codes and adm_names in place where the boundaries of the most
    detailed unit in the row have clearly changed (see changed_pcodes in the project
    configuration). The admin 1 of a changed admin 2 is kept unless the admin 2 is
    in changed_pcodes_other_admin1.

    Args:
        configuration: Configuration with changed_pcodes
        countryiso3: Country ISO3 code
        admin_level: Admin level of the row
        adm_codes: List of adm codes
        adm_names: List of adm names

    Returns:
        None
    """
    changed = configuration["changed_pcodes"].get(countryiso3, [])
    if adm_codes[1]:
        if adm_codes[1] not in changed:
            return
        if adm_codes[1] in configuration["changed_pcodes_other_admin1"]:
            adm_codes[0] = ""
            adm_names[0] = ""
        adm_codes[1] = ""
        adm_names[1] = ""
    elif admin_level == 1 and adm_codes[0] in changed:
        adm_codes[0] = ""
        adm_names[0] = ""
