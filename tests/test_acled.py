from os.path import join

from hdx.api.utilities.hdx_error_handler import HDXErrorHandler
from hdx.location.adminlevel import AdminLevel
from hdx.utilities.compare import assert_files_same
from hdx.utilities.downloader import Download
from hdx.utilities.path import temp_dir
from hdx.utilities.retriever import Retrieve

from hdx.scraper.acled.pipeline import Pipeline


class TestAcled:
    def test_acled(
        self, configuration, read_dataset, fixtures_dir, input_dir, config_dir
    ):
        with HDXErrorHandler() as error_handler:
            with temp_dir(
                "TestAcled",
                delete_on_success=True,
                delete_on_failure=False,
            ) as temp_folder:
                with Download(user_agent="test") as downloader:
                    retriever = Retrieve(
                        downloader=downloader,
                        fallback_dir=temp_folder,
                        saved_dir=input_dir,
                        temp_dir=temp_folder,
                        save=False,
                        use_saved=True,
                    )
                    acled = Pipeline(
                        configuration, retriever, temp_folder, error_handler
                    )
                    acled.get_pcodes()
                    acled.download_data(2025)
                    assert len(acled.dates) == 6
                    assert len(acled.data) == 2
                    assert len(acled.data[2025]) == 14373

                    dataset = acled.generate_dataset()
                    dataset.update_from_yaml(
                        path=join(config_dir, "hdx_dataset_static.yaml")
                    )
                    assert dataset == {
                        "caveats": "",
                        "data_update_frequency": 7,
                        "dataset_date": "[1997-01-01T00:00:00 TO 2025-01-10T23:59:59]",
                        "dataset_preview": "no_preview",
                        "dataset_source": "Armed Conflict Location & Event Data Project "
                        "(ACLED)",
                        "groups": [{"name": "world"}],
                        "license_id": "hdx-other",
                        "license_other": "By using ACLED data you agree to abide by the "
                        "[Terms of Use and Attribution Policy](https://acleddata.com/terms-of-use/).",
                        "maintainer": "aa13de36-28c5-47a7-8d0b-6d7c754ba8c8",
                        "methodology": "Registry",
                        "name": "hdx-hapi-conflict-event",
                        "notes": "This dataset contains data obtained from the\n"
                        "[HDX Humanitarian API](https://hapi.humdata.org/) (HDX HAPI),\n"
                        "which provides standardized humanitarian indicators designed\n"
                        "for seamless interoperability from multiple sources.\n"
                        "The data facilitates automated workflows and visualizations\n"
                        "to support humanitarian decision making.\n"
                        "For more information, please see the HDX HAPI\n"
                        "[landing page](https://data.humdata.org/hapi)\n"
                        "and\n"
                        "[documentation](https://hdx-hapi.readthedocs.io/en/latest/).\n"
                        "\n"
                        "Warnings typically indicate corrections have been made to\n"
                        "the data or show things to look out for. Rows with only warnings\n"
                        "are considered complete, and are made available via the API.\n"
                        "Errors usually mean that the data is incomplete or unusable.\n"
                        "Rows with any errors are not present in the API but are included\n"
                        "here for transparency.\n",
                        "owner_org": "hdx-hapi",
                        "package_creator": "HDX Data Systems Team",
                        "private": False,
                        "subnational": "1",
                        "tags": [
                            {
                                "name": "conflict-violence",
                                "vocabulary_id": "b891512e-9516-4bf5-962a-7a289772a2a1",
                            },
                        ],
                        "title": "HDX HAPI - Coordination & Context: Conflict Events",
                    }

                    resources = dataset.get_resources()
                    assert len(resources) == 2
                    assert resources[0] == {
                        "name": "Global Coordination & Context: Conflict Events (2025)",
                        "description": "Conflict Event data from HDX HAPI (2025), "
                        "please see [the documentation](https://hdx-hapi.readthedocs.io/en/"
                        "latest/data_usage_guides/coordination_and_context/#conflict-events) "
                        "for more information",
                        "p_coded": True,
                        "format": "csv",
                    }

                    assert_files_same(
                        join(temp_folder, "hdx_hapi_conflict_event_global_2025.csv"),
                        join(fixtures_dir, "hdx_hapi_conflict_event_global_2025.csv"),
                    )

    def test_pcode_exclude(self, configuration):
        rows = [
            {
                "Location": "BDI",
                "Admin Level": level,
                "P-Code": pcode,
                "Name": name,
                "Parent P-Code": parent,
            }
            for level, pcode, name, parent in (
                ("1", "BDI.001", "Buhumuza", "BDI"),
                ("1", "BDI.004", "Butanyerera", "BDI"),
                ("2", "BDI.001.001", "Butaganzwa", "BDI.001"),
                ("2", "BDI.004.002", "Kayanza", "BDI.004"),
            )
        ]
        pipeline = Pipeline(configuration, None, "", None)
        for admin_level in (1, 2):
            admin = AdminLevel(admin_level=admin_level)
            admin.setup_from_iterable(rows)
            pipeline._admins.append(admin)

        def match(admin1, admin2, *adm_codes):
            adm_codes = list(adm_codes)
            adm_names = ["", ""]
            warnings = pipeline.match_admins(
                "BDI", [admin1, admin2], adm_codes, adm_names
            )
            return adm_codes, adm_names, warnings

        # Not the Butaganzwa in the global p-codes
        assert match("Kayanza", "Butaganzwa", "BDI008", "BDI008001") == (
            ["", ""],
            ["", ""],
            ["PCode unknown BDI008001->''", "PCode unknown BDI008->''"],
        )
        adm_codes, adm_names, _ = match("Ruyigi", "Butaganzwa", "", "BDI.001.001")
        assert adm_codes == ["BDI.001", "BDI.001.001"]
        assert adm_names == ["Buhumuza", "Butaganzwa"]
        adm_codes, _, _ = match("Kayanza", "Kayanza", "", "BDI.004.002")
        # Matched, but blank as at least 25% of the commune is now elsewhere
        assert adm_codes == ["BDI.004", ""]

    def test_matching_exceptions(self, configuration, input_dir):
        with temp_dir("TestACLED_matching") as tempdir:
            with Download(user_agent="test") as downloader:
                retriever = Retrieve(
                    downloader=downloader,
                    fallback_dir=tempdir,
                    saved_dir=input_dir,
                    temp_dir=tempdir,
                    save=False,
                    use_saved=True,
                )
                pipeline = Pipeline(configuration, retriever, tempdir, None)
                pipeline.get_pcodes()

        # Source p-codes MZ01 and MZ0112 are Niassa and Metarica in the global p-codes.
        # ML0701 is Gao and Kita is no longer in Kayes.
        for iso3, names, codes, expected in (
            ("MOZ", ("Cabo Delgado", "Mueda"), ("MZ01", "MZ0112"), "MOZ.002.011"),
            # At least 25% of the former Mecúfi, Ansongo and Kita are now elsewhere
            ("MOZ", ("Cabo Delgado", "Mecufi"), ("MZ01", "MZ0107"), "MOZ.002"),
            # The former Tombouctou is mostly in Taoudenni
            ("MLI", ("Tombouctou", "Tombouctou"), ("ML06", "ML0605"), ""),
            ("MOZ", ("Cabo Delgado", "Pemba"), ("MZ01", "MZ0104"), "MOZ.002.001"),
            ("MOZ", ("Maputo City", "Maputo"), ("MZ06", "MZ0601"), "MOZ.011"),
            ("MLI", ("Gao", "Ansongo"), ("ML07", "ML0701"), "MLI.007"),
            ("MLI", ("Kayes", "Kita"), ("ML01", "ML0105"), "MLI.012"),
        ):
            adm_codes = list(codes)
            pipeline.match_admins(iso3, list(names), adm_codes, ["", ""])
            assert (adm_codes[1] or adm_codes[0]) == expected
            assert expected.startswith(adm_codes[0])

        for i, admin in enumerate(pipeline._admins):
            for key, pcode in configuration["admin_name_mappings"][i + 1].items():
                assert admin.pcode_to_iso3[pcode] == key[:3]
