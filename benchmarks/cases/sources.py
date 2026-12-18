"""Default sources prepared by the French benchmark cases."""

from mobility.spatial.admin_datasets import AdminExpressDataset, SwissTopoBoundariesDataset


DATA_GOUV = "https://static.data.gouv.fr/resources"
CI_INPUTS = (
    "https://github.com/mobility-team/mobility/releases/download/"
    "ci-inputs-geofabrik-v4/mobility-ci-geofabrik-v4.zip"
)
CENSUS = (
    f"{DATA_GOUV}/insee-logements-individus-activite-mobilites-scolaires-et-professionnelles"
    "-migrations-residentielles-en-2019-zone"
)

COMMON_SOURCES = [
    {"path": f"package/ign/admin-express/{AdminExpressDataset.archive_name}", "source": AdminExpressDataset.url},
    {
        "path": "package/insee/UU2020_au_01-01-2023.zip",
        "source": f"{DATA_GOUV}/base-des-unites-urbaines-2020/20231121-122948/uu2020-au-01-01-2023.zip",
    },
    {
        "path": "package/insee/legal_populations/city_legal_populations.zip",
        "source": f"{DATA_GOUV}/populations-legales-2021/20240213-095355/ensemble.zip",
    },
    {
        "path": "package/mobility_surveys/EMP-2019/emp-2019.zip",
        "source": (
            f"{DATA_GOUV}/donnees-detaillees-de-lenquete-mobilite-des-personnes-2018-2019/"
            "20220519-085615/emp-2019.zip"
        ),
        "archive_members": [
            "tcm_ind_kish_public_V2.csv", "tcm_men_public_V2.csv", "q_menage_public_V2.csv", "k_individu_public_V2.csv",
            "k_deploc_public_V2.csv", "k_voy_depdet_public_V2.csv", "k_voyage_public_V2.csv",
        ],
    },
    {
        "path": "package/insee/base-cc-emploi-pop-active-2019.zip",
        "source": f"{DATA_GOUV}/emploi-population-active-en-2019/20230201-143927/base-ccc-emploi-pop-active-2019.zip",
    },
    {
        "path": f"package/swisstopo/{SwissTopoBoundariesDataset.archive_name}",
        "source": SwissTopoBoundariesDataset.url,
    },
    {
        "path": "package/bfs/BFS_-_Typologie_des_communes_2020_en_9_catégories.xlsx",
        "source": "https://www.data.gouv.fr/fr/datasets/r/c776c9fe-5405-4568-b456-65209387035b",
    },
]

CASE_SOURCES = {
    "gueret": [
        {"kind": "ci_bundle", "source": CI_INPUTS},
        {
            "path": "package/insee/census_localized_individuals/RP2019_INDCVIZD_csv.zip",
            "source": f"{CENSUS}-d/20231108-105743/rp2019-indcvizd-csv-1-.zip",
        },
        {
            "path": "package/insee/rp2019-mobpro-csv.zip",
            "source": (
                f"{DATA_GOUV}/mobilites-professionnelles-des-individus-deplacements-commune-de-residence"
                "-commune-de-travail-en-2019/20230202-115223/rp2019-mobpro-csv.zip"
            ),
        },
        {
            "path": "package/insee/insee_bfs_mapping.xlsx",
            "source": f"{DATA_GOUV}/correspondance-communes-insee-bfs/20241009-104448/insee-bfs-mapping.xlsx",
        },
    ],
    "troyes": [
        {"kind": "ci_bundle", "source": CI_INPUTS, "regions_only": True},
        {
            "kind": "geofabrik_extract",
            "source": "https://download.geofabrik.de/europe/france/champagne-ardenne/champagne-ardenne-260101.osm.pbf",
        },
        {
            "path": "package/insee/census_localized_individuals/RP2019_INDCVIZC_csv.zip",
            "source": f"{CENSUS}-c/20231108-105354/rp2019-indcvizc-csv.zip",
        },
        {
            "path": "inputs/tcat.zip",
            "source": (
                "https://transport-data-gouv-fr-resource-history-prod.cellar-c2.services.clever-cloud.com/"
                "79847/79847.20261123.091216.664240.zip"
            ),
        },
    ],
}
