
from enum import Enum, unique

import colorama


class DBStep(Enum):
    CREATE_DB              = "0_create_db"                  # Set up the initial database
    CAPTURE_CHECKPOINTS    = "1_capture_checkpoints"        # Capture feedproxy checkpoints before initial fill
    INITIAL_FILL           = "2_initial_fill"               # Populate the DB with base data
    EXTRA_DATA_FILL        = "3_extra_data_fill"            # Add supplementary/derived data
    CREATE_INDEXES         = "4_create_indexes"             # Build indexes for performance
    APPLY_CONSTRAINTS      = "5_apply_constraints"          # Enforce schema/data rules
    DAILY_SYNC             = "6_daily_sync"                 # Daily feedproxy sync loop
    CREATE_DERIVED_DATA    = "7_create_derived_data"        # Create derived data (instal roots, technieken)
    CREATE_BACKUP          = "8_create_backup"              # Create ArangoDB backup
    SLEEP                  = "9_sleep"                      # Sleep before next daily sync cycle
    STOP                   = "10_stop"                      # Stopping


@unique
class ResourceEnum(str, Enum):
    agents = 'agents'
    bestekken = 'bestekken'
    toezichtgroepen = 'toezichtgroepen'
    identiteiten = 'identiteiten'
    relatietypes = 'relatietypes'
    assettypes = 'assettypes'
    beheerders = 'beheerders'
    betrokkenerelaties = 'betrokkenerelaties'
    assetrelaties = 'assetrelaties'
    assets = 'assets'
    controlefiches = 'controlefiches'


colorama_table = {
    ResourceEnum.assets: colorama.Fore.GREEN,
    ResourceEnum.agents: colorama.Fore.YELLOW,
    ResourceEnum.assetrelaties: colorama.Fore.CYAN,
    ResourceEnum.betrokkenerelaties: colorama.Fore.MAGENTA,
    ResourceEnum.controlefiches: colorama.Fore.LIGHTBLUE_EX,
    ResourceEnum.bestekken: colorama.Fore.BLUE,
    ResourceEnum.toezichtgroepen: colorama.Fore.LIGHTYELLOW_EX,
    ResourceEnum.identiteiten: colorama.Fore.LIGHTCYAN_EX,
    ResourceEnum.relatietypes: colorama.Fore.LIGHTGREEN_EX,
    ResourceEnum.assettypes: colorama.Fore.LIGHTMAGENTA_EX,
    ResourceEnum.beheerders: colorama.Fore.LIGHTRED_EX
}