from .config import apply_import_time_memory_reclaim_policy, set_params

# Apply startup memory policy before importing submodules that import Polars.
# This has to stay at the very top of the package import chain to be useful.
apply_import_time_memory_reclaim_policy()

from .spatial.study_area import StudyArea
from .spatial.transport_zones import TransportZones
from .spatial.local_admin_units import LocalAdminUnits

from .transport.costs.path import PathTravelCosts
from .transport.graphs.core import PathGraph
from .transport.costs.parameters import (
    CostOfTimeParameters,
    GeneralizedCostParameters,
    PathRoutingParameters,
)

from .population import Population
from .surveys.france import EMPMobilitySurvey
from .activities import (
    Activity,
    ActivityParameters,
    HomeActivity,
    HomeParameters,
    LeisureActivity,
    LeisureParameters,
    OtherActivity,
    OtherParameters,
    ShopActivity,
    ShopParameters,
    StudyActivity,
    StudyParameters,
    WorkActivity,
    WorkParameters
)
from .impacts import carbon_computation

from .trips.individual_year_trips import IndividualYearTrips
from .trips.group_day_trips import (
    BehaviorChangePhase,
    BehaviorChangeScope,
    GroupDayTripsActivitySequenceParameters,
    GroupDayTripsBehaviorChangeParameters,
    GroupDayTripsDemandGroupParameters,
    GroupDayTripsDestinationSequenceParameters,
    GroupDayTripsModeSequenceParameters,
    GroupDayTripsOutputParameters,
    GroupDayTripsParameters,
    GroupDayTripsPeriodParameters,
    GroupDayTripsPlanUpdateParameters,
    GroupDayTripsRunParameters,
    PopulationGroupDayTrips,
)

from .transport.modes.bicycle import BicycleMode, BicycleParameters
from .transport.modes.car import CarMode, CarParameters
from .transport.modes.walk import WalkMode, WalkParameters
from .transport.modes.carpool import (
    CarpoolMode,
    CarpoolParameters,
    DetailedCarpoolRoutingParameters,
    DetailedCarpoolGeneralizedCostParameters,
)
from .transport.modes.public_transport import (
    build_project_gtfs_zip,
    build_gtfs_zip,
    GTFSBuilder,
    CustomGTFS,
    GTFSFeedSpec,
    GTFSLineSpec,
    GTFSStopSpec,
    PublicTransportMode,
    PublicTransportParameters,
    PublicTransportRoutingParameters,
    GTFSSources,
)
from .transport.modes.core import IntermodalTransfer, ModeRegistry
from .transport.modes.public_transport.gtfs.gtfs_audit import GTFSAudit
from .runtime.parameter_values import (
    DEFAULT_SCENARIO,
    ParameterValue,
    SensitivityValue,
)
from .runtime.population_segments import PopulationSegment
from .runtime.project_cache import ProjectCache
from .runtime.scenarios import Scenario

from .transport.graphs.modified.modifiers import (
    BorderCrossingSpeedModifier,
    BorderCrossingSpeedModifierParameters,
    LimitedSpeedZonesModifier,
    LimitedSpeedZonesModifierParameters,
    NewRoadModifier,
    NewRoadModifierParameters,
    RoadLaneNumberModifier,
    RoadLaneNumberModifierParameters,
)

from . import outputs
from .batch import batch

from .activities.work.usual_workplaces import FrenchUsualWorkplaces
