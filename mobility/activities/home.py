from __future__ import annotations

from typing import Annotated, List

from pydantic import Field
from mobility.runtime.parameter_values import ParameterValue, SensitivityValue, bind_sensitivity_names
from mobility.runtime.validation_types import UnitIntervalFloat

from mobility.activities.activity import Activity, ActivityParameters


class HomeActivity(Activity):

    def __init__(
        self,
        value_of_time: float = None,
        value_of_time_stay_home: float = None,
        saturation_fun_ref_level: float = None,
        saturation_fun_beta: float = None,
        survey_ids: List[str] = None,
        parameters: "HomeParameters" | None = None
    ):

        parameters = self.prepare_parameters(
            parameters=parameters,
            parameters_cls=HomeParameters,
            explicit_args={
                "value_of_time": value_of_time,
                "value_of_time_stay_home": value_of_time_stay_home,
                "saturation_fun_ref_level": saturation_fun_ref_level,
                "saturation_fun_beta": saturation_fun_beta,
                "survey_ids": survey_ids,
                "value_of_time_v2": value_of_time_stay_home,
            },
            owner_name="HomeActivity",
        )

        # The public stay-home input also populates the legacy value-of-time
        # field. They are one logical parameter, not two sensitivity cases.
        if parameters.value_of_time_v2 is parameters.value_of_time_stay_home:
            value = bind_sensitivity_names(
                parameters.value_of_time_stay_home, "activity.home.value_of_time_stay_home",
            )
            parameters = parameters.model_copy(update={
                "value_of_time_stay_home": value, "value_of_time_v2": value,
            })

        super().__init__(
            name="home",
            has_opportunities=False,
            is_anchor=True,
            parameters=parameters
        )

    def get_opportunities(self, transport_zones):
        return None


class HomeParameters(ActivityParameters):
    """Parameters specific to the home activity."""

    activity_time_rigidity: Annotated[
        UnitIntervalFloat | ParameterValue | SensitivityValue | None,
        Field(
            default=0.0,
            title="Activity time rigidity",
            description=(
                "How strongly time at home is protected from changes in travel "
                "time. The default is flexible (0)."
            ),
        ),
    ]

    value_of_time: Annotated[
        float | ParameterValue | SensitivityValue,
        Field(default=10.0),
    ]

    value_of_time_stay_home: Annotated[
        float | ParameterValue | SensitivityValue,
        Field(default=1.45),
    ]

    saturation_fun_ref_level: Annotated[
        float,
        Field(default=100.0, ge=0.0),
    ]

    saturation_fun_beta: Annotated[
        float,
        Field(default=4.0, ge=0.0),
    ]

    survey_ids: Annotated[
        list[str],
        Field(default_factory=lambda: ["1.1"]),
    ]
