"""Source CSV files, their columns in file order, and the typed Silver schema of each."""

SOURCES: dict[str, tuple[str, ...]] = {
    "courses": ("code_module", "code_presentation", "module_presentation_length"),
    "assessments": (
        "code_module", "code_presentation", "id_assessment", "assessment_type", "date", "weight",
    ),
    "vle": ("id_site", "code_module", "code_presentation", "activity_type", "week_from", "week_to"),
    "studentInfo": (
        "code_module", "code_presentation", "id_student", "gender", "region", "highest_education",
        "imd_band", "age_band", "num_of_prev_attempts", "studied_credits", "disability", "final_result",
    ),
    "studentRegistration": (
        "code_module", "code_presentation", "id_student", "date_registration", "date_unregistration",
    ),
    "studentAssessment": ("id_assessment", "id_student", "date_submitted", "is_banked", "score"),
    "studentVle": ("code_module", "code_presentation", "id_student", "id_site", "date", "sum_click"),
}

# OULAD writes missing values as '?'.
MISSING_TOKEN = "?"

# Silver column types (Spark SQL type names). Columns not listed stay strings.
TYPES: dict[str, dict[str, str]] = {
    "courses": {"module_presentation_length": "int"},
    "assessments": {"id_assessment": "int", "date": "int", "weight": "double"},
    "vle": {"id_site": "int", "week_from": "int", "week_to": "int"},
    "studentInfo": {"id_student": "int", "num_of_prev_attempts": "int", "studied_credits": "int"},
    "studentRegistration": {"id_student": "int", "date_registration": "int", "date_unregistration": "int"},
    "studentAssessment": {
        "id_assessment": "int", "id_student": "int", "date_submitted": "int", "is_banked": "int",
        "score": "double",
    },
    "studentVle": {"id_student": "int", "id_site": "int", "date": "int", "sum_click": "int"},
}

# Silver table name and natural key of each source. Silver MERGEs on these keys.
SILVER_TABLES: dict[str, tuple[str, tuple[str, ...]]] = {
    "courses": ("courses", ("code_module", "code_presentation")),
    "assessments": ("assessments", ("id_assessment",)),
    "vle": ("vle", ("id_site", "code_module", "code_presentation")),
    "studentInfo": ("student_info", ("id_student", "code_module", "code_presentation")),
    "studentRegistration": ("student_registration", ("id_student", "code_module", "code_presentation")),
    "studentAssessment": ("student_assessment", ("id_assessment", "id_student")),
    "studentVle": (
        "student_vle",
        ("id_student", "code_module", "code_presentation", "id_site", "date"),
    ),
}

# Valid values for check C5.
FINAL_RESULTS = ("Pass", "Distinction", "Fail", "Withdrawn")
ASSESSMENT_TYPES = ("TMA", "CMA", "Exam")
IMD_BANDS = (
    "0-10%", "10-20%", "20-30%", "30-40%", "40-50%", "50-60%", "60-70%", "70-80%", "80-90%", "90-100%",
)

# Submission statuses shared by Gold fact_assessment_submission and the BR2 stream.
STATUS_ON_TIME = "on_time"
STATUS_LATE = "late"
STATUS_MISSING = "missing"
STATUS_BANKED = "banked"
STATUS_UNREGISTERED = "unregistered"
